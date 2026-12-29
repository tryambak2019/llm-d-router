"""Translate pinned public traces into tier events without a replay model."""

import gzip
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

from public_selection import session_hash, timestamps

CHUNK_TOKENS = 2048
WEKA_BLOCK_TOKENS = 64


@dataclass(frozen=True)
class Turn:
    request_id: str
    session_id: str
    start: float
    end: float
    keys: tuple[bytes, ...]
    parked_signal: bool
    source: str


def hash_key(parts):
    encoded = json.dumps(parts, separators=(",", ":"), ensure_ascii=True).encode()
    return hashlib.sha256(encoded).digest()


def _weka_keys(trace_id, model, block_hashes):
    blocks_per_chunk = CHUNK_TOKENS // WEKA_BLOCK_TOKENS
    keys = []
    previous = b""
    for offset in range(0, len(block_hashes) - blocks_per_chunk + 1,
                        blocks_per_chunk):
        group = block_hashes[offset:offset + blocks_per_chunk]
        previous = hashlib.sha256(previous + hash_key([trace_id, model, group])).digest()
        keys.append(previous)
    return tuple(keys)


def weka_turns(source: Path, trace_ids):
    wanted = set(trace_ids)
    found = set()
    turns = []
    with source.open() as stream:
        for line in stream:
            trace = json.loads(line)
            trace_id = trace["id"]
            if trace_id not in wanted:
                continue
            if trace_id in found or trace["block_size"] != WEKA_BLOCK_TOKENS or trace["hash_id_scope"] != "local":
                raise ValueError("duplicate ID or unexpected Weka schema")
            found.add(trace_id)
            for group_index, group in enumerate(trace["requests"]):
                if group["type"] == "subagent":
                    parts = [(f"subagent:{group['agent_id']}", r)
                             for r in group["requests"]]
                else:
                    parts = [("main", group)]
                for inner_index, (agent, request) in enumerate(parts):
                    if request["in"] != len(request["hash_ids"]) * WEKA_BLOCK_TOKENS:
                        raise ValueError("Weka token/hash mismatch")
                    if request["t"] < 0 or request["api_time"] < 0:
                        raise ValueError("negative Weka timestamp")
                    model = request["model"]
                    identity = hash_key([trace_id, agent, model]).hex()
                    turns.append(Turn(
                        request_id=f"{trace_id}:{group_index}:{inner_index}",
                        session_id=identity,
                        start=float(request["t"]),
                        end=float(request["t"] + request["api_time"]),
                        keys=_weka_keys(trace_id, model, request["hash_ids"]),
                        parked_signal=False,
                        source="Weka",
                    ))
    if found != wanted:
        raise ValueError("selected Weka trace missing")
    return sorted(turns, key=lambda r: (r.start, r.end, r.request_id))


def tracelab_turns(source: Path, session_hashes):
    wanted = set(session_hashes)
    by_session = {identifier: [] for identifier in wanted}
    with gzip.open(source, "rt") as stream:
        for line in stream:
            row = json.loads(line)
            identity = session_hash(row)
            if identity not in wanted:
                continue
            times = timestamps(row)
            if times is None:
                continue
            by_session[identity].append((times[0], times[1], row))
    if any(not rows for rows in by_session.values()):
        raise ValueError("selected TraceLab session missing")
    origin = min(start for rows in by_session.values() for start, _, _ in rows)
    turns = []
    for identity, rows in by_session.items():
        previous_keys = ()
        previous_tokens = 0
        for index, (start, end, row) in enumerate(sorted(rows, key=lambda r: (r[0], r[1], r[2]["round_index"]))):
            tokens = row["input_tokens_total"]
            if tokens >= previous_tokens:
                shared = previous_tokens
            else:
                shared = min(previous_tokens, row["prefix_tokens"], tokens)
            shared_chunks = min(len(previous_keys), shared // CHUNK_TOKENS)
            count = tokens // CHUNK_TOKENS
            keys = list(previous_keys[:shared_chunks])
            for chunk_index in range(shared_chunks, count):
                keys.append(hash_key([identity, index, chunk_index]))
            turns.append(Turn(
                request_id=f"{identity}:{row['round_index']}:{index}",
                session_id=identity,
                start=start - origin,
                end=end - origin,
                keys=tuple(keys),
                parked_signal=bool(row["tools"]),
                source="TraceLab",
            ))
            previous_keys = tuple(keys)
            previous_tokens = tokens
    return sorted(turns, key=lambda r: (r.start, r.end, r.request_id))


def schedule(turns):
    events = []
    for turn in turns:
        if turn.end < turn.start:
            raise ValueError("completion precedes arrival")
        events.append((turn.start, 1, turn.request_id, turn))
        events.append((turn.end, 0, turn.request_id, turn))
    return sorted(events)
