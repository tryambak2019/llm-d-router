#!/usr/bin/env python3
"""Freeze complete public holdout traces using source metadata only."""

import argparse
import datetime
import gzip
import hashlib
import json
import math
from pathlib import Path

WEKA_REVISION = "8fecd2fc56694469f758f0afbbb6335ad3043740"
WEKA_SHA256 = "e39cd2ff3eba21d4a3664be51da743ac3d2149a1933898cafc7bfeac8147eeef"
TRACELAB_RELEASE = "v0.0.2"
TRACELAB_SHA256 = "11ce51ec0a25e3d1d95b025bca2f7d1647e47571eb7cc968acd5fc64d4b4fb65"
SEED = "5330-scheduler-holdout-2026-12-28"
DRAW_COUNT = 4
ITEMS_PER_DRAW = 2


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def model_requests(trace):
    if trace.get("block_size") != 64 or trace.get("hash_id_scope") != "local":
        raise ValueError("unexpected Weka hash schema")
    for request in trace["requests"]:
        if request["type"] == "subagent":
            if not request.get("agent_id"):
                raise ValueError("subagent without identity")
            yield from request["requests"]
        else:
            yield request


def weka_profile(trace):
    requests = list(model_requests(trace))
    if not requests:
        raise ValueError("empty Weka trace")
    for request in requests:
        start, duration = request["t"], request["api_time"]
        if (not isinstance(start, (int, float)) or
                not isinstance(duration, (int, float)) or
                not math.isfinite(start) or not math.isfinite(duration) or
                start < 0 or duration < 0 or request["in"] <= 0 or
                request["in"] != 64 * len(request["hash_ids"])):
            raise ValueError("invalid Weka request time or hash count")
    return {"trace_id": trace["id"], "model_requests": len(requests),
            "subagent_groups": sum(r["type"] == "subagent" for r in trace["requests"]),
            "max_input_tokens": max(r["in"] for r in requests),
            "last_completion_seconds": max(r["t"] + r["api_time"] for r in requests)}


def session_hash(row):
    identity = [row["user"], row["session_id"], row["model"]]
    return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()


def timestamps(row):
    events = row.get("timing_events") or []
    incoming = [event["timestamp"] for event in events
                if event["event_type"] in ("user_message", "tool_result")]
    if not incoming or not row.get("input_tokens_total"):
        return None
    outgoing = [event["timestamp"] for event in events
                if event["event_type"] in ("reasoning", "text", "tool_call")]
    parse = lambda value: datetime.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    start = parse(max(incoming))
    return start, max(start, parse(max(outgoing or incoming)))


def tracelab_profiles(source):
    by_session = {}
    with gzip.open(source, "rt") as stream:
        for line in stream:
            row = json.loads(line)
            times = timestamps(row)
            if times is None:
                continue
            identity = session_hash(row)
            state = by_session.setdefault(identity, {"session_sha256": identity,
                                                      "rounds": 0, "tool_rounds": 0,
                                                      "first_start": times[0],
                                                      "last_completion": times[1],
                                                      "max_input_tokens": 0})
            state["rounds"] += 1
            state["tool_rounds"] += bool(row["tools"])
            state["first_start"] = min(state["first_start"], times[0])
            state["last_completion"] = max(state["last_completion"], times[1])
            state["max_input_tokens"] = max(state["max_input_tokens"], row["input_tokens_total"])
    return list(by_session.values())


def choose(rows, excluded, predicate, key):
    eligible = [row for row in rows if key(row) not in excluded and predicate(row)]
    eligible.sort(key=lambda row: hashlib.sha256(
        (SEED + ":" + key(row)).encode()).digest())
    if len(eligible) < DRAW_COUNT * ITEMS_PER_DRAW:
        raise ValueError("insufficient unused eligible source records")
    chosen = eligible[:DRAW_COUNT * ITEMS_PER_DRAW]
    return ([chosen[i:i + ITEMS_PER_DRAW]
             for i in range(0, len(chosen), ITEMS_PER_DRAW)], len(eligible))


def freeze(weka_source, tracelab_source, study, selector_commit):
    if sha256(weka_source) != WEKA_SHA256 or sha256(tracelab_source) != TRACELAB_SHA256:
        raise ValueError("public source checksum mismatch")
    registry = json.loads((study / "exclusion_ids.json").read_text())
    if (registry["weka_source_revision"] != WEKA_REVISION or
            registry["tracelab_release"] != TRACELAB_RELEASE):
        raise ValueError("exposure source mismatch")
    excluded_weka = set(registry["weka_exposed_trace_ids"])
    excluded_tracelab = set(registry["tracelab_exposed_session_sha256"])
    with weka_source.open() as stream:
        weka_rows = [weka_profile(json.loads(line)) for line in stream]
    if len({row["trace_id"] for row in weka_rows}) != len(weka_rows):
        raise ValueError("duplicate Weka trace ID")
    weka_draws, weka_count = choose(
        weka_rows, excluded_weka,
        lambda row: 20 <= row["model_requests"] <= 1000 and
        row["max_input_tokens"] >= 100000 and
        row["last_completion_seconds"] <= 360000,
        lambda row: row["trace_id"])
    tracelab_draws, tracelab_count = choose(
        tracelab_profiles(tracelab_source), excluded_tracelab,
        lambda row: 20 <= row["rounds"] <= 100 and row["tool_rounds"] > 0 and
        row["last_completion"] - row["first_start"] <= 36000,
        lambda row: row["session_sha256"])
    common = {
        "selector_sha256": sha256(Path(__file__)),
        "selector_commit": selector_commit,
        "exclusion_ids_sha256": sha256(study / "exclusion_ids.json"),
        "selection_seed": SEED, "draw_count": DRAW_COUNT,
        "items_per_draw": ITEMS_PER_DRAW,
        "arrival_rule": "native source timestamps; preserve overlapping Weka subagents",
        "pause_cap_seconds": None, "max_rounds_cap": None,
        "initial_state": "fresh empty CPU and filesystem tiers per arm",
    }
    weka = {**common, "name": "weka-scheduler-holdout-v1",
            "source": "semianalysisai/cc-traces-weka-062126-256k",
            "source_revision": WEKA_REVISION, "source_sha256": WEKA_SHA256,
            "source_license": "Apache-2.0",
            "excluded_trace_count": len(excluded_weka),
            "eligible_unused_trace_count": weka_count,
            "inclusion_rule": {"whole_trace": True,
                               "minimum_model_requests": 20,
                               "maximum_model_requests": 1000,
                               "minimum_max_input_tokens": 100000,
                               "last_completion_seconds_at_most": 360000},
            "draws": [{"draw": i, "traces": rows}
                      for i, rows in enumerate(weka_draws)]}
    tracelab = {**common, "name": "tracelab-scheduler-holdout-v1",
                "source": "uw-syfi/TraceLab syfi_coding_trace.jsonl.gz",
                "source_release": TRACELAB_RELEASE,
                "source_sha256": TRACELAB_SHA256,
                "source_license": "CC BY 4.0",
                "credit": "TraceLab (SyFI Lab, University of Washington)",
                "license_url": "https://github.com/uw-syfi/TraceLab/blob/main/LICENSE-DATASET.md",
                "excluded_session_count": len(excluded_tracelab),
                "eligible_unused_session_count": tracelab_count,
                "inclusion_rule": {"whole_session": True, "minimum_rounds": 20,
                                   "maximum_rounds": 100, "has_tool_round": True,
                                   "maximum_duration_seconds": 36000},
                "draws": [{"draw": i, "sessions": [
                    {key: value for key, value in row.items()
                     if key not in ("first_start", "last_completion")}
                    for row in rows]} for i, rows in enumerate(tracelab_draws)]}
    for name, payload in (("weka_selection.json", weka),
                          ("tracelab_selection.json", tracelab)):
        (study / name).write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--weka", required=True, type=Path)
    parser.add_argument("--tracelab", required=True, type=Path)
    parser.add_argument("--selector-commit", required=True)
    args = parser.parse_args()
    freeze(args.weka, args.tracelab, Path(__file__).parent, args.selector_commit)


if __name__ == "__main__":
    main()
