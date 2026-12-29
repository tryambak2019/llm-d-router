#!/usr/bin/env python3
"""Paired CPU-tier event driver using pinned official vLLM managers."""

from dataclasses import replace
import collections
import hashlib
import json
import math
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

from tier_inputs import CHUNK_TOKENS, schedule

OFFICIAL_VLLM_SHA = "32a5b8bc8b30fc18d3874560309a08ce29b8eaa0"
OFFICIAL_BLOBS = {
    "vllm/v1/kv_offload/tiering/manager.py": "88d16f27825b7a51d553dc1abdfc4bbe7e0960d505e356977a46e72d540a4ca6",
    "vllm/v1/kv_offload/cpu/manager.py": "11cc0bfd376fd10ef81659310b420b21d91e46b138704fd97a90f609dbfed39b",
    "vllm/v1/kv_offload/cpu/retention.py": "8e3c81f54e85e7f69d7bb1eab120ee5b55971be06bcd9d5d11eca6aa56840fd8",
    "vllm/v1/kv_offload/cpu/hints.py": "7c9b89a9ddf1f5fe1e9c57edcde8da018d38c3aa862765e79407d7549eb80c23",
    "vllm/v1/kv_offload/tiering/fs/manager.py": "030f04d0c6665ee37b09e54f194536b741ec1328d68d918aa6ef01c3e9cbccd2",
}


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def schedule_sha256(turns):
    digest = hashlib.sha256()
    for turn in turns:
        item = [turn.request_id, turn.session_id, turn.start, turn.end,
                [key.hex() for key in turn.keys]]
        digest.update(json.dumps(item, separators=(",", ":")).encode() + b"\n")
    return digest.hexdigest()


def verify_vllm(root):
    for relative, expected in OFFICIAL_BLOBS.items():
        if sha256(root / relative) != expected:
            raise ValueError(f"official vLLM source differs: {relative}")
    loaded = [(name, module) for name, module in sys.modules.items()
              if name == "vllm" or name.startswith("vllm.")]
    if loaded:
        for name, module in loaded:
            location = getattr(module, "__file__", None)
            if name == "vllm" and location is None:
                raise ValueError("loaded vLLM package has no pinned source path")
            if location is not None and not Path(location).resolve().is_relative_to(root.resolve()):
                raise ValueError("loaded vLLM module differs from pinned source")
    else:
        sys.path.insert(0, str(root))


class TierRun:
    def __init__(self, source_root, capacity_chunks, chunk_bytes, arm,
                 settings, storage_root):
        import numpy as np
        from vllm.v1.kv_hints import KvHintAction, KvHintsEnvelope
        from vllm.v1.kv_offload.base import (
            OffloadingKVEventsConfig, ReqContext, ScheduleEndContext,
            StoreTrigger, LookupResult, make_offload_key)
        from vllm.v1.kv_offload.config import (
            OffloadingCacheConfig, OffloadingConfig, OffloadingModelConfig,
            OffloadingParallelConfig)
        from vllm.v1.kv_offload.tiering.base import ParentContext
        from vllm.v1.kv_offload.tiering.fs.manager import FileSystemTierManager
        from vllm.v1.kv_offload.tiering.manager import (
            CPUPrimaryTierOffloadingManager, TieringOffloadingManager)
        from vllm.v1.kv_offload.cpu import manager as cpu_manager_module
        from vllm.v1.kv_offload.cpu import retention as retention_module

        self.api = SimpleNamespace(
            KvHintAction=KvHintAction, KvHintsEnvelope=KvHintsEnvelope,
            ReqContext=ReqContext, ScheduleEndContext=ScheduleEndContext,
            StoreTrigger=StoreTrigger, LookupResult=LookupResult,
            make_offload_key=make_offload_key)
        self.arm = arm
        self.settings = settings
        self.chunk_bytes = chunk_bytes
        self.clock = 0.0
        self.cpu_manager_module = cpu_manager_module
        self.retention_module = retention_module
        self.original_monotonic = cpu_manager_module.monotonic
        self.original_retention_time = retention_module.time
        cpu_manager_module.monotonic = lambda: self.clock
        retention_module.time = SimpleNamespace(monotonic=lambda: self.clock)
        self.lock = threading.Lock()
        self.array = np.zeros((capacity_chunks, chunk_bytes), dtype=np.uint8)
        region = SimpleNamespace(create_kv_memoryview=lambda: memoryview(self.array),
                                 cleanup=lambda: None)
        primary = CPUPrimaryTierOffloadingManager(num_chunks=capacity_chunks,
                                                  mmap_region=region)
        config = OffloadingConfig(
            groups=(), worker_kv_bytes_per_block=chunk_bytes,
            enable_kv_cache_events=False, extra_config={}, engine_id="5330-study",
            model=OffloadingModelConfig(name="synthetic-kv-layout", dtype="uint8"),
            cache=OffloadingCacheConfig(tokens_per_hash=CHUNK_TOKENS,
                                       blocks_per_chunk=1),
            parallel=OffloadingParallelConfig(
                rank=0, world_size=1, local_world_size=1, tp_size=1,
                pp_size=1, pcp_size=1, dcp_size=1, data_parallel_index=0,
                data_parallel_size=1, data_parallel_rank_local=None,
                is_parallelism_agnostic=False),
            replicated_layout=False, kv_cache_layout="LBNHC")
        spec = SimpleNamespace(config=config, blocks_per_chunk=1,
                               kv_events_config=OffloadingKVEventsConfig(
                                   enable_kv_cache_events=False,
                                   self_describing_kv_events=False))
        self.secondary = FileSystemTierManager(
            spec, ParentContext(self.lock, primary.get_kv_memoryview()),
            "fs", str(storage_root), n_read_threads=1, n_write_threads=1)
        self.manager = TieringOffloadingManager(
            lock=self.lock, primary_tier=primary,
            secondary_tiers=[self.secondary], tier_poll_interval_s=0)
        self.primary = primary
        self.active = {}
        self.session_active = collections.Counter()
        self.last_lease = {}
        self.last_action = {}
        self.recent_pressure = collections.deque()
        self.recent_actions = collections.deque()
        self.rows = []
        self.actions = []
        self.counters = collections.Counter()
        self.failure_counts = collections.Counter()
        self.step = ScheduleEndContext(new_req_ids=(), preempted_req_ids=(),
                                       live_plan_req_ids=())

    def close(self):
        try:
            self.manager.shutdown()
        finally:
            self.cpu_manager_module.monotonic = self.original_monotonic
            self.retention_module.time = self.original_retention_time

    def tick(self, live_req_ids=()):
        step = (self.api.ScheduleEndContext(
            new_req_ids=(), preempted_req_ids=(), live_plan_req_ids=live_req_ids)
            if live_req_ids else self.step)
        self.manager.on_schedule_end(step)

    def count_stats(self):
        stats = self.manager.get_stats()
        data = stats.data["data"] if stats is not None else {}
        names = {
            "read_bytes": "vllm:kv_offload_tiering_read_bytes",
            "write_bytes": "vllm:kv_offload_tiering_write_bytes",
            "evictions": "vllm:kv_offload_cpu_chunk_evictions",
        }
        delta = {name: sum(data.get(metric, {}).values())
                 for name, metric in names.items()}
        self.counters.update(delta)
        return delta

    def hint(self, request_id, kind, lease_id):
        action = self.api.KvHintAction(
            request_id + ":" + kind, "cpu." + kind, "1.0",
            {"lease_id": lease_id,
             **({"ttl_s": self.settings["lease_ttl_seconds"]}
                if kind == "retain" else {})})
        return action

    def context(self, turn):
        hints = None
        if self.arm != "B0":
            actions = []
            previous = self.last_lease.pop(turn.session_id, None)
            if previous:
                actions.append(self.hint(turn.request_id, "release", previous))
            actions.append(self.hint(turn.request_id, "retain", turn.request_id))
            hints = self.api.KvHintsEnvelope("0.1", turn.request_id, actions)
        return self.api.ReqContext(turn.request_id, kv_hints=hints,
                                   session_id=turn.session_id)

    def commit_largest_prefix(self, keys, ctx, limit):
        for count in range(limit, 0, -1):
            selected = keys[:count]
            positions = [(i + 1) * CHUNK_TOKENS for i in range(count)]
            committed = self.manager.commit_hits(selected, positions, ctx)
            if committed is not None:
                if count != limit:
                    self.counters["runner_shorter_loads"] += 1
                return count, committed
            self.counters["runner_commit_refusals"] += 1
        return 0, None

    def lookup_until_ready(self, keys, ctx):
        deadline = time.monotonic() + self.settings["io_timeout_seconds"]
        status = self.api.LookupResult
        planned = 0
        limit = len(keys)
        while True:
            if planned:
                positions = [(i + 1) * CHUNK_TOKENS for i in range(planned)]
                committed = self.manager.commit_hits(keys[:planned], positions, ctx)
                self.counters["runner_recommits"] += 1
                if committed is None:
                    self.counters["runner_commit_refusals"] += 1
                    limit = planned - 1
                    planned = 0
                elif committed.readable and all(
                        result is status.HIT for result in
                        self.manager.lookup(keys[:planned], ctx)):
                    return [status.HIT] * planned + [status.MISS] * (len(keys) - planned)
            if not planned:
                results = self.manager.lookup(keys, ctx)
                prefix = 0
                for result in results[:limit]:
                    if result not in (status.HIT, status.HIT_PENDING):
                        break
                    prefix += 1
                if prefix == 0:
                    if results[0] is not status.RETRY:
                        return [status.MISS] * len(keys)
                else:
                    planned, committed = self.commit_largest_prefix(keys, ctx, prefix)
                    if planned == 0:
                        return [status.MISS] * len(keys)
                    if committed.readable and all(
                            result is status.HIT for result in
                            self.manager.lookup(keys[:planned], ctx)):
                        return [status.HIT] * planned + [status.MISS] * (len(keys) - planned)
            self.counters["runner_wait_steps"] += 1
            self.tick((ctx.req_id,))
            if time.monotonic() > deadline:
                raise TimeoutError("official tier lookup/promotion did not settle")
            time.sleep(0.001)

    def arrival(self, turn):
        ctx = self.context(turn)
        self.manager.on_new_request(ctx)
        self.session_active[turn.session_id] += 1
        keys = [self.api.make_offload_key(key, 0) for key in turn.keys]
        before = self.counters["read_bytes"]
        results = self.lookup_until_ready(keys, ctx) if keys else []
        hits = [(i, key) for i, (key, result) in enumerate(zip(keys, results))
                if result is self.api.LookupResult.HIT]
        misses = [(i, key) for i, (key, result) in enumerate(zip(keys, results))
                  if result is self.api.LookupResult.MISS]
        if hits:
            for _, key in hits:
                chunk = self.primary._policy.get(key)
                if chunk is None or bytes(self.array[chunk.chunk_id, :32]) != key[:32]:
                    raise RuntimeError("official tier returned the wrong cached prefix")
            hit_keys = [key for _, key in hits]
            hit_positions = [(i + 1) * CHUNK_TOKENS for i, _ in hits]
            self.manager.prepare_load(hit_keys, hit_positions, ctx)
            self.manager.complete_load(hit_keys, ctx)
        self.count_stats()
        read_bytes = self.counters["read_bytes"] - before
        self.active[turn.request_id] = (ctx, misses, read_bytes)
        self.recent_pressure.append((self.clock, read_bytes, 0))
        return_gap = self.clock - self.last_action.get(turn.session_id, -math.inf)
        self.rows.append({"request_id": turn.request_id, "session_id": turn.session_id,
                          "source": turn.source, "arm": self.arm,
                          "start": turn.start, "end": turn.end,
                          "storage_read_bytes": read_bytes,
                          "prompt_chunks": len(keys), "keys": [key.hex() for key in turn.keys],
                          "cpu_hit_chunks": len(hits),
                          "miss_chunks": len(misses),
                          "returned_after_action_seconds": return_gap if math.isfinite(return_gap) else None})

    def _store(self, ctx, misses):
        if not misses:
            return {"read_bytes": 0, "write_bytes": 0, "evictions": 0}
        keys = [key for _, key in misses]
        positions = [(i + 1) * CHUNK_TOKENS for i, _ in misses]
        output = self.manager.prepare_store(
            keys, positions, ctx, trigger=self.api.StoreTrigger.ON_COMPUTE)
        if output is None or output.keys_to_retry:
            raise RuntimeError("official tier refused a completed prompt store")
        if output.keys_to_store:
            for key, slot in zip(output.keys_to_store, output.store_spec.block_ids):
                self.array[int(slot), :32] = list(key[:32])
            self.manager.complete_store(
                output.keys_to_store,
                [positions[keys.index(key)] for key in output.keys_to_store],
                ctx, trigger=self.api.StoreTrigger.ON_COMPUTE)
        self.tick()
        self.secondary._pool.wait_idle()
        self.tick()
        return self.count_stats()

    def _recent_contention(self):
        window = self.settings["contention_window_seconds"]
        while self.recent_pressure and self.recent_pressure[0][0] < self.clock - window:
            self.recent_pressure.popleft()
        return (sum(read for _, read, _ in self.recent_pressure),
                sum(evict for _, _, evict in self.recent_pressure))

    def _durable_lease_keys(self, lease_id):
        lease = self.primary._retention._leases.get(lease_id)
        if lease is None:
            return None
        keys = [key for key in lease.keys if self.primary._policy.get(key) is not None]
        if not keys:
            return None
        if len(keys) > self.settings["max_action_chunks"]:
            return None
        if any(not os.path.isfile(self.secondary.file_mapper.get_file_name(key))
               for key in keys):
            return None
        return keys

    def _maybe_action(self, turn):
        if self.arm != "C" or not turn.parked_signal or self.session_active[turn.session_id]:
            return
        reads, evictions = self._recent_contention()
        if (reads < self.settings["minimum_recent_read_bytes"] or
                evictions < self.settings["minimum_recent_evictions"]):
            return
        window = self.settings["action_budget_window_seconds"]
        while self.recent_actions and self.recent_actions[0] < self.clock - window:
            self.recent_actions.popleft()
        if len(self.recent_actions) >= self.settings["max_actions_per_window"]:
            return
        lease_id = self.last_lease.get(turn.session_id)
        keys = self._durable_lease_keys(lease_id) if lease_id else None
        if not keys:
            self.failure_counts["missing_live_lease_or_durable_copy"] += 1
            return
        before_resident = {key for key in keys if self.primary._policy.get(key) is not None}
        control_id = "control:" + turn.request_id
        envelope = self.api.KvHintsEnvelope(
            "0.1", control_id, [self.hint(control_id, "invalidate", lease_id)])
        control = self.api.ReqContext(control_id, kv_hints=envelope,
                                      session_id=turn.session_id)
        self.manager.on_new_request(control)
        self.manager.on_request_finished(control)
        self.tick()
        outcomes = self.primary._retention.take_action_outcomes()
        applied = outcomes.get(("cpu.invalidate", "applied"), 0)
        if applied != 1:
            raise RuntimeError("official tier did not apply control invalidation")
        removed = {key for key in before_resident if self.primary._policy.get(key) is None}
        self.recent_actions.append(self.clock)
        self.last_action[turn.session_id] = self.clock
        self.actions.append({"request_id": turn.request_id, "session_id": turn.session_id,
                             "time": self.clock, "attempted_bytes": len(keys) * self.chunk_bytes,
                             "affected_bytes": len(removed) * self.chunk_bytes,
                             "shared_retained_bytes": (len(keys) - len(removed)) * self.chunk_bytes,
                             "keys": tuple(key.hex() for key in removed),
                             "recent_read_bytes": reads, "recent_evictions": evictions})

    def completion(self, turn):
        ctx, misses, _ = self.active.pop(turn.request_id)
        store_delta = self._store(ctx, misses)
        self.recent_pressure.append((self.clock, store_delta["read_bytes"],
                                     store_delta["evictions"]))
        self.manager.on_request_finished(ctx)
        self.tick()
        self.session_active[turn.session_id] -= 1
        if self.arm != "B0":
            self.last_lease[turn.session_id] = turn.request_id
        delta = self.count_stats()
        self.recent_pressure.append((self.clock, delta["read_bytes"],
                                     delta["evictions"]))
        self._maybe_action(turn)

    def run(self, turns):
        for at, kind, _, turn in schedule(turns):
            self.clock = at
            if kind == 0:
                self.completion(turn)
            else:
                self.arrival(turn)
        self.secondary._pool.wait_idle()
        self.tick()
        self.count_stats()
        return {"arm": self.arm, "requests": len(self.rows),
                "storage_read_bytes": self.counters["read_bytes"],
                "storage_write_bytes": self.counters["write_bytes"],
                "cpu_evictions": self.counters["evictions"],
                "runner_recommits": self.counters["runner_recommits"],
                "runner_commit_refusals": self.counters["runner_commit_refusals"],
                "runner_shorter_loads": self.counters["runner_shorter_loads"],
                "runner_wait_steps": self.counters["runner_wait_steps"],
                "actions": len(self.actions),
                "affected_bytes": sum(a["affected_bytes"] for a in self.actions),
                "decision_errors": dict(self.failure_counts)}


def apply_explicit_signals(turns, observations):
    """Use only observations received by each request's completion."""
    by_id = {}
    for observation in observations:
        request_id = observation["request_id"]
        if request_id in by_id:
            raise ValueError("duplicate explicit signal")
        by_id[request_id] = observation
    if set(by_id) != {turn.request_id for turn in turns}:
        raise ValueError("explicit signals do not cover the selected requests")
    updated = []
    for turn in turns:
        signal = by_id[turn.request_id]
        at = signal["observed_at_seconds"]
        if (not isinstance(at, (int, float)) or not math.isfinite(at) or
                at < turn.start or at > turn.end or
                not isinstance(signal["parked"], bool)):
            raise ValueError("invalid or future explicit signal")
        updated.append(replace(turn, parked_signal=signal["parked"]))
    return updated
