#!/usr/bin/env python3
"""Second paired official-tier screen with delayed, sustained-pressure actions."""

import argparse
import collections
from dataclasses import replace
import heapq
import json
from pathlib import Path
import tempfile

from tier_manager_driver import (
    OFFICIAL_VLLM_SHA, TierRun, apply_explicit_signals, schedule_sha256,
    sha256, verify_vllm)
from tier_inputs import tracelab_turns, weka_turns


def ordered_events(turns):
    """Complete earlier work first, but admit a zero-duration turn before finishing it."""
    events = []
    for turn in turns:
        if turn.end < turn.start:
            raise ValueError("completion precedes arrival")
        events.append((turn.start, 1, turn.request_id, turn))
        events.append((turn.end, 2 if turn.end == turn.start else 0,
                       turn.request_id, turn))
    return events


class SustainedTierRun(TierRun):
    def __init__(self, source_root, capacity_chunks, chunk_bytes, arm,
                 settings, storage_root):
        super().__init__(source_root, capacity_chunks, chunk_bytes, arm,
                         settings, storage_root)
        self.events = []
        self.timer_counts = collections.Counter()

    def _maybe_action(self, turn):
        if self.arm != "C" or not turn.parked_signal or self.session_active[turn.session_id]:
            return
        at = self.clock + self.settings["decision_delay_seconds"]
        heapq.heappush(self.events, (at, 3, turn.request_id, turn))
        self.timer_counts["scheduled"] += 1

    def pressure_halves(self):
        half = self.settings["pressure_half_window_seconds"]
        while self.recent_pressure and self.recent_pressure[0][0] < self.clock - 2 * half:
            self.recent_pressure.popleft()
        previous = [row for row in self.recent_pressure
                    if row[0] < self.clock - half]
        recent = [row for row in self.recent_pressure
                  if row[0] >= self.clock - half]
        return [(sum(row[1] for row in half_rows),
                 sum(row[2] for row in half_rows))
                for half_rows in (previous, recent)]

    def _recent_contention(self):
        halves = self.pressure_halves()
        if any(read < self.settings["minimum_read_bytes_each_half"] or
               evictions < self.settings["minimum_evictions_each_half"]
               for read, evictions in halves):
            return 0, 0
        return tuple(sum(values) for values in zip(*halves))

    def evaluate_timer(self, turn):
        if self.arm != "C":
            return
        if (self.session_active[turn.session_id] or
                self.last_lease.get(turn.session_id) != turn.request_id):
            self.timer_counts["canceled_on_return_or_new_lease"] += 1
            return
        halves = self.pressure_halves()
        if any(read < self.settings["minimum_read_bytes_each_half"] or
               evictions < self.settings["minimum_evictions_each_half"]
               for read, evictions in halves):
            self.timer_counts["no_sustained_contention"] += 1
            return
        self.timer_counts["eligible_pressure"] += 1
        before = len(self.actions)
        super()._maybe_action(turn)
        if len(self.actions) == before:
            self.timer_counts["manager_or_budget_veto"] += 1
            return
        action = self.actions[-1]
        action["completion_to_action_seconds"] = self.clock - turn.end
        action["previous_half_read_bytes"] = halves[0][0]
        action["previous_half_evictions"] = halves[0][1]
        action["recent_half_read_bytes"] = halves[1][0]
        action["recent_half_evictions"] = halves[1][1]
        self.timer_counts["applied"] += 1

    def run(self, turns):
        self.events = ordered_events(turns)
        heapq.heapify(self.events)
        while self.events:
            at, kind, _, turn = heapq.heappop(self.events)
            self.clock = at
            if kind in (0, 2):
                self.completion(turn)
            elif kind == 1:
                self.arrival(turn)
            else:
                self.evaluate_timer(turn)
        self.secondary._pool.wait_idle()
        self.tick()
        self.count_stats()
        return {"arm": self.arm, "requests": len(self.rows),
                "completed_turns": len(turns),
                "storage_read_bytes": self.counters["read_bytes"],
                "storage_write_bytes": self.counters["write_bytes"],
                "cpu_evictions": self.counters["evictions"],
                "runner_recommits": self.counters["runner_recommits"],
                "runner_commit_refusals": self.counters["runner_commit_refusals"],
                "runner_shorter_loads": self.counters["runner_shorter_loads"],
                "runner_wait_steps": self.counters["runner_wait_steps"],
                "actions": len(self.actions),
                "affected_bytes": sum(a["affected_bytes"] for a in self.actions),
                "decision_errors": dict(self.failure_counts),
                "timer_counts": dict(self.timer_counts),
                "runner_errors": 0}


def paired_run(turns, root, settings, capacity, chunk_bytes):
    output = []
    for arm in ("B0", "B1", "C"):
        with tempfile.TemporaryDirectory(prefix="5330-sustained-") as storage_root:
            runner = SustainedTierRun(root, capacity, chunk_bytes, arm,
                                      settings, Path(storage_root))
            try:
                aggregate = runner.run(turns)
                output.append((aggregate, runner.rows, runner.actions))
            finally:
                runner.close()
    expected = sorted(turn.request_id for turn in turns)
    for aggregate, rows, _ in output:
        if sorted(row["request_id"] for row in rows) != expected:
            raise RuntimeError("paired arms received different requests")
        if aggregate["completed_turns"] != len(turns):
            raise RuntimeError("incomplete paired arm")
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vllm-source", required=True, type=Path)
    parser.add_argument("--weka", required=True, type=Path)
    parser.add_argument("--tracelab", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--turn-output", required=True, type=Path)
    parser.add_argument("--action-output", required=True, type=Path)
    parser.add_argument("--explicit-signals", type=Path)
    args = parser.parse_args()
    config = json.loads(args.config.read_text())
    root = Path(__file__).parent
    weka_selection_name = config["weka_selection_file"]
    tracelab_selection_name = config["tracelab_selection_file"]
    if Path(weka_selection_name).name != weka_selection_name or Path(tracelab_selection_name).name != tracelab_selection_name:
        parser.error("selection files must be local basenames")
    expected = {
        "runner_sha256": sha256(Path(__file__)),
        "manager_driver_sha256": sha256(root / "tier_manager_driver.py"),
        "input_adapter_sha256": sha256(root / "tier_inputs.py"),
        "weka_selection_sha256": sha256(root / weka_selection_name),
        "tracelab_selection_sha256": sha256(root / tracelab_selection_name),
        "exclusion_ids_sha256": sha256(root / "exclusion_ids.json"),
        "weka_source_sha256": sha256(args.weka),
        "tracelab_source_sha256": sha256(args.tracelab),
        "official_vllm_sha": OFFICIAL_VLLM_SHA,
    }
    for key, value in expected.items():
        if config[key] != value:
            parser.error(f"pin mismatch: {key}")
    selections = {name: json.loads((root / name).read_text()) for name in
                  (weka_selection_name, tracelab_selection_name)}
    explicit = None
    if args.explicit_signals:
        if sha256(args.explicit_signals) != config["explicit_signals_sha256"]:
            parser.error("explicit signal checksum mismatch")
        explicit = json.loads(args.explicit_signals.read_text())
        if not explicit.get("source") or not explicit.get("source_revision"):
            parser.error("explicit signal provenance missing")
    verify_vllm(args.vllm_source)
    aggregates = []
    with args.turn_output.open("w") as turn_output, args.action_output.open("w") as action_output:
        for dataset, name, source in (
            ("Weka", weka_selection_name, args.weka),
            ("TraceLab", tracelab_selection_name, args.tracelab),
        ):
            for draw in selections[name]["draws"]:
                if dataset == "Weka":
                    ids = [row["trace_id"] for row in draw["traces"]]
                    turns = [replace(turn, parked_signal=True)
                             for turn in weka_turns(source, ids)]
                    if explicit is not None:
                        selected = {turn.request_id for turn in turns}
                        observations = [row for row in explicit["observations"]
                                        if row["request_id"] in selected]
                        turns = apply_explicit_signals(turns, observations)
                    capacity = config["weka_cpu_chunks"]
                else:
                    ids = [row["session_sha256"] for row in draw["sessions"]]
                    turns = tracelab_turns(source, ids)
                    capacity = config["tracelab_cpu_chunks"]
                digest = schedule_sha256(turns)
                if digest != config["schedule_sha256"][dataset][str(draw["draw"])]:
                    parser.error("arrival or prefix schedule checksum mismatch")
                for aggregate, rows, actions in paired_run(
                        turns, args.vllm_source, config, capacity,
                        config["chunk_bytes"]):
                    aggregate.update({"dataset": dataset, "draw": draw["draw"],
                                      "config_sha256": sha256(args.config),
                                      "schedule_sha256": digest,
                                      "official_vllm_sha": OFFICIAL_VLLM_SHA,
                                      "signal_source": "explicit input" if explicit is not None and dataset == "Weka"
                                      else "completion proxy" if dataset == "Weka"
                                      else "TraceLab tool field"})
                    aggregates.append(aggregate)
                    for row in rows:
                        turn_output.write(json.dumps({"dataset": dataset,
                                                      "draw": draw["draw"], **row}) + "\n")
                    for action in actions:
                        action_output.write(json.dumps({"dataset": dataset,
                                                        "draw": draw["draw"],
                                                        "arm": aggregate["arm"],
                                                        **action}) + "\n")
    with args.output.open("w") as stream:
        for row in aggregates:
            stream.write(json.dumps(row, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
