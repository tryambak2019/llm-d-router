#!/usr/bin/env python3
"""Run the frozen #5330 holdout through pinned official CPU tier managers."""

import argparse
import json
import sys
import tempfile
from dataclasses import replace
from pathlib import Path

ROOT = Path(__file__).resolve().parent
STUDY = ROOT.parent

sys.path.insert(0, str(STUDY))
from paired_cpu_screen import SustainedTierRun  # noqa: E402
from tier_inputs import tracelab_turns, weka_turns  # noqa: E402
from tier_manager_driver import (  # noqa: E402
    TierRun, schedule_sha256, sha256, verify_vllm,
)


class OneWindowRun(SustainedTierRun):
    _recent_contention = TierRun._recent_contention

    def evaluate_timer(self, turn):
        if self.session_active[turn.session_id] or self.last_lease.get(turn.session_id) != turn.request_id:
            self.timer_counts["canceled_on_return_or_new_lease"] += 1
            return
        reads, evictions = self._recent_contention()
        if (reads < self.settings["minimum_recent_read_bytes"] or
                evictions < self.settings["minimum_recent_evictions"]):
            self.timer_counts["no_contention"] += 1
            return
        self.timer_counts["eligible_pressure"] += 1
        before = len(self.actions)
        TierRun._maybe_action(self, turn)
        if len(self.actions) == before:
            self.timer_counts["manager_or_budget_veto"] += 1
        else:
            self.timer_counts["applied"] += 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--weka", required=True, type=Path)
    parser.add_argument("--tracelab", required=True, type=Path)
    parser.add_argument("--vllm-source", required=True, type=Path)
    args = parser.parse_args()
    selection = json.loads((ROOT / "selection.json").read_text())
    protocol = json.loads((ROOT / "protocol.json").read_text())
    if (selection["weka_source_sha256"] != sha256(args.weka) or
            selection["tracelab_source_sha256"] != sha256(args.tracelab)):
        raise RuntimeError("source input checksum mismatch")
    if protocol["selection_sha256"] != sha256(ROOT / "selection.json"):
        raise RuntimeError("selection changed after freeze")
    if selection["exposure_sha256"] != sha256(ROOT / "exposure.json"):
        raise RuntimeError("exposure registry changed after freeze")
    if protocol["selector_sha256"] != sha256(ROOT / "freeze_holdout.py"):
        raise RuntimeError("selector changed after freeze")
    if protocol["runner_sha256"] != sha256(Path(__file__)):
        raise RuntimeError("runner changed after freeze")
    if protocol["input_adapter_sha256"] != sha256(STUDY / "tier_inputs.py"):
        raise RuntimeError("input adapter changed after freeze")
    if protocol["manager_driver_sha256"] != sha256(STUDY / "tier_manager_driver.py"):
        raise RuntimeError("manager driver changed after freeze")
    verify_vllm(args.vllm_source)
    all_weka = [replace(turn, parked_signal=True) for turn in
                weka_turns(args.weka, sum(selection["draws"]["Weka"], []))]
    all_tracelab = tracelab_turns(args.tracelab, sum(selection["draws"]["TraceLab"], []))
    with (ROOT / "aggregates.jsonl").open("w") as aggregate_output, \
            (ROOT / "turns.jsonl").open("w") as turn_output, \
            (ROOT / "actions.jsonl").open("w") as action_output:
        for dataset, all_turns in (("Weka", all_weka), ("TraceLab", all_tracelab)):
            for draw, identifiers in enumerate(selection["draws"][dataset]):
                selected = set(identifiers)
                turns = [turn for turn in all_turns
                         if (turn.request_id.split(":", 1)[0] if dataset == "Weka"
                             else turn.session_id) in selected]
                digest = schedule_sha256(turns)
                if digest != protocol["schedule_sha256"][dataset][str(draw)]:
                    raise RuntimeError("frozen schedule mismatch")
                if len(turns) != protocol["turn_count_per_draw"][dataset][str(draw)]:
                    raise RuntimeError("frozen turn count mismatch")
                for arm in ("B0", "B1", "C"):
                    with tempfile.TemporaryDirectory(prefix="5330-next-") as storage:
                        runner = OneWindowRun(
                            args.vllm_source, protocol["capacity_chunks"][dataset],
                            protocol["chunk_bytes"], arm, protocol, Path(storage))
                        try:
                            aggregate = runner.run(turns)
                            aggregate_output.write(json.dumps({"dataset": dataset,
                                                               "draw": draw, **aggregate}) + "\n")
                            for row in runner.rows:
                                turn_output.write(json.dumps({"dataset": dataset,
                                                              "draw": draw, **row}) + "\n")
                            for action in runner.actions:
                                action_output.write(json.dumps({"dataset": dataset,
                                                                "draw": draw, **action}) + "\n")
                        finally:
                            runner.close()
                    aggregate_output.flush()
                    print(dataset, draw, arm, aggregate["storage_read_bytes"],
                          aggregate["actions"], flush=True)


if __name__ == "__main__":
    main()
