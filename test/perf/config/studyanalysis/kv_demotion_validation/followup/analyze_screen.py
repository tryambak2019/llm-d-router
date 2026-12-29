#!/usr/bin/env python3
"""Evaluate the frozen #5330 holdout without changing its coverage gate."""

import collections
import gzip
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def rows(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt") as stream:
        return [json.loads(line) for line in stream if line.strip()]


def keyed(data, fields):
    result = {}
    for row in data:
        key = tuple(row[field] for field in fields)
        if key in result:
            raise ValueError(f"duplicate row: {key}")
        result[key] = row
    return result


def analyze(aggregates, turns, actions, protocol):
    by_cell = keyed(aggregates, ("dataset", "draw", "arm"))
    by_turn = keyed(turns, ("dataset", "draw", "arm", "request_id"))
    expected = {(dataset, draw, arm)
                for dataset in ("Weka", "TraceLab")
                for draw in range(4) for arm in ("B0", "B1", "C")}
    if set(by_cell) != expected:
        raise ValueError("incomplete paired cells")
    comparisons = []
    for dataset in ("Weka", "TraceLab"):
        for draw in range(4):
            b0, b1, candidate = [by_cell[dataset, draw, arm]
                                 for arm in ("B0", "B1", "C")]
            request_sets = [{key[3] for key in by_turn if key[:3] == (dataset, draw, arm)}
                            for arm in ("B0", "B1", "C")]
            if (not request_sets[0] or request_sets[0] != request_sets[1] or
                    request_sets[0] != request_sets[2] or
                    any(cell["completed_turns"] != len(request_sets[0])
                        for cell in (b0, b1, candidate))):
                raise ValueError("paired requests differ")
            for request_id in request_sets[0]:
                trio = [by_turn[dataset, draw, arm, request_id]
                        for arm in ("B0", "B1", "C")]
                if len({(row["start"], row["end"], row["prompt_chunks"])
                        for row in trio}) != 1:
                    raise ValueError("paired schedule differs")
            comparisons.append({
                "dataset": dataset, "draw": draw, "requests": len(request_sets[0]),
                "b0_read_bytes": b0["storage_read_bytes"],
                "b1_read_bytes": b1["storage_read_bytes"],
                "c_read_bytes": candidate["storage_read_bytes"],
                "b0_write_bytes": b0["storage_write_bytes"],
                "c_write_bytes": candidate["storage_write_bytes"],
                "b0_evictions": b0["cpu_evictions"],
                "c_actions": candidate["actions"],
                "c_affected_bytes": candidate["affected_bytes"],
            })
    action_counts = collections.Counter((row["dataset"], row["draw"]) for row in actions)
    if any(action_counts[dataset, draw] != by_cell[dataset, draw, "C"]["actions"]
           for dataset in ("Weka", "TraceLab") for draw in range(4)):
        raise ValueError("action count differs from aggregate")
    harm = collections.Counter()
    seen_other = set()
    for action in actions:
        dataset, draw, session = action["dataset"], action["draw"], action["session_id"]
        following = sorted(
            (row for key, row in by_turn.items()
             if key[:3] == (dataset, draw, "C") and
             row["session_id"] == session and row["start"] >= action["time"] and
             row["request_id"] != action["request_id"]),
            key=lambda row: (row["start"], row["request_id"]))
        if following and following[0]["start"] - action["time"] < 1:
            first = following[0]
            peer = by_turn[dataset, draw, "B1", first["request_id"]]
            harm["early_return_extra_read_bytes"] += max(
                0, first["storage_read_bytes"] - peer["storage_read_bytes"])
        for key, row in by_turn.items():
            if key[:3] != (dataset, draw, "C") or row["session_id"] == session:
                continue
            if not action["time"] <= row["start"] < action["time"] + 60:
                continue
            if key in seen_other:
                continue
            seen_other.add(key)
            peer = by_turn[dataset, draw, "B1", row["request_id"]]
            harm["other_session_c_read_bytes"] += row["storage_read_bytes"]
            harm["other_session_b1_read_bytes"] += peer["storage_read_bytes"]
    high = [row for row in comparisons if row["dataset"] == "Weka"]
    low = [row for row in comparisons if row["dataset"] == "TraceLab"]
    coverage = [row["b0_read_bytes"] > 0 and row["b0_evictions"] > 0 and
                row["c_actions"] > 0 for row in high]
    checks = None
    if not all(coverage):
        status = "inconclusive: frozen pressure and action coverage gate failed"
    else:
        fraction = protocol["minimum_read_reduction_vs_b0_and_b1_fraction"]
        checks = {
            "read_below_b0": all(row["c_read_bytes"] <= row["b0_read_bytes"] *
                                 (1 - fraction) for row in high),
            "read_below_b1": all(row["c_read_bytes"] <= row["b1_read_bytes"] *
                                 (1 - fraction) for row in high),
            "write_budget": all(row["c_write_bytes"] <= row["b0_write_bytes"] *
                                (1 + protocol["maximum_write_increase_fraction"])
                                for row in high),
            "tracelab_read_guard": all(row["c_read_bytes"] <= row["b0_read_bytes"]
                                       for row in low),
            "early_return_guard": harm["early_return_extra_read_bytes"] <=
                                  protocol["early_return_extra_read_bytes_limit"],
            "other_session_read_guard": harm["other_session_c_read_bytes"] <=
                                        harm["other_session_b1_read_bytes"] *
                                        (1 + protocol["maximum_other_session_read_increase_fraction"]),
            "no_errors": all(not cell["decision_errors"] and cell["runner_errors"] == 0
                             for cell in aggregates),
        }
        status = "candidate for live study" if all(checks.values()) else "failed frozen CPU screen"
    return {
        "status": status, "phase2_nomination": status == "candidate for live study",
        "weka_coverage_by_draw": coverage, "comparisons": comparisons,
        "checks": checks, "harm": dict(harm), "action_count": len(actions),
        "runner_errors": sum(cell["runner_errors"] for cell in aggregates),
        "simulated_turns_across_arms": sum(cell["completed_turns"] for cell in aggregates),
        "live_nvme_bytes": "unmeasured", "resumed_turn_ttft": "unmeasured",
        "live_park_signal": "unverified", "request_free_action_route": "unverified",
    }


def main():
    protocol = json.loads((ROOT / "protocol.json").read_text())
    turns = ROOT / "turns.jsonl.gz"
    if not turns.exists():
        turns = ROOT / "turns.jsonl"
    decision = analyze(rows(ROOT / "aggregates.jsonl"), rows(turns),
                       rows(ROOT / "actions.jsonl"), protocol)
    (ROOT / "decision.json").write_text(json.dumps(decision, indent=2, sort_keys=True) + "\n")
    print(decision["status"])


if __name__ == "__main__":
    main()
