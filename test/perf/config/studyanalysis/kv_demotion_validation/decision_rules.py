#!/usr/bin/env python3
"""Summarize paired official-tier CPU results and frozen screen rule."""

import collections
import json
from pathlib import Path


def load_jsonl(path):
    with Path(path).open() as stream:
        return [json.loads(line) for line in stream if line.strip()]


def keyed(rows, fields):
    result = {}
    for row in rows:
        key = tuple(row[field] for field in fields)
        if key in result:
            raise ValueError(f"duplicate row: {key}")
        result[key] = row
    return result


def analyze(aggregates, turns, actions, rule):
    by_cell = keyed(aggregates, ("dataset", "draw", "arm"))
    by_turn = keyed(turns, ("dataset", "draw", "arm", "request_id"))
    datasets = {row["dataset"] for row in aggregates}
    if datasets != {"Weka", "TraceLab"}:
        raise ValueError("both frozen datasets are required")
    draws = {}
    for dataset in datasets:
        numbers = sorted({row["draw"] for row in aggregates if row["dataset"] == dataset})
        if numbers != [0, 1, 2, 3]:
            raise ValueError(f"incomplete {dataset} draws")
        draws[dataset] = numbers
        for draw in numbers:
            cells = [by_cell.get((dataset, draw, arm)) for arm in ("B0", "B1", "C")]
            if any(cell is None for cell in cells):
                raise ValueError("incomplete paired arms")
            request_sets = []
            for arm in ("B0", "B1", "C"):
                request_sets.append({key[3] for key in by_turn
                                     if key[:3] == (dataset, draw, arm)})
            if not request_sets[0] or len(set(map(frozenset, request_sets))) != 1:
                raise ValueError("paired requests differ")
            for request_id in request_sets[0]:
                trio = [by_turn[dataset, draw, arm, request_id]
                        for arm in ("B0", "B1", "C")]
                if len({(r["start"], r["end"], r["prompt_chunks"])
                        for r in trio}) != 1:
                    raise ValueError("paired arrivals or prefixes differ")
    comparisons = []
    for dataset, numbers in draws.items():
        for draw in numbers:
            baseline, lease, candidate = [by_cell[dataset, draw, arm]
                                          for arm in ("B0", "B1", "C")]
            comparisons.append({
                "dataset": dataset, "draw": draw,
                "requests": baseline["requests"],
                "b0_read_bytes": baseline["storage_read_bytes"],
                "b1_read_bytes": lease["storage_read_bytes"],
                "candidate_read_bytes": candidate["storage_read_bytes"],
                "candidate_minus_b0_read_bytes": candidate["storage_read_bytes"] - baseline["storage_read_bytes"],
                "candidate_minus_b1_read_bytes": candidate["storage_read_bytes"] - lease["storage_read_bytes"],
                "b0_write_bytes": baseline["storage_write_bytes"],
                "candidate_write_bytes": candidate["storage_write_bytes"],
                "b0_evictions": baseline["cpu_evictions"],
                "actions": candidate["actions"],
                "affected_bytes": candidate["affected_bytes"],
            })
    return_harm = collections.Counter()
    other_harm = collections.Counter()
    seen_other = set()
    for action in actions:
        dataset, draw, session = action["dataset"], action["draw"], action["session_id"]
        if action["arm"] != "C":
            raise ValueError("action from non-candidate arm")
        following = sorted(
            (row for key, row in by_turn.items()
             if key[:3] == (dataset, draw, "C") and
             row["session_id"] == session and row["start"] >= action["time"] and
             row["request_id"] != action["request_id"]),
            key=lambda row: (row["start"], row["request_id"]))
        if following:
            first = following[0]
            gap = first["start"] - action["time"]
            peer = by_turn[dataset, draw, "B1", first["request_id"]]
            extra = first["storage_read_bytes"] - peer["storage_read_bytes"]
            return_harm["returns"] += 1
            if gap < 1:
                return_harm["early_returns"] += 1
                return_harm["early_extra_read_bytes"] += max(0, extra)
            future_keys = {key for row in following for key in row["keys"]}
        else:
            return_harm["no_return_in_trace"] += 1
            future_keys = set()
        return_harm["dropped_without_later_reuse_bytes"] += sum(
            rule["chunk_bytes"] for key in action["keys"]
            if key[:64] not in future_keys)
        for key, row in by_turn.items():
            if key[:3] != (dataset, draw, "C") or row["session_id"] == session:
                continue
            if not action["time"] <= row["start"] < action["time"] + rule["other_session_window_seconds"]:
                continue
            if key in seen_other:
                continue
            seen_other.add(key)
            peer = by_turn[dataset, draw, "B1", row["request_id"]]
            other_harm["requests"] += 1
            other_harm["candidate_read_bytes"] += row["storage_read_bytes"]
            other_harm["lease_read_bytes"] += peer["storage_read_bytes"]
    high = [row for row in comparisons if row["dataset"] == "Weka"]
    low = [row for row in comparisons if row["dataset"] == "TraceLab"]
    if any(row["b0_read_bytes"] == 0 or row["b0_evictions"] == 0 for row in high):
        status = "inconclusive: baseline pressure absent in a Weka draw"
    else:
        checks = {
            "high_read_below_lru": all(
                row["candidate_read_bytes"] <= row["b0_read_bytes"] *
                (1 - rule["minimum_high_read_reduction_fraction"]) for row in high),
            "high_read_below_lease": all(
                row["candidate_read_bytes"] <= row["b1_read_bytes"] *
                (1 - rule["minimum_high_read_reduction_fraction"]) for row in high),
            "low_no_extra_reads": all(
                row["candidate_read_bytes"] <= row["b0_read_bytes"] for row in low),
            "write_budget": all(
                row["candidate_write_bytes"] <= row["b0_write_bytes"] *
                (1 + rule["maximum_write_increase_fraction"]) for row in high),
            "early_return_no_extra_reads": return_harm["early_extra_read_bytes"] == 0,
            "no_decision_errors": all(not by_cell[dataset, draw, arm]["decision_errors"]
                                      for dataset in draws for draw in draws[dataset]
                                      for arm in ("B0", "B1", "C")),
            "other_session_read_guard": other_harm["candidate_read_bytes"] <=
                other_harm["lease_read_bytes"] *
                (1 + rule["maximum_other_read_increase_fraction"]),
        }
        status = "candidate for live study" if all(checks.values()) else "failed frozen CPU screen"
    return {"status": status, "comparisons": comparisons,
            "return_outcomes": dict(return_harm),
            "other_session_outcomes": dict(other_harm),
            "checks": checks if status != "inconclusive: baseline pressure absent in a Weka draw" else None,
            "live_ttft": "unmeasured", "request_free_delivery": "unverified",
            "deployable_explicit_park_policy": "inconclusive"}
