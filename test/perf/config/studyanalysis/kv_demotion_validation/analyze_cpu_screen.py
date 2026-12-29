#!/usr/bin/env python3
"""Apply the frozen CPU screen rule to paired official-tier outputs."""

import argparse
import hashlib
import json
from pathlib import Path

from decision_rules import analyze as base_analyze, load_jsonl


def evaluate(aggregates, turns, actions, rule):
    result = base_analyze(aggregates, turns, actions, rule)
    result["comparisons"].sort(key=lambda row: (row["dataset"], row["draw"]))
    if any(row["completed_turns"] != row["requests"] or row["runner_errors"]
           for row in aggregates):
        raise ValueError("incomplete simulated turns or runner errors")
    high = [row for row in result["comparisons"] if row["dataset"] == "Weka"]
    if any(row["b0_read_bytes"] == 0 or row["b0_evictions"] == 0 for row in high):
        result["status"] = "inconclusive: baseline pressure absent"
    elif any(row["actions"] == 0 for row in high):
        result["status"] = "inconclusive: sustained-pressure action coverage absent"
    positive_early = 0
    turns_by_key = {(row["dataset"], row["draw"], row["arm"], row["request_id"]): row
                    for row in turns}
    for action in actions:
        following = sorted((row for row in turns if
                            row["dataset"] == action["dataset"] and
                            row["draw"] == action["draw"] and
                            row["arm"] == "C" and
                            row["session_id"] == action["session_id"] and
                            row["start"] >= action["time"] and
                            row["request_id"] != action["request_id"]),
                           key=lambda row: (row["start"], row["request_id"]))
        if following and following[0]["start"] - action["time"] < 1:
            first = following[0]
            peer = turns_by_key[action["dataset"], action["draw"], "B1", first["request_id"]]
            positive_early += first["storage_read_bytes"] > peer["storage_read_bytes"]
    result["false_action_proxy"] = {
        "definition": "first return within one second of an action with more tier read bytes than the same lease-only turn",
        "early_returns_with_extra_reads": positive_early,
        "post_run_descriptive": True}
    result["completed_simulated_turns_per_arm"] = {
        dataset: sum(row["completed_turns"] for row in aggregates
                     if row["dataset"] == dataset and row["arm"] == "B0")
        for dataset in ("Weka", "TraceLab")}
    result["runner_errors_in_completed_cells"] = 0
    result["decision_suppressions"] = {
        name: sum(row["decision_errors"].get(name, 0) for row in aggregates)
        for name in {name for row in aggregates for name in row["decision_errors"]}}
    result["pause_cap_seconds"] = rule["pause_cap_seconds"]
    result["max_rounds_cap"] = rule["max_rounds_cap"]
    result["max_prompt_cap_tokens"] = rule["max_prompt_cap_tokens"]
    result["uncertainty"] = "four disjoint paired draws; directional screen only, no population interval"
    result["deployable_explicit_park_policy"] = "inconclusive"
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("aggregates", "turns", "actions", "config", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    args = parser.parse_args()
    rule = json.loads(args.config.read_text())
    analyzer_sha = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    if analyzer_sha != rule["analyzer_sha256"]:
        parser.error("analyzer checksum mismatch")
    if hashlib.sha256((Path(__file__).parent / "decision_rules.py").read_bytes()).hexdigest() != rule["decision_rules_sha256"]:
        parser.error("base analyzer checksum mismatch")
    result = evaluate(load_jsonl(args.aggregates), load_jsonl(args.turns),
                      load_jsonl(args.actions), rule)
    for name in ("aggregates", "turns", "actions", "config"):
        result[name + "_sha256"] = hashlib.sha256(getattr(args, name).read_bytes()).hexdigest()
    result["analyzer_sha256"] = analyzer_sha
    args.output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
