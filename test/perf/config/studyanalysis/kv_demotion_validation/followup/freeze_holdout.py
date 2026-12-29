#!/usr/bin/env python3
"""Freeze a source-only #5330 holdout after excluding inspected inputs."""

import argparse
import hashlib
import json
import sys
from pathlib import Path

STUDY = Path(__file__).resolve().parent.parent
OUTPUT = Path(__file__).resolve().parent
SEED = "5330-2026-12-29-source-only-holdout"
EXPLORED = {
    "7498029bdea4c18e5572e1e616fa9dff6068",
    "fc1b422d1b7a022e38072ff1e059e2eb718d",
    "7ff48bb238572dba164f441fc274d0cb6e52",
}

sys.path.insert(0, str(STUDY))
from public_selection import (  # noqa: E402
    WEKA_SHA256, TRACELAB_SHA256, sha256, tracelab_profiles,
    weka_profile,
)
from tier_inputs import tracelab_turns, weka_turns  # noqa: E402
from tier_manager_driver import schedule_sha256  # noqa: E402


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def pick(rows, excluded, identity, eligible):
    unused = [row for row in rows if identity(row) not in excluded and eligible(row)]
    unused.sort(key=lambda row: hashlib.sha256(
        f"{SEED}:{identity(row)}".encode()).digest())
    if len(unused) < 8:
        raise RuntimeError("fewer than eight eligible uninspected inputs")
    return [unused[i:i + 2] for i in range(0, 8, 2)], len(unused)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--weka", required=True, type=Path)
    parser.add_argument("--tracelab", required=True, type=Path)
    args = parser.parse_args()
    if sha256(args.weka) != WEKA_SHA256 or sha256(args.tracelab) != TRACELAB_SHA256:
        raise RuntimeError("source checksum differs from pinned source")
    registry = json.loads((STUDY / "exclusion_ids.json").read_text())
    prior_weka = set(registry["weka_exposed_trace_ids"])
    prior_tracelab = set(registry["tracelab_exposed_session_sha256"])
    old_weka = json.loads((STUDY / "weka_selection.json").read_text())
    old_tracelab = json.loads((STUDY / "tracelab_selection.json").read_text())
    prior_weka.update(row["trace_id"] for draw in old_weka["draws"] for row in draw["traces"])
    prior_weka.update(EXPLORED)
    prior_tracelab.update(row["session_sha256"] for draw in old_tracelab["draws"] for row in draw["sessions"])
    with args.weka.open() as stream:
        weka_rows = [weka_profile(json.loads(line)) for line in stream]
    weka_draws, weka_count = pick(
        weka_rows, prior_weka, lambda row: row["trace_id"],
        lambda row: 20 <= row["model_requests"] <= 1000 and
        row["max_input_tokens"] >= 100000 and
        row["last_completion_seconds"] <= 360000,
    )
    tracelab_draws, tracelab_count = pick(
        tracelab_profiles(args.tracelab), prior_tracelab,
        lambda row: row["session_sha256"],
        lambda row: 20 <= row["rounds"] <= 100 and row["tool_rounds"] > 0 and
        row["last_completion"] - row["first_start"] <= 36000,
    )
    OUTPUT.mkdir(exist_ok=True)
    write_json(OUTPUT / "exposure.json", {
        "weka_exposed_trace_ids": sorted(prior_weka),
        "tracelab_exposed_session_sha256": sorted(prior_tracelab),
    })
    write_json(OUTPUT / "selection.json", {
        "seed": SEED,
        "basis": "whole inputs selected by source metadata and SHA-256 order; no tier outcomes",
        "weka_source_sha256": WEKA_SHA256,
        "tracelab_source_sha256": TRACELAB_SHA256,
        "exposure_sha256": sha256(OUTPUT / "exposure.json"),
        "eligible_uninspected": {"Weka": weka_count, "TraceLab": tracelab_count},
        "draws": {
            "Weka": [[row["trace_id"] for row in draw] for draw in weka_draws],
            "TraceLab": [[row["session_sha256"] for row in draw] for draw in tracelab_draws],
        },
    })
    all_weka = weka_turns(args.weka, [row["trace_id"] for draw in weka_draws for row in draw])
    all_tracelab = tracelab_turns(args.tracelab, [row["session_sha256"] for draw in tracelab_draws for row in draw])
    schedules = {"Weka": {}, "TraceLab": {}}
    counts = {"Weka": {}, "TraceLab": {}}
    for number, draw in enumerate(weka_draws):
        ids = {row["trace_id"] for row in draw}
        turns = [turn for turn in all_weka if turn.request_id.split(":", 1)[0] in ids]
        schedules["Weka"][str(number)] = schedule_sha256(turns)
        counts["Weka"][str(number)] = len(turns)
    for number, draw in enumerate(tracelab_draws):
        ids = {row["session_sha256"] for row in draw}
        turns = [turn for turn in all_tracelab if turn.session_id in ids]
        schedules["TraceLab"][str(number)] = schedule_sha256(turns)
        counts["TraceLab"][str(number)] = len(turns)
    write_json(OUTPUT / "protocol.json", {
        "status": "frozen_before_paired_comparison",
        "source_study_commit": "d8f0a624a5d7a804609b487641cf33158a25a77a",
        "selector_sha256": sha256(Path(__file__)),
        "selection_sha256": sha256(OUTPUT / "selection.json"),
        "input_adapter_sha256": sha256(STUDY / "tier_inputs.py"),
        "manager_driver_sha256": sha256(STUDY / "tier_manager_driver.py"),
        "schedule_sha256": schedules,
        "turn_count_per_draw": counts,
        "official_vllm_sha": "32a5b8bc8b30fc18d3874560309a08ce29b8eaa0",
        "arms": ["B0 ordinary LRU", "B1 retain lease", "C retain lease plus delayed invalidate"],
        "capacity_chunks": {"Weka": 128, "TraceLab": 1024},
        "chunk_bytes": 4096,
        "lease_ttl_seconds": 60,
        "decision_delay_seconds": 5,
        "contention_window_seconds": 60,
        "minimum_recent_read_bytes": 4096,
        "minimum_recent_evictions": 1,
        "max_action_chunks": 128,
        "action_budget_window_seconds": 60,
        "max_actions_per_window": 16,
        "io_timeout_seconds": 10,
        "coverage_gate": "each Weka B0 draw has reads and evictions; each Weka C draw acts; otherwise inconclusive",
        "minimum_read_reduction_vs_b0_and_b1_fraction": 0.05,
        "maximum_write_increase_fraction": 0.05,
        "maximum_other_session_read_increase_fraction": 0.02,
        "early_return_extra_read_bytes_limit": 0,
        "tracelab_read_guard": "C reads no more than B0 in each draw",
        "signal": "Weka completion proxy; no observed live park signal",
        "initial_state": "fresh empty official CPU manager and filesystem tier per arm",
        "post_freeze_changes": "no selection, policy, capacity, or margin changes after paired outcomes; failed and incomplete cells remain in the result",
    })
    print(json.dumps({"weka_eligible": weka_count, "tracelab_eligible": tracelab_count,
                      "weka_draws": [[row["trace_id"] for row in draw] for draw in weka_draws]}))


if __name__ == "__main__":
    main()
