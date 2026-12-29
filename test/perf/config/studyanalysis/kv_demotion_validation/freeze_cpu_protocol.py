#!/usr/bin/env python3
"""Freeze the delayed official-tier CPU screen before policy execution."""

import argparse
from dataclasses import replace
import json
from pathlib import Path

from tier_manager_driver import OFFICIAL_BLOBS, OFFICIAL_VLLM_SHA, schedule_sha256, sha256
from public_selection import TRACELAB_SHA256, WEKA_SHA256
from tier_inputs import tracelab_turns, weka_turns


BASE_MAIN_COMMIT = "9af672e29aaf9f2d3d56ee301cadd74a8bdd1b14"
SELECTOR_CODE_COMMIT = "be810272c6040e3540e37286111d6b29df99de71"


def freeze(study_dir, weka_source, tracelab_source, vllm_source, output, selection_commit):
    if sha256(weka_source) != WEKA_SHA256 or sha256(tracelab_source) != TRACELAB_SHA256:
        raise ValueError("public source checksum mismatch")
    for relative, expected in OFFICIAL_BLOBS.items():
        if sha256(vllm_source / relative) != expected:
            raise ValueError(f"official vLLM source differs: {relative}")
    manifests = {name: json.loads((study_dir / name).read_text())
                 for name in ("weka_selection.json", "tracelab_selection.json")}
    selector_hash = sha256(study_dir / "public_selection.py")
    exclusion_hash = sha256(study_dir / "exclusion_ids.json")
    for manifest in manifests.values():
        if (manifest["selector_sha256"] != selector_hash or
                manifest["exclusion_ids_sha256"] != exclusion_hash or
                manifest["selector_commit"] != SELECTOR_CODE_COMMIT):
            raise ValueError("selection provenance mismatch")
    schedules, counts = {}, {}
    for dataset, name, source in (("Weka", "weka_selection.json", weka_source),
                                  ("TraceLab", "tracelab_selection.json", tracelab_source)):
        schedules[dataset], counts[dataset] = {}, {}
        for draw in manifests[name]["draws"]:
            index = str(draw["draw"])
            if dataset == "Weka":
                ids = [row["trace_id"] for row in draw["traces"]]
                turns = [replace(turn, parked_signal=True)
                         for turn in weka_turns(source, ids)]
            else:
                ids = [row["session_sha256"] for row in draw["sessions"]]
                turns = tracelab_turns(source, ids)
            schedules[dataset][index] = schedule_sha256(turns)
            counts[dataset][index] = len(turns)
    config = {
        "weka_selection_file": "weka_selection.json",
        "tracelab_selection_file": "tracelab_selection.json",
        "capacity_basis": "128 chunks selected from an exposed B0/B1 feasibility fixture; independent action validation unmeasured",
        "prior_feasibility_result_sha256": "cc6c641c034dd2ff3edeb08b983aaa5d79c021b4e9d91fe17adf46609dbee2e9",
        "name": "5330-self-contained-cpu-screen-v1",
        "status": "frozen_before_policy_comparison",
        "base_upstream_main_sha": BASE_MAIN_COMMIT,
        "selection_freeze_commit": selection_commit,
        "freezer_sha256": sha256(Path(__file__)),
        "official_vllm_repo": "vllm-project/vllm",
        "official_vllm_sha": OFFICIAL_VLLM_SHA,
        "official_file_hashes": OFFICIAL_BLOBS,
        "runner_sha256": sha256(study_dir / "paired_cpu_screen.py"),
        "manager_driver_sha256": sha256(study_dir / "tier_manager_driver.py"),
        "analyzer_sha256": sha256(study_dir / "analyze_cpu_screen.py"),
        "decision_rules_sha256": sha256(study_dir / "decision_rules.py"),
        "input_adapter_sha256": sha256(study_dir / "tier_inputs.py"),
        "weka_selection_sha256": sha256(study_dir / "weka_selection.json"),
        "tracelab_selection_sha256": sha256(study_dir / "tracelab_selection.json"),
        "exclusion_ids_sha256": exclusion_hash,
        "weka_source_revision": manifests["weka_selection.json"]["source_revision"],
        "weka_source_sha256": WEKA_SHA256,
        "tracelab_release": manifests["tracelab_selection.json"]["source_release"],
        "tracelab_source_sha256": TRACELAB_SHA256,
        "tracelab_credit": "TraceLab (SyFI Lab, University of Washington)",
        "tracelab_dataset_license": "https://github.com/uw-syfi/TraceLab/blob/main/LICENSE-DATASET.md",
        "schedule_sha256": schedules,
        "turn_count_per_draw": counts,
        "arms": ["B0 ordinary LRU", "B1 identical retain lease only",
                 "C identical retain lease plus delayed invalidate"],
        "weka_cpu_chunks": 128,
        "tracelab_cpu_chunks": 1024,
        "chunk_bytes": 4096,
        "chunk_tokens": 2048,
        "synthetic_kv_layout": "4096-byte block per 2048-token prompt chunk; not GLM-5.2 KV bytes",
        "initial_state": "fresh empty official CPU manager and filesystem tier per arm; zeroed buffers",
        "timing": "native arrivals and completions; nonzero completion before arrival on tie; zero-duration admission before its completion; arrival before delayed timer on tie",
        "randomness": "source-only deterministic selection seed; no runner RNG",
        "lease_ttl_seconds": 60,
        "decision_delay_seconds": 5,
        "pressure_half_window_seconds": 30,
        "minimum_read_bytes_each_half": 4096,
        "minimum_evictions_each_half": 1,
        "contention_window_seconds": 60,
        "minimum_recent_read_bytes": 8192,
        "minimum_recent_evictions": 2,
        "action_budget_window_seconds": 60,
        "max_actions_per_window": 16,
        "max_action_chunks": 128,
        "io_timeout_seconds": 10,
        "other_session_window_seconds": 60,
        "coverage_gate": "all four Weka B0 draws must read and evict; all four C draws must act at least once; otherwise inconclusive",
        "minimum_high_read_reduction_fraction": 0.05,
        "maximum_write_increase_fraction": 0.05,
        "maximum_other_read_increase_fraction": 0.02,
        "low_read_guard": "C reads no greater than B0 in each TraceLab draw",
        "early_return_guard": "zero positive read excess versus B1 on first returns within one second of action",
        "maximum_run_pairs": 4,
        "uncertainty_rule": "all four paired Weka draws clear both five-percent read margins and harm guards; directional screen only, no population interval",
        "exclusions": "no post-hoc exclusions; record failed or incomplete cells as errors",
        "explicit_signal_contract": "checksummed JSON source and revision with complete request_id, observed_at_seconds, parked observations at or before completion",
        "explicit_signals_sha256": None,
        "request_free_delivery": "manager-level control event; live route unverified",
        "deployable_explicit_park_policy": "inconclusive until signal and route exist",
        "gpu_transfer": "unmeasured",
        "routing": "unmeasured",
        "resumed_turn_ttft": "unmeasured",
        "max_prompt_cap_tokens": None,
        "max_rounds_cap": None,
        "pause_cap_seconds": None,
    }
    output.write_text(json.dumps(config, indent=2, sort_keys=True) + "\n")
    return config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--weka", type=Path, required=True)
    parser.add_argument("--tracelab", type=Path, required=True)
    parser.add_argument("--vllm-source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--selection-commit", required=True)
    args = parser.parse_args()
    freeze(Path(__file__).parent, args.weka, args.tracelab,
           args.vllm_source, args.output, args.selection_commit)


if __name__ == "__main__":
    main()
