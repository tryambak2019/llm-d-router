"""Decision and pairing tests for the independent CPU screen."""

import copy
import json
from pathlib import Path
import tempfile
import unittest

from decision_rules import analyze, load_jsonl


RULE = {"chunk_bytes": 4096, "other_session_window_seconds": 60,
        "minimum_high_read_reduction_fraction": 0.05,
        "maximum_write_increase_fraction": 0.05,
        "maximum_other_read_increase_fraction": 0.02}


def fixture():
    aggregates, turns = [], []
    for dataset in ("Weka", "TraceLab"):
        for draw in range(4):
            for arm in ("B0", "B1", "C"):
                reads = 100 if dataset == "Weka" else 0
                if dataset == "Weka" and arm == "C":
                    reads = 90
                aggregates.append({"dataset": dataset, "draw": draw, "arm": arm,
                                   "requests": 1, "storage_read_bytes": reads,
                                   "storage_write_bytes": 100,
                                   "cpu_evictions": 1 if dataset == "Weka" else 0,
                                   "actions": 0, "affected_bytes": 0,
                                   "decision_errors": {}})
                turns.append({"dataset": dataset, "draw": draw, "arm": arm,
                              "request_id": f"r{draw}", "session_id": "s",
                              "start": 0, "end": 1, "prompt_chunks": 1,
                              "keys": ["a"], "storage_read_bytes": reads})
    return aggregates, turns


class AnalysisTest(unittest.TestCase):
    def test_jsonl_loader_reads_frozen_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "rows.jsonl"
            path.write_text(json.dumps({"arm": "B0"}) + "\n")
            self.assertEqual(load_jsonl(path), [{"arm": "B0"}])

    def test_candidate_advances_only_on_all_paired_checks(self):
        aggregates, turns = fixture()
        self.assertEqual(analyze(aggregates, turns, [], RULE)["status"],
                         "candidate for live study")
        changed = copy.deepcopy(aggregates)
        changed[2]["storage_read_bytes"] = 105
        self.assertEqual(analyze(changed, turns, [], RULE)["status"],
                         "failed frozen CPU screen")

    def test_suppressed_action_is_reported_as_failing_gate(self):
        aggregates, turns = fixture()
        aggregates[2]["decision_errors"] = {"missing_live_lease_or_durable_copy": 1}
        result = analyze(aggregates, turns, [], RULE)
        self.assertEqual(result["status"], "failed frozen CPU screen")
        self.assertFalse(result["checks"]["no_decision_errors"])

    def test_changed_arrival_invalidates_pair(self):
        aggregates, turns = fixture()
        turns[1]["start"] = 0.5
        with self.assertRaisesRegex(ValueError, "paired arrivals"):
            analyze(aggregates, turns, [], RULE)

    def test_no_baseline_pressure_is_inconclusive(self):
        aggregates, turns = fixture()
        aggregates[0]["storage_read_bytes"] = 0
        self.assertIn("inconclusive", analyze(aggregates, turns, [], RULE)["status"])


if __name__ == "__main__":
    unittest.main()
