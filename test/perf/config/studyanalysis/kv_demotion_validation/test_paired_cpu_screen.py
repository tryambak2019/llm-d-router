"""Delayed pressure actions against the pinned official tier manager."""

import os
from pathlib import Path
import sys
import tempfile
import unittest

from tier_manager_driver import OFFICIAL_BLOBS, sha256, verify_vllm
from paired_cpu_screen import SustainedTierRun
from tier_inputs import Turn, hash_key


SETTINGS = {"lease_ttl_seconds": 60, "io_timeout_seconds": 10,
            "contention_window_seconds": 60, "minimum_recent_read_bytes": 8192,
            "minimum_recent_evictions": 2, "action_budget_window_seconds": 60,
            "max_actions_per_window": 16, "max_action_chunks": 128,
            "decision_delay_seconds": 5,
            "pressure_half_window_seconds": 30,
            "minimum_read_bytes_each_half": 4096,
            "minimum_evictions_each_half": 1}


class SustainedTierTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        source = os.environ.get("ISSUE_5330_VLLM_SOURCE")
        if not source:
            raise unittest.SkipTest("set ISSUE_5330_VLLM_SOURCE to pinned official vLLM source")
        cls.source = Path(source)
        if "vllm" not in sys.modules:
            verify_vllm(cls.source)
        else:
            imported = Path(sys.modules["vllm"].__file__).resolve()
            if not imported.is_relative_to(cls.source.resolve()):
                raise ValueError("an unrelated vLLM source was imported")
            for relative, expected in OFFICIAL_BLOBS.items():
                if sha256(cls.source / relative) != expected:
                    raise ValueError(f"official vLLM source differs: {relative}")

    def test_action_requires_both_pressure_halves_and_live_copy(self):
        turn = Turn("r1", "s1", 64, 65, (hash_key(["a"]),), True, "synthetic")
        with tempfile.TemporaryDirectory() as storage:
            runner = SustainedTierRun(self.source, 2, 4096, "C", SETTINGS,
                                      Path(storage))
            try:
                runner.clock = 64
                runner.arrival(turn)
                runner.clock = 65
                runner.completion(turn)
                self.assertEqual(runner.timer_counts["scheduled"], 1)
                runner.recent_pressure.append((15, 4096, 1))
                runner.clock = 70
                runner.evaluate_timer(turn)
                self.assertEqual(runner.timer_counts["no_sustained_contention"], 1)
                self.assertEqual(len(runner.actions), 0)
                runner.recent_pressure.append((45, 4096, 1))
                runner.evaluate_timer(turn)
                self.assertEqual(len(runner.actions), 1)
                self.assertEqual(runner.actions[0]["time"], 70)
                self.assertEqual(runner.actions[0]["completion_to_action_seconds"], 5)
            finally:
                runner.close()

    def test_return_at_timer_timestamp_cancels_action(self):
        key = hash_key(["a"])
        turns = [Turn("r1", "s1", 0, 1, (key,), True, "synthetic"),
                 Turn("r2", "s1", 6, 7, (key,), True, "synthetic")]
        with tempfile.TemporaryDirectory() as storage:
            runner = SustainedTierRun(self.source, 2, 4096, "C", SETTINGS,
                                      Path(storage))
            try:
                result = runner.run(turns)
                self.assertEqual(result["completed_turns"], 2)
                self.assertEqual(result["timer_counts"]["canceled_on_return_or_new_lease"], 1)
                self.assertEqual(result["actions"], 0)
            finally:
                runner.close()

    def test_zero_duration_round_is_admitted_before_completion(self):
        key = hash_key(["instant"])
        turns = [Turn("r1", "s1", 0, 0, (key,), True, "synthetic")]
        with tempfile.TemporaryDirectory() as storage:
            runner = SustainedTierRun(self.source, 2, 4096, "B0", SETTINGS,
                                      Path(storage))
            try:
                result = runner.run(turns)
                self.assertEqual(result["completed_turns"], 1)
                self.assertEqual(result["runner_errors"], 0)
            finally:
                runner.close()


if __name__ == "__main__":
    unittest.main()
