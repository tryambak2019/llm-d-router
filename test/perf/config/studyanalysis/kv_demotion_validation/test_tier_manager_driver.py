"""Exercise the pinned official manager with real filesystem tier I/O."""

import os
from collections import Counter
from enum import Enum
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from tier_manager_driver import TierRun, apply_explicit_signals, verify_vllm
from tier_inputs import Turn, hash_key


SETTINGS = {"lease_ttl_seconds": 60, "io_timeout_seconds": 10,
            "contention_window_seconds": 60, "minimum_recent_read_bytes": 4096,
            "minimum_recent_evictions": 1, "action_budget_window_seconds": 60,
            "max_actions_per_window": 16, "max_action_chunks": 2}


class ExplicitSignalTest(unittest.TestCase):
    def test_rejects_future_signal(self):
        turn = Turn("r", "s", 0, 1, (), False, "Weka")
        with self.assertRaisesRegex(ValueError, "future"):
            apply_explicit_signals([turn], [{"request_id": "r", "observed_at_seconds": 2,
                                             "parked": True}])

    def test_requires_complete_typed_observations(self):
        turn = Turn("r", "s", 0, 1, (), False, "Weka")
        with self.assertRaisesRegex(ValueError, "cover"):
            apply_explicit_signals([turn], [])
        self.assertTrue(apply_explicit_signals(
            [turn], [{"request_id": "r", "observed_at_seconds": 1,
                      "parked": True}])[0].parked_signal)


class SchedulerStepTest(unittest.TestCase):
    class Result(Enum):
        HIT = 1
        HIT_PENDING = 2
        MISS = 3
        RETRY = 4

    def runner(self, manager):
        runner = object.__new__(TierRun)
        runner.manager = manager
        runner.api = SimpleNamespace(LookupResult=self.Result)
        runner.settings = {"io_timeout_seconds": 1}
        runner.counters = Counter()
        runner.tick = lambda live_req_ids=(): manager.on_step(live_req_ids)
        return runner

    def test_waiting_plan_recommits_all_prefix_keys_on_next_step(self):
        class Manager:
            def __init__(self, result):
                self.result = result
                self.steps = 0
                self.commits = []

            def lookup(self, keys, context):
                return [self.result.HIT, self.result.HIT_PENDING] if self.steps == 0 else [
                    self.result.HIT, self.result.HIT]

            def commit_hits(self, keys, positions, context):
                self.commits.append((tuple(keys), tuple(positions)))
                return SimpleNamespace(readable=self.steps > 0)

            def on_step(self, live_req_ids):
                self.steps += 1
                self.live_req_ids = live_req_ids

        manager = Manager(self.Result)
        result = self.runner(manager).lookup_until_ready([b"a", b"b"],
                                                          SimpleNamespace(req_id="r"))
        self.assertEqual(result, [self.Result.HIT, self.Result.HIT])
        self.assertEqual(manager.commits,
                         [((b"a", b"b"), (2048, 4096))] * 2)
        self.assertEqual(manager.live_req_ids, ("r",))

    def test_refused_plan_recomputes_uncommittable_tail(self):
        class Manager:
            def __init__(self, result):
                self.result = result
                self.commits = []

            def lookup(self, keys, context):
                return [self.result.HIT, self.result.HIT_PENDING][:len(keys)]

            def commit_hits(self, keys, positions, context):
                self.commits.append(tuple(keys))
                return None if len(keys) == 2 else SimpleNamespace(readable=True)

            def on_step(self, live_req_ids):
                raise AssertionError("a refused plan must not wait")

        manager = Manager(self.Result)
        result = self.runner(manager).lookup_until_ready([b"a", b"b"],
                                                          SimpleNamespace(req_id="r"))
        self.assertEqual(result, [self.Result.HIT, self.Result.MISS])
        self.assertEqual(manager.commits, [(b"a", b"b"), (b"a",)])

    def test_lost_pending_plan_replans_instead_of_waiting_forever(self):
        class Manager:
            def __init__(self, result):
                self.result = result
                self.steps = 0
                self.commits = []

            def lookup(self, keys, context):
                return [self.result.HIT, self.result.HIT_PENDING][:len(keys)]

            def commit_hits(self, keys, positions, context):
                self.commits.append(tuple(keys))
                if len(keys) == 1:
                    return SimpleNamespace(readable=True)
                return SimpleNamespace(readable=False) if self.steps == 0 else None

            def on_step(self, live_req_ids):
                self.steps += 1

        manager = Manager(self.Result)
        result = self.runner(manager).lookup_until_ready([b"a", b"b"],
                                                          SimpleNamespace(req_id="r"))
        self.assertEqual(result, [self.Result.HIT, self.Result.MISS])
        self.assertEqual(manager.commits,
                         [(b"a", b"b"), (b"a", b"b"), (b"a",)])
        self.assertEqual(manager.steps, 1)


class OfficialTierTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        source = os.environ.get("ISSUE_5330_VLLM_SOURCE")
        if not source:
            raise unittest.SkipTest("set ISSUE_5330_VLLM_SOURCE to pinned official vLLM source")
        cls.source = Path(source)
        verify_vllm(cls.source)

    def test_return_at_action_time_restores_correct_prefix(self):
        a, b, c = (hash_key([label]) for label in ("a", "b", "c"))
        turns = [Turn("r1", "s1", 0, 1, (a, b), True, "synthetic"),
                 Turn("r2", "s2", 2, 3, (a, c), True, "synthetic"),
                 Turn("r3", "s1", 4, 5, (b,), True, "synthetic"),
                 Turn("r4", "s1", 5, 6, (b,), True, "synthetic")]
        outcomes = {}
        for arm in ("B0", "B1", "C"):
            with tempfile.TemporaryDirectory() as storage:
                runner = TierRun(self.source, 2, 4096, arm, SETTINGS, Path(storage))
                try:
                    outcomes[arm] = (runner.run(turns), list(runner.rows),
                                     list(runner.actions))
                finally:
                    runner.close()
        self.assertEqual([r["request_id"] for _, rows, _ in outcomes.values()
                          for r in rows[0:1]], ["r1", "r1", "r1"])
        self.assertGreaterEqual(outcomes["C"][0]["actions"], 1)
        self.assertEqual(outcomes["C"][2][0]["time"], 5)
        self.assertEqual(outcomes["C"][1][-1]["returned_after_action_seconds"], 0)
        self.assertGreater(outcomes["C"][1][-1]["storage_read_bytes"], 0)

    def test_shared_prefix_remains_under_second_lease(self):
        a, b, c = (hash_key([label]) for label in ("a", "b", "c"))
        first = Turn("r1", "s1", 0, 1, (a, b), True, "synthetic")
        second = Turn("r2", "s2", 2, 3, (a, c), True, "synthetic")
        with tempfile.TemporaryDirectory() as storage:
            runner = TierRun(self.source, 3, 4096, "C", SETTINGS, Path(storage))
            try:
                self.assertEqual(runner.run([first, second])["actions"], 0)
                runner.recent_pressure.append((runner.clock, 4096, 1))
                runner._maybe_action(first)
                self.assertEqual(len(runner.actions), 1)
                self.assertEqual(runner.actions[0]["affected_bytes"], 4096)
                self.assertEqual(runner.actions[0]["shared_retained_bytes"], 4096)
                key = runner.api.make_offload_key(a, 0)
                self.assertIsNotNone(runner.primary._policy.get(key))
            finally:
                runner.close()

    def test_missing_durable_copy_suppresses_action(self):
        key = hash_key(["a"])
        turns = [Turn("r1", "s1", 0, 1, (key,), True, "synthetic")]
        with tempfile.TemporaryDirectory() as storage:
            runner = TierRun(self.source, 2, 4096, "C", SETTINGS, Path(storage))
            try:
                result = runner.run(turns)
                self.assertEqual(result["actions"], 0)
                offload_key = runner.api.make_offload_key(key, 0)
                Path(runner.secondary.file_mapper.get_file_name(offload_key)).unlink()
                runner.recent_pressure.append((runner.clock, 4096, 1))
                runner._maybe_action(turns[0])
                self.assertEqual(len(runner.actions), 0)
                self.assertEqual(runner.failure_counts["missing_live_lease_or_durable_copy"], 1)
            finally:
                runner.close()


if __name__ == "__main__":
    unittest.main()
