"""Transport tests use a fake engine; they do not establish serving behavior."""

import asyncio
import copy
import json
import unittest
from types import SimpleNamespace

from async_llm_probe import canonical, execute, make_envelope, sha256, validate


def manifest():
    connector = {"kv_connector": "OffloadingConnector", "kv_role": "kv_both"}
    return {
        "source_kind": "async_llm_generate",
        "engine_commit": "a" * 40,
        "image_digest": "sha256:" + "b" * 64,
        "connector_config": connector,
        "connector_digest": "sha256:" + sha256(canonical(connector)),
        "reset_procedure_sha256": "c" * 64,
        "model": "test/model",
        "model_revision": "d" * 40,
        "tokenizer": "test/model",
        "tokenizer_revision": "e" * 40,
        "platform": "test-gpu",
        "cases": [
            {"request_id": "retain", "session_id": "session-1", "message_id": "turn-1",
             "action_id": "retain-1", "action_type": "cpu.retain", "lease_id": "lease-1",
             "ttl_s": 60, "prompt": "first turn", "max_tokens": 2},
            {"request_id": "invalidate", "session_id": "session-1", "message_id": "turn-2",
             "action_id": "invalidate-1", "action_type": "cpu.invalidate", "lease_id": "lease-1",
             "prompt": "second turn", "max_tokens": 2},
        ],
    }


class FakeEngine:
    def __init__(self):
        self.requests = []

    async def generate(self, **kwargs):
        self.requests.append(kwargs)
        yield SimpleNamespace(finished=True, outputs=[SimpleNamespace(token_ids=[1, 2], text="ok")])

    async def do_log_stats(self):
        return None


class AsyncLLMProbeTest(unittest.TestCase):
    def test_request_hints_reach_generate_in_order(self):
        spec = manifest()
        engine = FakeEngine()
        report = asyncio.run(execute(
            spec, engine, lambda count: {"max_tokens": count},
            lambda case: make_envelope(case, SimpleNamespace, SimpleNamespace),
        ))
        self.assertEqual([r["request_id"] for r in engine.requests], ["retain", "invalidate"])
        self.assertEqual([r["kv_hints"].actions[0].action_type for r in engine.requests],
                         ["cpu.retain", "cpu.invalidate"])
        self.assertEqual(engine.requests[0]["kv_hints"].actions[0].payload,
                         {"lease_id": "lease-1", "ttl_s": 60})
        self.assertEqual(engine.requests[1]["kv_hints"].actions[0].payload,
                         {"lease_id": "lease-1"})
        self.assertEqual(report["capability_status"], "unverified")
        self.assertEqual(report["cases"][0]["output_tokens"], 2)
        self.assertNotIn("prompt", json.dumps(report))

    def test_metric_snapshots_are_recorded_per_request(self):
        snapshots = iter([[{"name": "before-1"}], [{"name": "after-1"}],
                          [{"name": "before-2"}], [{"name": "after-2"}]])
        report = asyncio.run(execute(
            manifest(), FakeEngine(), lambda count: count, lambda case: case,
            lambda: next(snapshots),
        ))
        self.assertEqual(report["cases"][0]["kv_metrics_before"], [{"name": "before-1"}])
        self.assertEqual(report["cases"][1]["kv_metrics_after"], [{"name": "after-2"}])

    def test_rejects_mismatched_pins_and_action_scope(self):
        for change in ("connector_digest", "image_digest", "engine_commit", "reset_procedure_sha256",
                       "model_revision", "tokenizer_revision"):
            with self.subTest(change=change):
                spec = manifest()
                spec[change] = "wrong"
                with self.assertRaises(ValueError):
                    validate(spec)
        spec = manifest()
        spec["cases"][1]["lease_id"] = "another-lease"
        with self.assertRaises(ValueError):
            validate(spec)
        spec = manifest()
        spec["cases"][1]["ttl_s"] = 60
        with self.assertRaises(ValueError):
            validate(spec)

    def test_non_final_output_is_not_reported(self):
        class UnfinishedEngine:
            async def generate(self, **_kwargs):
                yield SimpleNamespace(finished=False, outputs=[])

        with self.assertRaisesRegex(ValueError, "did not finish"):
            asyncio.run(execute(manifest(), UnfinishedEngine(), lambda count: count, lambda case: case))

    def test_manifest_hash_changes_with_prompt(self):
        first = manifest()
        second = copy.deepcopy(first)
        second["cases"][0]["prompt"] = "different"
        self.assertNotEqual(sha256(canonical(first)), sha256(canonical(second)))


if __name__ == "__main__":
    unittest.main()
