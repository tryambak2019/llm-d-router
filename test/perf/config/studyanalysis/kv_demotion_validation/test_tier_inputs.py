"""Trace adapter tests for timing, prefix reuse and event order."""

import gzip
import json
import tempfile
import unittest
from pathlib import Path

from public_selection import session_hash
from tier_inputs import Turn, schedule, tracelab_turns, weka_turns


class InputsTest(unittest.TestCase):
    def test_weka_preserves_subagent_overlap_and_prefix(self):
        def req(t, hashes):
            return {"type": "s", "t": t, "api_time": 2.0, "in": 64 * len(hashes),
                    "hash_ids": hashes, "model": "m", "out": 1}
        a = req(0, list(range(32)))
        b = req(4, list(range(32)) + list(range(32, 64)))
        sub = req(2, list(range(32)))
        trace = {"id": "t", "block_size": 64, "hash_id_scope": "local",
                 "requests": [a, b, {"type": "subagent", "agent_id": "a",
                                      "requests": [sub]}]}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "t.jsonl"
            path.write_text(json.dumps(trace) + "\n")
            turns = weka_turns(path, ["t"])
        self.assertEqual([r.start for r in turns], [0, 2, 4])
        self.assertEqual(turns[0].keys[0], turns[2].keys[0])
        self.assertNotEqual(turns[0].session_id, turns[1].session_id)
        self.assertEqual([e[1] for e in schedule(turns) if e[0] == 4], [0, 1])

    def test_tracelab_keeps_tool_signal_and_shortened_prefix(self):
        base = {"user": "u", "session_id": "s", "model": "m", "tools": [],
                "prefix_tokens": 0, "input_tokens_total": 4096, "round_index": 0,
                "timing_events": [{"event_type": "user_message", "timestamp": "2026-01-01T00:00:00Z"},
                                  {"event_type": "text", "timestamp": "2026-01-01T00:00:01Z"}]}
        second = dict(base, round_index=1, input_tokens_total=2048,
                      prefix_tokens=2048, tools=[{"tool_name": "x"}],
                      timing_events=[{"event_type": "user_message", "timestamp": "2026-01-01T00:00:02Z"},
                                     {"event_type": "tool_call", "timestamp": "2026-01-01T00:00:03Z"}])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "t.gz"
            with gzip.open(path, "wt") as stream:
                stream.write(json.dumps(base) + "\n" + json.dumps(second) + "\n")
            turns = tracelab_turns(path, [session_hash(base)])
        self.assertEqual(len(turns), 2)
        self.assertEqual(turns[0].keys[0], turns[1].keys[0])
        self.assertTrue(turns[1].parked_signal)


if __name__ == "__main__":
    unittest.main()
