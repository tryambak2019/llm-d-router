"""Source profiling and exclusion checks for the frozen public selection."""

import json
from pathlib import Path
import unittest

from public_selection import choose, sha256, weka_profile


class SelectionTest(unittest.TestCase):
    def test_complete_trace_preserves_subagent_request(self):
        request = {"type": "model", "t": 0, "api_time": 2, "in": 64,
                   "hash_ids": ["a"]}
        trace = {"id": "t1", "block_size": 64, "hash_id_scope": "local",
                 "requests": [{"type": "subagent", "agent_id": "child",
                               "requests": [request]}]}
        row = weka_profile(trace)
        self.assertEqual(row["model_requests"], 1)
        self.assertEqual(row["subagent_groups"], 1)
        self.assertEqual(row["last_completion_seconds"], 2)

    def test_selection_requires_enough_unexposed_records(self):
        rows = [{"trace_id": str(i)} for i in range(8)]
        with self.assertRaisesRegex(ValueError, "insufficient unused"):
            choose(rows, {"0"}, lambda _: True, lambda row: row["trace_id"])

    def test_frozen_draws_exclude_all_exposed_ids(self):
        root = Path(__file__).parent
        exclusion = json.loads((root / "exclusion_ids.json").read_text())
        for name, group, identity, excluded in (
            ("weka_selection.json", "traces", "trace_id",
             set(exclusion["weka_exposed_trace_ids"])),
            ("tracelab_selection.json", "sessions", "session_sha256",
             set(exclusion["tracelab_exposed_session_sha256"])),
        ):
            manifest = json.loads((root / name).read_text())
            selected = [item[identity] for draw in manifest["draws"]
                        for item in draw[group]]
            self.assertEqual(len(selected), 8)
            self.assertEqual(len(set(selected)), 8)
            self.assertFalse(excluded.intersection(selected))
            self.assertEqual(manifest["exclusion_ids_sha256"],
                             sha256(root / "exclusion_ids.json"))
