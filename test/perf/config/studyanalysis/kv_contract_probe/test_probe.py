"""Offline contract-probe tests use an injected transport, not a serving engine."""

import copy
import json
import unittest

from probe import CASES, run, validate


def fixture():
    return {
        "source_kind": "offline_http_fixture",
        "base_url": "http://127.0.0.1:8000",
        "engine_commit": "a" * 40,
        "image_digest": "sha256:" + "b" * 64,
        "connector_digest": "sha256:" + "c" * 64,
        "model_revision": "synthetic-v1",
        "cases": {name: {"expect": "supported", "steps": [{"method": "POST", "path": "/control",
                   "body": {"case": name}, "status": 200, "assert": {"ok": True}}]} for name in CASES},
    }


class ProbeTest(unittest.TestCase):
    def test_all_cases_pass_with_matching_observations(self):
        result = run(fixture(), lambda _url, _step, _timeout: (200, b'{"ok":true}'))
        self.assertEqual(result["result"], "fixture_checks_passed")
        self.assertEqual(len(result["cases"]), len(CASES))
        self.assertEqual(result["evidence_scope"], "offline_fixture")
        self.assertEqual(result["cases"]["retain_invalidate"]["result"], "fixture_checks_passed")

    def test_unsupported_is_incomplete(self):
        spec = fixture()
        spec["cases"]["request_free_promotion"] = {"expect": "unsupported", "steps": [
            {"method": "GET", "path": "/unavailable", "status": 404}]}
        def transport(_url, step, _timeout):
            return (404, b"") if step["path"] == "/unavailable" else (200, b'{"ok":true}')
        report = run(spec, transport)
        self.assertEqual(report["result"], "incomplete")
        self.assertEqual(report["cases"]["request_free_promotion"]["result"], "fixture_route_unsupported")

    def test_wrong_json_fails(self):
        result = run(fixture(), lambda _url, _step, _timeout: (200, b'{"ok":false}'))
        self.assertEqual(result["result"], "fail")

    def test_transport_failure_is_recorded(self):
        def unavailable(_url, _step, _timeout):
            raise OSError("fixture unavailable")
        self.assertEqual(run(fixture(), unavailable)["cases"]["retain_invalidate"]["result"], "fail")

    def test_rejects_non_loopback_and_redirect_path(self):
        for url in ("https://127.0.0.1:8000", "http://example.com", "http://127.0.0.1/base"):
            with self.subTest(url=url):
                spec = fixture()
                spec["base_url"] = url
                with self.assertRaises(ValueError):
                    validate(spec)
        spec = fixture()
        spec["cases"]["storage_reload"]["steps"][0]["path"] = "//example.com/x"
        with self.assertRaises(ValueError):
            validate(spec)

    def test_pin_and_behavior_requirements(self):
        for change in ("engine_commit", "image_digest", "connector_digest"):
            with self.subTest(change=change):
                spec = fixture()
                spec[change] = "missing"
                with self.assertRaises(ValueError):
                    validate(spec)
        spec = fixture()
        spec["cases"]["storage_reload"]["steps"][0]["assert"] = {}
        with self.assertRaises(ValueError):
            validate(spec)

    def test_rejects_serving_route_claim_from_http_fixture(self):
        spec = fixture()
        spec["source_kind"] = "serving"
        with self.assertRaises(ValueError):
            validate(spec)

    def test_report_tracks_exact_manifest(self):
        spec = fixture()
        first = run(spec, lambda _url, _step, _timeout: (200, b'{"ok":true}'))
        edited = copy.deepcopy(spec)
        edited["model_revision"] = "synthetic-v2"
        second = run(edited, lambda _url, _step, _timeout: (200, b'{"ok":true}'))
        self.assertNotEqual(first["manifest_sha256"], second["manifest_sha256"])


if __name__ == "__main__":
    unittest.main()
