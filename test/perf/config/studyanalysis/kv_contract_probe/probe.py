#!/usr/bin/env python3
"""Run an explicit KV action contract against a loopback serving fixture."""

import argparse
import hashlib
import json
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


CASES = (
    "retain_invalidate",
    "storage_reload",
    "partial_prefix",
    "shared_prefix",
    "resume_during_action",
    "request_free_promotion",
)
UNSUPPORTED_CODES = (404, 405, 501)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def validate(spec):
    required = ("source_kind", "base_url", "engine_commit", "image_digest", "connector_digest", "model_revision", "cases")
    if not isinstance(spec, dict) or any(not spec.get(key) for key in required):
        raise ValueError("a pinned engine, connector, model, URL, and cases are required")
    if spec["source_kind"] != "offline_http_fixture":
        raise ValueError("HTTP assertions are offline fixture checks; a serving hint route needs an AsyncLLM or gRPC driver")
    url = urlsplit(spec["base_url"])
    if url.scheme != "http" or url.hostname not in ("127.0.0.1", "::1") or url.username or url.password or url.path not in ("", "/") or url.query or url.fragment:
        raise ValueError("base_url must identify a loopback HTTP server without a path")
    if len(spec["engine_commit"]) != 40 or any(ch not in "0123456789abcdef" for ch in spec["engine_commit"]):
        raise ValueError("engine_commit must be a lowercase Git SHA")
    for field in ("image_digest", "connector_digest"):
        value = spec[field]
        if len(value) != 71 or not value.startswith("sha256:") or any(ch not in "0123456789abcdef" for ch in value[7:]):
            raise ValueError(f"{field} must be a sha256 digest")
    if set(spec["cases"]) != set(CASES):
        raise ValueError("all six contract cases must be present exactly once")
    for name, case in spec["cases"].items():
        if case.get("expect") not in ("supported", "unsupported") or not case.get("steps"):
            raise ValueError(f"{name}: expected capability and steps are required")
        if case["expect"] == "unsupported" and len(case["steps"]) != 1:
            raise ValueError(f"{name}: an unsupported capability needs one route check")
        for step in case["steps"]:
            path = step.get("path")
            if step.get("method") not in ("GET", "POST") or not isinstance(path, str) or not path.startswith("/") or path.startswith("//") or urlsplit(path).scheme or urlsplit(path).netloc or urlsplit(path).fragment:
                raise ValueError(f"{name}: invalid method or route")
            code = step.get("status")
            if type(code) is not int or code < 100 or code > 599:
                raise ValueError(f"{name}: expected HTTP status is required")
            if case["expect"] == "unsupported" and code not in UNSUPPORTED_CODES:
                raise ValueError(f"{name}: unsupported route must return 404, 405, or 501")
            if case["expect"] == "supported" and not isinstance(step.get("assert"), dict):
                raise ValueError(f"{name}: JSON field assertions are required")
        if case["expect"] == "supported" and not any(step["assert"] for step in case["steps"]):
            raise ValueError(f"{name}: status alone cannot establish action behavior")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


def send(url, step, timeout):
    body = json.dumps(step["body"]).encode() if "body" in step else None
    request = Request(url + step["path"], data=body, method=step["method"])
    if body is not None:
        request.add_header("Content-Type", "application/json")
    opener = build_opener(ProxyHandler({}), NoRedirect())
    try:
        with opener.open(request, timeout=timeout) as response:
            return response.status, response.read()
    except HTTPError as error:
        try:
            return error.code, error.read()
        finally:
            error.close()


def field(value, dotted):
    for name in dotted.split("."):
        if not isinstance(value, dict) or name not in value:
            raise ValueError(f"missing JSON field {dotted}")
        value = value[name]
    return value


def run(spec, transport=send, timeout=10):
    validate(spec)
    if timeout <= 0:
        raise ValueError("timeout must be positive")
    report = {"manifest_sha256": digest(spec), "engine_commit": spec["engine_commit"],
              "image_digest": spec["image_digest"], "connector_digest": spec["connector_digest"],
              "model_revision": spec["model_revision"], "evidence_scope": "offline_fixture", "cases": {}}
    for name in CASES:
        case = spec["cases"][name]
        observations = []
        for step in case["steps"]:
            started = time.monotonic()
            try:
                status, body = transport(spec["base_url"].rstrip("/"), step, timeout)
                observation = {"status": status, "response_sha256": hashlib.sha256(body).hexdigest(),
                               "elapsed_ms": round((time.monotonic() - started) * 1000, 3)}
                if status != step["status"]:
                    raise ValueError(f"expected HTTP {step['status']}")
                if step.get("assert"):
                    parsed = json.loads(body)
                    for key, expected in step["assert"].items():
                        if field(parsed, key) != expected:
                            raise ValueError(f"unexpected JSON field {key}")
                observation["result"] = "pass"
            except (OSError, ValueError, json.JSONDecodeError) as error:
                observation = {"result": "fail", "error": str(error)}
            observations.append(observation)
            if observation["result"] == "fail":
                break
        passed = len(observations) == len(case["steps"]) and all(o["result"] == "pass" for o in observations)
        report["cases"][name] = {"result": ("fixture_checks_passed" if case["expect"] == "supported" else "fixture_route_unsupported") if passed else "fail", "steps": observations}
    statuses = [c["result"] for c in report["cases"].values()]
    report["result"] = "fail" if "fail" in statuses else "incomplete" if "fixture_route_unsupported" in statuses else "fixture_checks_passed"
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = run(json.loads(args.manifest.read_text()))
    args.output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(result["result"])
    raise SystemExit({"fixture_checks_passed": 0, "incomplete": 2, "fail": 1}[result["result"]])


if __name__ == "__main__":
    main()
