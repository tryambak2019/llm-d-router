#!/usr/bin/env python3
"""Exercise request-bound KV hints through a pinned AsyncLLM checkout."""

import argparse
import asyncio
import hashlib
import json
import subprocess
from pathlib import Path


ACTIONS = ("cpu.retain", "cpu.invalidate")


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def sha256(value):
    return hashlib.sha256(value).hexdigest()


def is_sha(value, prefix=""):
    return isinstance(value, str) and value.startswith(prefix) and len(value) == len(prefix) + 64 and all(
        char in "0123456789abcdef" for char in value[len(prefix):]
    )


def is_git_sha(value):
    return isinstance(value, str) and len(value) == 40 and all(char in "0123456789abcdef" for char in value)


def validate(spec):
    if not isinstance(spec, dict) or spec.get("source_kind") != "async_llm_generate":
        raise ValueError("source_kind must be async_llm_generate")
    if not is_git_sha(spec.get("engine_commit")):
        raise ValueError("engine_commit must be a lowercase Git SHA")
    for key in ("model", "tokenizer", "platform"):
        if not isinstance(spec.get(key), str) or not spec[key]:
            raise ValueError(f"{key} is required")
    for key in ("model_revision", "tokenizer_revision"):
        if not is_git_sha(spec.get(key)):
            raise ValueError(f"{key} must be a lowercase 40-character revision")
    if not is_sha(spec.get("image_digest"), "sha256:") or not is_sha(spec.get("connector_digest"), "sha256:"):
        raise ValueError("image_digest and connector_digest must be sha256 digests")
    if not is_sha(spec.get("reset_procedure_sha256")):
        raise ValueError("reset_procedure_sha256 must identify a pinned reset procedure")
    connector = spec.get("connector_config")
    if not isinstance(connector, dict) or not connector:
        raise ValueError("connector_config is required")
    if spec["connector_digest"] != "sha256:" + sha256(canonical(connector)):
        raise ValueError("connector_digest does not match connector_config")
    cases = spec.get("cases")
    if not isinstance(cases, list) or len(cases) != 2 or [case.get("action_type") for case in cases if isinstance(case, dict)] != list(ACTIONS):
        raise ValueError("cases must contain retain then invalidate")
    seen = set()
    for case in cases:
        for key in ("request_id", "session_id", "message_id", "action_id", "lease_id", "prompt"):
            if not isinstance(case.get(key), str) or not case[key]:
                raise ValueError(f"{key} is required in each case")
        if case["request_id"] in seen:
            raise ValueError("request_id must be unique")
        seen.add(case["request_id"])
        if type(case.get("max_tokens")) is not int or not 1 <= case["max_tokens"] <= 256:
            raise ValueError("max_tokens must be between 1 and 256")
        if "ttl_s" in case and (case["action_type"] != "cpu.retain" or type(case["ttl_s"]) is not int or not 1 <= case["ttl_s"] <= 3600):
            raise ValueError("ttl_s is valid only for retain and must be between 1 and 3600")
    if cases[0]["session_id"] != cases[1]["session_id"] or cases[0]["lease_id"] != cases[1]["lease_id"]:
        raise ValueError("retain and invalidate must target the same session and lease")


def check_source(source_dir, module_file, expected_commit):
    source_dir = Path(source_dir).resolve()
    if not Path(module_file).resolve().is_relative_to(source_dir):
        raise ValueError("imported vllm is outside the pinned source checkout")
    commit = subprocess.check_output(["git", "-C", str(source_dir), "rev-parse", "HEAD"], text=True).strip()
    if commit != expected_commit:
        raise ValueError("imported vllm source commit does not match manifest")
    if subprocess.check_output(["git", "-C", str(source_dir), "status", "--porcelain"], text=True).strip():
        raise ValueError("vllm source checkout has uncommitted changes")


async def execute(spec, engine, sampling_params, envelope_factory, metrics_snapshot=None):
    validate(spec)
    report = {
        "manifest_sha256": sha256(canonical(spec)),
        "engine_commit": spec["engine_commit"],
        "image_digest": spec["image_digest"],
        "connector_digest": spec["connector_digest"],
        "reset_procedure_sha256": spec["reset_procedure_sha256"],
        "platform": spec["platform"],
        "model_revision": spec["model_revision"],
        "tokenizer_revision": spec["tokenizer_revision"],
        "transport": "AsyncLLM.generate",
        "capability_status": "unverified",
        "cases": [],
    }
    for case in spec["cases"]:
        envelope = envelope_factory(case)
        before = metrics_snapshot() if metrics_snapshot else None
        last = None
        async for output in engine.generate(
            prompt=case["prompt"],
            sampling_params=sampling_params(case["max_tokens"]),
            request_id=case["request_id"],
            session_id=case["session_id"],
            kv_hints=envelope,
        ):
            last = output
        if last is None or not last.finished or not last.outputs:
            raise ValueError(f"{case['request_id']}: generation did not finish")
        if metrics_snapshot:
            await engine.do_log_stats()
        after = metrics_snapshot() if metrics_snapshot else None
        completion = last.outputs[0]
        observation = {
            "request_id": case["request_id"],
            "action_type": case["action_type"],
            "action_id": case["action_id"],
            "finished": True,
            "output_token_ids_sha256": sha256(canonical(list(completion.token_ids))),
            "output_text_sha256": sha256(completion.text.encode()),
            "output_tokens": len(completion.token_ids),
        }
        if metrics_snapshot:
            observation["kv_metrics_before"] = before
            observation["kv_metrics_after"] = after
        report["cases"].append(observation)
    return report


def make_envelope(case, action_type, envelope_type):
    payload = {"lease_id": case["lease_id"]}
    if "ttl_s" in case:
        payload["ttl_s"] = case["ttl_s"]
    action = action_type(
        action_id=case["action_id"], action_type=case["action_type"],
        action_version="1.0", payload=payload,
    )
    return envelope_type(protocol_version="0.1", message_id=case["message_id"], actions=[action])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--source-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    spec = json.loads(args.manifest.read_text())
    validate(spec)

    import vllm
    from vllm import SamplingParams
    from vllm.config.kv_transfer import KVTransferConfig
    from vllm.engine.arg_utils import AsyncEngineArgs
    from vllm.v1.engine.async_llm import AsyncLLM
    from vllm.v1.kv_hints import KvHintAction, KvHintsEnvelope
    from vllm.v1.metrics.reader import get_metrics_snapshot

    check_source(args.source_dir, vllm.__file__, spec["engine_commit"])
    engine_args = AsyncEngineArgs(
        model=spec["model"], revision=spec["model_revision"],
        tokenizer=spec["tokenizer"], tokenizer_revision=spec["tokenizer_revision"],
        kv_transfer_config=KVTransferConfig(**spec["connector_config"]),
        enforce_eager=True,
    )
    engine = AsyncLLM.from_engine_args(engine_args)

    def kv_metrics():
        return sorted(
            ({"name": metric.name, "labels": metric.labels, "value": metric.value}
             for metric in get_metrics_snapshot()
             if metric.name.startswith("vllm:kv_offload") and hasattr(metric, "value")),
            key=lambda item: (item["name"], sorted(item["labels"].items())),
        )

    try:
        report = asyncio.run(execute(spec, engine, lambda count: SamplingParams(max_tokens=count, temperature=0),
                                     lambda case: make_envelope(case, KvHintAction, KvHintsEnvelope), kv_metrics))
    finally:
        engine.shutdown()
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(report["capability_status"])


if __name__ == "__main__":
    main()
