# Issue 5331 KV contract fixtures

[CAPABILITY-MATRIX.md](CAPABILITY-MATRIX.md) separates request-bound hints,
idle demotion, and pre-return promotion. Every serving capability is **unrun**.
The current `probe.py` accepts only `source_kind: offline_http_fixture` and
loopback HTTP JSON steps. It rejects a manifest that claims serving evidence.
Its successful result is named `fixture_checks_passed`.

Run offline tests from this directory:

```sh
python3 -m unittest discover -s . -p 'test_*.py'
```

The fixture runner may be exercised with a synthetic manifest:

```sh
python3 probe.py manifest.json --output report.json
```

It validates pinned engine, image, connector, and model identifiers, an exact
case set, expected HTTP status, and at least one JSON assertion for supported
fixture cases. It records the canonical manifest SHA-256 and response hashes.
These are assertions about the injected or loopback fixture. A successful
HTTP assertion is not a KV serving-capability result.

vLLM documents `cpu.*` request hints through `AsyncLLM.generate` or gRPC
`GenerateRequest`. `async_llm_probe.py` exercises the former transport with a
`cpu.retain` request followed by a `cpu.invalidate` request for the same
session and lease. Its offline tests use a fake engine and establish only that
the hint envelope is passed to `AsyncLLM.generate`.

For a real run, install the pinned vLLM checkout in editable mode in a
supported accelerator environment. Supply a JSON manifest with
`source_kind: async_llm_generate`, the 40-character `engine_commit`,
`image_digest`, `connector_config` and its canonical JSON SHA-256 in
`connector_digest`, `model` and its 40-character `model_revision`, `tokenizer`
and its 40-character `tokenizer_revision`, `platform`,
`reset_procedure_sha256`, and two ordered `cases`. The first case has
`action_type: cpu.retain`; the second has `action_type: cpu.invalidate`. Each
case supplies `request_id`, `session_id`, `message_id`, `action_id`, `lease_id`,
`prompt`, and `max_tokens`. Retain may also supply `ttl_s`. Both cases use the
same session and lease. Invoke:

```sh
python3 async_llm_probe.py manifest.json --source-dir /path/to/pinned/vllm --output report.json
```

The driver checks that the imported vLLM package is inside the clean checkout
at `engine_commit`. It records the manifest hash, output hashes, request IDs,
and actions, plus available in-process `vllm:kv_offload*` metrics before and
after each request. The driver cannot independently verify the declared image
digest, GPU platform, or reset procedure. It does not establish that an action
took effect, so its result remains `capability_status: unverified`. Save the
request manifest, exact image digest,
lease state, tier counters, and full serving transcript before changing a
serving row in the capability matrix. Idle lease invalidation requires a
separately tested action route before the returning inference request.
Pre-return promotion requires control and storage-to-CPU transfer before that
request exists. Each case also needs a
durable storage-copy observation, lease and tier counters, correct resumed
output, shared-prefix and race checks, and an exact reset procedure.

No live serving run or tested action route is recorded here. The candidate
vLLM source commit is not a serving result. The #5330 CPU screen nominated no
mutating policy.
