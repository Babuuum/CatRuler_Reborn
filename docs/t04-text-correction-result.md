# T04 text review correction

Scope: `tools/functional/prompts.py`, new
`offline_tests/test_text_boundary.py`, and this result document only. No
production provider, billing gate, schema, image prompt, or generation runner
change was needed. No credentials, dotenv, live API, live database, or live VK
were accessed; no commit/push was performed.

## Local evidence

The new suite adds 117 cases. Its 81-case contract matrix covers all nine exact
registered text keys, with both canonical prompts in each case (162 requests):
`cf_glm_flash`, `zveno_gemma4`, `or_gemma4_free`, `or_gemini`, `or_mistral`,
`hf_deepseek`, `hf_llama`, `hf_qwen`, `hf_phi`.

Each matrix case traverses real `generation.run` → real
`PostGenerator.generate_text` → real selected handler. Cloudflare and Zveno
continue through the real foundation `ProviderRegistry` and MockTransport;
OpenRouter/HF use the real compatibility handler and MockTransport. Test-only
policy objects replace authorization at the existing instance boundaries;
the foundation registry constructor is wrapped only to inject MockTransport.
No generation method, handler, decoder, or production gate is bypassed in
production code. Existing real-denial tests remain separate.

The matrix asserts exact POST endpoint, model, canonical user message, connect=5
and read=30 timeouts, exactly one request per prompt, and no retry/fallback.
Contract assertions are also checked outside the runner's error handler so
negative cases cannot pass by swallowing a failed test assertion. Outcomes:
success, empty, reasoning field without content, reasoning wrapper in content,
commentary in content, invalid JSON, malformed response shape, ReadTimeout, 429.
Every negative outcome must fail, never merely skip. Success asserts selected
route/provider/model, manifest equality, and exact UTF-8 artifact bytes.

Caption and JSON-title acceptance share a plain Russian title rule: 2–8 words,
at most 120 characters, no internal newline/markup/quotation wrapper, and
recognizable introductory commentary/reasoning rejected. JSON keeps its exact
title/tags shape. Tests exercise rejected examples for both prompts and accepted
Russian titles at the length boundary. JSON's canonical prompt now states the
same title limits. Image prompts and image acceptance are unchanged.

Dry-run tests fail immediately on credential lookup, DB factory/policy lookup,
provider status, generation, or client construction. They assert the exact
18 route/prompt plans and only manifest/report files. A separate real-handler
fixture stalls HTTP until cancelled: each of two prompts fails at a test-scaled
0.03-second hard limit, cancellation occurs, no artifact is saved, per-prompt
elapsed time is 0.02–0.5 seconds and the full run stays below one second. Existing
soft-threshold and image regressions also run in the full offline suite.

## Verification

System Python 3.13, with existing sibling dependencies:

```bash
export PYTHONPATH=../CatRuler_Reborn/.venv/lib/python3.13/site-packages:.
python3.13 -m pytest -q offline_tests tests/offline_providers --confcutdir=offline_tests
python3.13 -m pytest -q tests/unit offline_tests --confcutdir=offline_tests
../CatRuler_Reborn/.venv/bin/ruff check .
python3.13 -m black --check .
```

Observed results: **398 passed** standalone offline/provider tests;
**458 passed** unit + standalone offline tests (overlapping suites, not additive);
full-tree Ruff passed; Black check passed, 128 Python files unchanged. Black
formatting was applied only to the two Python files in this correction.

`python3.13 -m pre_commit run -a` was attempted but could not acquire
`~/.cache/pre-commit/.lock` because that filesystem is read-only. The required
escalated retry failed with `approval request failed`; hooks did not execute.
Full default pytest was not run because it includes live PostgreSQL fixtures,
which are explicitly outside this task.

## Limits and edge cases

Mock responses prove local request construction, routing, decoding, acceptance,
artifacts and cancellation only. They do not prove that providers currently
serve these exact model IDs, honor credentials, guarantee free billing, or
complete within 120 seconds on a live network. Test authorization establishes
no production entitlement. Russian-title acceptance is deliberately conservative
and structural: it can reject legitimate titles beginning with listed commentary
words, and cannot detect every semantically disguised reasoning sentence. The
existing runner preserves rejected textual output as a failed local artifact.
Legacy handlers still return empty strings or raise native parse exceptions;
this correction proves runner-level failure reporting rather than introducing
a production exception-normalization refactor. Parent owns live VK work.
