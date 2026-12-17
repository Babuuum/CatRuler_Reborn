Quota visibility is independent of the free-only dispatch guard. Authenticated
`GET /generate/provider-status` is local-only: one DB catalog read, no provider
clients, credentials, metadata collection or preference validation. All 18
registered models appear even when seeded defaults or stored selections are disabled.
Disabled models report `blocked` / `model_disabled`, DENIED and ineligible.
Enabled models report `unknown`, UNKNOWN authorization and ineligible; their
restricted quota is UNKNOWN without observations. Status does not establish live
readiness. DB policy failures return a sanitized 503.

Generation denials continue to normalize counter-dependent outcomes. Operator
reports remain separate private diagnostics and never grant dispatch permission.

Each `quota` contains EXACT / ESTIMATED / UNKNOWN, units, pool scope, observation
time, provenance, reason and an optional provider-resolved reset. UNKNOWN means
unresolved metadata, never zero. Account observations describe shared pools;
repeated observations on different models must not be added together.

API users receive no live classification, shared counters, financial balances,
ranges or reset snapshots. There is no admin bypass through query parameters,
plan or claimed role. Observed numbers are available only in the operator report
or functional manifest. Treat those artifacts as private financial data.

Run the local read-only report (no dotenv, credentials, provider requests, DB,
generation or publishing):

```bash
PYTHONPATH=../CatRuler_Reborn/.venv/lib/python3.13/site-packages \
  python3.13 -m tools.quota_report
# Optional locally supplied normalized adapter snapshots:
PYTHONPATH=../CatRuler_Reborn/.venv/lib/python3.13/site-packages \
  python3.13 -m tools.quota_report --snapshot /operator/private/snapshot.json
```

The snapshot input is a JSON list conforming to `QuotaSnapshot`. Costs must be
positive finite USD per *whole generation*, mapped to the exact canonical model,
with documented or actual observed provenance. `cost_billing_source` and
`cost_scope` must explicitly equal `balance_source` and `scope`;
`cost_canonical_model` must equal `canonical_model`, and `cost_generation_unit`
must equal the explicit `generation_unit` (`generate.image` or `generate.text`).
Missing or mismatched bindings yield UNKNOWN, including paid costs applied to
Quest-inclusive balances or key budgets. Token prices, public medians,
zero averages and guessed aliases are insufficient. Snapshot times must be aware
and within 60 seconds; read adapters also reject missing/stale HTTP dates. No
operator snapshot grants dispatch permission.

For Pollinations, estimates divide a scoped balance by maximum/minimum unit cost
and round down. The result is an approximate scenario range, not a guarantee or a
reservation: future work may cost more and other users share the pool. Actual
read-only balance/catalog/key-usage adapters are implemented. The automatic path
reads only `GET /account/balance`, `/models`, and `/account/key/usage`. The last
endpoint is scoped to the calling token; account-wide history is not substituted.
Only canonical `model`, `type: generate.image`, `meter_source: pack` records can
match the paid wallet. Quest (`tier`), missing sources, aliases in usage and text
requests do not match. Bare `balance` may be a key budget and stays UNKNOWN.

The official OpenAPI schema was inspected without authenticated provider calls:
https://gen.pollinations.ai/openapi.json (Account operations). It documents
`cost_usd` as USD per request, `timestamp` as UTC, and `meter_source` as
`tier` (Quest) or `pack` (paid). It does **not** document request success/completion,
image count, resolution or other parameters establishing comparable whole
image generations. `output_image_tokens` explicitly has provider-specific units
(tokens, images or megapixels); a positive value is not a documented success
signal. Thus even matching billed image rows yield UNKNOWN with reason
`usage_success_completion_and_comparable_generation_units_undocumented`.
Empty or mismatched history yields `paid_canonical_image_usage_missing`;
malformed envelopes yield `usage_response_malformed`. No speculative sample
parser or fixed catalog price is enabled. The existing injected resolver remains
an offline/trusted integration hook, not the automatic production source.

To enable automatic positive estimates later, the provider must document a
successful completed generation signal and comparable whole-generation units
and parameters. A resolver must then require enough recent independent samples,
validate positive finite USD costs, and match the wallet's billing source.
Until then UNKNOWN is intentional, including with ample paid balance; estimates
never promise future pricing or free allowance. Guard eligibility is unchanged.

Operators can explicitly opt in to read-only metadata collection:

```bash
# Supply OPEN_ROUTER_API_KEY and/or POLLEN_API_KEY through the process environment.
# Explicitly set CATRULER_OPERATOR_DATABASE_URL to the intended policy DB.
# No dotenv is loaded. Output contains private shared financial observations.
PYTHONPATH=../CatRuler_Reborn/.venv/lib/python3.13/site-packages \
  python3.13 -m tools.quota_report --collect
```

`--collect` and `--snapshot` are mutually exclusive. Collection reads the explicit policy DB but never calls inference, the dispatch
guard or publishing. It emits unredacted normalized
observations locally, including actual numbers whenever the adapter can safely
resolve them. Raw provider rows and credentials are never printed. Default and
snapshot modes remain offline; normal authenticated API responses stay redacted.

OpenRouter reads the documented authenticated shared daily free-request counter
independently of monetary caps. UTC-day reset follows the provider's documented
window, not a guessed duration. HF remains UNKNOWN: `huggingface_hub` is not a
project dependency, no undocumented billing endpoint is called, and shared
included/granted versus purchased credits are not generation counts. The Free plan
no longer includes monthly Inference Providers credits; the four HF text routes
are default-disabled and not suitable for free-only use. HF Spaces
are not assumed to be ZeroGPU; a separate verified hardware observation and
accessible exact GPU counter are required. Cloudflare and Kandinsky Lab routes are registered, but registration does not
make live quota or eligibility known. See the [provider-specific free-only
exceptions](provider-foundation.md#model-specific-free-only-exceptions).

Provider documentation checked on 2026-12-16:

- https://gen.pollinations.ai/docs/tag/account
- https://gen.pollinations.ai/docs/tag/models
- https://openrouter.ai/docs/api/reference/limits
- https://huggingface.co/docs/huggingface_hub/package_reference/hf_api#huggingface_hub.HfApi.get_credits

Offline verification uses system Python 3.13 and the sibling environment solely
as a dependency location. Never run the live functional generation CLI for these
checks. Tests cover estimates, ambiguous/missing/stale metadata, permissions,
canonical mapping, shared pool scope, API auth/redaction, and preserved dispatch
denial. Existing functional manifests now also include quota observations.

Both `--collect` and functional generation require an explicit
`CATRULER_OPERATOR_DATABASE_URL` (`postgresql+asyncpg`, host and database required).
There is no fallback to application DATABASE_URL, Settings, dotenv or production.
All exact registered kind/key pairs are checked before any provider I/O. Any
disabled model or unreadable policy aborts the run with suppressed diagnostics;
each model is rechecked before collection and, for generation, before dispatch.
A policy change cannot cancel an already in-flight request. No paid fallback is
attempted. The default report and `--snapshot` remain strictly offline with no DB.
Operator collection remains per model: model-specific quota bindings are preserved,
without introducing a shared metadata cache in this fix.
