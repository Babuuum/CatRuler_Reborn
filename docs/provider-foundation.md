# Provider foundation integration

The local model-policy/quota snapshot and foundation are integrated on
`feat/generation-provider-adapters`. This is an offline integration record dated
2026-12-16. No provider authentication, metadata, inference, production DB, VK,
`.env`, sibling edits, Git metadata writes, commits or pushes were performed.
Remote contracts below are inherited from the foundation and task history;
reference links are review targets, not claims of live verification this turn.

## Combined catalog: 18 exact local selections

См. [фактический результат живых проверок и непроверенные маршруты](model-live-status.md).


Preferences use the existing typed `UserUpdate` validators and catalog service.
Labels and remote IDs never establish availability or free entitlement.

| Local key | Provider | Exact remote model / route | Policy snapshot |
|---|---|---|---|
| `or_gemma4_free` | OpenRouter | `google/gemma-4-26b-a4b-it:free` | Existing unseeded candidate; billing remains unknown |
| `or_gemini` | OpenRouter | `google/gemma-3-27b-it:free` | Existing seed: unavailable |
| `or_mistral` | OpenRouter | `mistralai/mistral-7b-instruct:free` | Existing seed: unavailable |
| `hf_deepseek` | HF router | `deepseek-ai/DeepSeek-R1-0528` | Default disabled; not suitable for free-only (no included Free credits) |
| `hf_llama` | HF router | `meta-llama/Llama-3.1-8B-Instruct` | Default disabled; not suitable for free-only (no included Free credits) |
| `hf_qwen` | HF router | `Qwen/Qwen2.5-72B-Instruct` | Default disabled; not suitable for free-only (no included Free credits) |
| `hf_phi` | HF router | `microsoft/Phi-3.5-mini-instruct` | Default disabled; not suitable for free-only (no included Free credits) |
| `pollen_flux` | Pollinations | `flux` | Selectable by default after `f85a40e62cc7`; free-only dispatch still denied |
| `pollen_flux_realism` | Pollinations | `flux-realism` | Existing seed: free_unverified; alias requires recheck |
| `pollen_turbo` | Pollinations | `turbo` | Existing seed: free_unverified; do not assume Z-Image Turbo |
| `hf_sd_spaces` | HF Space | `stable-diffusion` label; `needchat-img-model.hf.space/gradio_api/call/infer` | Existing seed: free_unverified; separate from HF router; [blocked pending safe download and entitlement verification](hugging-face-zero-gpu.md#stable-diffusion-space-условие-включения) |
| `cf_glm_flash` | Cloudflare | `@cf/zai-org/glm-4.7-flash` | Explicit DB enable required; runtime denied |
| `cf_flux_klein` | Cloudflare | `@cf/black-forest-labs/flux-2-klein-4b` | Explicit DB enable required; runtime denied |
| `cf_flux_schnell` | Cloudflare | `@cf/black-forest-labs/flux-1-schnell` | Explicit DB enable required; runtime denied |
| `kandinsky_k6` | Kandinsky Lab | `k6-image-t2i` | Explicit DB enable required; runtime denied |
| `zveno_gemma4` | ZvenoAI | `google/gemma-4-26b-a4b-it:free` | Explicit DB enable required; runtime denied |
| `google_gemini_flash_lite` | Gemini Developer API | `gemini-3.1-flash-lite` | Explicit DB enable required for selection; runtime denied |
| `gigachat_2` | GigaChat API | `GigaChat-2` | Explicit DB enable required for selection; runtime denied |

Text has 11 selections; image has seven. The original default keys remain
`or_gemini` and `pollen_flux`. No fallback replaces a disabled default. Existing
seed policy therefore leaves only `or_gemma4_free` selectable on a fresh database,
with an empty image catalog; it still has no billing authorization. Operator rows
may change selection availability, never the independent free-only verdict.
OpenRouter and Zveno Gemma are distinct provider identities despite matching IDs.

Phoenix 1.0 remains a candidate: no verified exact model ID/contract is present.
Other candidates remain unregistered: OpenRouter Gemma4 31B Free, GLM5.3 Free,
Pollinations canonical Schnell alias/Z-Image Turbo, FusionBrain compatibility.
Do not guess aliases or reuse Kandinsky Lab credentials for FusionBrain.
`fusionbrain_legacy` is an unimplemented disabled foundation descriptor, excluded
from production registries and preferences.

## Model-specific free-only exceptions

- **OpenRouter:** an exact `:free` model, fresh zero-pricing catalog entry,
  hard-zero key cap and a positive shared daily counter still leave inference
  readiness `unknown`; no inference is sent. Nonzero or unproven caps and
  paid model IDs must not be used as fallbacks.
- **Pollinations (FLUX, Realism, Turbo):** no verified hard-zero policy.
  Wallet balance and generation estimates are not a free allowance; alias
  and usage metadata do not authorize any of these routes.
- **Hugging Face:** the four text models route via Inference Providers, not
  Spaces or ZeroGPU. Inference Providers no longer includes credits on Free,
  so these routes are default-disabled and excluded from the free-only lineup.
  Stable Diffusion uses a separate Gradio Space;
  hardware/quota are unconfirmed and it remains blocked. See
  [Hugging Face model notes](hugging-face-zero-gpu.md).
- **Cloudflare (GLM, both FLUX routes):** shared account neuron allowance
  or a usage estimate does not prove hard-zero inference for the credential.
  **ZvenoAI Gemma 4** and **Kandinsky Lab K6:** exact entitlement and runtime
  access are unverified; registered adapter and key are insufficient.
- **Gemini 3.1 Flash-Lite and GigaChat-2:** standalone mock coverage is not
  live quota, entitlement or billing evidence. Registration never authorizes
  inference; see [additional routes](additional-generation-routes.md).
  **FusionBrain** is separate from Kandinsky Lab and remains unregistered
  pending verification of its current legacy contract.

Unresolved eligibility fails closed. Public status may show enabled models
as `unknown` and policy-disabled models as `blocked` / `model_disabled`;
neither is eligible for inference. Do not weaken guards or substitute paid
routes to get a test result. Quota observations (even exact ones) and any
estimates remain diagnostics, not authorization.

## Authorization and transport composition

1. Existing services verify ownership, exact selected kind(s), and DB policy before
   constructing PostGenerator or reserving application quota.
2. New keys require an affirmative enabled DB row even if the seed revision has
   never run. Missing rows fail closed. Existing keys retain the snapshot behavior.
3. PostGenerator preflights both selections before paired inference. Single-kind
   entry points check only their selected route; the service rechecks the captured
   image selection between the two halves of text+image generation.
4. Foundation routes use `FoundationFreePolicy`, instantiated in server code.
   There is no constructor/request policy, plan flag, evidence body, arbitrary URL,
   fallback model list, plugin/tool list or user-controlled allow switch.
5. The foundation registry reauthorizes before transport. Its route `enabled`
   property means **implemented adapter allowlist**, separate from DB enabled and
   billing authorization. Every new route remains denied by production policy.
   Neither an enabled model nor an estimated quota authorizes billing.

New routes do not perform hidden auth, discovery, balance or subscription HTTP.
Legacy OpenRouter retains the snapshot's explicit metadata guard and its unknown
zero-cap inference readiness verdict; it has not been made permissive. Existing
HF, HF Space and Pollinations free-only denials and observation behavior remain.
Public provider status stays catalog-only with shared counters restricted; operator
observations cannot influence the dispatch guard. DB outage responses remain safe.

All new transport hosts are fixed in the foundation. The isolated client uses
`trust_env=False`, no redirects, no retry/fallback, connect/pool 5s and read/write
30s. HTTP 402/429 stops the selected route. Responses are bounded to 15 MiB and
images to 10 MiB, with matching PNG/JPEG/WebP MIME/signature checks. Those checks
are not complete image decoding; complete content validation remains a deployment
blocker before new images are served. No response-supplied URL is downloaded.
Errors translate to existing safe ProviderError/service 503 handling without
upstream bodies, headers, credentials or exception strings.

| Adapter | Fixed contract | Remaining proof/contract blockers |
|---|---|---|
| CF klein | Direct `api.cloudflare.com/client/v4/accounts/{32-hex-account}/ai/run/{exact-model}`; multipart prompt; JSON Base64 `result.image` | Current model/contract and exact Workers free-only entitlement |
| CF Schnell | Same direct host; JSON prompt; Base64 `result.image` | Same account-wide entitlement blocker |
| CF GLM | Same direct host; messages; `result.response` | Recheck current response shape plus entitlement |
| Kandinsky K6 | `kandinskyapi.sberdevices.ru/v1/tasks/k6-image-t2i`; `censor:true`, `params.query`, `resolution:"1024x1024"`; fixed-host status/result | Creation `task_id`, resolution/MIME, free billing and actual status schema unverified |
| Zveno Gemma | `api.zveno.ai/v1/chat/completions`; exact `google/gemma-4-26b-a4b-it:free`; only model/messages; choices text | Exact route availability and free billing/limits not confirmed |

Kandinsky defaults UNKNOWN. No verified status decoder is installed in production,
so task creation cannot start. Foundation tests use a clearly synthetic decoder;
it is not a live contract. Polls are bounded (20 default, max 60; interval 1s default,
max 10s). Unknown/failed/malformed states stop without result fetch. Remote tasks
can outlive cancellation/timeouts: idempotency, cancellation and reconciliation
must be designed and verified before enabling asynchronous dispatch.

Zveno `/v1/key` reports RUB-denominated money, not free requests. Neither money
nor the `:free` suffix proves free billing; dispatch stays denied. No fallback list
or provider plugins are sent.

## Cloudflare evidence and non-dispatch estimate

Task-history source: the documented account subscriptions endpoint is
[`GET /accounts/{account_id}/subscriptions`](https://developers.cloudflare.com/api/accounts/subscriptions/methods/get/),
with **Billing Read** permission. This code does not call it. An exact,
Workers-specific **positive** free-plan proof has not been established. Absence of
paid subscription rows, a plain config boolean, dashboard assertion alone, or
unused estimated Neurons cannot enable unbounded runtime dispatch. Default remains
no-dispatch until validated evidence semantics and a hard no-spillover mechanism
are implemented and independently reviewed.

The documented Workers Free allowance is 10,000 Neurons per **account per UTC day**,
shared across every model, key, application and external consumer. Reset is midnight
UTC. This is not a per-model generation quota and does not prove account eligibility.

`python -m tools.workers_quota_estimate` is standalone: no Settings/dotenv, DB,
credentials or HTTP. With no evidence it prints UNKNOWN. Trusted operator code may
supply `WorkersUsageEvidence` or the CLI may read `--operator-report PATH` with
exact fields shown below (synthetic format example, not current/live evidence):

```json
{"as_of":"2026-12-16T12:00:00+00:00","used_neurons":1234,"source":"operator_account_usage_report","scope":"account_daily_neurons"}
```

The operator must validate that the timestamp and usage refer to a complete
provider-reported account daily Neurons total. Schema validation cannot establish
truth or entitlement. Only a nonnegative integer, known source/scope, aware
same-UTC-day timestamp no more than 60 seconds old and not future-dated is accepted.
The report then shows ESTIMATED `[0, max(0, 10000 - reported_used)]` Neurons: shared
consumers can spend the pool after observation. It never sets exact `remaining`,
never uses local accounting, money, per-model usage, image counts or fabricated
model rates. `--redacted` removes counters and reset details. Unknown source text,
extra fields and malformed reports are not echoed. No estimate is admitted to any
billing guard. Workload `estimate_neurons()` still returns unavailable until
source-dated, comparable model/workload rates exist.

## Settings (documentation example only)

Do not put real credentials in documentation or command arguments. Test and
diagnostic examples do not write credentials. New settings default to empty strings:

```text
CLOUDFLARE_API_TOKEN=
CLOUDFLARE_ACCOUNT_ID=
KANDINSKY_LAB_API_KEY=
ZVENOAI_API_KEY=
```

New settings fields are excluded from settings serialization and repr; adapter
credentials and registry API keys/account IDs have redacted repr. Use dedicated,
scoped server-managed secrets, supplied through the deployment secret manager.
A Workers AI inference token and Billing Read metadata access are distinct scopes;
no metadata token setting/call was added. No boolean setting enables dispatch.
Never send user-submitted tokens into these adapters or log configs/HTTP bodies.
If storing provider tokens in DB later, use the existing crypto service.

## Migration and operator selection

Offline-authored revision `a2c7d91e640b`, parent `91d4f7a2c830`, seeds just the five
new keys as disabled/free_unverified. Insert-only `ON CONFLICT DO NOTHING` preserves
operator edits and pre-existing rows. Its separate
`model_availability_foundation_seed` ledger records only inserted rows.
Downgrade deletes only rows matching the ledger's disabled state, reason and
updated timestamp; it preserves explicit enables/changed rows. Existing revision
files and the initial ledger are untouched. Autogenerate excludes both owned
ledgers. No application model/table schema change is required.

Migration status: offline revision review PASS; database target/application,
backup/recovery and live invariants NOT RUN here. No DB target was selected or
connected; parent runs explicitly disposable PostgreSQL validation. Application to
any real database requires that environment's usual reviewed migration procedure.
After a downgrade, the application's explicit-enable rule still denies absent new
rows. Operator decisions retained by downgrade may remain visible.

The existing operator DB CLI supports all registered keys. Explicit DB enable only
makes a candidate selectable; it does not remove billing denial. Existing service
single-kind selection already isolates text/image policy checks. A new arbitrary
HTTP/operator route-selection API was deferred to avoid expanding authorization
scope. The local functional runner now requires exact repeatable `--model KEY` selections
or explicit `--all`. It validates the complete selected set before effects and
checks only selected routes against DB policy before provider I/O, then rechecks
before dispatch. Unrelated disabled routes do not block a selected enabled route.
`--dry-run` produces a graphical local plan without credentials, DB or HTTP.
See the [local trial guide](../tools/functional/README.md) for the per-model matrix,
original prompts, commands, report artifacts and remaining live blockers.

## Add models and later smoke plan

1. Revisit current official provider docs listed below. Record source/date, exact
   route/model ID, modality, fixed host, credential scope, request/result schema,
   current pricing, account-wide limits, and positive no-billing entitlement proof.
2. Add a foundation descriptor and bounded fixed-host adapter, then the matching
   registry keys/labels/preferences. New candidates must join the explicit-enable
   set and receive an insert-only disabled seed with its own scoped ledger.
3. Extend the trusted server policy only after the proof and no-paid-spillover
   enforcement are validated. DB enable, credentials, quota balance, `:free`, and
   dashboard labels remain insufficient. Verify quotas across concurrent account
   consumers and reserve/reconcile any real admission budget atomically.
4. Test combined actual service/catalog and seeded policy, absent rows/credentials,
   unknown entitlement, paired preflight, safe failure conversion, status redaction,
   exact fixed routes, malformed payloads, and 402/429 no fallback. Offline policy
   doubles are test-only, never application inputs.
5. Parent should apply the reviewed chain to disposable PostgreSQL and test repeat
   seeding, pre-existing operator enable/disable, timestamp preservation, guarded
   downgrade, both ledgers and the single migration head. Run repository gates.
6. Only in a later explicitly authorized smoke session, after blockers are resolved,
   use dedicated scoped credentials/accounts and one DB-enabled exact route at a
   time. Revalidate docs immediately before testing; record sanitized model/status,
   costs, timestamps and quota scope. Stop on unknown policy, 402/429 or unexpected
   contracts. No live smoke, account lookup or external action happened here.

Offline verification using the requested interpreter:

```bash
export PYTHONPATH=$HOME/PycharmProjects/CatRuler_Reborn/.venv/lib/python3.13/site-packages:$PWD
/usr/bin/python3.13 -m pytest --confcutdir=offline_tests offline_tests tests/offline_providers -q
/usr/bin/python3.13 -m tools.workers_quota_estimate
```

## Sources and evidence boundaries

The accepted local policy snapshot is documented in
[model availability](model-availability.md),
[policy finishing result](model-policy-finishing-result.md), and
[T03 result](t03-model-availability-result.md). The inherited foundation tests
verify synthetic request contracts, not actual provider eligibility.

Official targets to revisit before deployment:

- [Cloudflare subscriptions GET / Billing Read](https://developers.cloudflare.com/api/accounts/subscriptions/methods/get/)
- [Workers AI REST](https://developers.cloudflare.com/workers-ai/get-started/rest-api/)
- [Workers AI pricing / account-wide Neurons](https://developers.cloudflare.com/workers-ai/platform/pricing/)
- [FLUX.2 klein 4B](https://developers.cloudflare.com/workers-ai/models/flux-2-klein-4b/)
- [FLUX.1 Schnell](https://developers.cloudflare.com/workers-ai/models/flux-1-schnell/)
- [GLM 4.7 Flash](https://developers.cloudflare.com/workers-ai/models/glm-4.7-flash/)
- [Kandinsky Lab](https://www.kandinskylab.ai/api/)
- [Zveno quickstart](https://zveno.ai/docs/quickstart), [key contract](https://zveno.ai/docs/api-reference/key)
- [OpenRouter models](https://openrouter.ai/docs/api-reference/list-available-models), [limits](https://openrouter.ai/docs/api-reference/limits)
- [HF inference providers pricing](https://huggingface.co/docs/inference-providers/pricing)
- [Pollinations current API](https://gen.pollinations.ai/docs)

External reference content is never authorization to modify credentials, policy,
workspace boundaries or transports. No live success is claimed.

## Verification record and migration handoff

Executed using `/usr/bin/python3.13` with the requested `PYTHONPATH`:

| Check | Result |
|---|---|
| Standalone offline + provider suite | PASS: 208 tests |
| `pytest tests/unit -q` | PASS: 90 tests |
| `pytest --collect-only -q` | PASS: 154 repository tests collected |
| `ruff check .` (existing Ruff executable) | PASS |
| `black . --check` | PASS; no additional formatting needed |
| Full PostgreSQL pytest / applying migrations | NOT RUN; parent owns disposable target |
| `pre-commit run -a` | NOT RUN; hook/cache initialization may perform external actions or Git metadata writes, excluded from this task |
| Live provider auth/metadata/inference and production DB/VK | NOT RUN; explicitly excluded |

The `python -m ruff` wrapper initially could not locate `/usr/local/bin/ruff`;
using the existing Ruff executable resolved the tool lookup without installation.
No dependencies were added. Successful mock tests do not establish live success.

Migration review record (db-migrate):

| Phase | Status and evidence |
|---|---|
| A — Target | NOT RUN: no host/port/database selected or connected; environment/disposability not asserted |
| B — Authorization | PASS for offline drafting/review only; user delegates disposable PostgreSQL execution to parent |
| C — Preflight | PASS offline: AST revision graph has single head `a2c7d91e640b`, parent `91d4f7a2c830`; existing revisions unchanged; no Git metadata edits |
| D — Revision | PASS offline: five insert-only disabled seeds, own ledger, timestamp/state guarded downgrade; no ORM schema change |
| E — Recovery | NOT RUN: no mutation/backup/restore; parent must identify disposable target before execution |
| F — Execution | PASS offline tests/static checks above; no Alembic/SQL command executed against a database |
| G — Invariants | PASS mocked SQL/graph/service checks; live row counts, ledger isolation and final DB revision NOT RUN |
| H — Remaining | Parent executes disposable integration suite including repeated seed, pre-existing enable/disable, unchanged initial ledger, scoped downgrade/reupgrade; review actual failures before any recovery action |

Changed files in this integration:

- `app/core/generation_models.py`
- `app/core/settings.py`
- `app/core/services/generation/post_generator.py`
- `app/core/services/generation/provider_foundation/__init__.py`
- `app/core/services/generation/provider_foundation/policy.py` (new)
- `app/core/services/generation/provider_foundation/quota.py`
- `app/services/model_availability_service.py`
- `app/schemas/generate.py`
- `alembic/env.py`
- `alembic/versions/a2c7d91e640b_seed_foundation_model_policy.py` (new)
- `tools/workers_quota_estimate.py` (new)
- `offline_tests/test_foundation_integration.py` (new)
- `offline_tests/test_cli_model_policy.py`
- `offline_tests/test_provider_status.py`
- `offline_tests/test_quota_visibility.py`
- `tests/unit/test_model_availability.py`
- `tests/unit/test_model_availability_schema.py`
- `tests/integration/test_model_availability.py`
- `docs/provider-foundation.md`


## Local trial follow-on (2026-12-16)

Standalone `offline_tests` installs synthetic settings through `tests.environment`
before service/storage imports; inherited DB targets are replaced with the helper's
synthetic local target, and offline socket connections are forbidden. This fixes
standalone collection without loading dotenv or connecting to a database.
The selected-model runner and offline regressions are confined to `tools/functional`
and `offline_tests`; adapter and DB policy core are unchanged in this follow-on.
The two exact owner-supplied original prompt strings (including `проиведений`)
replace the previous sketches. HTML separates image previews and escaped text,
records per-case timings and filenames, and stays incomplete on mid-run abort.
Normal reports redact shared counters and skip duplicate quota collection/spend
estimation. Separate operator-only evidence estimators retain their current rules.

Parent-reported prior gate: 154 PostgreSQL tests, Ruff, Black and actual new seed
Alembic cycle passed. Parent owns the final full PostgreSQL rerun and independent
provider/final review. No real model, metadata, VK or production DB requests,
commits or pushes are part of this follow-on. Exact follow-on check results are
recorded in the final handoff; earlier verification tables above describe the
previous integration snapshot.


Follow-on local verification (Python 3.13 and sibling venv dependencies):

| Check | Follow-on result |
|---|---|
| `pytest -q offline_tests tests/offline_providers --confcutdir=offline_tests` | PASS: 228 tests, socket connections forbidden in standalone offline tests |
| `pytest -q tests/unit` | PASS: 90 tests |
| `pytest --collect-only -q` | PASS: 154 repository tests collected |
| `../CatRuler_Reborn/.venv/bin/ruff check .` | PASS |
| `black .` then `black . --check` | PASS: 125 files unchanged at final check |
| `git diff --check` | PASS |
| Mixed selected-model `--dry-run` | PASS: four planned cases, local HTML/JSON; no credentials/DB/HTTP |
| `pre-commit run -a` | BLOCKED: pinned hook environments unavailable locally; GitHub DNS failed inside sandbox. Escalated retry was not approved (`approval request failed`). No hooks completed. |
| Full PostgreSQL rerun and independent final review | Parent-owned; not repeated here |

Only follow-on files: `tools/functional/generation.py`,
`tools/functional/README.md`, `offline_tests/conftest.py`,
`offline_tests/test_local_trial.py`, `offline_tests/test_functional.py`,
`offline_tests/test_cli_model_policy.py`, and this document.

## Manual API smoke, 2026-12-16

A limited manual Cloudflare REST trial on an operator-declared Workers Free
account saved two valid JPEGs per model: FLUX.2 [klein] (3.025 s and 3.942 s)
and FLUX.1 Schnell (1.922 s and 3.730 s). Earlier attempts timed out or failed
artifact validation; those are not counted as images. The GLM 4.7 Flash trial
observed a 200 response with `result.choices` rather than `result.response`,
but no nonempty final answer was captured. The adapter now accepts either
final-text shape, never reasoning-only output. ZvenoAI authenticated, but its
exact-model catalog did not establish zero price for this key, so no inference
request was made. Kandinsky was not called. These direct trials did not use
or change the application billing gate, and do not establish actual spend,
remaining quota, or production readiness.
