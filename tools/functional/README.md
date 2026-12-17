# Opt-in functional checks

These runners are excluded from default pytest collection (`testpaths = tests`).
Do not add them to CI. No live run was performed during implementation.
Live CLIs require explicit opt-in and read only named environment variables;
the generation dry-run needs no credentials. They never load Settings or dotenv. Do not supply tokens on a command line.

## Graphical local generation trial

From this worktree, use the existing Python 3.13 dependencies (no installation):

```bash
export PYTHONPATH=../CatRuler_Reborn/.venv/lib/python3.13/site-packages:.
python3.13 -m tools.functional.generation --dry-run --model cf_flux_klein --model or_gemma4_free --output /tmp/catruler-plan-001
```

Open `/tmp/catruler-plan-001/report.html` in a browser. This creates a local plan,
not model outputs: no credentials are read, no Settings/dotenv, DB or HTTP is used.
`--dry-run --all` plans the whole registry. Add `--kind text` to select only the
nine text routes (18 cases), or `--kind image` for the seven image routes.
`--kind` also constrains repeated `--model` selections; conflicting modalities
fail before effects. Omitting it preserves mixed selection behavior. Each invocation requires a new output
directory; choose another suffix to repeat. There are no remote scripts, fonts or
images in the report. Image previews use local files; text is escaped and shown in
a separate section. No web server or additional dependency is required.

For a later authorized live trial, inject only the named credentials below and
`CATRULER_OPERATOR_DATABASE_URL` through the process environment. Never pass keys
on the command line. The explicit operator DB target must be `postgresql+asyncpg`
with host and database; neither `DATABASE_URL` nor application Settings is used.

```bash
python3.13 -m tools.functional.generation --opt-in --model cf_flux_klein --output /tmp/catruler-live-001
python3.13 -m tools.functional.generation --opt-in --model cf_glm_flash --model zveno_gemma4 --output /tmp/catruler-live-002
```

`--model` accepts **exact local registry keys**, may be repeated, preserves order,
and deduplicates identical keys. All selections are validated before reading
credentials, opening a policy DB, writing files or contacting providers. Missing,
unknown or conflicting selections fail. There is no default live bulk dispatch.
`--all` explicitly selects the full registry and consequently requires all selected
models to pass DB policy before any provider I/O. Selecting one model checks only
that route; an unrelated disabled model cannot block it. Disabled/missing required
DB rows or DB verification failure stop the run, including mid-run revocation.
Policy is checked before metadata and again before each dispatch; the generator's
independent zero-cost guard still rechecks dispatch. No fallback is introduced.

Each selected image model receives exactly two attempts, one for each literal
original owner prompt (source identified by the owner as `prompts.py` at
`213e3469755733c585177af080e20ef184e849ad`):

1. `нарисованный кот самурай, в визуальном стиле, Нихонга`
2. `нарисованный кот самурай, в визуальном стиле проиведений лавкрафта`

The original typo **проиведений** is deliberately retained, not corrected to
**произведений**, to keep comparisons deterministic. The source commit object is
not available in this worktree; these exact strings come from the owner's task.
Text models receive separate shared canonical prompts from
`tools/functional/prompts.py`: a Russian title of 2–8 words, then a machine-readable
JSON object with exactly `title` (Russian text) and `tags` (two nonempty strings).
These are separate attempts, not a combined prompt. Structural acceptance checks
are recorded per response in `manifest.json` and HTML; a rejected response is
`failed` with `text_acceptance_failed`, with its local `.txt` retained for review.
Checks do not establish semantic quality or live provider compatibility.
Successful image runs produce two distinct PNG/JPEG/WebP files per selected model;
a denial/error produces a sanitized entry rather than a fabricated image. Image
container checks remain in place; they do not replace full pixel decoding.

For every run, `OUTPUT/report.html` is the graphical review and
`OUTPUT/manifest.json` is the machine-readable result list. Artifacts are named
`image-m1-p1-0.123s.png` / `text-m2-p1-0.456s.txt` (model/prompt indices and measured
elapsed time; extension follows validated image format). Entries include exact
local key, provider, upstream model, original prompt, elapsed seconds, result and
artifact filename. Timings vary; prompts/order remain deterministic. Results are
UTF-8; keep generated content local and out of git. After interruption or policy
failure, any existing HTML report explicitly stays incomplete. An initial policy
failure creates no output directory.

Each case has a 60-second soft threshold (reported as
`soft_time_limit_exceeded`) and a 120-second cooperative hard deadline across
verification and dispatch. HTTP/poll limits inside adapters remain unchanged.
Timeouts and provider errors are sanitized, and no retry/paid fallback occurs.
Cancellation cannot prove a remote asynchronous task was cancelled. A deadline
cannot preempt synchronous image validation or local filesystem writes.

Exit 0 requires all live cases saved and text acceptance checks passing; 1 means a case failed; 2 means blocked or
partial. Dry-run returns 0 with `live_test: not_run` and `planned` entries; it never
claims a live pass. All-skipped is blocked. Inspect individual entries even when
an invocation finishes. Currently all production billing guards still deny or
remain unverified: DB enable and credentials alone do not enable inference.

## Connected model trial matrix

These are integrated registry routes, **not claims of free/live availability**.
The exact remote IDs below are configuration snapshots, not fresh provider
verification. For each row, use the repeatable command template:

```bash
python3.13 -m tools.functional.generation --dry-run --model LOCAL_KEY --output /tmp/catruler-LOCAL_KEY-001
```

Substitute that row's exact local key; inspect
`/tmp/catruler-LOCAL_KEY-001/report.html` and `manifest.json`. For later authorized
live testing only, replace `--dry-run` with `--opt-in` and supply the row's env plus
the operator DB env. Every row expects two `planned` offline entries, and at most
two local artifacts after actual authorized successful generation. Offline policy
and response tests use mocks; no row has a confirmed live test in this follow-on.

| Local key | Exact configured model / route | Named credential env | Pool unit / scope | Free evidence and current live expectation |
|---|---|---|---|---|
| `or_gemma4_free` | `google/gemma-4-26b-a4b-it:free` | `OPEN_ROUTER_API_KEY` | requests / key-reported shared free daily pool | Explicit free variant; pricing/cap metadata required; zero-cap readiness unverified, blocked |
| `or_gemini` | `google/gemma-3-27b-it:free` | `OPEN_ROUTER_API_KEY` | requests / same OpenRouter pool | Same guard; seeded disabled |
| `or_mistral` | `mistralai/mistral-7b-instruct:free` | `OPEN_ROUTER_API_KEY` | requests / same OpenRouter pool | Same guard; seeded disabled |
| `hf_deepseek` | `deepseek-ai/DeepSeek-R1-0528` | `HUGGING_FACE_API_KEY` | UNKNOWN; credits are money, not free requests | No verified hard-zero boundary; seeded disabled |
| `hf_llama` | `meta-llama/Llama-3.1-8B-Instruct` | `HUGGING_FACE_API_KEY` | UNKNOWN | Same HF denial; seeded disabled |
| `hf_qwen` | `Qwen/Qwen2.5-72B-Instruct` | `HUGGING_FACE_API_KEY` | UNKNOWN | Same HF denial; seeded disabled |
| `hf_phi` | `microsoft/Phi-3.5-mini-instruct` | `HUGGING_FACE_API_KEY` | UNKNOWN | Same HF denial; seeded disabled |
| `pollen_flux` | `flux` | `POLLEN_API_KEY` | UNKNOWN; provider currency is not image count | No verified no-charge contract; seeded disabled |
| `pollen_flux_realism` | `flux-realism` | `POLLEN_API_KEY` | UNKNOWN | Alias and free billing unverified; seeded disabled |
| `pollen_turbo` | `turbo` | `POLLEN_API_KEY` | UNKNOWN | Alias is not proof of Z-Image Turbo; seeded disabled |
| `hf_sd_spaces` | label `stable-diffusion`; `needchat-img-model.hf.space/gradio_api/call/infer` | `HUGGING_FACE_API_KEY` | UNKNOWN; Space queue/compute differs from HF router | Third-party Space billing unverified; seeded disabled |
| `cf_flux_klein` | `@cf/black-forest-labs/flux-2-klein-4b` | `CLOUDFLARE_API_TOKEN`, `CLOUDFLARE_ACCOUNT_ID` | Neurons / account UTC day, shared across models | Free-plan allowance alone is not entitlement; explicit DB enable and verified no-spillover proof required, denied |
| `cf_flux_schnell` | `@cf/black-forest-labs/flux-1-schnell` | same Cloudflare env | Neurons / same account pool | Same denial; configured Base64 response contract mocked only |
| `cf_glm_flash` | `@cf/zai-org/glm-4.7-flash` | same Cloudflare env | Neurons / same account pool | Same denial; text response contract mocked only |
| `kandinsky_k6` | `k6-image-t2i` | `KANDINSKY_LAB_API_KEY` | UNKNOWN | Explicit DB enable required; free billing/status decoder unverified; no task creation |
| `zveno_gemma4` | `google/gemma-4-26b-a4b-it:free` | `ZVENOAI_API_KEY` | UNKNOWN; RUB balance is money | Suffix is not billing proof; explicit DB enable required, denied |

New env fields map directly to the existing registry provider configs; they have no
aliases or implicit dotenv source. Supplying them never changes the free guard.
Cloudflare account ID must satisfy the adapter's 32-hex validation when used.
No billing-read metadata credentials or discovery requests are added to the trial.

Candidates remain separate from this integrated list: Phoenix 1.0, OpenRouter
Gemma4 31B Free/GLM5.3 Free, canonical Pollinations Schnell/Z-Image Turbo aliases,
and FusionBrain compatibility are unverified and unselectable. The disabled
`fusionbrain_legacy` foundation descriptor is absent from production registry;
`--model fusionbrain_legacy` is rejected before effects. See
[provider foundation](../../docs/provider-foundation.md) for contract blockers and
inherited source references to revisit before any live trial.

## Quota and spend reporting

The trial never estimates spend for confirmed zero-price routes and never performs
an extra quota collection just to count/report those calls. Mandatory zero-cost
verification remains, including its provider-required metadata and 429/error
handling. `provider_status` and dispatch guard checks serve authorization, not
spend estimation. A free-price label alone cannot bypass them.

Normal HTML/manifests contain no quota counters, reset timestamps, raw provider
errors, keys, HTTP bodies or exception strings. Guard output uses the existing
public redaction; shared-counter-dependent states remain indistinguishable.
Only separately audited operator tools may expose pool observations; none feed
authorization. There is no inferred per-model balance or image count.

For metered Cloudflare Workers pools, the existing standalone
`python3.13 -m tools.workers_quota_estimate` reports UNKNOWN without evidence.
`--operator-report PATH` accepts only its documented fresh provider account daily
Neurons evidence and yields an advisory range, never entitlement. Workload spend
remains unavailable without credible comparable model/workload rates. Keep that
operator report restricted; `--redacted` removes counters. Existing operator quota
rules for other providers stay unchanged; absent credible input means UNKNOWN,
not an invented estimate. See [quota visibility](../../docs/quota-visibility.md)
and [foundation evidence](../../docs/provider-foundation.md).

## Free-only contract (verified against docs 2026-12-16)

- https://openrouter.ai/docs/api_reference/limits
- https://openrouter.ai/docs/api/api-reference/api-keys/get-current-api-key
- https://openrouter.ai/docs/guides/routing/model-variants/free

OpenRouter metadata checks require: exact trusted endpoint, explicit `:free` catalog
entry, all returned pricing components zero, and an API key whose reported USD
cap is exactly zero. No plugins, BYOK options, paid model fallback list or extra
configuration is sent. The daily request counter must be present and internally
consistent. Remaining is requests, never dollars. Reset is the documented next
UTC midnight. Metadata checks older than 10 seconds are rejected.
Authenticated `GET /generate/provider-status` lists all registered models using
one DB catalog read, independently of stored preferences. It creates no provider
clients and performs no metadata collection. Disabled models report
`model_disabled` / DENIED; enabled models remain unknown / UNKNOWN and ineligible,
with UNKNOWN restricted quota. Private live diagnostics use the operator report.

Live generation requires explicit `CATRULER_OPERATOR_DATABASE_URL` targeting the
intended policy DB (`postgresql+asyncpg`, host and database required). It never
falls back to Settings, DATABASE_URL or dotenv. It checks every exact model before
any provider I/O and rechecks before metadata and dispatch; disabled models or DB
errors abort safely. No alternative or paid model is substituted. Offline tests
inject mocked policy sessions; they do not connect to a DB.

The independent image blocker is lack of a verified billing boundary in the
current image integrations: Pollinations uses its own authenticated image endpoint
without a verified no-charge model/credential contract; HF Spaces calls a specific
third-party Space without an established hard spending barrier or billing contract.
Neither inherits OpenRouter guarantees. HF inference is likewise unsupported by
the free-only guard. These are unverified policies, not evidence that every image
request necessarily costs money. Free credits do not prove zero billing. Consequently every current image model is skipped. Adding support
requires documented contracts, a hard spending barrier and contract tests.
No provider credential or metadata requests were made during this implementation.
Counters are snapshots, not distributed reservations; concurrent consumers can
exhaust free requests after a check. The explicit free variant and zero key cap
remain required barriers. However,
the limits documentation does not explicitly guarantee that free inference works
with a zero key cap, and documents that negative account balance can reject free
models. Even otherwise valid metadata therefore yields `unknown` with reason
`zero_cap_live_readiness_unverified`, and dispatch stays blocked. No cap relaxation
or live readiness claim is inferred from free pricing or a synthetic test.
The separately selectable `or_gemma4_free` maps exactly to
`google/gemma-4-26b-a4b-it:free`, verified on its public model page:
https://openrouter.ai/google/gemma-4-26b-a4b-it:free . Existing defaults are unchanged.
Invalid stored selections return an explicit validation error; they are never
silently replaced or included in error/log text.

## VK

`python3.13 -m tools.functional.vk --opt-in-dedicated-group`

Inject CATRULER_VK_TEST_GROUP_ID (positive numeric dedicated group ID) and
CATRULER_VK_TEST_TOKEN (least-privilege wall-scoped token for that group).
The opt-in is the operator's assertion that this is a dedicated test resource;
it does not prove token scope or group isolation automatically. Never use a
production group. Registry adapter creates one text post, with no retry. A known
exact post ID from the matching VK group result is deleted in finally, then
wall.getById checks absence. A nonempty read must match both owner and post
identity; malformed/mismatched responses are unverified. HTTP failure after
wall.post begins is ambiguous and never retried. Unknown create outcome without an ID is reported as ambiguous; no guessing/deleting
other posts. Cleanup errors/unsupported reads are reported as unverified, never
success. Exit code is nonzero unless creation, deletion and absence are confirmed.
No real VK request was performed during implementation.

## Offline validation

Run independently of the integration test conftest and any real credentials:

```bash
export PYTHONPATH="$HOME/PycharmProjects/CatRuler_Reborn/.venv/lib/python3.13/site-packages:$PWD"
/usr/bin/python3.13 -m pytest -q offline_tests/test_text_routes.py --confcutdir=offline_tests
/usr/bin/python3.13 -m pytest -q offline_tests --confcutdir=offline_tests
/usr/bin/python3.13 -m pytest -q tests/offline_providers --confcutdir=tests/offline_providers
/usr/bin/python3.13 -m tools.functional.generation --dry-run --all --kind text --output /tmp/catruler-text-plan-001
```

The text suite checks all nine registry/config routes and fail-closed policy;
GLM direct/choices responses, malformed JSON, empty/reasoning-only output;
Gemma4 exact free IDs without fallback; timeout/429; structural acceptance and
text-only artifacts without image dispatch. Successful transport fixtures use a
test-only authorization policy, never a production billing bypass. Disabled DB
selections still abort the whole selection before metadata/output; paid or unknown
provider status yields per-prompt skipped entries. This patch changes neither
billing admission nor schema. The parent performs any bounded live trial separately.

Uses `tests.environment.configure_test_settings()` before collection, synthetic
values, fakes and httpx.MockTransport. The standalone conftest discards inherited
integration DB targets and forbids socket connections: no database, Redis,
provider, VK or dotenv access. This validates local behavior, not live API
compatibility, actual credential scope or billing guarantees.

Independent review, defensive security audit and full scope audit remain separate
acceptance steps; implementation tests do not establish those conclusions.

Metadata additionally requires HTTP Date within 10 seconds (at most 2 seconds
future skew), zero cache Age, and the same UTC calendar date as the local clock.
Missing/unparseable freshness evidence is blocked. Correct system time is required.



### Один кот, семь стилей (план сравнения)

```bash
python -m tools.functional.cat_styles --model cf_flux_klein --cat Мурзик \
  --role самурай --seed gallery-v1 --output /tmp/catruler-klein-gallery
```

Команда по умолчанию не обращается к API, БД или соцсетям. Для нового
прогона укажите новую директорию: готовые результаты не перезаписываются.
В `manifest.json` и `report.html` сохраняются модель, seed, семь подписей
«кот · стиль» и полные промпты, без выдуманных изображений и длительностей.
Те же имя, роль и seed дают те же промпты для другой модели.

Семь художественных стилей взяты из штатного каталога Reborn. Его варианты
восходят к [каталогу первого CatRuler](https://github.com/Babuuum/CatRuler/blob/213e3469755733c585177af080e20ef184e849ad/prompts.py). «Под сакурой»
остаётся в планировщике постов, но здесь это фон, а не художественный стиль.
Она исключена из сравнения и не заменяется новым стилем. Шаблон
промпта общий с планировщиком, его прежняя выдача не меняется.

`--opt-in` пока формирует отчёт со статусом `live_blocked` и кодом 2:
в текущем проекте нет механизма, гарантирующего нулевую стоимость всего
пакета из семи вызовов. Успешный разовый запрос, оценка квоты или включение
модели в БД этого не заменяют. Генерация и скачивание результата в этом
режиме ещё не выполняются, рабочая очередь и публикация не затрагиваются.

### Повторы транспорта генерации

Начальный вызов генерации повторяется только после однозначного таймаута
получения соединения из пула или установки соединения (HTTPX `PoolTimeout` /
`ConnectTimeout`). Перед повтором модели повторно проверяется действующая
политика выбора модели и бесплатной генерации. Ошибки API, неопределённый ответ, ошибки TLS,
записи или чтения не запускают новый запрос генерации. Внутренние метрики
такие доказанные сбои до отправки не учитывают как попытки у провайдера.

После приёма Gradio-задачи временный сбой чтения позволяет открыть только
тот же URL результата с прежним ID; новый POST не создаётся. Если состояние
уже не доступно по этому ID или API вернул ошибку, повтор генерации не
выполняется. Возможность дочитать конкретный SSE-результат зависит от Space.
[Gradio документирует](https://gradio.app/main/guides/querying-gradio-apps-with-curl)
отдельный GET результата по event ID, но не гарантирует его воспроизведение
после обрыва.

Лестница — максимум пять попыток с потолками **5 → 10 → 30 → 120 → 600 с**,
без дополнительной задержки между ними. Каждый потолок обрезается общим
оставшимся временем. Обычный код генерации сохраняет бюджет 30 секунд
(внешние дедлайны остаются в силе). Для одного явно выбранного провайдера
локально есть `--opt-in --long-retries --model <ключ>`: общий потолок
765 секунд на случай, поэтому финальная попытка может получить до 600
секунд. Опция не отменяет проверку разрешения, тарифа и доступности модели;
она не применяется к VK, публикации или боевому расписанию. Полученный
результат не становится таймаутом из-за локального журнала: запись метрик
выполняется отдельно после сетевого дедлайна и остаётся best effort при
остановке процесса или отмене запроса вызывающей стороной.
