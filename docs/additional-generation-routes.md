# Additional generation routes (registered, inference denied)

- **Gemini 3.1 Flash-Lite**: [model ID](https://aistudio.google.com/docs/models/gemini-3.1-flash-lite)
  and [generateContent REST](https://aistudio.google.com/api-reference/generate-content).
  Text input/output only; API key goes in a header.
- **GigaChat-2**: [REST/OAuth and scopes](https://developers.sber.ru/docs/ru/gigachat/api/reference/rest/gigachat-api),
  [30-minute token](https://developers.sber.ru/docs/ru/gigachat/api/reference/rest/post-token)
  and [documented model IDs](https://developers.sber.ru/docs/ru/gigachat/guides/selecting-a-model).
  Supply the provider's pre-encoded authorization key and explicit scope. The
  adapter exchanges the key once per authorized invocation, validates expiry,
  and sends only the in-memory bearer token to chat completions. No cache or
  retries. TLS verification stays on; verify the host trust chain before any
  separately authorized end-to-end rollout.
- **Legacy FusionBrain** (not Kandinsky Lab): the [official MCP repository](https://github.com/ai-forever/mcp_kandinsky)
  refers to FusionBrain and its separate API key/secret pair. The [linked API
  reference](https://fusionbrain.ai/docs/doc/api-dokumentaciya/) was not
  accessible in this verification. Do not assume the candidate legacy
  X-Key/X-Secret and pipeline/run/status contract is still current. The stub
  cannot make a request: confirm the canonical REST schema, including the
  terminal status/result format, before implementing the adapter.

The known-model catalog has 11 text and seven image selections. The two
new keys are:

| Local key | Model | Server settings (optional, unset by default) |
|---|---|---|
| `google_gemini_flash_lite` | `gemini-3.1-flash-lite` | `GEMINI_API_KEY` |
| `gigachat_2` | `GigaChat-2` | `GIGACHAT_AUTH_KEY`, `GIGACHAT_OAUTH_SCOPE` |

The Gemini key is separate from the historical OpenRouter Gemma alias
`or_gemini`. GigaChat has no implicit OAuth scope or bearer-token fallback.
The credential settings are excluded from settings dumps and repr. The helper
functions accept an injected policy and test transport solely for offline
mocking in this integration; the runtime registry intentionally injects
neither and has a separate unconditional free-only denial. No credentials,
allow flags, reports, plans, quota estimates, DB state or request input can
authorize either runtime route.

Both routes require an affirmative DB override merely to be selectable. A
missing override is denied before or after migrations and needs no seed.
Even an enabled DB row returns `no_verified_zero_cost_policy` before any
provider client, metadata, OAuth or inference. FusionBrain is not selectable.

No provider access, account eligibility, live free quota, model availability,
TLS trust chain or billing behavior was verified. No social posting or
production DB operations were performed.

The standalone `offline_tests/additional_generation_routes` exercises both
REST adapters with mock transport; the other offline tests cover the original
nine text model scenarios, new DB and runtime gates, schema and dry-run plans.
From the checkout run `python -B -m pytest -q -p no:cacheprovider offline_tests`
with the project dependencies and a clean inherited environment.
