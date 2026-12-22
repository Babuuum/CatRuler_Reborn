# Provider experiments: isolated, private, disabled by default

This branch does not alter provider ranking, environment settings, credentials,
the pilot, or any publication flow. Only a trusted server caller may compose
these explicitly selected experiments. No composition is enabled by this change.

- GigaChat PERS only: Lite `GigaChat-2` (250M), Pro `GigaChat-2-Pro` (40M),
  Max `GigaChat-2-Max` (25M), Ultra `GigaChat-3-Ultra` (50M). These are
  documented bucket metadata, **not** balance, rights, or no-billing proof.
  There is no B2B/CORP or paid fallback. The account-level stream is locally
  exclusive and still requires an authoritative lease across processes. PERS
  public publication rights are unconfirmed and the adapter refuses public use.
- Inject only an independently installed and verified app-specific official CA
  path via trusted composition. The adapter opens an isolated TLS context with
  hostname verification; it does not change global trust or fall back to it.
  The file must contain one protected, stable PEM certificate whose DER SHA-256
  equals the approved fingerprint; the TLS context loads the verified bytes,
  not a second read of the path.
- ModelScope: Z-Image Turbo first candidate, Qwen Image second; Qwen 2.1 Turbo
  is research, Ideogram FP8 is private/noncommercial only. Hosted/public output
  rights and authoritative no-cost limits are not proven for any listed route.
  Without exact identity/model rights, verified free hard-stop, live lease and
  explicit approval, there is no request even in private mode.
- The ModelScope adapter can resume only a matching task ID obtained from an
  authoritative protected ACK record. One fixed bearer-authenticated status
  lookup, then optionally a credential-free HTTPS image fetch to an explicitly
  permitted exact hostname. No default CDN allowlist, no redirects, no secrets
  forwarded, bounded bytes and total time. The signed URL is never returned.
- New submission is unavailable: the intended official contract is
  `POST /v1/images/generations` with `X-ModelScope-Async-Mode:true`. A separate
  approved persistent submit-intent/ACK implementation must prove post-effect
  response loss cannot auto-resubmit. Do not retry unknown submissions or
  invent task IDs. Poll a known task only; pending is not failure or success.

Offline verification: `pytest offline_tests/additional_generation_routes`.
These tests use synthetic authorizations and transports, not provider traffic.

## Durable-submit experiment increment

The empty additive PostgreSQL contract is
`deploy/modelscope-durable/schema.sql`. It is not applied on boot or by the
pilot. No grants, accounts, job assignments, budget windows or network policy
are populated by this increment. Protect schema ownership and provision only
an isolated, independently reviewed private experiment role and its sealed
assignments; never populate if authoritative free hard-stop, scoped budget,
rights or safe egress is unavailable.

The explicit `modelscope_submit.submit_once` requires trusted exact assignment
and account/model/window admission. The older compatibility `modelscope_submit`
entry in `expansion.py` remains disabled. The original slot cannot be changed:
the SQL key and sealed payload fingerprint protect against rebinding. Account
and exact-model counters consume separate allowances in one transaction with the intent; account row locks first before a one-time handoff
commit. Return a status only; never output a task ID, secrets or signed URL.
Indeterminate reserve/handoff ACK is no-wire. No automatic replay or refund
after timeout, unknown ACK, or expiry. One successful parsed receipt is stored;
known-task resume looks it up against the original scope. Receipt-read errors
do not dispatch or invent a task. A later policy/approval is separate from
the schema existing.

Verification: `bash offline_tests/run_publication_f6_pg.sh --modelscope-durable`
uses a cached fresh rootless PG16; tests never contact provider infrastructure.
