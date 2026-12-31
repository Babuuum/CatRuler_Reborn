# Dormant selective port

Source: provider experiment commit `856b3eaa4878dac16f5d697b79ea2857ab00adef`
(tree `854d0a148b16ecf9636f3b11aee8d867196f65dc`). The native release remains
the authority for normal caption fallback, generation and publication. This
port deliberately does not enable any model, account, profile, boot migration,
assignment, persistent observation sidecar or remote request.

The private PERS experiment uses its own observed bounded POST seam, rather
than changing the native public text adapter. The ModelScope ranked method is
explicit-only; its default-disabled and synthetic ACK contract remain intact.
Actual provider readiness, real terminal/ACK contract and public rights are
not established by offline tests.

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
- Historical unranked ModelScope candidate notes: Z-Image Turbo and Qwen Image;
  Qwen 2.1 Turbo was research, Ideogram FP8 private/noncommercial only. The
  dormant ranked profile below has the fixed Qwen → Qwen Turbo → Z-Image order;
  none is selected in the normal profile. Hosted/public output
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

Offline verification from repository root: `PYTHONPATH=. python -B offline_tests/modelscope_test_guard.py --offline`. The guard forbids socket connections and DNS; the exact four file census is required.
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

Verification: `bash offline_tests/run_modelscope_durable_pg.sh`
uses an already cached, pinned rootless PG16.13 image, a fresh disposable loopback-only database and random fixture credentials; tests never contact provider infrastructure. Run it serially with other PG fixtures. This independent selector does not alter the native F6 runner.

### Private ranked image profile (off by default)

The trusted queue may explicitly supply a sealed `Dispatch` and an enabled
`RankedModelScope` to `PostGenerator.generate_ranked_images`. Public model
strings and the normal image/text generator do not select it. Deploy
`deploy/modelscope-durable/ranked.sql` as an additive migration after the
existing schema; it grants no access. There is no production profile wiring,
lease issuance, role grant, queue timing change, or publication authorization.
The trusted scheduler seals an operation plus the 12 exact assignments
(frame 0–3, rank 0–2) before invocation, with the original prompt bytes,
account, hold window, owner, epoch and deadline bound; no new assignments are
created by workers. Existing single-model jobs are not retroactively enrolled.

The immutable order is `Qwen/Qwen-Image`, `Qwen/Qwen-Image-2.1-Turbo`, then
`Tongyi-MAI/Z-Image-Turbo`. Admission requires current private rights and a
verified zero-charge hard stop at each phase, plus the same account→model
durable budget debit for each attempted rank. Only a recorded no-wire denial,
an independently authoritative exact known-task failure, or a definitively invalid
or duplicate complete artifact allows the next rank. A terminal failure attestation
is implemented only for exact synthetic `MockTransport` fixtures; real ModelScope
`FAILED` has no verified terminal proof contract and remains unresolved. Every
status must identify the exact task and model without ambiguous or contradictory
fields. Ranked status and downloads require HTTP 200, one supported explicit
Content-Length matching the full body and no range or ambiguous framing. A
partial response, truncation or unsupported framing is unresolved, never an
invalid-artifact entitlement to another submission. Unknown/late responses are
never a fallback signal.
Known accepted task status is read-only recovery, never a repeated POST.
Exactly four ordered, distinct decoded pixel identities are needed before
the generator returns a ready bundle. Invalid PNG/JPEG/WebP, multiframe and
over-limit bytes are rejected; only synthetic explicitly supplied fixture
placeholder digests are filtered, not subjective content. CDN is fixed to
the approved HTTPS origin, with no proxy, redirects or bearer there.

Earlier private baseline: 31/32 images downloaded; one Qwen Image 2.1 Turbo
job returned FAILED. Ideogram is excluded by owner preference, not an
objective quality verdict. No success on the public wall is asserted. Qwen's
observed 26–424 s is incompatible with a 120 s total preparation budget;
actual production activation needs an independently approved horizon,
current egress evidence, rights and free-only hard stop. Rollback disables
the profile and leaves rank, job, hold and winner evidence intact.

Ranked production submission is also blocked before any POST: there is no
verified authoritative ModelScope async submit-ACK contract yet. Neither the
[first-party API overview](https://www.modelscope.ai/docs/model-service/API-Inference/intro)
nor model cards were available as readable documentation proving complete ACK
framing, exact payload binding and terminal guarantees; examples alone are not
a contract. The exact offline ACK attestation is allowed only with an explicit
test flag and the exact in-memory HTTPX MockTransport. It expects HTTP 200,
complete framing and a canonical JSON response bound to the exact model and
request digest. An ambiguous ACK leaves the charged attempt in dispatching
state with no accepted task and authorizes neither a GET nor another POST.
Actual ranked traffic requires a separate reviewed real-contract admission seam;
turning the private profile on does not enable real submission.
