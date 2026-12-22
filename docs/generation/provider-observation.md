# Provider-expansion observation

Source basis: canonical provider-expansion `72ca119b2bca1ee99203624e5ef67bb994c3103b`,
tree `8f44d80131c6a7dab873fff807c52fd082289797`. A source-equivalent local checkout
is not evidence of its Git commit identity or deployed OCI identity.

The shared closed event envelope has a bounded, process-local buffer. An explicit
trusted caller constructs a scoped Observer with internal identity and verified
release SHA; installed OCI is nullable and not derived from source. Correlation is
per process and monotonic elapsed time is not comparable across process sessions.
Encoding accepts known enums, opaque typed UUIDs, bounded numeric values and fixed
trace fields only. Raw HTTP data, account keys, provider IDs, prompts, hashes of
prompts or data, and image bytes are not inputs to the encoder. Unknown values
are omitted or rejected; they do not mutate a previous observation.

The actual transport handler records entry and headers without reading request
contents. This is not proof of TCP delivery, provider acceptance, model execution,
billing or publication. Fully read bodies, parsing, durable commit ACKs and
authoritative pre-existing receipts are distinct. A state may be unknown after an
actual handler entry; telemetry is never permission to replay. Exact fixture
transport is identified as synthetic, approved HTTP transport composition may
be tagged real, and deliberate pre-wire denial records no handler. Unknown
transport modes are not promoted to real.

No observer is required for operation. The bounded in-memory queue has no writer,
background task, callback, network, await or database transaction in the emission
path. If full it preserves existing events and exposes a gap count on drain.
If missing, restarted or not drained, absence of an event proves nothing.
Existing durable generation holds and receipt records remain authoritative.
This branch does not yet configure production drain or journal storage.

The provider-local adapters cover the existing experimental ModelScope and GigaChat
PERS endpoints. Normal user API defaults, account policy, free caps, real ranked
prewire denial and unresolved-attempt behavior have not changed. The accompanying
manifest enumerates both this provider slice and inherited branch paths; use only
independent per-scenario evidence for coverage. No promise of inherited queue
instrumentation, paid tariff entitlement, real traffic, deployed OCI digest,
live wall success or 9/9 test is made. Do not merge this product line with the
pilot to port the common codec.

## Applicability freeze

Independently reviewed scope manifest SHA-256:
`ab1b505678ccfb7b7e62d8921a6e42d0f81035b3801ec3d1b0db8a9009906b1f`.
The frozen TSV retains its pre-test labels to preserve the reviewed bytes:
review accepted the 40 `NA_PROPOSED` entries as exact-branch N/A only with
the named route/applicability rationale. The denominator is 208 of 248
unique scenarios, including 205 critical. At least 188 total and all 205
critical require independent positive evidence. `NOT_RUN`, failure,
skips and xfails are never evidence. Outcome receipts must remain separate
from the inventory so their evidence can be checked against the exact
candidate tree without silently changing the denominator.
