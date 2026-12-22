# Optional provider observation persistence (isolated candidate)

This additive schema is not an Alembic migration and is not installed or
started by CatRuler. It is not a dispatch source. Run only on an approved
exact database under the dedicated schema owner. Source, OCI and opaque
epoch/scope are independently verified and sealed as deployment values;
the writer role cannot create or change scopes. A missing OCI is not a
real runtime attestation. Do not equate transport handler entry with
delivery or provider success.

After approval, pre-existing dedicated login roles (distinct writer,
observer and retention operator; no cross-membership or database/namespace
ownership) may be granted USAGE solely on this namespace. Grant writer
EXECUTE ONLY on the exact `offer` function, observer SELECT ONLY on the
security-barrier `operator_entries` view, and retention operator EXECUTE
ONLY on the `trim(uuid,integer)` function. Do not grant roles to PUBLIC,
HBA-wide aliases, bind the telemetry writer to the application role, or
grant these logins any authority-table access. Scope binding also checks
the actual login (`session_user`), not SET ROLE or caller-provided identity.
The schema creates neither login roles nor grants for any deployment.
Check inherited and column ACLs, ownership and any default privileges on
the target before changing grants. Production remains inactive.

Use an independent, one-connection sidecar pool from `Store.open` with
hidden parameters and disabled echo. The explicit owner takes bounded
snapshots from the local Channel and submits to the sidecar Lane; never
await Lane inside a domain call or its transaction. The SQL function
locks only its telemetry scope row. A failed, absent or congested lane
must not change domain behavior. The lane has one in-flight bounded
batch, a minimum delay and at most one retry of the same stable envelope;
an unknown result is not a domain replay permission. Scoped row and
watermark limits stop unbounded history and do not widen budgets.
The unknown gap count means missing visibility, never a count of
absent requests. A permanent sink loss can lose even the gap indicator.
Monotonic elapsed time belongs to a single source session; cross-session
durations must remain unavailable. Database receive time is independent
from the reported clock and alone governs telemetry pruning.

Revert explicitly drops these objects in dependency order with RESTRICT
and is transactional. A dependency from elsewhere fails closed. Revoke
and stop the telemetry lane first and keep any required redacted evidence
before an approved revert. The seven-day, 64-row pruning function
touches only optional telemetry entries. Its watermarks survive pruning,
preventing a late replay from recreating a previously retired record.
This schema contains no authoritative projections yet; provider and
publication ledger evidence remains separate, read-only work.

A channel explicitly intended for this sidecar has an immutable opaque
`StorageScope` at trusted construction. Existing unbound channels remain
ephemeral. The lane matches target, epoch, release and OCI before draining
and the writer checks the same source identity before opening SQL; a
different lane cannot consume or re-label that buffer.

## Optional runtime projection and lifecycle layer

`runtime-projection.sql` expects both authority schemas and the base telemetry
schema. It extends only the telemetry stage/reason checks and adds read-only,
role-filtered projections plus owner-only binding tables. No read is used as
authorization to dispatch. Grant only the new view SELECTs to an exact checked
observer; do not grant SELECT on binding, authority or receipt tables. Configure
an exact opaque scope/epoch and occurrence in the protected composition, never
route it from an HTTP parameter. Current appointment authority requires exact
present epoch; a row without an epoch has no exact typed fact, and historical
`event` has no epoch and is intentionally not exposed as such. Generation rows
have no intrinsic epoch and are excluded; their compatibility view is
empty by design, not proof of no generation. Receipt presence is not
a publication proof; independent confirmation is only the corresponding exact
ledger state. Projections exclude payload/body, token, IDs from external
providers, caption/prompt/image digests, and plan hashes.

The optional synchronous lifecycle context is scoped by opaque occurrence,
expected target and already-validated fingerprint. It sends no SQL, network,
background work or waits; persistence remains the separate explicit lane. The
existing child stdout contains only its original protocol. Parsed stdout is
not an authoritative receipt. Lease failures, ambiguous worker outcomes and
missing sink evidence cannot assert no wire or publication success. Default
scheduler, CLI and resolver composition does not pass this capability.
Runtime usage still needs independently approved protected scope provisioning
and an out-of-band collector; no deployment activation is in this increment.

Run the paired `runtime-projection-revert.sql` first when removing this layer.
It refuses to remove a dependent object or narrow checks over exclusively
new-stage history; retain evidence and let normal authorized pruning occur
before retrying a downgrade. Never delete domain data to make a revert pass.

### Optional Cloudflare stages

Apply `cloudflare-stages.sql` after the runtime projection; it widens only the closed route, model and
telemetry stage allowlists. Its inverse is fail-closed when rows with these stages
exist and never deletes evidence. This change adds no grants and enables no sink.

The queue's existing claim owner correlates each caption/image intent and durable
item result; zero-based observation frames map to the four planned images.
Cloudflare middleware logs handler entry only below the current gate on the
selected transport, not network delivery. Headers, completed bounded stream,
provider parse, local item validation and acknowledged DB write are separate
facts. A recognised quota response is the existing 429/3036 classification,
not proof of spend or an independently inspected quota. A malformed response,
interrupted stream, missing evidence or a transport with unknown composition
cannot supply successful provider or billing confirmation.

The supervisor's local Billing once marker is not a request, nor a Free proof.
Subscriptions GET is below the existing admission and credential boundary; cache
decisions issue no new request. An accepted empty canonical envelope and a usable
time-bound proof are distinct. These events do not turn preflight into billing
access and do not relax current plan/lease checks. Optional scope remains
process-local; the parent and child do not pass an observer or its data through
the strict status output. No live provider, billing or public release check is
implied by synthetic evidence.

The explicitly invoked `--provider-observation-cf-migration` fixture uses one
isolated owned PostgreSQL container and does not change the default CI trigger.
Its populated synthetic controls check both compatible rollback and refusal to
downgrade while incompatible new evidence exists. CF caption and image routes
require their exact paired models, and Billing requires a null model. Earlier
route/model combinations are unchanged.

### Optional VK stages

Apply `vk-stages.sql` after the Cloudflare extension. Only telemetry route/stage
checks and the null-model rule for the VK route change. Reverting while new
records are incompatible fails without deletion. Existing credentials, role
checks, temporary destinations and publication/confirmation rules are unchanged.

`handler_entered` is scoped to the selected positively attributed delegate, not
an adapter wrapper or delivery. Photo pre-verification drains a bounded typed
thread-local receipt only when the existing await returns; a cancelled/no-return
probe does not become an effect or proof. Grant, temporary upload, save, wall
mutation and semantic reconciliation read are distinct (all HTTP POST).
A confirmed local intent, returned upload, bounded body, qualified provider
result, matched independent read, and acknowledged PG transaction are separate.
No credentials, capability URLs, external IDs, hashes, refs, text or error
messages are copied to these observations. Missing observations do not prove
absence of wire. Neither sample-based QA nor optional forwarding grants access.

The separate owned fixture `--provider-observation-vk-migration` verifies this
extension to the optional sidecar. VK-exclusive stages require the VK route;
VK's shared claim and handoff remain valid. VK stores no model label. This
mode does not change automatic CI triggers or existing fixture selectors.
