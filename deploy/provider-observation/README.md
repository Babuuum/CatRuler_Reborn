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
