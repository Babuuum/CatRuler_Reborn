# Pilot observation A/B: inert optional projection

This is not a switch for the publisher. No service, worker, supervisor, deploy,
provider, child-status FD, Billing marker, or database lease path uses this
module. No grants, credentials, migration or processes are installed by a
repository checkout. Later producer work is independently gated against each
actual pilot scenario; A/B does not establish any coverage or publish readiness.

Reviewed inventory `docs/generation/pilot-observation-scenarios.tsv` SHA-256
`5603c59bbe3cc98af5b365e446a79456d8c8377812a69c696f3eeb48814c4001` is frozen:
111 scenarios, 108 critical, all `NOT_RUN`. Do not change the denominator
or treat A/B foundation checks as evidence for those producer scenarios.

Sources: pilot `a4b6a20a17cae7601be064ca684a7612c9116a20` tree
`0c396f9a45480fa3096724b076fd0a08c9f6e4b8`. Selective codec design from
`f293cd8692163e22f386d3f28ab1938ffd522d93`, source-bound optional lane/SQL
mechanism from `3d65075f5bed3e5537ccd5c7250ed2456c237677`. No provider-branch
routes, native calls, provider fixture tests, runner changes, or merges are
imported. Future stages use the existing pilot authority and never treat OBS as
a receipt of a real effect, confirmed publication or permission to replay.

## Separation and scope

The producer-side codec accepts only typed enums, opaque internal IDs, bounded
rank/frame, exact source fingerprint, optional HTTP status only for actual
observed headers, capture UTC, and process-local elapsed. Raw HTTP data, errors,
credentials, URLs, absolute paths, account/group/post IDs, and prompts are never
inputs. Caption rank (0–2) and image ordinal (1–4) are separate; the same item
does not have both. Unsupported source identity or mode is unknown, never
"inferred real." A verified source commit is not an installed OCI; real mode
requires affirmative installed evidence and separately allowed sink scope.

A trusted owner supplies a separate opaque scope ID and epoch outside publication
authority; one enabled epoch per scope is enforced in this optional schema.
Existing current publication relation evidence remains a future **producer**
precondition at the existing commit/preflight boundary; the optional writer
does not read or grant access to authoritative tables. Missing/conflicting
identity leaves this path unavailable and cannot affect delivery. Capture
compares source scope/epoch and release/OCI before drain; mismatched channels
remain undrained. The caller must not run a sink inside an authoritative
transaction nor await the sink on a provider or publication deadline.

## Optional SQL and roles (not installed here)

A separately authorized database administrator applies `schema.sql` as a
dedicated non-login owner on an approved target. Administrative scope rows are
disabled by default. Use three distinct scoped roles, no PUBLIC/implicit grant
or inheritance into their identities, and do not repurpose the publication
roles. If explicitly approved, grant schema usage to those three, EXECUTE on
the exact `offer` signature to the writer, SELECT on
`pilot_observation.operator_entries` to the reader, and EXECUTE on
`pilot_observation.trim(uuid,integer)` only to the pruner. Do not grant direct
access to scope/entry/watermark or general UPDATE/DELETE. The bound writer and
reader checks use actual `session_user`; identity is not inferred from a
caller-set role. The optional schema adds no FK/trigger/role to pilot data.
Rollback uses `revert.sql` with RESTRICT; an external dependency must block it.

## Availability and retention

Capture is bounded memory only, without tasks, IO or waits. A separate owner
may explicitly perform a bounded flush via a separate bounded pool. Timeout,
cancellation, sink loss or ACK ambiguity do not affect domain behavior. Retrying
a telemetry batch reuses the same IDs and does not retry an app operation.
Availability and bounded retention gaps are visible when known; on crash or
no sink absence of data proves nothing. Successful trim does not erase the
per-session watermark. Time intervals are comparable only within one process
session; SQL arrival time supports optional retention, never domain timing.

## Isolated verification only

`bash offline_tests/run_publication_f6_pg.sh --pilot-observation-durable` is a
new opt-in seven-case owned PG16 lane; the existing ordinary CI jobs do not
invoke it in this foundation slice. It accepts neither an ambient DSN nor
a production role. No runtime starts as part of this observational test.
