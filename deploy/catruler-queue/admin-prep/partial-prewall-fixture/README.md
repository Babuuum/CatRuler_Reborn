# Incident-specific partial pre-wall retirement: fbbfa56d

This directory contains a **synthetic test fixture only**, never a migration
entry point. The additive product SQL is `../partial-prewall-retirement.sql`.
The original R2/R3 SQL here reconstructs historical fixture state; never rerun
those historical migrations against a real database.

Run explicitly as a non-root user with local rootless Podman and the pinned
PG16.13 image already present. No pull, no IP networking, no real providers,
no production data, no production credentials:

`python3 deploy/catruler-queue/admin-prep/partial-prewall-fixture/run_fixture.py --combined-v4`

Without the flag, it tests B alone. The fixture uses fabricated caption bytes,
photo references, owners, attempts, leases, and a distinct runtime UUID. It
substitutes only caption SHA, event IDs, runtime header and full capsule
digests in fixture SQL; the unmodified product SQL is independently
evaluated then rolled back to check the complete catalog delta oracle.

## Required production controller (not authorized or provided by this fixture)

1. Fresh current actual source proof: exact protected unit/invocation/failed
   stopped status, new native and prior archived witness, roles and route,
   full catalog/rows/sequence/caps/events and all nine valid historic tuples;
   exact incident owner, attempt, leases, saved reference and three diagnostic
   capsule hashes. Runtime diagnostic UUID is writer-sealed and independent of
   systemd InvocationID; bind the actual shared runtime header digest and
   all full capsule digests. Capture only typed facts and digest evidence. No inference.
2. One fresh independently recovery-verified backup of the *current* partial
   incident after final candidate approval. Reuse earlier backups only as
   history, not as evidence of this new state. Freeze source scope and backup
   receipt with actual distinct owner/checker approval and expiration.
3. Continuous original effect-lock and exclusive source custody, no unscoped
   clients; precheck exact source, stopped state, immutable current history,
   role and scope each stage. Execute one bound transaction per stage only.
   Durable O_EXCL dispatch marker before sending; fsync marker and parent.
4. DDL as authenticated DBA, exact unmodified product bytes framed in one
   transaction: compare complete expected normalized catalog delta, old
   view ownership and ACL, old9 witnesses unchanged and all previous
   rows/sequence unchanged; two new empty relations. No commit on mismatch.
5. Admission as authenticated DBA, one exact private admission, all other
   rows/sequence unchanged. Archive as separate authenticated incumbent
   queue_admin; only reviewed minimal definer calls and valid-view SELECT;
   scoped confirm in same transaction, full DBA independent pre/post
   projections while exclusive custody remains held. Verify old9 exact,
   new single witness, one false arm, same unknown appointment and same saved
   reference, no successor, no dispatch or wall intent.
6. If any stage ambiguous, stop; at most one independent read-only
   reconciliation and preserve its result. Never replay a dispatched stage,
   infer no external upload, delete saved resources or change caps. No service
   start, new post, permission changes outside exact DDL, or automatic replay.
7. Only separately verified continuation may apply the V4 diagnostic schema
   transition; only separately approved release may exchange native artifacts.
   Neither this fixture nor the migration SQL authorizes production work.

The actual live controller remains disabled/unbound until exact current
source and backup receipts exist. This is a rollback/recovery contract,
not production authority.
