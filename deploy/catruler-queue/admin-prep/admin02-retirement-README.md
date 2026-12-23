# Admin02 cbf phase-order incident retirement

**Not a general recovery interface.** This is an additive migration after the
existing e29 unstarted-retirement migration. The old e29 proof, functions,
admissions and retirement rows remain unchanged. The new reason is
`admin_prep_phase_order_missed`; it cannot classify an arbitrary missed slot.

The pinned source is cbf666ad37821602360bf0730a3e8632ee8a6a7b (installed
local OCI sha256:f7600f24f7d5b24676dc6e53a8f3829847db70722c13e5acc2c36b208d2dce92).
Runtime._once enters with a false prepare_started proof and resolves the
provider role before prep_worker calls prep_fence. That release's authority
requires the true proof before Billing, and the worker cannot flip its fence
until after preflight. The deterministic order prevents generation and VK
dispatch via that registered path before the durable fence. The generic
not_admitted historical status does **not** establish the exact thrown error
or historical child process absence or Billing GET absence. Those are unknown.

Required evidence from authorized separate operator and independent checker:
retained exact installed source+OCI/config and pinned runtime/resolver/worker/
supervisor/admin proof SQL hashes, old protected plan/occurrence and committed
claim/owner/lease, exact marker bytes/digest/receipt, chronological
scheduled/start/claim/marker/not_admitted/marker_repeat/lease/due/deadline/
audit/manager stop observations, independent immutable DB and event proof,
boot/invocation/entrypoint/unit scope, current quiescence and roles/topology.
The DB independently demands exactly scheduled -> preparing -> missed with
the bound timestamps, both started flags false, no caption/frames/gen or
diagnostics/fixture/VK intents/runs/items/accept/post, exact scope and no
successor. Check the source causal proof against the exact preserved code,
not an inferred status or current marker alone. Missing/contradictory
historical evidence blocks the operation. Attestation SHA is a commitment
to external reviewed protected evidence, not proof inferred from a hash.

Only after independent preflight and verified backup+restore, apply the new
`admin02-retirement.sql` as the same distinct existing trusted DBA/object
owner. It creates private append-only tables and adds one narrow valid-view
projection without changing the prior public view owner/ACL/output columns.
No new role, broad grant, or changes to old records or ordinary budget.
The DBA stage API is owner only; worker and PUBLIC cannot execute either side.
Queue admin alone consumes the exact staged attestation atomically. Stage
and archive require a fresh current quiescence interval of at most five
minutes, while the parent holds the verified effect fence and independently
establishes stopped process/cgroup, no inflight child/marker ambiguity, and
exclusive gate. Never clear a latch or restart old work to obtain proof.

Seal one bounded root-owned single-link mode 0600 exact plan, attestation
and topology descriptor. Attestation keyset is the closed schema in
`tools.catruler_queue_retire_admin02`; hashes refer to independently verified
evidence, `dba_identity_sha` is SHA-256 of canonical compact ASCII JSON of the
exact validated topology descriptor (sorted keys, no whitespace). The
attestation binds the original marker hash separately from its receipt
hash. Stage once with the fixed local DBA adapter:
```
python -s -B -m tools.catruler_queue_admin02_dba_local --plan-fd 3 --attestation-fd 6 --topology-fd 7
```
No remote SQL fallback. Positive commit status still requires exact
independent digest/tuple/TTL readback before queue admin consumes:
```
python -s -B -m tools.catruler_queue_retire_admin02 retire-admin02-missed --plan-fd 3 --admin-fd 4 --attestation-fd 6
```
Password FD (if used by the protected admin descriptor) must be distinct.
On ambiguous stage/commit the adapters make at most one exact read-only
reconciliation after bounded cleanup; unknown/missing evidence is not a
license to retry, re-stage, delete, reset budget or start another slot.
Check exact valid archive, disabled arm, unchanged history, and no new
effects independently before archiving the old envelope. Never replay it.
Empty-only revert preserves all older e29 rows and rejects new admission or
retirement evidence (even expired). It locks admission, retired_control, and
retirement exclusively before checking emptiness, in a fresh standalone
transaction with READ COMMITTED explicitly set before any query; an incompatible
already-snapshotted transaction must fail. Concurrent writes either
commit before the check or wait. Lock timeout aborts the transaction.

Owned synthetic tests only:
```
pytest offline_tests/test_admin02_attestation.py
bash offline_tests/run_publication_f6_pg.sh --admin02-retirement-durable
bash offline_tests/run_publication_f6_pg.sh --dba-admin02-retirement-local-durable
```
