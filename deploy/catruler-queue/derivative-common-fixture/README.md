# Derivative D2-COMMON (synthetic only)

This is the separate second, common admission layer after exact inert metadata
phase one (local parent commit `400790ad578970c57cbedb909fdb715b377aebc3`).
It is not a deployment migration, a production recovery procedure, a new
service, or a release candidate for the existing incident. No API, CLI mode,
operator or real host adapter is registered. Both modes are intentionally
**dormant**: neither generation nor publication is admitted. Future reuse and
regeneration activation require separate R/G implementation and review.

## Exact synthetic admission

The supported migration baseline is the independently observed PG16.13
pre-TTL, phase-one catalog digest
`ed827e25b4f4535f2685a4cfad2a1cd4086b5e7993794930212de4bdd1c1c2ba`,
built from the exact pinned 101501-byte baseline schema and three original
overlays. This is **not** compatible with unreviewed cancellation, photo
retention, historical or production catalogs; no stacking by assumption.
Migration reapplication and unsupported catalogs fail closed.

The synthetic trusted authority returns independently constructed exact original
and final destination RuntimeSpec values plus typed current owner approval.
The approval commits the operational stock-shaped destination configuration
before the phase-one request digest is computed; final authorization binds
the resulting full destination spec and final plan hash. Claim owner UUID,
raw client hash/boolean and draft approval digest are not authority.
The common layer requires exact app owner/channel/target/group/account scope,
current target flags/config and source evidence. All historical target rows
must be exact positive policy-one confirmed or exact valid-retired **missed**.
Even valid-retired `prep_unknown` is deliberately unsupported/HOLD in D2.
No historical arm, predecessor, source evidence or provider limit is changed.

The new future slot, scheduled event, enabled immutable arm, expiry and
identity bindings and private admission record append atomically under the
complete target roster lock. Exact repeated request returns an exact
readback; after unknown ACK use the read-only reconcile path, never retry as a
new mutation. Reconciliation may HOLD when authority is stale or evidence
drifts. The result is neither ready nor executable. A dormant marker is a
narrow owner-owned boolean check, never an authorization proof. Worker can
only execute the exact marker through the reviewed ACL and has no access to
the new private admission or report. Direct derivative transitions and old
v1 grants are denied. Exact elapsed pristine pending-to-missed sweep is a
no-op, allowing unrelated stock sweep rows to proceed; exact expiry defers,
without new event or audit receipt. Old worker direct child DML grants are
not a claimed hostile-worker sandbox. Unexpected child evidence means
report drift HOLD and never repair/replay.

## Fixture scope

`pin_phase1.py test` is the separately reviewed baseline-only pin.
`run_local.py test` uses that exact catalog, one rootless pinned local image
with network none, no ports, no external mount or real credential use, an
owned private Unix socket, bounded resources and exact cleanup. The Python
fixture also fences socket connect/connect_ex/DNS to that exact owned socket.
It uses only fabricated historical materials/prompts and typed configuration.
For historical policy fixture construction only, temporary future prepare
timestamps are corrected inside the initial transaction to the exact protected
source spec's prepare timestamp before commit or any recording; no guard is
disabled. Existing positive identity recording routines create the synthetic
historical confirmation. This is not a proof of past real stock execution,
current app authority or exact generation recipe recomputation.

The candidate fixture checks golden stock hash/parser compatibility, exact
typed app-owned admission, rollback and concurrency, immutable dormant state,
unsupported catalogs, private marker integrity, target and child drift,
legacy claim rollback and real elapsed mixed stock sweep/expiry. No fake clock
or trigger disable is used. It runs for about 13 minutes to reach true expiry.
Temporary role grants and catalog drift/fault probes are synthetic only and
must be removed before the final same-catalog check. No real provider/VK call,
quota consumption, network or actual publication is performed.

## Observed local evidence

Product migration SHA256
`ce6ef70c988587654313b27f73bc17b83614d1130d005c0c40b35d6106af3fd1`
and admission module SHA256
`30f2951fa353ce55d99815ef52900d2da35e7679d9094bc82388ef0698b6b409`
were unchanged throughout the following fixture diagnosis/correction.

- C01 offline stock golden and 13 selected existing stock tests passed.
- Original full elapsed fixture (2026-12-26 21:58–22:11 UTC; runner SHA256
  `73e9c4ab79ef6c659606ae9a41954d57421f8b5b2e0aa7a1b4db9fc529651d1d`,
  test SHA256
  `a84c185c99f271fd092423807af9a7894690b85720f84c0c701bed0007fc440a`):
  both isolation/resource gate rounds, exact baseline, legacy marker absence,
  C06 migration rejection/rollback/lock/reapply and old catalog parity
  (1078 old +122 new catalog entries), C01 golden, valid-quarantine
  unsupported HOLD, actual typed reuse and regenerate app append/concurrent
  exact receipt, forged/stale/config/roster rejection, v1 role/old stock
  grant checks, actual pinned legacy claim rollback, raw-child drift HOLD,
  and real elapsed mixed stock sweep/derivative expiry deferral all produced
  the asserted success markers. Owned cleanup was proven.
  **Overall exit 1**, because the final catalog equality check failed.
  This was not an all-green full fixture.
- Targeted differential (original probe SHA256
  `14f6e0fecc0916926e71f66bc876c2e5390fb168f6e6b88f081d9d429f95dd05`)
  reproduced the exact residual catalog difference: after committed temporary
  sequence USAGE grant/revoke, `publication_f6.event_seq_seq.relacl` changed
  from NULL to explicit owner-only ACL
  `{cancellation_fixture_owner=rwU/cancellation_fixture_owner}`. Every other
  original temporary ACL pair and fault/marker perturbation restored catalog
  equality. A transaction-local actual worker event INSERT and rollback
  restored all catalog entries and fixture rows. The probe itself exited 1
  at cleanup because a local loop variable shadowed the owned container name.
  Exact CID/name/label/private directory ownership was independently
  reconciled; only that container and its two empty private directories were
  removed, and absence was verified. The diagnostic source now fixes that
  variable; the diagnostic was not rerun.
- Fixture correction: all temporary worker privileges and real role switching
  stay inside rollback transactions, including actual worker event INSERT
  with drift HOLD. The full elapsed test leaves any intentional persistent
  drift via synthetic owner INSERT separately, not via committed temporary
  worker grants. The corrected focused command `run_local.py acl-contract`
  verifies the exact synthetic baseline/migration and one genuine dormant key
  to exercise only the changed ACL/marker/raw-child path and exact readback.
  It ran 2026-12-26 22:18–22:19 UTC, **exit 0**, with both isolation/resource
  rounds true, old catalog 1078 +122 new, actual worker private-table and
  report SQLSTATE 42501 denial, exact marker/partial/unavailable/invalid
  checks, actual raw event drift HOLD then transaction rollback restoring one
  scheduled event and pristine report, exact readback and historical snapshot
  parity. Final catalog equality was true for all 1200 entries, SHA256
  `d1ecf1ebb4a5eebca8b664e9b5de6cad3e782420271569352c4674ef855dbad9`.
  Exact owned cleanup was proven.

The corrected focused contract is a separate successful run, not a rerun of
the earlier 13-minute elapsed fixture. The original full result remains exit 1;
unchanged product core and actual elapsed observations are preserved alongside
the exact differential diagnosis and focused corrected proof. The full corrected
elapsed fixture has **not** been rerun. No production, remote push, actual
publication or active reuse/regeneration is implied. Full active B/R/G tests
remain NOT_RUN. The prior phase-one metadata fixture pass is distinct from D2
common admission.
