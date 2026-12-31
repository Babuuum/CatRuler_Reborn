# Derivative reuse R1: private scope, one claim, current proof (synthetic only)

Starts from the separately reviewed local D2-COMMON dormant commit
`5eb3d51d45f62c040e25a5bac6e13e8c02060699` and independently observed exact
D2 catalog SHA256
`d1ecf1ebb4a5eebca8b664e9b5de6cad3e782420271569352c4674ef855dbad9`.
Only the exact PG16.13 isolated pre-TTL synthetic composition is supported.
Cancellation, retention, arbitrary historical/production catalogs, host
installation, real tokens and external services are out of scope.

The existing common admission remains immutable. R1 owner seal requires a
fresh original typed owner approval (the approved app owner is not the queue
claim owner), exact earlier protected RuntimeSpec and exact final approved
destination RuntimeSpec, current target scope, source confirmed strict
`exact_ref_match`, retained bytes and caption that exactly match all five
immutable source generation ledger payloads and hashes. The local existing
bounded PNG/JPEG decoder independently verifies four distinct decoded pixel
identities; no images are re-encoded or changed. Only digests and lengths are
sealed. SQL can check the same original byte identity, not decode pixels;
R1 trusts only the synthetic owner application to supply that decoded
commitment. A malicious/compromised fixture DBA is not a claimed security
boundary. No public API or host/CLI adapter is added.

The original ≤5 minute owner observation is an activation-only seal gate.
It is never re-dated; stale unsealed admission holds. The resulting immutable
current scope authorizes only the controlled synthetic DB role in the
approved future prepare window. The current deployment-until timestamp is a
**restriction, not independent authority or a fresh owner approval**. It must
be finite, strictly after actual DB clock and no more than five minutes
ahead, checked before and after the quota mutation. Claim lease is exactly
the minimum of actual claim time +150 seconds, sealed due/deadline, and that
restriction. R2 real Runtime must derive this value from its independently
validated DeploymentProof, not caller input. No live trusted deployment or
provider execution is proved here.

Target/free-policy → complete historical appointments/arms → exact earlier
source rows ordinal order → destination/arm → account/day budget. Exact
readback confirms the old roster, scope and material remain intact. One
narrow definer claim can debit the existing DB UTC-day preparation quota,
insert an immutable witness, transition pristine pending to preparing
unstarted and append exactly one event, all atomically; the marker and
same-transaction witness guard deny generic claims. Unknown ACK is resolved
only by exact read-only current receipt; no automatic retry, refund or
extension. An expired claimed slot cannot become ready or publish. At actual
deadline and elapsed lease, exact claimed-unstarted state-only expiry
transition is a no-op (no event/audit/receipt) to keep unrelated stock sweep
working; other mutations/drift remain HOLD. No complete expiration lifecycle
is claimed until later R2/R3.

Private owner-only tables and helper routines are not exposed to the worker.
Only three exact SECURITY DEFINER claim/proof/verify signatures grant worker
EXECUTE. All use exact synthetic endpoint/role and fully qualified fixed
search path. The Python facade also pins routine bodies/signatures/owner/ACL
and trigger shape; direct definer execution in the disposable fixture relies
on the reviewed pinned database/owner, not compromised-DBA resistance.
The migration does not widen existing schema/table privileges; fixture-only
schema USAGE is added to permit concurrent independent actual worker
sessions, its sole catalog delta and exact restoration verified. Existing
Runtime/runner/supervisor, v1 grant and generic prep/claim/VK marker remain
unchanged and deny both derivative modes. Regenerate never activates.

## Verification and observed evidence

`run_local.py test` is a rootless, private, pinned local PG16.13 fixture
using no network/ports/real providers; exact image, owned private socket,
bounded host resources, and independent exact cleanup. The Python child
reuses the reviewed socket connect/connect_ex/DNS fence. Synthetic historical
source records use the same earlier verified recording functions, actual
small generated PNGs, and distinct exact invalid/duplicate-pixel negative
fixtures; no historical authority or provider call is inferred from this.
Actual DB clock is used for quota-day, short current lease, expiry before
deadline negative, then real elapsed mixed stock sweep/expiry. No fake
clock, trigger disable or broad role grants. Full test expected ~13 minutes.

One full actual synthetic run of `run_local.py test` finished 2026-12-26
22:57 UTC, **exit 0**, with both exact isolation/resource gate rounds true
and independently verified exact owned cleanup. Exact tested SQL SHA256
`04c520fabedce69f73b0c2dee57117d3568024af2ab80d623193e19da5638562`,
Python wrapper
`f8d288ffa8a16e8de712ed139fac9103189d5f6e1fdd2ae5a440c92099bbaee1`,
runner `569bdf0c3d13cdcaf78377999b4795e8115d5e233115fc4bb5f1acc9fec8f251`,
and test `98bf82fba007bc859f4a997a1eedc5736374ffefd8a3a753d675c78de430452c`.

- P01 PASS: independently pinned D2 catalog 1200 entries, unsupported
  variant, transaction fault, lock rejection and reapply failed closed,
  exact old rows preserved, one D2 guard procedure definition replaced and
  157 scoped R1 catalog entries added.
- P02 PASS: actual strict source byte/caption/decoded pixel proof accepted
  valid small PNGs; different bytes but duplicate decoded pixels and invalid
  images held. Unverified/missing sources and regen did not seal. Wrong
  typed authority/approval/destination denied; exact repeated seal readback
  passed. Actual short original owner approval expired before a later
  correctly sealed claim; unsealed stale original approval held.
- P03 PASS: actual finite current deployment-until restriction invalid,
  missing, expired, malformed and non-finite cases denied without debit.
  An actual quota-update delay caused the previously valid bound to expire
  after debit and the transaction rolled back. Independent actual worker
  backends overlapped on the target row and the contender hit NOWAIT;
  exactly one quota debit/witness and preparing event, current read-only
  unknown-ACK proof, cap-exhausted and fault rollback checks passed. Actual
  UTC quota day was checked in a session whose local calendar date differed;
  an actual midnight rollover was not forced or observed. A short valid
  60s bound capped the immutable claim lease exactly. Repeated claim with
  another restriction could not extend or re-debit. The reviewed fixture
  worker namespace USAGE grant changed exactly one schema ACL row and was
  restored to full exact catalog Counter parity.
- P04 PASS: exact current proof/verify, wrong typed receipt, role/private
  relation denial, invalid function/catalog and raw child-ledger drift
  held; no caller raw hash/bool created scope or claim.
- P05 PASS: old generic preparation and both derivative Runtime/VK paths
  denied without provider callbacks; ordinary stock queue preparation on a
  separate synthetic account remained functional. Actual lease expiry
  **before** deadline did not permit a derivative transition. Actual elapsed
  deadline mixed sweep let ordinary stock transition, held the R1 claimed
  appointment with no added event/audit/receipt; exact expiry deferred.
  Additional raw drift denied rather than qualifying for the state-only no-op.
- P06 PASS: no destination generation/caption/diagnostic/VK rows or writes;
  old source/history snapshot preserved, only exactly one authorized reuse
  preparation debit in the synthetic account. All applicable final catalog
  entries (1356) matched SHA256
  `2c9f83ed95cedcaba0e1a73fa7e319683c003e5771801262e5fbc94d0508592b`.
  Exact owned synthetic cleanup was proven.

These are scoped source-only R1 results; no actual stock deployment,
production access, provider call, new generated content or wall post is
claimed. R2 copy/READY and R3 send remain NOT_RUN. Both real Runtime
derivative modes remain fail-closed. No activation, release candidate or
existing incident repair is implied.
