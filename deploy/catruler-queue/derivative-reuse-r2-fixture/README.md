# Derivative reuse R2: bounded exact material copy to READY (synthetic only)

Starts at local R1 commit `79b123f7a1bdddc99f7fd1ebd15b6cf2d6f22a16`
with independently verified R1 catalog 1356 rows, SHA256
`2c9f83ed95cedcaba0e1a73fa7e319683c003e5771801262e5fbc94d0508592b`.
Only the pinned isolated PG16.13 pre-TTL synthetic composition is supported.
No cancellation/TTL overlay, arbitrary historical or production catalogs,
host installation, credentials, actual VK or provider access is supported.

R2 keeps stock paths and the separate strict R1 source verification. A direct
synthetic Runtime must bind the exact typed reuse scope and independently
validate the existing DeploymentProof before claim and again after copy decode.
No provider, billing, token, photo, reader, community, fallback, VK or transport
roles are resolved. Existing Runtime publication methods, CLI, supervisor,
generic queue/VK and admin paths still reject derivative operation. Regenerate
remains dormant. R2 adds no live adapter, authority, role or public API.

Copy first allocates its own xid8/PID/backend-start identity on an existing
worker transaction before any target/material locks. A second transaction
validates the immutable scope and claim, inserts one immutable attempt and
returns its nonce exactly once after commit. No nonce readback/reissue exists.
The server records the copy identity as a restriction, not a proof of remote
backend liveness. An inaccurate identity can burn the already authorized
one-shot attempt but cannot permit material access, because load, finish and
constraint evaluate the actual transaction identity independently. No source
material or live target locks are read by the creator. Lost creation ACK, a
copy rollback or failed decoder leaves the earlier claim debit and attempt,
with no redispatch/refund/automatic retry. A fresh Runtime sees that attempt
and holds before beginning another.

The original copy transaction acquires target/free-policy, complete sorted
historical roster, five exact source ordinals, then destination locks, with
strict source identity/retained bytes, exact current scope, claim lease and
bounded DeploymentProof expiry. The definer returns exactly four bounded
frames, caption and sealed digest/length/pixel manifest. Python validates the
actual existing bounded image decoder, hashes and distinct pixels;
no normalization/re-encoding; finish accepts no caller-supplied bytes,
validation boolean or hash. A same-transaction immutable origin and exact
state guards permit only `prepare_started` then READY, copied directly from
server source rows with a four-event census. The independently refreshed proof
must still cover the immutable copy bound; a shorter fresh proof rolls back.
Deferred final READY checks normally run at commit and enforce the actual DB
clock at evaluation. Manually forcing constraints immediate **before** finish
fails; this is not a promise of hostile-worker commit-clock enforcement when
an already-authorized SQL actor forces immediate **after** finish then waits.

Committed READY proof is separate: exact historical strict confirmed source
identity, plan and roster metadata, current target scope plus destination
origin and destination byte manifest, not extant original payload availability.
Pending, claimed and actual copy continue to require strict original bytes.
This does not prove TTL compatibility. Raw child ledger drift holds, not
repairs. At actual elapsed deadline an exact READY state-only missed
transition is a no-op, allowing unrelated ordinary sweep to complete; no
additional derivative event/audit/receipt and exact expiry defers.

Private marker/attempt/origin tables and helpers deny direct worker access.
Only the exact narrow R2 function signatures grant worker EXECUTE; migration
namespace/table ACLs remain unchanged. The fixture temporarily grants one
schema USAGE to actual concurrent isolated workers and requires complete
catalog and effective ACL restoration. The wrapper pins exact R1 or R2
routine bodies and signature/owner/ACL/trigger shapes; arbitrary or partial
catalogs hold. Compromised DBA or malicious existing broad worker SQL are not
claimed security boundaries; no extra worker privileges or stock pin changes.

## Verification

`run_local.py test` runs only owned rootless PG16.13, exact local image and
private socket, no network/ports/real services; host child socket/DNS fence,
actual DB clock, exact independent cleanup, no clock manipulation or guard
disables. Synthetic data, not evidence of actual past authority. Expected
runtime about 13 minutes.

Two actual isolated runs were recorded. The first exited **1** after passing
T01/T02 and an actual T06 Runtime copy to READY, then correctly rejecting a
load-only deferred COMMIT (SQLSTATE 23514). Its test harness failed to clear
SQLAlchemy's inactive RootTransaction handle before the next same-backend
negative probe. Exact owned cleanup was proved. The only test correction
was unconditional connection-level rollback and assertion that the handle
was cleared, without changing production-source code or weakening any
expectation. The first run is not claimed green.

A fresh full corrected run finished 2026-12-26 23:49 UTC, **exit 0**. Both
isolation/resource gate rounds were true. Exact tested SQL SHA256
`7424badc3f9ced7bb47eeb25b08ecfaa563515e60b2225ce463315308cb0dd90`,
R1 explicit catalog wrapper
`4ce46ce774ff1d1ed98848298bbefff41b42226688c314c4244ab0a8193ea034`,
R2 wrapper `83e5ff32665bc386b26dd8d114a9a3cb53f19d1400900eff3141d9f9a046127b`,
Runtime `64483572c8f846108fd5f0e0cb66d87dec12db3294d8349bee43741f1d21d87b`,
runner `2218acac4d6068dfca7f3c04a761ed6f4c5d471347cce48d43f86201371853c5`,
and corrected test `da5a7f7e62e212245f9da550a1e51c892a9143626f8b80030df5adf3cb285e22`.

- T01 PASS: independently pinned R1 catalog and explicit R1 wrapper;
  unsupported catalog, DDL abort and lock rejection, reapply fail closed;
  exact old rows retained, one old guard replaced, 157 catalog records
  added. Temporary fixture-only schema USAGE sole delta restored exact
  Counter. Full final catalog parity: 1512 rows, SHA256
  `0e8dd640f9c731381dbe796e6e295ac02ed35176769d03a47edf1f94aa285f2e`.
  Ordinary stock preparation still works. Separate selected offline stock
  ABI tests passed 13/13 before this fixture (no live exercise).
- T02 PASS: actual direct typed Runtime scope/proof, wrong deployment
  fields, old publisher/authority/expiry, regen binding denied; zero role
  callbacks. No caller assertion or raw digest supplied as authority.
- T03 PASS: actual concurrent creator while source row held, exactly one
  attempt, separate real backend and xid restrictions, old nonce denied
  in same backend/new xid and in another backend, spoofed identity HOLD,
  committed discarded ACK one-shot/no reissue and restarted Runtime HOLD.
- T04 PASS: actual bounded exact source copy, bad frame/pixel decoder
  probes and source target drift HOLD; earlier claim and durable attempt
  retained, no copied origin upon rollback. Decoder runs in trusted Runtime.
- T05 PASS: finish before load denied; actual load-only COMMIT and forced
  immediate before finish fail SQLSTATE 23514; fault and shortened fresh
  proof roll back; actual successful finish then real DB-clock expiry
  before deferred evaluation fails COMMIT; no copied origin/events/READY.
- T06 PASS: actual Runtime preparation→READY, four exact retained frames
  and caption/manifest match source, one debit/claim/attempt/origin and four
  exact events, zero provider roles/fake generation/transport. Actual
  rollback-only full-source helper sentinel did not affect direct READY
  proof, while pending and claimed preflight raised 23514; wrapper rightly
  held catalog drift. Actual copy strict checks were verified separately;
  direct copy under a poisoned helper is not claimed (no committed body
  poison). Actual source historical arm drift denied direct READY, rollback
  restored proof; destination caption/owner mutation denied. No TTL claim.
- T07 PASS: real due reached, existing Runtime publish/once/proof, generic
  Queue/VK and v1 admin send paths denied; real elapsed deadline mixed
  stock sweep changed only stock and added its event, derivative remains
  READY with its four events and exact expiry deferred. No extra derivative
  event/audit/receipt and no fake provider/diagnostic/VK ledger writes.
- T08 PASS: worker private relation SELECT/DML/TRUNCATE denied 42501,
  raw child drift and early expiry HOLD, rollback restored proof; stale
  proof or deadline fails readiness; old history and quota exact.

Final corrected catalog parity and owned cleanup PROVEN. R3 active VK send,
full republish/regen, host activation, production access, retention overlay
composition and real post are **NOT RUN** by this slice.
