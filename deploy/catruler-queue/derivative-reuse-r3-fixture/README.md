# R3 derivative reuse: actual Runtime and existing VK adapter, synthetic only

Exact R2 parent `4648afcd4f00f771c03065231ff1ebe71fc3dcc7` (R2 actual
synthetic copy-to-READY PASS). This slice extends the exact isolated PG16.13
pre-TTL composition, not the live system. No host/CLI/supervisor activation,
credentials, real VK or provider access, retention/cancellation composition
or regenerate support. The direct Runtime must explicitly bind version 3
and the exact existing typed reuse scope. Version selection is not authority.
The old R2 version remains exact and does not accept a version-3 catalog.

## Independently captured catalog contract

The raw R2 catalog is 1512 rows, SHA256
`0e8dd640f9c731381dbe796e6e295ac02ed35176769d03a47edf1f94aa285f2e`.
The R3 migration leaves the old stock routines/ACLs intact, replaces only the
explicit appointment transition guard, and adds private witness, scoped
routines and exact deferred child checks. Unsupported catalog, lock,
transaction fault and reapplication hold closed.

The first isolated catalog-only capture exited 1 before R1 migration because
the harness omitted the existing exact synthetic database comment when
removing the source seed; both isolation gates, raw D2 pin and owned cleanup
were proved. The sole capture correction was to restore that exact database
comment on the owned synthetic endpoint and prove it changes neither raw
catalog nor row snapshot. No product SQL changed.

A fresh corrected catalog-only capture actually exited 0 with both resource
and isolation gate rounds true, no seed/runtime or source rows, exact prior
raw pins and all old row snapshots preserved. Exact source SQL SHA256
`88f8613394d4b1f7b0b03e1d50794140b144426bee24689841a0d13618b0a62c`,
capture `cd0ed4e1725a3bf21620b164787c2ec6708bcdcc94e4f2c72f4411172f40685d`,
stock overlay `79fd45252b0c9bdfe422cf454c4df342fc9541a8bcff9391083155532bb0c00f`.
Raw R3: 1600 catalog rows, SHA256
`721f9c09c269ad706637f00db44b874119cff8240de9918d36ffee5365822a70`.
The deliberately disposable fixture-only exact stock ACL composition has
1600 catalog rows, SHA256
`4b1f7f757d97f2d4797a88c054bda97662e10b4fd8dbcfc30c15f6be152ed6c7`.
The 57 ACL-only replacements were independently reconciled: 44 exact column
privileges, six existing stock relation SELECTs, one sequence USAGE, five
existing stock routine EXECUTE and one schema USAGE. No grant option, PUBLIC,
role or owner change, private table reads or direct identity lifecycle/observation
rights. NULL→owner-only materialization is recorded; no claim that REVOKE can
restore raw NULL. Final fixture composition is checked against the exact
post-grant Counter and the entire owned fixture is destroyed, cleanup proved.
The migration itself contains no stock ACL overlay. The independent wrapper
requires the complete exact overlay catalog and exact synthetic endpoint/role
before each authorized operation; no runtime pin learning or hash waiver.

## Scoped execution design

The exact R2 READY origin, destination bytes, historical strict source
identity/plan/roster metadata and fresh exact current DeploymentProof bind one
immutable send witness with new invocation/attempt/owner, same target/group/
epoch, new lease capped by actual DB now+120 seconds, deadline and current
proof restriction. Source generation payloads are not retrieved or locked by
R3; prior R1/R2 preparation still requires exact source materials. Claim is
one committed READY→uploading CAS + one run + four item rows + event, no new
preparation debit. An unknown claim ACK does not create local dispatch
capability or permit another claim. The actual existing VKWorker consumes
only the one observed committed lease. Role bindings are resolved only after
claim; the default network factory or any non-synthetic factory is denied
before claim/roles. The allowed factory makes explicit fresh MockTransport
leaves for the owned socket-fenced fixture, not a live deployment adapter.

Every VKQueue consumer takes the metadata-only target/free-policy → complete
historical roster → destination/arm lock and exact scoped witness/ledger check
before using the existing stock transition logic. Generic `_bound` refuses a
derivative marker; old generic/admin/CLI/supervisor paths remain denied.
Existing VKAdapter uses exact multipart frame bytes, bounded known retries,
save handles and ordered attachments; local successor evidence is not rebuilt
from DB rows. The R3 gate independently verifies actual committed intent and
private temp/identity ticket, registered exact gate/request identity, exact
URL/method/token/form/multipart/caption/ordered refs/attachment payload and
fresh DeploymentProof/current DB scope before any leaf factory or request.
No raw payload or token is logged or persisted in derivative witness/report.
Fresh proof is checked at operation/leaf; deferred final checks enforce the
actual DB clock against immutable send lease at evaluation (not adversarial
manual constraint timing guarantee). Direct perfectly forged SQL/provider
receipt by an already-authorized malicious worker is not claimed possible to
authenticate from database metadata alone; detectable drift holds, no repair.

Four exact new distinct saved refs (none from source) and new post ID distinct
from source are mandatory. `wall.post` is never repeated on unknown outcome;
a lost save/wall reserve/finish ACK does not permit successor dispatch. Same
fresh positive wall ACK can reserve exactly one independent START; lost
START/TERMINAL ACK never repeats a read. Publication status and exact content
status are separate; an observed different ref set is not exact reuse
confirmation. Separate read-only report contains state, known post and content
status; no role or wire and no old source payload. Actual elapsed uploading or
intent state-only stock expiry is an exact no-op on derivative rows, preserving
unrelated stock sweep (no derivative event/audit/receipt/refund). Existing
R1/R2 expiry no-op branches remain.

## Full synthetic verification

`run_local.py test` is a fresh owned rootless PG16.13 fixture running the
reviewed raw and overlay fingerprints, actual R1/R2 preparation to READY and
R3 direct Runtime/VKWorker/BoundVKTransport/QueueVK/WallRead backed only by
explicit mock wire. It uses actual DB clock and a bounded synthetic three-minute
publication window (existing <=5-minute rule unchanged). Expected run ~15
minutes. The first such full run exited **1** after raw and overlay pin,
V01/V02 exact prewindow proof, actual R1/R2 preparation to READY with a single
debit each, invalid proof/factory/arm/legacy denial, metadata-only send sentinel
and actual concurrent claim/discarded ACK passed. The first direct legacy
reserve correctly raised exact `VKQueue.BlockedError` from the marker gate,
but the old fixture's rejection helper did not catch that specific exception.
Owned cleanup was proved. The sole correction was to require exact BlockedError
for those three explicit generic negatives and check unchanged scoped ledger
counts; not broaden the common rejection helper, change product code or weaken
an expectation. The first full run is not claimed green.

Fresh corrected full synthetic Runtime run session 51643 completed 2026-12-27
00:50 UTC, **exit 0**, both resource/isolation gate rounds true, with exact
raw R2/R3+overlay pins and actual V01–V08. Exact final executable/test files:

| File | SHA256 |
| --- | --- |
| `derivative-reuse-r3-v2.sql` | `88f8613394d4b1f7b0b03e1d50794140b144426bee24689841a0d13618b0a62c` |
| `derivative_reuse_r1.py` | `a7f5fa2f779fd735f5144a794ce413e738bf331ebea01588a100337ffcf479b5` |
| `derivative_reuse_r2.py` | `2f9b42a0c0a0e7abed2906683eada6d2e3abc593cf2b038cabf8f1a79919d7a9` |
| `derivative_reuse_r3.py` | `66108956ccbe6ce62becb01a6faf489a68b845cf2778f1e667868a4494438815` |
| `runtime.py` | `3c1288941e84a73c21da3909487550b789be3760bf835b9739f68201c6894a1c` |
| `runtime_vk.py` | `16f97a30d150dde1558232a3e0dfb2e4f6106a554758d428e4cdef3807c9a7ab` |
| `vk_queue.py` | `ff5756802daf81060f2b0ce43fa65e326ed0a002477ac4c83f2181086ada7ecc` |
| `vk_adapter.py` | `81e1b112cffecaa9698d911743dde9f692d68d984bc7579424c61ec48d60be50` |
| `run_local.py` | `21d2122c3465f444288a6d2f62519908f8e78203493d39f47edcde22a1e26645` |
| `test_r3.py` | `e5104beb53dbd3426c6f856ef5c5f9e4943122f4f7e9bb29397061243affa461` |

- V01 PASS: independently captured exact R2/R3 catalogs, unsupported
  composition, transaction fault, lock rejection and reapply hold, old rows
  preserved, only reviewed old guard replacement and +89 entries. Exact
  runtime version-3 owner/worker catalog checks and private relation denial.
  Final 1600-entry overlay Counter parity SHA256
  `4b1f7f757d97f2d4797a88c054bda97662e10b4fd8dbcfc30c15f6be152ed6c7`.
- V02 PASS: actual prewindow and invalid fresh proof/transport/catalog/arm/
  legacy/admin/CLI/supervisor gates; zero role/leaf callbacks. Exact registered
  leaf, missing/wrong committed intent/ticket/request/form/stale deployment
  blocked before factory. Historical old-byte helper poison in rollback-only
  synthetic owner transaction did not invalidate direct READY/send claim/
  current bind or destination report; exact catalog wrapper held body drift.
  No original-byte deletion or TTL composition claimed.
- V03 PASS: actual two distinct worker backends, held-transaction claim
  contention NOWAIT, exactly one witness/claim/run, lost ACK no role/wire or
  re-claim; mismatched scope/owner/invocation/state/stage/current bound denied.
  Committed claim, save/wall reserve and finish ACK loss separately tested,
  exact reconcile/readback only; no successor dispatch or re-upload.
- V04 PASS: actual R1/R2 preparation for all synthetic cases to exact READY,
  one debit each before send. Actual Runtime and existing VKWorker/adapter/
  bound transport through mock multipart upload, four exact distinct new
  saved refs (none old), exact caption/order, one distinct new post and fresh
  independent known-ID read, exact publication/content proof.
- V05 PASS: old saved reference/post, malformed save and unknown temporary/
  save/wall outcomes held without blind retry. Actual known retryable temp
  succeeded within existing budget, with four saves and one wall. Exact
  generic reserve/reconcile/known raised BlockedError with ledger unchanged.
- V06 PASS: same-runtime independent read wrong known post held, changed
  refs positively observed as `confirmed_unverified` not exact content,
  lost committed START prevented read, lost TERMINAL prevented re-read;
  independent read-only exact proof could recover known terminal status.
  Full positive/negative send loop completed before the subsequent actual
  ACK-loss gate marker. No real service or network.
- V07 PASS: actual DB deadline elapsed, mixed stock sweep transitioned
  ordinary stock while derivative uploading/intent retained exact state and
  all derivative event counts, no expiry_audit, exact expiry deferred. Old
  generic/admin/CLI/supervisor gates and early invalid mutation denied.
- V08 PASS: exact current read-only report, raw child drift rejected without
  new wire, source history/quotas unchanged, zero fake generation/caption/
  diagnostic/fixture/expiry ledger rows. Synthetic secret canaries absent
  from observed HTTPX messages. Actual final catalog and owned cleanup proved.

Actual raw outcome `R3_V01_V08=SYNTHETIC_RUNTIME_MOCK_VK_ONLY`,
`active_send=SYNTHETIC_MOCK_ONLY`, `activation=NOT_RUN`,
`production_access=NONE`, `cleanup=PROVEN`.

## Stock regression evidence, separate from derivative fixture

The first selected ordinary offline suite (actual stock adapter/BoundVKTransport/
gated reader and CLI prepare/runtime mock paths, explicit socket/DNS deny) had
250 passed/1 failed, not all-green. The failed old oracle used `vars(spec)`
with only identity exclusions, thereby incorrectly including optional null
derivative fields that pre-derivative stock serialization never contained.
An exact private archive of R2 parent reproduced the identical failed hash;
RuntimeSpec and the original test ASTs matched parent/current. Independently
extracted 22 literal legacy fields from exact pre-derivative `d5827590` and
computed golden `a3a1cbc38929f62f6e1dddc359abed04e4c91851417400793965d0bd682db965`.
Only the test oracle was corrected to this fixed old contract, preserving
identity assertions and checking absent/all-null derivative inputs and
partial/mixed/wrong/extra rejection. Source test SHA256
`694bed93774a3d1ecee7731f9ffc852d6e54e86380987740d83db027be7d5d6b`.
Actual corrected targeted 1/1 and full same stock offline selection 251/251
passed, both exit 0, with one pytest-env configuration warning in each. Initial
250/251 and exact parent single failure are retained, not retroactively passed.

Separate actual stock-only rootless synthetic regression session 9317, exit
0 after derivative fixture cleanup: unchanged ordinary stock schema
`eb8218a7053d1a31c50ccb0ecf00b18a9b4ce0e06e3da9653b7bb4b981855475`,
existing `test_vk_durable.py` and fixture admission helpers pinned. Actual
ordinary generic VKQueue/MockTransport positive four saves/one wall/readback
confirmed and unknown wall once/no read/no replay, full stock scenario schema
cleanup and independent owned fixture cleanup proved. Exact runner SHA256
`776feb028d2e256476b473c3d27de8f08a77e6001eba3c6ed7b64303792a5af5`,
test `c1c028714c1eb7b040f8244580a2331737477f68a57425f057801fd25a3c7e9a`.
Both gate rounds true, final `stock_actual=UNCHANGED_STOCK_SCHEMA_ONLY`.
No claim ordinary stock works on the new R3 ACL/trigger overlay: that remains
unsupported by the old stock Runtime's existing pinned catalog.

The full R3 slice is independently scoped to synthetic mock publication only.
Real post, deployed activation, credentials/host/API provisioning, live VK,
retention composition and regenerate feature remain **NOT RUN**. No real
post or production readiness is inferred from this.
