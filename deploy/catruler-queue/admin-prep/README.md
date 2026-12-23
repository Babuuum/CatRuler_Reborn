# One explicitly approved local preparation exception

This feature does not alter regular preparation counters, cloud billing,
zero-spend proof, current access, existing wall proof, or automatic fallback.
v1.sql is an additive DBA migration for the exact isolated CatRuler database,
after queue-expiry-reconcile.sql and its ACL. The authoritative expiry scope
and arm roster must already contain the separately approved fresh single
control. This feature never materializes, arms or invokes it.
v1-acl.sql requires the exact existing queue worker identifier and the distinct
catruler_queue_admin login. It grants named routines and schema usage only.
Verify effective privileges, default grants and populated backup on a disposable
scoped restore before applying anything; never pass password/key values as
arguments or record them in the backup receipt.

The supervisor reads optional root-0600 admin-prep.json for the exact
single-control plan. Its strict version-1 fields are version, approval
(random UUID of explicit approval), plan (existing exact plan SHA-256),
configuration (SHA-256 of sorted compact protected role descriptor mapping,
not secret values), and expires (UTC ISO, exclusive, after due and no later
than window/UTC midnight). Existing plan fields/hash do not change.
The sealed installation checks are existing source/image/host proof;
the private alternative receipt alone is not proof of permission.

tools.catruler_queue_admin_prep issue or revoke takes distinct protected
--plan-fd, --admin-fd and --envelope-fd descriptors (root). The existing admin
descriptor refers to separate password FD. The issue path only checks matching
staged plan/configuration/source and writes one fact before the prep window.
The command neither changes service nor launches anything. Only explicit
owner-controlled activation of the independently verified build and exact
unexpired plan can execute the alternative path. Revocation before consumption
is durable; after consumption it is denied, and operator stop uses the
existing runtime fence. Revoke, expiry, and known/ambiguous consumption never
convert a marked occurrence to ordinary. Regular unmarked slots stay regular.

Claim, permit consumption and preparing event share one PostgreSQL transaction.
A positive private receipt is emitted only after commit acknowledgement. The
supervisor rereads exact receipt and protected envelope before the original
single Billing marker. The worker verifies again before opening roles and
in existing per-wire gates. Separate VK ownership is admitted once in the
existing VK claim transaction, with current scoped proof at the transport
boundary. An expired or missing scope does not enable a new provider or VK send.
No second grant, replay, quota refund or automatic next slot is implied.
Unknown commit/result parks the original slot, not a second try.

The database fences each marked transition and every unrelated field, including
the irreversible preparation-start/dispatch flags and admitted owners. The
existing independent exact wall proof still runs in the application. Neither
a closed wall receipt nor an appointment marked confirmed by itself proves
external publication or authorizes a follow-on control. Require independent
readback of the exact post, ordered four photos, caption and visibility.
Before any host change, verify the existing admin and worker login role flags,
effective ownership, default grants and membership against v1-acl.sql; if the
host role proof differs, stop rather than weakening the migration or changing
the live role ad hoc.

## Rollback and QA

Stop writers through the accepted operational fence and preserve old signed
bundles, historical retirements and these audit facts. Do not start an old
binary against live admin work. revert-empty-only.sql refuses any grant history
and uses RESTRICT only. With history preserve schema, ledger and tombstone,
disable code if necessary after stopping, and reconcile only through explicit
approved readback. Do not delete anything to make an ambiguous attempt
eligible. The feature is independent of normal UTC-day rollover.

Offline protocol tests: offline_tests/test_admin_prep.py. Authorized disposable
PG lane: offline_tests/run_publication_f6_pg.sh --admin-prep-durable. Standard
mandatory CI selectors remain unchanged. Actual independent PG, exact ordinary
CI, reviewed populated migration/ACL and verified host preflight are required
before any separately authorized release.

## Incident-only consumed-before-child retirement (disabled by default)

`unstarted-retirement.sql` goes after admin v1 and its ACL, under the authorized
existing DBA, on the separately staged/restored queue database. It adds no role
or worker permissions. There is no generic unstarted classification: only the
pinned affected e29 source, exact installed inert image and historical causal
site can be admitted to this operator-only command.

After separately reviewing the protected original plan, host invocation/source
and exact historical receipts, and independently establishing current quiescence,
an authorized separate DBA/object owner must first stage the matching digest
and immutable tuple using its own approved database descriptor:

`python -m tools.catruler_queue_retire_admin_unstarted stage-admin-retirement-admission --plan-fd N --admin-fd DBA_FD --attestation-fd N`

Only then can the existing queue administrator invoke the retirement with its
own distinct protected descriptor and the exact same attestation:

`python -m tools.catruler_queue_retire_admin_unstarted retire-admin-unstarted --plan-fd N --admin-fd QUEUE_ADMIN_FD --attestation-fd N`

The admission expires no later than five minutes after the corroborated fresh
quiescence check by the database clock. Pending or expired admission is inert,
never reissued or silently cleaned up; after a crash do not stage again. The
read-only commit reconciliation still works for the one exact digest after
expiry. No privilege is silently granted to an incompatible existing view
owner; migration rejects instead.

The last descriptor is a root-owned regular 0600 attestation with the closed
schema in the command. Hashes refer to independently reviewed protected
receipts, not cleartext. The DB stores only the exact retirement tuple, fixed
causal provenance and canonical SHA-256. It cannot infer host history from its
own ledger. The narrowly adjudicated statement is that the registered
supervisor failed before starting the effectful preparation child. Historical
syscall and full cgroup census were not available; present inactivity is not
retrospective evidence. A Billing marker alone says nothing about network use.

The command neither arms nor runs a new slot. It does not update the old
appointment, owner/lease, consume row, event, expiry receipt, Billing marker or
ordinary budget. It atomically inserts archive and attestation ledger then
disables the exact old arm. Unknown commit allows only one exact read-only
reconciliation, never another write. If the triad of verified retirement,
no enabled arm and stopped matching supervisor is absent, do not archive the
old envelope or activate another roster. Envelope archival is separately
operator-approved after those checks; preserve original bytes and history.
Empty-only rollback refuses any new ledger or reason row without deletion.

### Optional existing DBA Unix-socket transport

For the specific deployment with no approved DBA TCP credential, the existing
DBA can use the standalone command after both gate runners have finished and
fresh authority has been established:

`python -m tools.catruler_queue_retirement_dba_local --plan-fd N --attestation-fd N --topology-fd N`

All inputs are distinct root-owned regular 0600 read-only FDs. The protected
topology is the verified existing container ID and image, expected existing
DBA role and owner OID, reviewed database marker and SHA-256 of exactly one
canonical lowercase daemon UUID plus its single LF; it is not a bearer
credential. The command pins the approved local Docker Unix socket with an
isolated empty root configuration directory, and the absolute in-container
`/usr/local/bin/psql`. Each command is independently revalidated; if local
child teardown or socket/daemon/container binding is unknown, no readback is
attempted. A dead local Docker CLI does not prove that daemon-side psql is
absent. The command permits only the known container name, immutable
instance, internal local socket and primary queue database. No host port,
credentials, new passwords, roles, grants, mounts or query freedom are added.
The capsule stays in private stdin and only a fixed receipt may be emitted.
If the stage outcome is ambiguous the same session gates apply to at most one
separate read-only exact proof; no follow-up stage is attempted. Successful
stage is not archive and changes no old slot. The existing separately authorized
queue-admin consume step must still match the approved unexpired admission.

### Admin-02: explicit phases and persistent one-shot supervisor

The old release `cbf666ad` required `prepare_started=true` before the
worker had performed the only transaction that sets it. An administrative
control now obtains an exact, bounded **BOOTSTRAP** proof
(`prepare_started=false`) for the single Billing-read observation and
recipe validation; it cannot use the provider generation role. Only a
positively acknowledged preparation fence changes state. Post-fence
reservation, caption and image wire authorization require a fresh exact
**POST_FENCE** proof (`prepare_started=true`) and a still-current cached
Billing observation. Cache-only access cannot open credentials or make a
late Billing request. Ordinary preparation remains a separate path with
its existing account/day quota.

Only an exact protected admin control (never ordinary roster or advisory
preflight) creates immutable files under the existing root-owned effect
fence: `admin-control-<plan-hash>-intent.json` before claim,
`-prepared.json` after the actual preparation child and independent
read-only material proof, and `-send.json` before its sole send. Each
receipt includes schema version, exact source/image, approval,
configuration, expiration, plan and occurrence. Creation is exclusive
and durably flushed; corruption, missing positive preparation, ambiguous
commit, unknown child cleanup or previous send cannot authorize another
effect. A clean restart may use exact current ready/material proof only
when there is no send intent. Once send intent exists, the supervisor may
recover a locally already confirmed exact row using only the independent
DB publication proof. It must not resend or fabricate a successful wall
read. Expired one-shot control makes one DB-only reconciliation attempt
under the effect fence and exits nonzero on any failure/unknown; normal
daily roster behavior is unchanged.

Sanitized preparation stage codes distinguish bootstrap denial, role
bootstrap failure, Billing evidence blocked, recipe preflight failed,
fence not positively acknowledged, post-fence denial and generation
unresolved. No response body or credential is logged. Preserve records
and use the separately authorized exact incident retirement path;
never remove the one-shot intent, Billing marker or inflight latch as
an availability workaround.

Mandatory CI adds the isolated actual supervisor/actual dropped-UID CLI
and literal deployment resolver/protected-role configuration with
PostgreSQL 16 over a Unix socket and no IP network. Only host observations
and HTTP transport leaves are synthetic. Each joint positive/negative
publication case respects the real ten-minute preparation window and
may wait a bounded eleven minutes at UTC midnight. The test verifies
rank-zero atomic caption ledger, four distinct payload hashes, wall
request/response correlation and absence of replay. A passing test is
not live-provider or live-wall proof.


The queue child uses a private, bounded stdout status token. Generic
`vk_event` diagnostics are suppressed only inside that CLI's context,
before any logger or formatting access, because an ordinary structlog
stdout message can cause the supervisor to reject/terminate the child
before its HTTP operation. The ordinary application and gallery logging
behavior is unchanged. The queue retains its existing durable DB
operation receipts and phase codes; this separation is not a claim that
every diagnostic event is currently persisted. No arbitrary child output
or credential is forwarded through the status pipe.


The joint gate additionally kills the actual distinct-UID worker at the
first upload transport boundary before synthetic acceptance and after a
synthetically accepted first upload but before receipt delivery. Each
case requires the same committed unresolved temp intent, zero wall
publications and one expected read-only anchor probe, no replay after
restart, preserved cap/history and one DB-only expiry after the real
deadline. They are separate fault cases,
not substitutes for a lost wall response.
