# Photo-byte retention (V1)

**Staged, disabled, never enabled by this source change.** This is a separate DB-only job, not part of publication and not a provider request. It cannot regenerate or post anything. Photo payload bytes may be removed only by the reviewed SQL eligibility and age proof, after a durable publication outcome accepted by policy and a full 30-day age. Metadata, IDs, immutable ledger and verification evidence are retained. The runner does not interpret attachment identity or authorize expiry; SQL is the authority.

## Deployment prerequisites (not commands to run now)

1. Review exact migration, role ACL, schema compatibility and proof for the target DB; run isolated PostgreSQL and restoration tests. Establish database marker, exact `catruler-pilot-live` target and role `catruler_photo_retention_runner` (no memberships, no base table/application/provider access). Do not grant the runner publishing or administrative roles.
2. Provision a separate unprivileged OS user/group `catruler-photo-retention` with read/execute-only access to the exact reviewed release and pinned venv under `/opt/catruler-photo-retention/release`. Root controls the release owner and path; do not make an active root-only private release world-readable. No active service files, tokens, home data or credentials are copied. Establish reviewed local PostgreSQL Unix-socket connectivity for this user, with no external network. The runner checks the actual dedicated unprivileged service UID/GID (no supplementary group privileges), DB marker, database, session/current role and server-side Unix connection (`inet_server_addr()` and `inet_server_port()` both NULL) before acquiring a run lock, and checks the exact catalog function identity and stock-normalized retention catalog on that same session. The runner admits exactly two independently reviewed catalog/mode pairs: bare retention (`dd7f6d560c19bf4833cd70714722875a1de591da23a07bbc8801df82e852a6de`) only while `catruler_admin_prep` is absent, or compatible ADMIN+retention (`756bf8309d24fe306c87a02dc78ba5439d495a423947e5677999f4151c72cc49`) only with the exact appointment-fence trigger/body/owner and fixed `SECURITY DEFINER` configuration, no direct/public routine grants. Before invoking the catalog oracle, independently inspect its exact body SHA, owner (appointment and schema), signature, SQL STABLE invoker mode, fixed search path and exact owner/runner EXECUTE ACL without additional grants. The runner checks the raw oracle result and always computes the stock-normalized catalog, even when the raw result matches a legacy pin. The normalized hash and mode must match one of the reviewed pairs before the run lock. A disabled or missing stock seal in a stock catalog causes HOLD. ADMIN mode additionally requires all four exact private administrative relations (`grant_v1`, `consumed_v1`, `send_admitted_v1`, `revoked_v1`), canonical columns/constraints/indexes/append-only triggers, exact relation/routine ownership and ACLs, no column grants or unexpected inheritance/RLS. The probe runs inside a read-only transaction with fixed `SET LOCAL search_path=pg_catalog`, verifies exact canonical metadata, and must finish successfully before acquiring any lock; failure or uncertain transaction completion terminates the dedicated session. Raw pre/post migration ADMIN catalogs, mixed, missing, old or malformed proofs fail closed; the runner never learns or accepts a catalog hash from deployment. Until the role, local socket, source generation and permissions are confirmed, activation is HOLD.
3. Root provisions `/etc/catruler-queue/photo-retention-db.json` as a protected credential (0600, no symlink), then only the reviewed systemd unit passes its read-only `LoadCredential` copy to the runner (0400). Exact fields are `host` (absolute Unix socket directory), `port`, `database` (`catruler_queue`), `marker` (exact DB comment), `password` (secret for this role), `target` (`catruler-pilot-live`). The only accepted credential directory is the fixed systemd service path `/run/credentials/catruler-photo-retention.service`; the runner walks root-owned non-writable parent directories with no-follow descriptors and verifies the entry and directory identities. No alternate ambient path is accepted. Never echo credentials, put them in process arguments, log them, or copy production data into tests. No ambient DB URL is consulted. Existing loopback TCP bridge is not enough for this unit; provision and review a Unix DB socket instead, or revisit architecture separately.
4. Install neither unit nor timer until QA, migration, target identity, backup/recovery and owner deployment approval are complete. Unit schedule is 04:00 UTC daily, persistent and singleton; it has no automatic restart. An overdue persistent timer may start immediately after activation, so first enablement needs separate owner approval. Systemd 75s start deadline; worker 60s overall. Host NTP must report synchronized; actual UTC compared against monotonic before any destructive call, with fresh DB clock within 5s. No provider or remote service is reachable (AF_UNIX only). No systemd installation or production run is required to validate these files.

Ship the reviewed `app/publication_queue/retention_catalog.py` alongside `tools/catruler_photo_retention.py` in the standalone release, with the original import paths under its working directory.

### Reviewed migration ordering (not an activation command)

- Bare: establish the exact reviewed pre-TTL catalog without `catruler_admin_prep`; apply `photo-retention-v1.sql` and `photo-retention-acl-v1.sql`. The bare path does not install the ADMIN compatibility migration.
- ADMIN: only the exact independently identified raw ADMIN catalog may enter the reviewed TTL transition. Both orders (ADMIN first or TTL first) must converge: after both schemas and their respective ACLs are installed, apply the additive `photo-retention-admin-compat-v1.sql` before runtime readiness or starting the retention runner. The intermediate raw ADMIN hash is migration-only, never a permitted runtime mode. Independently validate the final catalog, mode, ACLs and rollback evidence before any activation.

## Bounded behavior

- One dedicated unpooled session holds the SQL run lock. A second invocation cannot acquire the lock and does nothing. A false lock response can also mean a disabled/mismatched target, so the runner reports only `lock_not_acquired`, not a proven active peer. SQL routines must enforce the same role, target and lock. Each expiry is one transaction, SQL uses its own present clock, not the caller's timestamp as age authority.
- Cumulative caps: 24 examined rows including held/busy/legacy, 6 successfully handled slots, 8 MiB maximum logical bytes per slot (successful purge ACK must be strictly positive; all non-purge ACKs report zero), 48 MiB per run, 1s lock timeout and 5s statement/each call. No new candidate with <10s remaining in the full 60s budget: reserve up to 5s of cleanup while requiring at least 5s of remaining work capacity before starting a clock-check/expiry sequence. Every call remains bounded by the usable remaining time; no same-run wrap. The queue page and cursor getter return indexed metadata only; known legacy rows without occurrence are skipped and advanced rather than expired. Only a genuinely empty next page permits cursor reset; cycle then stops. No unbounded count or scan is issued by the runner.
- On known outcome only, advance the durable cursor using CAS. If expiry transaction or cursor ACK is unknown, stop all further mutation and never replay/advance in the same run. Close the prior connection first, then the separate read-only receipt query may confirm `purged` for the exact candidate. `absent`, HOLD, missing or failed receipt are **unknown**, never evidence of no effect. If teardown itself is uncertain, do not query. Normal shutdown unlocks and closes; connection loss ends the DB session lock.
- Output fixed categories and bounded counters (`examined`, `successful`, `logical_bytes`, `advanced`, per-outcome counts, cycle-complete, receipt state), never raw photo bytes, IDs, exception strings, credentials, or exact backlog count. Tri-state `more_pages` signals known unprocessed rows after the current cursor (`true`), observed empty next page (`false`), or unknown (`null`, including exact-cap stop and uncertain ACK). Tri-state `backlog_present` is true on observed holds/busy/legacy/ineligible or known unprocessed rows; false only after a bounded complete cycle beginning at NULL with no observed remaining/held candidate; otherwise unknown. This is observation of the aged-photo candidate set, not a contemporaneous global count or proof against concurrent arrivals. SQL retains the immutable receipts. Logical byte count is not a claim about immediate physical disk reclamation: TOAST/VACUUM/backups are separate retention/storage concerns.
- `python -m tools.catruler_photo_retention` without `--run` never opens credentials or DB. The deployed singleton explicitly passes `--run`; it will refuse absent/invalid credential or role/clock mismatch. Upward caps/config changes require architecture review.

## Verification

Pure runner tests use fake SQL sessions and simulated clocks, and verify limits, cursor fairness, unknown outcomes, no credential/provider disclosure and no wire connection. Use `pytest offline_tests/test_catruler_photo_retention.py` in the isolated offline test environment. If the wider project conftest is unavailable, the pure fake-only test file has its own autouse socket guard and can be run with `python -m pytest --noconftest -c /dev/null -p no:cacheprovider -q offline_tests/test_catruler_photo_retention.py` from repository root with its verified pytest/pytest-asyncio dependencies and a disconnected network namespace. Pure tests do not establish actual PostgreSQL ACL, age/retention correctness, old/new coexistence, service-user filesystem permissions, local socket, systemd clock synchronization or successful production execution; these require their own exact isolated integration/deployment checks. Timer static syntax verification does not enable or start it.

### Disposable PostgreSQL regression fixture

Use an unprivileged Linux environment with a cached, exact PostgreSQL 16.13
image (the fixed image ID is in the fixture), rootless Podman, suitable project
Python dependencies including locked asyncpg 0.31.0 and SQLAlchemy, and at least
2 GiB currently available host memory. No remote pull, network bridge, real
credentials, production database or actual systemd unit is used. The pinned
base Git object must be locally available. Run sequentially, not concurrently:

```sh
python -B deploy/catruler-queue/photo-retention-fixture/run_fixture.py --preflight
python -B deploy/catruler-queue/photo-retention-fixture/run_fixture.py --run broad
python -B deploy/catruler-queue/photo-retention-fixture/run_fixture.py --run runner
python -B deploy/catruler-queue/photo-retention-fixture/run_fixture.py --run readiness-cap
python -B deploy/catruler-queue/photo-retention-fixture/run_fixture.py --run admin-compat
python -B deploy/catruler-queue/photo-retention-fixture/run_fixture.py --run wall-alias-fix
```

The fixture checks every source pin before any container is created and before
starting its owned, network-none PostgreSQL instance; it refuses insufficient
memory or changed pins. It uses a private Unix socket parent and verifies the
image's exact startup permissions. The synthetic rows deliberately include
older malformed or legacy records and transaction cuts; no real records are
loaded. The broad phase checks actual rollback, locks, held/future/legacy
rows, immutable receipts and metadata, fresh versus upgrade catalogs. The
runner phase uses the actual SQL client with synthetic clock-sync readiness and
checks six purges/48 MiB, oldest held and subsequent slot preservation. The
readiness-cap phase checks old/new identity readiness and restricted role ACL
negative cases, and server-side 24/25 examined boundary with final readback.
The fourth `admin-compat` phase validates both migration orders, rejection of
raw/mixed intermediate catalogs, the final exact ADMIN mode, relation shape and
ACLs, marked real-runner admission, and negative and interruption cases. The
new phase requires its own independent actual qualification; it is not covered
by the earlier three-phase results. The narrow `wall-alias-fix` phase verifies
the final ADMIN migration readiness, exact four-saved wall reservation and
wrong-owner/three-saved/missing-admission rollback, then marked exact/remap
retention, held/forgery denial and transaction-cut readback. It does not
repeat the unaffected broad, runner or readiness-cap cases.

The three corresponding scoped local qualification runs were completed with
separate exact evidence: broad R4 passed through fresh/upgrade, R5 passed the
actual runner, R6 passed the remaining cap and runtime-readiness checks. Earlier
harness failures are retained in private qualification evidence. The portable
consolidation above has been preflight-checked; its full invocation is still
required in future CI. This evidence does not establish a production migration,
restore of a real backup, service/timer activation, physical disk recovery, or
actual production photo retention. Do not enable this job solely from these
local test results.

### Storage and rollback

The 720-hour gate uses the maximum of the due time, deadline, accepted wall
acknowledgement and independently confirmed publication event/observation, all
finite UTC instants. It accepts both typed exact ordered-reference confirmation
and independently verified publication with unequal references/content status
unverified; it never changes the latter content result to exact. Original
ordered source and final reference pairs, both digests, original frame sizes
and hashes, caption, post identifier, proof and other queue/analytics metadata
remain in the immutable receipt and original records. Future, active, unknown,
failed, legacy or held occurrences are not purged. Administrative/forensic hold
is scoped and append-only; concurrent purge/hold is serialized via the existing
occurrence lock. The 8 MiB per-slot limit covers both copies of four bounded
1 MiB images, not physical allocation.

This is logical byte removal only. PostgreSQL MVCC, TOAST, WAL, filesystem
snapshots and backups may retain physical bytes under their independent
retention policies; ordinary maintenance may eventually reclaim space. Do not
run VACUUM FULL or overwrite historical backups as part of this job. Once an
image has been purged, downgrading to a byte-required schema is not safe;
restoring a pre-expiry backup is a separate, reviewed recovery procedure that
may resurrect media or lose later state. Keep the receipt and explicit
compatibility branch; any migration or recovery of the live database is a
separate release decision.
