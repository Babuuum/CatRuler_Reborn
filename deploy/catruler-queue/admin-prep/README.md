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
