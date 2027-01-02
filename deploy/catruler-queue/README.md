# CatRuler: control post, then three days

This is one ordinary systemd service, not cron or a timer. It starts inert
unless an administrator has actually materialized this exact roster. It cannot
guess missing times, repeat an uncertain publication, or extend the plan. The
child invokes the fixed existing resolver and real queue. Only the local
supervisor has the narrow host-inspection access; the publication child runs
as the locked, non-login OS user `catruler-queue`, with no supplementary groups,
no Docker socket access, and only per-call inherited read-only descriptors.
No secret goes into a command argument or into the journal.

## Before installation

1. Verify the approved Git commit and built artifact digest separately. Install
   the complete verified package and its pinned Python dependencies, root-owned
   and not group/world writable, at `/opt/catruler-queue/release` (venv interpreter
   at `venv/bin/python`). Disable executable path overrides. Create the dedicated
   `catruler-queue` account with a unique non-root group. Do not copy the checkout
   containing local credentials, git metadata, or uncommitted changes.
2. On the confirmed destination, stop/mask the known old system *and* user
   publishing units and disable restart for the old publishing containers.
   Census exact unit and container names before any action; don't stop the
   pilot database or Redis to prove publisher exclusion. Root's preserved
   control of those mechanisms is a prerequisite; new manually started
   publishers must not compete. Check ownership, restore generation, current
   database marker/roles/schema/epoch and backup; use the approved DB only.
   An isolated database with no accessible Unix socket/loopback route cannot
   be used as-is. Provision the exact route separately; do not expose PG publicly.
3. Apply the reviewed schema upgrade as the non-worker queue owner before
   arming. On an existing durable schema the additive statement is
   `publication_f6.claim_policy_limit` plus its PUBLIC revocation (see
   `schema.sql`); do not rerun the full CREATE schema against existing data.
   For the community-album route, after the identity V1 and V5 diagnostic
   schema are installed, apply vk-album-blank-retry-v6.sql as the stopped
   database owner. It changes only the diagnostic CHECK: exact five-key
   album blanks with matching album/group and complete transport proof can
   acquire a fresh temporary URL, up to three attempts; no save/wall retry.
   The preflight deployment must pin the new diagnostic catalog fingerprint.
   Provision a unique database COMMENT marker and the previously reviewed
   target/policy scope. Do not delete historical queue rows to make arming pass.
   A dedicated queue role needs CONNECT/USAGE, SELECT on the queue tables, EXECUTE
   on `claim_policy_limit(text,integer,bigint,boolean,text,text)`, and narrow
   write grants for `prep_budget`, `generation_item`, `vk_run`, `vk_item`,
   `vk_intent`, and INSERT on `event` plus sequence USAGE. Appointment UPDATE
   is field-scoped only: state, owner, epoch, wall_group_id, lease_until,
   prep_attempts, prepare_started, dispatch_started, caption, frames,
   frame_hashes, bridge_refs, accepted_at, post_id. Never grant table-wide
   UPDATE on appointment, nor INSERT/DELETE or UPDATE on its roster columns.
   Role must not own/be a member of its administrator or be able to change
   policy, target, arm, schema or roster. For the live Billing Read mode, create
   a separate app login with only CONNECT and the two exact scope views below
   (no base-table rights or administrator memberships). Use peer with
   explicit OS mapping or local-loopback scoped passwords; avoid /tmp Unix paths
   with the service's sandbox.
4. The designated photo directory must be anchored using its actual device
   and inode, owner-only mode 0700, and readable by the dedicated publication
   uid; the raw (single-line) file is owner-only 0600. Set up the already
   approved owner's atomic update into this exact buffer using the dedicated
   uid, without printing/copying the secret into logs or this repository. Do
   not ask the application to inspect unrelated home files. The existing
   read-only verification and compare-before-use remain in force.

## Explicit local inputs

Create root-owned, singly linked, non-world-writable paths under
`/etc/catruler-queue`; each JSON file must be root 0600 (or 0400), replaced
atomically. The formats are validated, not shell-evaluated.

* `local.json`: `legacy_units` (system units), `legacy_user` and
  `legacy_user_units` (old user's manager), `legacy_containers` (old publishers
  only), `restore_generation` (actual audited restored generation), and
  `queue_marker` (exact database COMMENT). Supervisor checks actual synchronized
  clock, hostname, masked+inactive units, and exited-only container metadata
  with restart disabled. Enablement absence is not accepted. An inaccessible
  user manager or unaccounted legacy user unit blocks dispatch.
* `bundle.json`: trusted release `source`, `image`, and `files` mapping from
  relative installed paths to SHA-256. Include every project Python file
  beneath app/ and tools/. Keep the package and venv immutable to the worker.
  This matches the installed extracted artifact bytes, not a running Docker
  image; verify upstream artifact identity before creating the seal.
* `roles.json`: `queue_db`, `app_db`, `photo`, `reader` as in the
  [resolver contract](../../docs/catruler-one-occurrence.md), but password/reader
  references are names or null (not integers): respectively `queue-password`,
  `app-password`, `reader`. `community_key_fd` is the name `community-key`.
  `provider` is a raw reference `"provider"` or
  `{"source":"existing-cloudflare-env","dev":<directory device>,"ino":<directory inode>}`.
  The latter
  opens only the already-designated
  `/home/babuuum/.local/share/catruler-pilot-private-v1-generation/cloudflare.env`
  via systemd's explicit one-file `LoadCredential` projection. Verify original
  root/0600 source identity and that it is not a symlink during installation;
  the standalone preflight can instead open the exact pinned directory without
  following symlinks. The role accepts the two literal `CLOUDFLARE_ACCOUNT_ID` and
  `CLOUDFLARE_API_TOKEN` lines (no sourced shell, no interpolation). Account
  must match the spec; the supervisor passes the already opened protected
  descriptor and the resolver parses it only after reaching admitted generation.
  If PID 1 cannot provision the historical source, use the existing protected
  provisioner/role source; do not broaden service permissions. The systemd
  projection persists only for the unit instance; restart on approved key change. Other named references are root-only raw files under `roles/`.
  The existing encrypted community role is retrieved from the scoped app DB.
  Reader anchor is an actual previously established wall post; do not guess it.
* `roles.json.billing_evidence` optionally enables recurring evidence:
  `{"mode":"free_inferred_no_subscription","account":"<exact account>","plan_change_controlled":true}`.
  Only use an already-authorized owner-controlled exact account; the separate
  root-owned 0400/0600 `roles/billing-read` credential needs Cloudflare **Billing Read**
  for that account, never generation, access mutation, or subscription write.
  This mode does not read `free.json`. A fixed preflight first proves the
  current host/DB/arm/epoch, prep slot and predecessor without opening any
  operational credential. Only after admission does a new child get the
  dedicated descriptor and obtain one bounded, TLS-verified GET to the exact
  account's unfiltered `/subscriptions` endpoint. A successful complete
  page-1/per-page-25 empty result plus the historical exact owner-observed
  Workers Free database row yields `free_inferred_no_subscription`, not a
  dashboard observation and not a remaining-quota assertion. Paid/unknown or
  contradictory evidence, missing scope, nonempty/malformed/incomplete pages,
  denied access, timeouts and redirects stop generation. A fresh proof is reused
  only for the same admitted preparation, maximum five minutes or its earlier
  deadline; no timestamp extension or re-stamping of app rows. The last gate
  rechecks proof and policy before any cost call. Direct Workers AI only;
  no Gateway, changed account, paid fallback, upgrade, or retry of probe
  within or after interruption of the admitted operation. The root-owned
  systemd StateDirectory `/var/lib/catruler-queue` records a durable once-only
  receipt for the exact occurrence/plan before opening its Billing descriptor.
  Preserve these receipts alongside the database across restores; never delete
  them to retry or rearm an occurrence. A ready independently proven material
  stage can still publish inside its existing window, without the Billing
  descriptor or another subscription request.
* Without explicit recurring mode, `free.json` is the unchanged manual
  path: trusted per-account evidence with the prior provider fields except
  `token_fd`, observed and expiring in at most five minutes. Do not advance
  timestamps from cached evidence. The existing app observation must pass its
  original 24-hour limit. With recurring mode, actual quota and successful
  publication still require independent confirmation.
* `plan.json`: `{"control": <exact RuntimeSpec>, "run": []}` initially.
  The UTC due and deadline must be genuinely future; materialization requires
  time remaining before T−10. For the later pilot, use the *identical* control
  spec and nine fresh specs, at local Moscow 12:00/16:00/20:00 over three
  consecutive days; all share the same scope/epoch, with unique occurrence
  IDs. Do not edit plan identity after writing the arms. Terminal predecessor
  UNKNOWN/denied blocks subsequent sends; operator must reconcile it rather
  than create a replacement roster.
  This nine-slot roster describes the original non-marked path, not the current
  owner-approved marked-stock stability pilot (two slots at 08:00/20:00 MSK
  for three days). Do not use the legacy roster to bypass marked-stock per-slot
  admission, UTC-day allowance or strict identity checks.

## Exact application grants (recurring Billing Read mode)

Run `psql -X -v ON_ERROR_STOP=1 -v owner_id=... -v channel_id=... -v group_id=...
-v cloudflare_account=... -v app_role=... -f deploy/catruler-queue/app-scope.sql`
as the existing trusted app schema administrator on the verified application
database; arguments are identifiers, never credentials. The app role must be
separate and not inherit SELECT or write rights on any app base table. Grant
CONNECT as needed and only the schema/view rights from the template. The
security-barrier VK view exposes only the intended active VK channel and
ciphertext; no Telegram credential table is accessed. The second view exposes
only the exact account's existing billing status metadata; the runtime makes
no dashboard/DB observation writes. The runtime verifies both bindings again
and rejects missing/multiple rows or broad effective privileges. The read-only
ACL check covers the role, role memberships (including roles it can become),
effective PUBLIC/direct/inherited table and column privileges, required
security-barrier views, and owner/admin/schema mutation privileges. This
installation template never removes existing grants implicitly: use a fresh
least-privilege app role or independently reconcile existing grants before
admission. Do not install an ad hoc broader view.

Cloudflare references: [List account subscriptions](https://developers.cloudflare.com/api/accounts/subscriptions/methods/get/)
and [Workers plan and billing](https://developers.cloudflare.com/workers/platform/pricing/).

## Commands (only once each authority has been verified)

Run the materializer from the installed bundle using an administrator FD
(e.g. `/etc/catruler-queue/admin.json`, with `password_fd` pointing to an explicit
readonly inherited FD or null for a local Unix peer). Never provision the
admin descriptor or password into the service.

```bash
cd /opt/catruler-queue/release
# Example only: use known descriptors in your approved installation.
sudo bash -c 'exec 3</etc/catruler-queue/plan.json 4</etc/catruler-queue/admin.json;
  exec venv/bin/python -s -B -m tools.catruler_queue_install control --plan-fd 3 --admin-fd 4'
sudo install -m 0644 deploy/catruler-queue/catruler-queue.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo install -d -o root -g root -m 0700 /run/catruler-queue
# Read-only host/queue preflight: only the explicit queue DB credential may
# be opened. No operational credential file/FD, provider Free evidence, app DB,
# photo or VK handle is loaded. It is not a dispatch-readiness verdict.
# Do not run concurrently with the service.
sudo venv/bin/python -s -B -m tools.catruler_queue_supervisor --preflight
# Only after fresh evidence and authorization:
sudo systemctl start catruler-queue.service
sudo journalctl -u catruler-queue.service -n 40 --no-pager
```

Check control success independently (target, precise post ID, caption and four
ordered distinct pictures). For the separately authorized pilot, stop the
service, atomically replace plan.json with the approved exact 9 plus the
confirmed control, run the same installer with `pilot` instead of `control`,
then preflight and start. Idempotent calls accept only the existing exact
plan. Do not put an unresolved materializer error on auto-retry; inspect the
committed roster read-only, especially after an acknowledgement loss. If
systemd is interrupted during a wire intent the database still governs; do not
clear pending/unknown or bypass the predecessors. Stop the service after the
bounded test; restart resumes only within an existing authorized occurrence.

### Scoped manual photo grant

The supervisor does not change permissions or copy the configured manual photo
grant to persistent storage. The production grant is the existing
`/home/babuuum/.config/catruler-private/token.txt` owned by `babuuum`
(directory 0700, file 0600, anchored device/inode). Root does not need
CAP_DAC_OVERRIDE or CAP_DAC_READ_SEARCH: only the broker thread assumes the
source owner's filesystem identity during an anchored read, and restores it
immediately. A private per-child socket ticket binds plan, epoch, group and
deadline. The worker receives one sealed read-only anonymous descriptor,
acknowledges the real queue lease before upload, and rechecks the named version
at photo wire boundaries. Invalid/missing grants before claim leave the slot
ready. No preflight or unrelated worker requests a grant.

The optional reader record `"shared_photo": true` is restricted to group
209710041, verified anchor 193, and no reader token descriptor. A separate
read-only verifier must positively prove exact-ID wall reading on the same
snapshot before any upload. The community wall-write grant stays distinct.
If a token changes after wall acceptance, the returned ID stays protected and
the status is `accepted_unverified`; nothing re-renders or reposts. Automatic
receipt-only reconciliation with a new snapshot is deliberately unavailable in
this candidate; handle it through an explicitly reviewed read-only proof.

## Archive an untouched expired control before a fresh attempt

This is a manual administrative recovery, not an automatic retry. Stop the
queue service and confirm the worker is quiescent; keep all old publishers
inactive. Preserve the old plan and the on-disk Billing receipt. After
reviewing the current DB identity, backup, schema, and exact failed slot,
apply the additive upgrade as the queue schema owner (not the runtime):

```bash
psql -X -v ON_ERROR_STOP=1 -f deploy/catruler-queue/retired-control.sql
# Grant the exact already-approved queue runtime role SELECT only:
# GRANT SELECT ON publication_f6.retired_control,
#   publication_f6.retired_control_valid TO <exact queue role>;
# Use the original protected single-control plan FD, not the new plan:
sudo bash -c 'exec 3</path/to/exact-original-control.json 4</etc/catruler-queue/admin.json;
  exec venv/bin/python -s -B -m tools.catruler_queue_install retire-control --plan-fd 3 --admin-fd 4'
```

The migration is transactional. Do not rerun it over an already upgraded
schema; compare the exact tables, foreign keys, views and grants. Worker
mutation of retirement state is denied. Retirement requires the original
plan hash, current epoch and group, one active control, a passed deadline,
no explicit successor, and only the scheduled event (a genuine missed event
at/after deadline is permitted). Any owner, started work, planned item,
manifest, receipt, uncertain outcome, orphan or conflicting history blocks
retirement. The exact existing appointment, events and disabled runtime arm
remain. A lost commit acknowledgement gets one read-only reconciliation,
never a retried write; verify manually if reconciliation is unavailable.
Only then materialize a separately authorized future control with a new
occurrence and time. Only an independently confirmed new control can start
the nine-slot roster. Archived pairs are never explicit confirmed predecessors.

## Quarantine an expired generation reservation (no VK effect)

This separate admin operation never turns unresolved generation into success.
Keep the queue and legacy publisher stopped and verify their actual state,
the DB marker, current epoch, the original exact single-control plan, and a
recoverable backup before applying `generation-quarantine.sql` as queue schema
owner. This is additive after `retired-control.sql`; existing appointments,
generation items, consumption counters and Billing receipts are unchanged.

Grant the exact runtime role INSERT on
`publication_f6.generation_diagnostic` only; no UPDATE/DELETE. The worker's
existing SELECT on the retirement tables/view remains. The diagnostic table
has no prompt, body, URL, credentials or arbitrary exception fields.
An operator can query the observed stage, reason, HTTP status and ordinal,
and map the ordinal to the existing ledger's route. Handler entry does not
prove remote acceptance; absent diagnostics never prove no wire. No earlier
unknown result is retrospectively classified as a timeout.

After the DB deadline **and** preparation lease have expired, use the same
protected original plan FD and admin FD as `retire-control`, with mode
`quarantine-generation`. It admits only a started, incomplete generation
with exactly one unresolved reservation, no sealed publication material,
no VK run/intent/item/receipt or dispatch evidence, and no explicitly
linked successor. It leaves the old reservation in place, marks the
appointment `prep_unknown`, and disables its original arm. On uncertainty,
perform only read-only reconciliation; never clear a reservation or Billing
receipt. It does not schedule another occurrence, retry the same route, or
make the old appointment an explicit confirmed predecessor.

## Optional precise caption order, disabled by default

`caption-fallback.sql` is the additive ledger upgrade after
`generation-quarantine.sql`. The runtime role needs SELECT and INSERT on
`publication_f6.caption_attempt`, and column UPDATE only for
`state, finished_at, stage, reason, handler_entered, http_status`. Do not
grant DELETE; the seal enforces immutable attempt identity and one winner.
It applies to the dedicated CatRuler queue only, not general application
generation. The four images still require direct Workers Free and FLUX.2
Klein, with no paid, Gateway or mixed image fallback.

On the exact `roles.json` with `billing_evidence`, the optional root-only
`caption_fallback` object has two entries, both initially `null`:
`{"gigachat":null,"openrouter":null}`. That opt-in records the ordered ledger
even if only Cloudflare GLM 4.7 Flash is admissible. Without the object, the
prior policy remains. Model order is Cloudflare GLM 4.7 Flash, GigaChat-2,
then OpenRouter `z-ai/glm-5.3:free`. Cloudflare's short-caption request
explicitly disables thinking and sets 160 completion tokens.

Provision a non-null role only with fresh, separately reviewed proof of
current public usage rights and a hard zero-cost account contract, not model
branding or a successful private request. Required non-secret fields are
`account_ref`, `credential_sha256` (fingerprint of the exact approved
credential), UTC `observe_at` and `expires_at` (up to five minutes),
`hard_zero`, `public_use`, `change_controlled` (all true), and exact
`scope`. GigaChat accepts only independently verified B2B or CORPORATE
scope (`GIGACHAT_API_B2B` or `GIGACHAT_API_CORP`), not personal PERS.
OpenRouter additionally requires `provider_slug` and `public_key_label`
exactly matching the vetted endpoint/key scope, plus firm
`provider_pricing_zero` and `byok_disabled` assertions from verified current
evidence. Its scope is `openrouter_zero_cap`; authenticated API metadata must
also prove a literal zero key cap, remaining free requests, and all-zero
pricing for the exact model. Its inference request pins one provider, disables
automatic fallback, and sets prompt/completion max price to zero. Missing,
ambiguous, stale, permission-denied and unbounded credentials never authorize
inference. No geographic/access-control workaround is attempted.

The dedicated 0400/0600 role paths are `roles/caption-gigachat` and
`roles/caption-openrouter`. The supervisor passes eligible FDs only after
the read-only preparation gate, not to standalone preflight or VK send.
The fallback opener reads only the qualifying rank's exact key. Do not copy
credentials to the plan, role JSON, repository, or logs.

Each ranked inference needs its own committed durable permission, at most
one physical attempt per rank, and the same logical caption reservation.
A verified alternate can follow a recorded unresolved attempt; the previous
attempt stays unknown, same-route retry is forbidden, and a lost commit ACK
stops preparation rather than granting another send. The winning response and
caption payload commit together. The bounded caption budget is 58 seconds,
at most 18 per inference rank and at least 60 seconds before the scheduled
time reserved for four images. The shared Cloudflare quota signal stops the
entire preparation because no approved image route remains. No late result
creates or replaces a winner.

Apply `caption-projection-v2.sql` after `caption-fallback.sql` and before
starting the v2 runtime. It extends reason checks without rewriting attempt
history. Newly prepared captions use a versioned short Russian projection of
the existing slot role and style. Image prompt bytes and seeds are unchanged.
The runtime rejects ambiguous, incomplete, malformed or overlong captions
without truncating or cleaning them; diagnostics contain fixed reason codes
and the existing HTTP status only. These codes do not resolve past unknown
effects. Existing v1 ledger entries are not recovered by replaying them.

Apply `caption-body-v3.sql` after `caption-projection-v2.sql` before running the
bounded V2 caption transport. It extends reason checks without reclassifying
historic attempts. Only this Cloudflare caption route advertises identity and
accepts one bounded identity, gzip or zlib-wrapped deflate response stream; the
image and legacy response paths retain their existing formats. A response
read, framing, size or decoding failure cannot make an attempt accepted.

After `caption-projection-v2.sql`, apply `caption-body-v3.sql`, then
`caption-admission-diagnostics.sql`, then `queue-expiry-reconcile.sql`.
As queue schema administrator, provision the dedicated local login
`catruler_queue_expiry` with no memberships/NOINHERIT, then apply
`queue-expiry-acl.sql`. Do not grant the expiry login access to base tables
or any publishing roles. The two NOLOGIN owners separate expiry and the
atomic caption closure; only the expiry definer can invoke the closure.
Write root-owned mode-0600 `expiry.json` with the
exact queue database host/port/database/marker, role `catruler_queue_expiry`,
and `password_fd` set to the protected `expiry-password` role reference
(or null only for explicitly configured local peer authentication). Run
the protected plan installer again to seal an unchanged already-materialized
roster before starting the supervisor. Expiry is a bounded DB-only tick
when no active occurrence needs service. A missing appointment writes only
an audit fact, not an appointment. An expired atomic caption with a mismatched
owner, unexpired attempt proof, or otherwise unverifiable ledger stays
untouched and deferred for operator review; it is not replayed. An unconfirmed transaction is read back
once without a second write; operational credentials are never opened.

Apply `provider-response-diagnostics.sql` after the composite queue schema and
before running the shared Provider Foundation response reader. The reader
uses one bounded raw response across the existing Cloudflare, Zveno and
Kandinsky contracts, with separate fixed diagnostics for confirmed framing,
parsing, image validation and binding failures. An unknown transport or
storage outcome is not reclassified or retried. Existing historical
diagnostics and appointments retain their values.

### Staged launch fence initialization

While the service is **stopped** and its cgroup has no surviving old worker,
verify the protected existing `/var/lib/catruler-queue` directory. Only on a
fresh fence installation, create the permanent lock exclusively; never
truncate, replace, chmod, or unlink an existing lock as part of this step:

```bash
cd /opt/catruler-queue/release
sudo venv/bin/python -s -B - <<'PY_INIT'
import os
from tools.catruler_queue_supervisor import BILLING_STATE, _state_identity, protected_path
root = os.open(protected_path(BILLING_STATE), os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
try:
    _state_identity(root)
    try:
        os.stat("child-inflight.v1", dir_fd=root, follow_symlinks=False)
    except FileNotFoundError:
        pass
    else:
        raise SystemExit("unresolved child ownership; do not initialize")
    lock = os.open("effect.lock", os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                   0o600, dir_fd=root)
    try:
        os.fsync(lock)
        os.fsync(root)
        _state_identity(root)
    finally:
        os.close(lock)
finally:
    os.close(root)
PY_INIT
```

An installed lock is a prerequisite, not a preflight side effect. Standalone
preflight holds a read-only nonblocking shared lock across the queue-only
check and rechecks the exact directory, inode and absence of an in-flight
record before reporting readiness. Missing/contended/changed locks or any
pending entry block the check before provisioning. A positive preflight is
only point-in-time, not dispatch authority.

### Child ownership unresolved

The supervisor takes the permanent root-only `effect.lock` inside the existing
persistent StateDirectory before admitting a preparation or publication child.
It records and syncs `child-inflight.v1` before invoking the child process. The
lock file is not a receipt and must never be renamed or removed. A pending
record blocks work even when it is malformed. The supervisor clears it only
after positively establishing that its exact process was reaped and the broker
thread stopped. The bounded private record identifies the original occurrence,
UTC due, sealed release/OCI, launch mode and plan digest, not credentials or
child descriptors. A plan or release replacement does not authorize removal.
Exit 78 means the supervisor intentionally stopped admitting
effects; the unit will not automatically restart for that status.

Do not remove the record just to retry or schedule another occurrence. A
trusted operator must first establish that the exact service is stopped, that
its cgroup has no surviving effect-capable process, and reconcile the existing
queue claims, Billing receipts and publication effects independently using the
original occurrence and exact known wall evidence. Absence of stdout or a
timed-out process is not proof no external effect occurred. If any result or
process ownership cannot be established, leave the record in place. If recovery
is separately authorized after this reconciliation, archive the record and
sync the archive and directory before removing the exact pending entry and
syncing the directory, under the same exclusive permanent lock and verified
root-owned directory descriptor. If removal or safe same-record restoration
cannot be synced, do not restart: independently verify storage, the fence,
the cgroup and the original DB/wall effects. No hardware-failure durability
guarantee is implied. Never replay the original uncertain effect.
The DB-only expiry tool is not a way to bypass this launch fence.

### VK intent diagnostics (native V3 candidate)

Apply `vk-intent-diagnostics-v1.sql` only as a separately authorized stopped-service migration authenticated as the exact existing schema/table owner (not a different DBA or SET ROLE) after a fresh verified backup/isolated restore and old attempt archive. Existing historical rows remain NULL; do not backfill. This additive schema changes catalog and full JSON digests; preserve historical receipts and compare the old explicit column projection. Old code remains compatible; new runtime must fail closed on missing schema or unsupported column-only grants before provider effects. The DBA must independently prove existing table-level worker UPDATE on `vk_intent` and INSERT on `event`, then separately authorize the exact existing worker's INSERT-only grant on `vk_verify_observation` (no role creation, SELECT/UPDATE/DELETE/REFERENCES/ownership). The migration itself grants nothing.

The bounded typed capsule is 111 or 176 bytes, so it can settle with the stock intent atomically without extra critical SQL. Independent successful wall comparison accompanies the stock confirmed event; it is not proof of confirmation until that transaction is authoritative. Optional unmatched verification observations occupy at most eight slots per occurrence and one row per invocation. They are skipped unless the supervisor’s conservative monotonic deadline and both actual child timeouts leave at least three seconds of margin; optional DB checkout/lock/statement/commit is bounded to one second and never retried. Missing evidence, uncertain commit and killed processes remain unknown. Decode with independent target/occurrence/due/attempt/owner/epoch/stage/ordinal/sequence and known-post correlation; never use diagnostics to authorize a request, resend or restart. The payload is closed enums/ranged fields only, never provider body, URL, credentials or arbitrary exception strings. Do not equate missing evidence with no outbound call.

### Temp upload diagnostic V4

`vk-temp-diagnostics-v4.sql` is a separate forward-only stopped-service
incumbent-owner migration after the exact V1 catalog has been verified, with
separately approved current backup/isolated restore and explicit recovery
scope. It changes only `vk_intent_diagnostic_v1` to also allow exact V4
temp-intent capsules (one GRANT, or GRANT+UPLOAD; 117/188 bytes), preserves
all historical V3 bytes and the other diagnostic constraints and grants.
The new runtime readiness requires the exact new catalog; old/new mismatches
hold before effects. No automatic rollback or repeated migration.

The existing `diagnostic_v3` column intentionally carries either sealed V3 or
temp-only V4 bytes. V4 adds categorical actual request method, trusted host
family, invocation-local transport-armed grant URL equivalence (not proof of poster acceptance), bounded Allow and media type
prefix-family classes (not full MIME parameter validation), and bounded already-read body shape; it contains no raw headers, URL,
body, material, token, or provider text. The grant comparison is advisory only,
not an assertion that the provider forbids URL reuse; it retains at most twelve 8 KiB URL paths in process memory until invocation exit and reports incomplete history as unknown. Body shape is not a
parsed response or server reason. HTTP status remains separate; HTTP405
is Method Not Allowed, not a proof of upstream cause or an authorization to
change method, repeat an upload, or replay a publication. Absent evidence
is unknown. Stock wire behavior, retry rules, settlement and the same atomic
UPDATE remain unchanged. V3 still applies to save/wall/verification and legacy
IPC.

### Temp upload V5 and bounded blank acquisition

The strict queue sends each original JPEG as one SDK-style binary multipart
part named `photo` (filename `image.jpg`, `application/octet-stream`,
`Content-Transfer-Encoding: binary`); PNG retains its existing single
`image/png` part. The exact sealed bytes and outer Content-Length are checked
before the last wire gate. Each strict temporary upload owns its separate
transport and closes it before evaluating the response; grant/save/wall/read
paths retain their original scope. No upload URL may be reused within the
invocation.

A normal temporary response must contain the three required fields. Only
`photo`, `server` and `hash` are forwarded to save, with canonical positive
integer/string server normalization. Malformed, duplicate, error/enveloped,
invalid or empty handles stop. Extra benign fields are never forwarded or
logged. The only newly permitted acquisition is a fully observed HTTP200 JSON
object containing exactly those three fields, positive integer server and
valid nonblank hash, with an empty/whitespace-only photo string. The actual
private per-reservation transport receipt must prove exact capability
consumption, inner entry, complete read, response close and owned transport
close, and no restrictive headers; a fresh committed successor also requires
the unchanged lease/runtime/supervisor time margin. It never uses an optional
diagnostic marker alone or the same URL. This shares the existing limit of
three grant/upload acquisitions per ordinal with the unchanged legacy empty
HTTP404/500/502/503/504 policy (whose existing decision uses only the status
and empty body). Only the new BLANK policy additionally rejects restrictive
response headers. No nonempty HTTP405/500, empty HTTP405, unknown transport
outcome, malformed success, HTTP401/403/429, save or wall failure gains new
retry authority. A known HTTP response does not prove that no temporary
object was created; a fresh grant can leave an orphan.

The separate stopped-service V5 migration changes only the
`vk_intent_diagnostic_v1` CHECK. Apply only as the authenticated exact current
owner after separately authorized verified backup/restore and old-attempt
reconciliation; no grants, columns, triggers, historical backfill or automatic
rollback. New runtime requires the exact V5 catalog before effects. The
existing `diagnostic_v3` bytea retains V3/V4 history and adds exact 206-byte
temp-only V5 GRANT+UPLOAD capsules. V5 adds closed wire/shape/proof/restriction
categories, not raw request/response data. The sole new durable reason
`temp_blank` requires a valid correlated V5 and private one-use receipt before
atomic prior settlement + new reservation. Lost ACK/rollback or missing proof
never permits another effect. The third eligible failure is terminal. Save,
wall and verification remain V3. Diagnostics remain advisory for operators;
never use logged bytes alone to authorize a request. No deployment or live
provider qualification is implied by isolated tests.

### Publication identity v1: publication and content are separate

The opt-in policy for a **newly approved exact plan** is
`identity_policy_version=1` and `identity_source_tree=<40-hex source tree>`.
Legacy plans omit both fields (or carry both null); their original plan hash
and exact-ordered attachment verification are unchanged. A new approved plan
covers both fields in its hash. The trusted native bundle seal for that
policy also contains `source_tree` (in addition to source, image and files),
which must equal the plan and be verified by the stopped deployment process.
The supervisor passes that verified value in the sealed provisioning envelope;
the runtime checks it with source, image, plan and installed database policy.

The separate `vk-identity-ledger-v1.sql` forward migration is stopped-service
only, under the exact existing schema owner, after a fresh independently
verified backup and isolated restore. It does not backfill historic
appointments, reinterpret V3/V4/V5 capsules or grant a new policy to an
existing occurrence. The admin inserts the policy in the same transaction
that first materializes the pending roster; subsequent materialization must
read exactly the existing policy. Apply only the reviewed role grants and
verify the complete PG16 catalog/constraints/functions/ownership and ACLs.
The previous binary must not be used over the migrated catalog without a
separate reviewed compatibility decision. Never remove the ledger to
downgrade after observations exist.

The stock worker still requires exactly four saved photos before a single
wall dispatch. A positive wall ACK binds the known VK post ID exactly once,
as before. The independent reader makes only the existing exact
`wall.getById` request for that known post. No extra metadata, CDN or hash
requests are made. It requires the correct group, post, visibility, exact
caption, four distinct valid final photo refs and a provider post date
between floor(wall reservation) and ceil(wall ACK finish). The bounded
stream must be completely read and closed, its owned transport closed, and
the role must remain current. Duplicate JSON keys, non-finite constants,
malformed/incomplete framing, stale/late/clock-skewed responses, wrong
group/post/caption/visibility/photo shape or unknown delivery cannot confirm.
No replay and no new publication or predecessor release follows an unknown
wall result or unqualified read.

For a qualified known post, publication is `confirmed` even if VK has
changed one or more attachment references. Content identity is
`exact_ref_match` only for exact **ordered signed owner/positive photo ID**
pairs; otherwise it is `unverified` (`refs_differ`). Neither a permutation,
visual resemblance nor the number of images proves content equivalence.
There is no byte-comparison or perceptual fallback in this version. Never
infer a content contradiction or deletion from a missing source reference.
Wrong independently observed group, caption, timestamp, visibility or
invalid attachment shape is a failed publication proof, not an accepted
substitute. The historical post 195 stays accepted/unverified; the separate
archive mechanism, if needed, does not retroactively confirm it.

The private one-use read ticket binds the original known post, lease,
invocation and wall ACK timestamps. The queue checks the exact policy and
bounded observation budget, atomically reserves the sole immutable START,
and issues a private ticket only after the actual START transaction commit
acknowledges. The reader clock must be at or after that DB START, and the
lease, parent/runtime monotonic bound, current role and appointment deadline
must still admit the actual inner request and its final recording. Only the
exact authenticated `catruler_queue_worker` has the new routine authority.
An accepted occurrence on restart never automatically acquires another read
in either role configuration. The new receipt stores
closed proof bits (actual inner entered, full body and response closed,
owned transport closed, role current), wall/reader timing, ordered observed
signed references or none, expected digest of four ordered big-endian
signed 64-bit owner/photo pairs, exact caption digest and source/tree/build.
The restricted worker has no direct ledger write or unrestricted SELECT;
the scoped database routine validates the stored policy/run/wall ACK,
expected digest and proof shape, then inserts the append-only receipt,
accepted-to-confirmed CAS, event and immutable TERMINAL lifecycle marker in
one locked transaction. Known unqualified outcomes may instead record a
negative receipt or one typed no-receipt terminal; an unacknowledged START,
unknown recorder dispatch/commit, expired lease or cancelled process can
leave START-only unresolved and never authorizes another read or terminal
guess. START is not evidence that the remote request entered. The database
cannot cryptographically authenticate a VK response: trusted in-process
reader custody is a mandatory additional gate. A lost commit ACK is not
authority for another read or post. The new path never emits fake legacy
`MATCH`, `PHOTOS_OK` or `CONFIRMED` capsule marks. Existing V5 temporary
upload recovery, free caps and parent/runtime/lease deadlines are unchanged.

For an approved split-policy slot the publication proof and predecessor
checks require the matching authoritative ledger. The indexed promotion
observation view describes historical observation only, never current
eligibility or permission to send; absent/legacy evidence is not fabricated.

Critical event evidence inventory for independent acceptance (not a line
coverage metric): occurrence scheduling, preparation claim/start/ready,
photo grant/temp/save intent reserve and exact close, wall intent reservation,
actual wall entry, positive wall ACK or uncertainty, independent known-post
committed read START, actual inner entry/full body/response close/transport close/current role, new ledger and terminal
append, atomic confirmation CAS/event, predecessor release or denial, exact
retirement dispatch/readback. Durable event/intent rows, V5/V3 capsules for
their original meaning, the new proof bits/ledger and supervisor's closed
result are correlated by occurrence/run/invocation. Require all critical
classes and at least 90% of all enumerated expected emissions in the
independent test matrix, including negative cases. A timeout/cancellation
without a valid receipt is explicitly unverified, not fabricated proof.
Neither tokens/access keys nor raw media/response/URLs/caption text belong
in diagnostic logs; stored caption/reference data is restricted queue data.


### Advisory provider wire trace v1

Only the trusted non-preflight resolver for a slot explicitly approved with
`identity_policy_version=1` enables the fixed local provider wire sink. Legacy
and default runtimes do not send these supplemental records. Each record is
one actual active-route phase: Cloudflare subscriptions, caption, image;
GigaChat OAuth and completion; OpenRouter key, model and completion. No dormant
route is enabled by tracing.

A trace is scoped to the real occurrence, UTC due, epoch and plan hash; the
invocation is included only when present. Billing starts before the claim and
has no fabricated owner/ordinal/rank. After claim, the actual owner/ordinal/rank
bind inference; OpenRouter key/model reads are separately marked rank admission
and share only the actual client-close evidence. One local random trace nonce
is not a provider, claim, or publication ID. The trace never authorizes a wire
operation or substitutes for a durable reservation, receipt or history row.

In-memory milestones describe actual inner entry, bounded HTTP metadata,
natural body completion, successful underlying response/transport close and
terminal parser/authority status. `business_decision` reports the existing
operation decision; `terminal` is the effective evidence outcome and remains
UNKNOWN for missing, contradictory, partial, interrupted or incomplete wire
evidence. Only a proved pre-wire denial can be denied without observed entry.
A prebuffered, abandoned or failing stream cannot fabricate completion.

Only after the existing safe terminal decision (and observed DB acknowledgement
where applicable) is one bounded canonical JSON record attempted through the
fixed local nonblocking Unix datagram journal sink (`/run/systemd/journal/socket`,
`SYSLOG_IDENTIFIER=catruler-provider-wire`, `PRIORITY=6`, maximum packet 8192 B).
No retry, alternate sink, new provider request, extra body read/close, or detached
cleanup is created. Drop/overflow/unavailable sink means supplemental evidence
is missing, not permission to retry; a successful local datagram send is not
proof of durable journald retention. Deployment must separately qualify effective
read-only journal access and retention before claiming production delivery.
Secrets, headers/URLs, provider bodies, prompts, captions, media and raw exception
strings are never emitted. Existing free caps, route decisions, time budgets,
queue transactions and authoritative publication policy remain unchanged.

### Marked stock: VK admission before provider work

For a marked slot the supervisor first checks the protected queue-only recovery
receipt, then spends a separate root-private per-plan `auth-intent` before the
bounded `auth-preflight` child. The latter gets the exact scoped photo broker,
reader and community grants, not a provider/billing token or stock authority.
It checks the photo principal/capability, reader anchor, and the community
principal and named wall permission by read-only VK methods. It never uploads
photo bytes or calls `wall.post`. A denied/stale/unclear result cannot claim a
preparation ticket or debit generation. The durable intent is not a permission
to retry: an existing marker after interruption requires a new separately
admitted occurrence. The due child independently rechecks authorization;
preflight success is not a guarantee of later valid credentials or publication.

The photo proof uses cancellable async HTTP, with the same principal, album and
upload-grant validation as the manual synchronous proof. The authorization work
budget is 25 seconds; the parent process has a separate 35-second lifecycle
bound. Both are clipped to the 90-second preparation claim aperture (not the
publication window). This accommodates the measured 10.66-second complete
read-only auth sequence and 14.98-second cold worker lifecycle in the actual
Ubuntu profile, plus recovered-ready proof and atomic claim. Each community
rights probe remains capped at 10 seconds. Image timeouts, staggering, retries,
generation cutoffs, and the absolute publication deadline are unchanged. The root
supervisor has the minimal additional `CAP_KILL` required to reap its own
distinct-UID child; the child gets no effective or permitted capabilities and
runs with `NoNewPrivileges`. A stuck or unconfirmed child remains a fail-closed
ownership hold. Release qualification includes a cross-UID SIGTERM/SIGKILL
rehearsal under the actual capability profile, and cancellation of a stalled
read-only response.

For an expired auth-preflight-only interruption, the owner recovery boundary
`tools.catruler_queue_recover_auth.recover_auth_continuation` may reuse the
existing zero-spend continuation v1. The dedicated worker must be absent and
the service stopped. It accepts only the exact old plan, protected auth-intent,
inflight marker hash and separately reviewed new occurrence, bound to the
current unit and database. The existing continuation transaction itself
requires no stock attempts, probe, generation or VK effects, an untouched
expired original daily allowance and a single new exact scope. Only after an
independent durable continuation readback does the owner atomically archive
the original marker under the exclusive effect lock; the auth-intent and
marker bytes are retained. The committed operation is readback-only. This
helper does not start the service, exchange configuration, mint a new daily
allowance, or recover an interrupted generation/upload/publication. Never
remove an ownership hold manually to force a new launch.

When a subsequent slot genuinely expires before any claim or effect and the
supervisor has already cleared its inflight marker, use the owner-only
`stock-unstarted-regrant-v3.sql` migration and the existing daily regrant tool's
`unstarted_exact` predecessor mode. This is not a second daily allocation:
the shared root, cost/attempt ledger, absolute ceiling, old continuation and
old regrant receipts remain unchanged. The transaction locks the old scope,
archives/disarms only an exact expired unstarted predecessor, independently
recomputes the no-effect digest in SQL, and installs one fresh successor.
Never use this mode for a dirty probe, any claim, preparation, or an unknown
external effect. The migration changes only the mode constraint and trigger
function; it verifies the exact old PostgreSQL function definition, target
and owner before changing anything. Existing `marked_quarantined` and
`confirmed_exact` proof requirements are unchanged.

The designated manual token is still updated only by its owner, in the existing
private `token.txt` file and with its existing path/owner/mode. No automatic VK
ID rotation or fallback token is implicitly authorized by this queue.

### Single-use recovery of an expired, fully prepared, unstarted marked slot

The owner-only additive `stock-ready-transfer-v1.sql` migration and
`tools/catruler_queue_ready_transfer.py` are for a **single explicit fresh
occurrence** when the old source is `missed`, has exact elapsed expiry evidence,
all five finalized ready materials and ordered unique frame/pixel hashes, and
no VK intent, upload/save/run/read, accepted post or other ambiguous effect.
This is not a retry of an `unknown` attempt. Do not recover a source with
ambiguous history, missing material, a later competing slot or an already
consumed transfer receipt.

The owner transaction must bind the old and new exact plans, protected database
identity, operation UUID, material digest and root ledger. It retires/disarms
the source and seals the new marker-backed READY material without new generation
rows, attempts, provider authority or debits. At claim the new worker must verify
the exact receipt; all existing strict multipart and exact ordered source/wall
reference checks remain required. An identical committed operation is readback
only. Never repair an ambiguous commit by manually changing the plan or ledger.
The one recovery destination receives an exact immutable `incident` retention
hold (no destination generation rows exist); the ordinary retention cursor
continues past it. No chained transfer or broadening of the old source's scope.

This additive recovery mode is gated by independent exact catalog fingerprints
for the bare queue mode; partial installations, unexpected grants/definitions,
or unsupported recovery/admin combinations fail closed. Legacy bare/admin and
ordinary stock modes preserve their existing catalog checks. Perform owner
migration only on the separately reviewed exact target and after all workers
are stopped. Preserve the existing old database and receipts. Actual release
acceptance requires independent synthetic negative/positive tests, exact
PostgreSQL catalog and ACL evidence and a single real verified publication after
valid credentials and budget are independently established.

### Group-owned album route and accepted incident archive

A new marked-stock plan with strict VK identity policy may set the protected
`photo_album_id` to a positive group-owned album ID. It is included in the
plan hash; omitting it preserves the legacy plan hash and wall-photo route.
The preflight and due checks must authenticate the photo principal and prove
exact album ownership. In album mode the upload grant and `photos.save` bind
the exact group/album ID, the multipart file is `file1`, and the one-use upload
receipt carries `photos_list`. Each saved photo must be group-owned and in the
same album. The worker never falls back to a different album or legacy upload
route. The wall read still requires the exact four ordered saved references,
the correct post/group, caption and provider date. Only explicitly recognized
bounded envelope metadata is ignored for identity purposes.

Install `accepted-incident-archive-v1.sql` after the reviewed READY recovery
migration, on the exact stopped owner database only; supply the same protected
four psql target variables as for that migration. A partial definition or an
unreviewed grant is a catalog hold. The owner-only
`tools.catruler_queue_archive_accepted.py` accepts the protected historical
source plan, admin DB identity and a separately observed exact forensic
receipt (occurrence, group, accepted post ID, caption digest, provider date,
ordered saved refs and ordered independently observed refs), and a unique
operation UUID. It applies only to the narrow already-accepted recovery
incident whose immutable original independent read did not verify identity;
all source intents must be terminal and the lease/deadline elapsed. The
receipt must prove different refs, not a successful identity match. It keeps
the original appointment, post ID, observations, events and debits unchanged,
adds an immutable retirement receipt and disables that occurrence. The exact
committed operation is readback-only. A missing or ambiguous receipt remains a
hold; never relabel it as confirmed, replay the post, or repair via ad hoc
ledger writes. A later fresh occurrence requires separate normal admission.
