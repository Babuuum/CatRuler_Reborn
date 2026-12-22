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
   policy, target, arm, schema or roster. Application DB role has read-only
   access to the existing channel and account-billing fields. Use peer with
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
* `free.json`: actual trusted per-account evidence with the provider fields
  in the resolver contract except `token_fd`, observed and expiring in at
  most five minutes. Do not advance timestamps from cached evidence. The
  supervisor also demands the existing account-specific billing evidence via
  the app resolver. A recurring trusted Free evidence producer has not yet
  been established for the deployment; without it the service intentionally
  cannot sustain a three-day run. Hard free cap does not imply available quota.
* `plan.json`: `{"control": <exact RuntimeSpec>, "run": []}` initially.
  The UTC due and deadline must be genuinely future; materialization requires
  time remaining before T−10. For the later pilot, use the *identical* control
  spec and nine fresh specs, at local Moscow 12:00/16:00/20:00 over three
  consecutive days; all share the same scope/epoch, with unique occurrence
  IDs. Do not edit plan identity after writing the arms. Terminal predecessor
  UNKNOWN/denied blocks subsequent sends; operator must reconcile it rather
  than create a replacement roster.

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
