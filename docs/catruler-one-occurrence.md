# CatRuler: protected one-occurrence runner

This does not install a daemon, enable a timer, arm a second slot, or authorize a
live post by itself. With no arguments the command prints `disabled`. A slot may
prepare from T−10 minutes, publish only after T, and ends by its exact UTC
deadline (at most five minutes after T). A missed slot is not recreated. Existing
queue fencing and predecessor rules still apply. Use one process owner; do not
run legacy CatRuler and this runner against the same target.

## Explicit provisioning (authorized supervisor only)

Use a supervisor that can open regular root-owned, singly linked, read-only
`0400` or `0600` files and pass the numbered file descriptors to the service.
Do not place tokens, passwords or keys in command arguments, the nonsecret
spec, process logs, or ambient `.env`. Role secrets are read only from their
explicit descriptors; the channel community credential remains encrypted in the
existing application database.

```bash
python -m tools.catruler_queue_run preflight --spec-fd 3 --provision-fd 4
python -m tools.catruler_queue_run run-once --spec-fd 3 --provision-fd 4
# Optional short foreground polling of the same already-armed occurrence:
python -m tools.catruler_queue_run tick --spec-fd 3 --provision-fd 4 --ticks 10
```

The only entry source is
`app.publication_queue.deployment_resolver:resolve_runtime`. The optional
`--resolver` argument accepts only that exact literal. The spec is the complete
`RuntimeSpec` record: pinned source commit, image digest, actual host, schema,
DB name/role, restore floor, target/owner/channel/group, photo and generation
account IDs, occurrence UUID, UTC due/deadline, epoch, role source labels and
explicit `enabled: true`. The supervisor binds its SHA-256 `plan_hash()` to
the matching enabled `publication_f6.runtime_arm` row. This CLI never creates
or changes that arm. Apply the reviewed queue schema and grants first through the
separate deployment process.

The provisioning descriptor is JSON with these fields (no credential values):

- `plan_hash`, `source`, `image`, `host`, `restore_generation`,
  `old_publisher_disabled`, `exclusive_authority`, `verified_at`,
  `valid_until`: current supervisor attestations from the actual deployment,
  scoped to this exact plan (maximum five minutes). The runner also compares the
  actual process host and verifies the row, roles and identity in PostgreSQL.
  The supervisor must actually check the deployed source/image, restore floor,
  old publisher shutdown and exclusive ownership; do not copy unchecked values
  from the spec and call that evidence.
- `queue_db`, `app_db`: each has `host` (literal loopback IPv4 or an explicit
  local Unix socket directory), `port`, `database`, `role`, `password_fd`
  (nullable only for local Unix peer authentication), and `marker` (database
  COMMENT). Use unique provisioned markers and scoped roles; no external DSN,
  proxy or host discovery. Unix without a password FD uses explicit no-password
  authentication and never falls back to inherited PostgreSQL credentials.
  Queue preflight needs its DB role only; it performs
  read-only transactions and does not resolve provider, photo, community, or
  reader roles. The app DB role is read-only and needs the scoped VK channel
  configuration and account billing evidence.
- `photo`: `path` (designated directory), `uid`, `dev`, `ino`, and explicit
  initial verification permission `initial: true`. Only owner-mode-600 regular
  `token.txt` under the exact owner-mode-700 directory is read; the owner may
  atomically replace this raw, single-line token. No expiry field or file
  timestamp supplies OAuth validity. The runner rechecks the exact file
  snapshot around an official identity and scoped photo-capability check, and
  immediately before the photo operation. The local proof lasts no more than
  five minutes or the operation deadline, whichever comes first.
- `community_key_fd`: descriptor for the pre-existing app encryption key. The
  runner selects the existing encrypted community role by application owner,
  active VK channel and exact group before decryption.
- `reader`: exact `group`, previously established `anchor` post ID belonging
  to that group, spec-bound `source`, and `token_fd` (a designated read role or
  `null` to try the existing community credential). Do not guess an ID. Before
  sending, a separate read-only `wall.getById` client must affirm the exact
  anchor. An unavailable or denied probe blocks sending. After sending, that
  client confirms the exact returned ID, owner, caption and four ordered photos;
  it never writes. This is not a guarantee of wider public visibility.
- `provider`: exact `account`, `token_fd`, `direct_workers_ai: true`,
  `hard_free_cap: 10000`, `plan_change_controlled: true`,
  `allow_unknown_headroom: true`, `known_exhausted: null` or `false`,
  `verified_at`, `valid_until`. These are current supervisor attestations from
  the actual account and only allow direct Workers Free. The account-specific
  existing billing observation must also be fresh and Free. This is not proof
  that quota remains. Known exhaustion, a paid plan, Gateway, or an unverified
  route results in no paid fallback and no retry of an uncertain attempt.

Preflight does not certify external credentials or prove that a publication
will succeed. A lost commit acknowledgement does not authorize dispatch.
Unknown external outcomes are held rather than retried. Recheck the existing
receipt using the independent read role. There is no automatic rearm.
