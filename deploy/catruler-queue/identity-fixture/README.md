# Independent VK identity lifecycle fixture

This disposable PostgreSQL 16.13 test qualifies the V1 identity schema and
forward migration (not a production operation). It uses the previously pinned
local rootless Podman image, an owned private Unix socket, `--network=none`,
no external ports, and synthetic rows/roles only. A second isolated container
restores the synthetic dump and compares the complete catalog, role, row and
sequence projections. It neither contacts VK nor uses real credentials.

Run from the repository root with an unprivileged user, Python 3.11+, Podman,
the already present pinned image (no pull), and at least 1.5 GiB
`MemAvailable`. Run serially with other PG fixtures.

```sh
python3 -I -B deploy/catruler-queue/identity-fixture/run_fixture.py --preflight
python3 -I -B deploy/catruler-queue/identity-fixture/run_fixture.py --run
```

The first command validates all eight exact relative inputs without creating a
container. The second additionally enforces the memory guard and performs the
owned fixture. No configuration arguments, live database connection, image
pull, remote socket, or automatic retry are accepted. Cleanup is restricted to
the verified owned container IDs.

`old-schema.sql` is the exact historical schema-only snapshot from commit
`8716d2121bf61041769ef49d06dbf2cd85f05498`, before identity policy, ledger and
lifecycle. Its SHA-256 is `6cfd302a9aba05a37e4137676cc0b807a1dc2bf78c14c871a54e7f68f9970cc7`.
The historical diagnostic query and previously tracked partial-prewall helpers
are reused by exact hash. The current migration and catalog oracle are
also pinned. This is intentionally a focused migration/recovery fixture, not a
substitute for the ordinary runtime and composed worker tests.

Coverage includes:

- preservation of every historical catalog item, row projection and sequence,
  with only declared additive relations/triggers/functions;
- authenticated split schema/expiry owners and worker, exact role denial,
  no old plan policy adoption, no direct ledger/lifecycle forge or legacy
  diagnostic confirmation for a new policy;
- exact accepted ACK/plan/source/build/epoch/owner/lease/current scope and
  four saved reference binding; current expiry and malformed identity denial;
- one durable START per occurrence, duplicate/concurrent invocation rejection,
  no new read capability after an ambiguous START, closed typed TERMINAL;
- exact ordered refs and distinct remapped refs, negative receipt, failed
  no-receipt terminal, and joint historical cap defence (the impossible mixed
  cohort exists only within an explicitly rolled-back synthetic transaction);
- actual process SIGKILL before and after commit for START and recorder,
  independent durable state reconciliation without replay;
- separate logical dump/restore and exact old/new rows, catalog, roles and
  sequence comparison. Both containers are removed after the test.

The ordinary CI selectors may run independently; this fixture requires a
runner that already provides the exact pinned local image and rootless private
socket topology. The preflight is safe to run in an offline checkout.
