# T03 implementation result (historical baseline)

This report records the original baseline before the later default-disable order.
Current finishing evidence is in [model-policy-finishing-result.md](model-policy-finishing-result.md).

Implementation complete as local unstaged file edits in the existing
`feat/model-availability` worktree. No worktree creation/registration/switch,
Git metadata mutation, staging, commit, push, deployment, dotenv read/copy,
existing DB connection, model API or VK API call was performed. Existing dirty
quota/free-only/provider work was retained. No independent review is claimed.
No dependencies were added or installed.

## Exact T03 edit inventory

New files:

- `alembic/versions/7b3d2e8a610f_add_model_availability.py`: only the new override table.
- `app/core/db/models/model_availability.py`: composite key, safe reason/state constraints, aware timestamp.
- `app/repositories/model_availability_repo.py`: bounded selection lookup with identity-map refresh and conditional PostgreSQL upsert.
- `app/services/model_availability_service.py`: static-key validation, fail-closed reads, catalog filtering, selection guards, committed/rolled-back operator writes.
- `app/cli/model_availability.py`: explicit global operator actions, dedicated environment target, no Settings/dotenv, sanitized outputs and argument errors.
- `tests/unit/test_model_availability.py`: catalog, settings, generation, pair recheck, outage, CLI and bot boundaries.
- `tests/unit/test_model_availability_schema.py`: offline model/migration parity, graph and PostgreSQL statement checks.
- `tests/integration/test_model_availability.py`: deferred disposable PostgreSQL persistence, idempotency, concurrency and fresh-read tests.
- `docs/model-availability.md`: CLI operation, cutover, rollback and concurrency limits.
- `docs/t03-model-availability-result.md`: this evidence and handoff.

Modified files:

- `alembic/env.py`: import the new ORM module into migration metadata.
- `app/api/routes/models.py`: injected session and thin availability-service call.
- `app/services/user_service.py`: validate all submitted selections before any preference mutation.
- `app/services/generate_service.py`: check requested kinds before quota reservation/provider construction; check both initially for pairs and recheck the captured image selection before image dispatch; preserve safe policy errors if release also fails; provider-status construction uses the same guard.
- `tests/unit/test_generate_service.py`: mock the new policy in the existing success test.
- `offline_tests/test_provider_status.py`: mock the new policy in the existing status success test; Black formatting.

Other dirty files visible in Git status predate T03 and were not edited by T03.
No existing migration, user schema column, provider URL/configuration, crypto
logic, quota repository or static model default was changed by T03.

## Executed verification

All Python commands used `/usr/bin/python3.13` with
`PYTHONPATH=../CatRuler_Reborn/.venv/lib/python3.13/site-packages`; only the
existing dependency environment was used. Tests disable dotenv and use synthetic
settings. No PostgreSQL fixture was requested or executed.

- PASS: `python -m pytest tests/unit offline_tests -q -p no:cacheprovider`;
  final run **152 passed in 3.87s**, exit 0. No skips in the final run.
- PASS: `python -m black .`, exit 0; only T03-touched files required formatting.
- PASS: `python -m black --check .`, exit 0; **108 files unchanged**.
- PASS: `git --no-optional-locks diff --check`, exit 0.
- FAIL TO LAUNCH: `python -m ruff check .`, exit 1. Installed module could not
  locate its executable (`FileNotFoundError: /usr/local/bin/ruff`). This is no
  evidence of lint success or failure in source. No installation was attempted.
- NOT RUN: `pre-commit run -a`. Configured remote hook environments/cache setup
  were deferred under the instruction not to create Git metadata. Hooks were
  inspected, not executed; no hook success is claimed.
- NOT RUN: full pytest including integration; user explicitly delegated DB
  integration to root when disposable target ownership was unproven.

Earlier local test runs found two incorrectly constructed BotAPIError test
fixtures; those fixtures were corrected. The final passing run includes them.

## Migration preflight and limits

- PASS (offline): revision graph inspected; parent `5e2a7b1c4d90`, new sole head
  `7b3d2e8a610f`. Schema parity/constraint and statement compilation tests pass.
  Migration functions were exercised with a recording mock, never Alembic env/SQL.
- Authorized: draft a new migration and ORM model, local unit/offline edits/tests.
  Deployment and existing-DB operations were not authorized or performed.
- BLOCKED (DB application only): no task-owned disposable PostgreSQL target was
  independently verified. Host/port/database/environment ownership are unknown.
  No Alembic CLI, SQL, live revision read or connection was attempted.
- NOT RUN: actual upgrade/downgrade/re-upgrade, DB constraints/persistence,
  uniqueness and concurrency. The added integration tests are ready for root
  after it verifies the disposable PostgreSQL fixture's ownership/isolation.
- NOT RUN: backup/recovery. No non-disposable target was selected or mutated.
  A fresh authorized disposable target would use synthetic fixture recreation.
- Rollback risk: downgrade removes override policy. Stop consumers and obtain
  operational acceptance before running it. No automatic downgrade is proposed.

## Requirement evidence and remaining risks

- Empty successful policy lookup preserves ordered catalog and defaults.
- Disabled catalog choices disappear; stale bot selections receive server errors.
- Preference updates validate all supplied keys before any write; existing
  persisted disabled selections remain untouched, with no silent substitution.
- Disabled requested kinds and either disabled member of a pair prevent provider
  construction, external preflight, storage and quota reservation.
- Unrelated disabled kinds do not block single-kind generation. Invalid stored
  selections retain existing rejection behavior.
- DB connection/statement failures yield sanitized 503, including pair recheck
  failures. If quota release also fails, normal reservation TTL bounds recovery.
- Operator validation precedes connection; no HTTP write route or inferred admin
  role is added. Only safe public reason enum values are accepted/stored.
- Provider-status cannot probe disabled selections; restricted counters remain.
- Existing artifact-only publication and prompt-only rejection tests pass.
- Unit mocks and offline SQL compilation do not establish PostgreSQL behavior.
- Migrate before deploying, then replace every old generation consumer before
  claiming enforcement. PostgreSQL READ COMMITTED is required for fresh pair
  reads. A later disable cannot cancel an in-flight call or undo completed text.
- Independent review/security/scope assessments remain for root; none is claimed.

## Time evidence

First explicit T03 clock sample: **2026-12-16 15:54:16 UTC** (after initial
contract/code inspection). Last verification clock sample:
**2026-12-16 16:01:40 UTC**. Measured interval: **7 minutes 24 seconds**;
initial inspection and subsequent report writing are outside that measured
interval, so this is not represented as the full turn duration. Final pytest
execution time: **3.87 seconds**.

## How root can verify

Repeat the unit/offline command above with the same dependency path. Restore a
working Ruff executable and run `ruff check .`; run configured pre-commit checks
when its Git-cache/dependency setup is permitted. After independently proving
that the test fixture targets a fresh owned disposable PostgreSQL, run
`pytest tests/integration/test_model_availability.py` and the existing integration
suite there. Validate upgrade/downgrade/re-upgrade on that disposable target;
never point the operator CLI or migration runner at an inherited existing DB.
