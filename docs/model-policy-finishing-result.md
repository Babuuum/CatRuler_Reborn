# Model policy finishing result

The approved implementation was completed in the existing isolated worktree.
No worktree operations, Git metadata writes, commits, pushes, outside service
calls, dotenv reads, existing DB access or Docker operations were performed.
No dependency was added. Existing model-switch/provider/free-only code was retained.

## Changed files in this finishing pass

- `alembic/versions/91d4f7a2c830_seed_initial_model_policy.py`: new child revision, reason constraint expansion, insert-only initial policy, seed ledger and scoped downgrade.
- `alembic/env.py`: narrow autogenerate exclusion for the migration-owned ledger.
- `app/core/db/models/model_availability.py`: allow the public `free_unverified` reason.
- `app/services/model_availability_service.py`: accept that reason in operator validation/CLI choices.
- `tests/unit/test_model_availability_schema.py`: unchanged-parent/current-model checks, new head, scoped seed statements, guarded downgrade and ledger filter coverage.
- `tests/unit/test_model_availability.py`: seeded empty image catalog, disabled selection error and empty bot keyboard coverage; import ordering.
- `tests/integration/test_model_availability.py`: seeded row assertions, repeated seed/operator enable preservation, revision-function downgrade/re-upgrade, pre-existing overrides, lossy reason compatibility and DB transaction rollback.
- `tests/integration/test_users.py`: expected seeded catalog, stale stored selection preservation; explicit two-model re-enable only in the compatibility success test.
- `docs/model-availability.md`: exact initial policy, operator behavior and scoped rollback limits.
- `docs/t03-model-availability-result.md`: historical baseline label and current evidence link.
- `docs/model-policy-finishing-result.md`: this report.

## Policy claims and limits

Eight requested HF/image models receive `free_unverified`; the two old OpenRouter
keys receive `unavailable`. Their prior 404 results were supplied in the task and
were not rechecked. FLUX pricing was not established. `or_gemma4_free` is not seeded
disabled, and the independent external free-only guard remains unchanged. Registry
availability does not guarantee external readiness. No Kandinsky was added.

Seed inserts never overwrite existing policy rows. A clean migrated registry has
only `or_gemma4_free` as text and no images. Static defaults and stored selections
remain unchanged; disabled requests fail without selecting a fallback.

Downgrade uses a ledger to remove only inserted rows still matching original state,
reason and timestamp. Explicit enables and distinguishable operator edits survive.
Identical no-op disables are indistinguishable from untouched seed rows. Retained
`free_unverified` reasons convert to `unavailable` for the parent constraint, keeping
the disabled state. This is not exact data snapshot restoration. Direct SQL edits
must maintain `updated_at`. See the operational policy document before rollback.

## Executed verification

Python checks used system `python3.13` with
`PYTHONPATH=../CatRuler_Reborn/.venv/lib/python3.13/site-packages`.

- PASS: `python3.13 -m pytest tests/unit offline_tests -q -p no:cacheprovider` — **156 passed**, 3.24 seconds on final run.
- PASS (collection only): `python3.13 -m pytest tests/integration --collect-only -q -p no:cacheprovider` — **36 tests collected**; no fixture/database execution.
- PASS: `python3.13 -m black .`, followed after final code edits by `python3.13 -m black --check .` — **109 files unchanged**.
- PASS: `git --no-optional-locks diff --check`.
- PASS: `../CatRuler_Reborn/.venv/bin/ruff check` for all eight Python files changed in this finishing pass.
- FAIL: full `../CatRuler_Reborn/.venv/bin/ruff check .` — 18 findings on first execution, including one import-order finding fixed in this pass. Remaining 17 findings belong to existing free-only/provider/poster/functional-test files (E721, N818, I001). No full-tree lint success is claimed.
- NOT RUN: full `pytest` / actual integration tests. No disposable PostgreSQL ownership/isolation was verified; Docker was explicitly out of scope.
- NOT RUN: `pre-commit run -a`. Configured remote hook initialization requires outside calls/cache setup excluded by this task. Hook success is not claimed.

## Independent audits

Three independent read-only agents reviewed correctness, security and scope.
Correctness review found a ledger/autogenerate risk, fixed with the narrow filter
and an offline test; its recheck passed. Scope review's documentation and ledger
warnings were resolved and rechecked. Security review found no new critical/high
finding within inspected scope. No remaining blocker was identified by these
source reviews. Dependency CVE, deployment, repository history and live DB audits
were not performed. In-flight calls cannot be revoked by a later policy disable.

## Migration preflight / execution status

- PASS (offline analysis/revision review): parent `7b3d2e8a610f`, sole head `91d4f7a2c830`; existing migration files were not edited. New ORM reason constraint matches the new revision.
- Authorized: local code, tests, offline migration draft and review. No existing database application or deployment was authorized or attempted.
- BLOCKED (DB application): no verified disposable target identified; host, port, DB ownership and server isolation not established. No connection or Alembic CLI was executed. Localhost/default test settings alone do not prove isolation.
- NOT RUN (risk/recovery): backup/restore verification; no database was selected or mutated. An explicitly disposable target may use synthetic fixture recreation under root's authorization.
- NOT RUN (DB invariants): real constraint behavior, migration transactions, data persistence, concurrency, downgrade/re-upgrade and final live revision. Unit compilation and mocks cannot establish these.

## Remaining verification for root

After verifying a task-owned disposable PostgreSQL instance and its dedicated test
role/database/explicit local port, run the integration suite using the same Python
and dependency path. Existing test fixtures create unique temporary databases;
verify their target before executing. Run the exact revision runner through
`7b3d2e8a610f -> 91d4f7a2c830 -> 7b3d2e8a610f -> 91d4f7a2c830` and inspect policy
rows/version state. The new revision-function tests do not themselves exercise
`alembic_version` transitions. No existing or production DB should be used.
