# Global model availability

Static model keys, provider URLs and defaults remain authoritative. After a successful
DB read, no override row means enabled. A disabled selection stays in the user
profile; the application never replaces it. Catalog reads filter disabled models.
Preference updates and generation return 409 with `model_disabled`, kind and the
public reason (`maintenance`, `unavailable` or `free_unverified`). Policy read failures return sanitized
503 `model_availability_unavailable`, including a missing migration/table.

## Operator command

Only operators with PostgreSQL credentials can write this global policy. There is
no HTTP mutation endpoint, user-role inference or dotenv loading in the CLI.
Inject `CATRULER_OPERATOR_DATABASE_URL` through the operator environment/secret
manager, outside shell history and command arguments. It must explicitly identify
a PostgreSQL asyncpg target. Do not copy application dotenv files.

```sh
python -m app.cli.model_availability --global disable text or_gemini --reason maintenance
python -m app.cli.model_availability --global enable text or_gemini
```

Disable requires a public enum reason; enable accepts no reason and clears it.
Unknown keys and invalid options are rejected before creating a connection.
Repeated identical writes preserve `updated_at`; the composite key and conditional
PostgreSQL upsert serialize competing updates. The CLI commits success, rolls back
failure and reports sanitized nonzero failures without connection diagnostics.
No long-lived policy cache exists. Use PostgreSQL READ COMMITTED (application
SQLAlchemy default) so the second pair lookup observes newer committed overrides.
A disable cannot cancel a provider call already in flight or undo completed text.
If the pair's second policy read and quota release both fail, the service preserves
the safe policy response; the existing reservation expires through its normal TTL.

## Cutover and rollback

Revision `7b3d2e8a610f` creates the override table after `5e2a7b1c4d90`.
Revision `91d4f7a2c830` expands the reason constraint and seeds the initial policy:

| Kind | Keys | Disabled reason |
| --- | --- | --- |
| Text | `hf_deepseek`, `hf_llama`, `hf_qwen`, `hf_phi` | `free_unverified` |
| Image | `pollen_flux`, `pollen_flux_realism`, `pollen_turbo`, `hf_sd_spaces` | `free_unverified` |
| Text | `or_gemini`, `or_mistral` | `unavailable` |

That historical seed disabled eight models because their free operation was
not confirmed. Revision `f85a40e62cc7` then enables only the untouched initial
`pollen_flux` selection. `pollen_flux_realism` and `pollen_turbo` remain
disabled by default. Existing operator overrides are respected. On downgrade,
only the row still matching this revision's update is restored. The operator
can amend the policy with `python -m app.cli.model_availability --global enable image pollen_flux`
using an explicitly authorized `CATRULER_OPERATOR_DATABASE_URL`.
Selection is not a hard-zero billing proof; the free-only dispatch guard is unchanged. This does **not** establish that FLUX is paid. The two old OpenRouter
keys are separately unavailable based on previously reported 404 results, not
price; no provider verification was performed in this finishing pass.
`or_gemma4_free` remains registry-enabled as the documented free option. The
external free-only guard still determines whether dispatch is allowed; catalog
membership does not establish current external availability or price.

Seed inserts use `ON CONFLICT DO NOTHING`, never update existing decisions, and
run only during migration, not at application startup or catalog reads. Repeating
the seed preserves explicit operator re-enables and timestamps. Alembic records
the applied revision, so normal repeated upgrade does not rerun its DDL.
A small migration-owned `model_availability_initial_seed` ledger records only
inserted rows and their timestamps; it is not application policy or ORM metadata.
Do not remove it while this revision may be downgraded.

Apply both reviewed revisions before deploying new code. Deploy all generation
consumers before claiming enforcement: old application processes bypass policy.
A clean upgrade has `text_model_keys: ["or_gemma4_free"]` and
`image_model_keys: ["pollen_flux"]` after the Pollinations default migration.
No image fallback is provided. User selections and static
defaults are unchanged, including defaults now disabled; generation with them
returns 409 until an enabled selection is explicitly chosen or re-enabled.
Re-enable restores catalog availability and permits retained selections on the
next request, subject to the existing external guard.

Stop new application/CLI consumers before considering downgrade. Downgrading only
`91d4f7a2c830` to `7b3d2e8a610f` removes seeded rows **only** when state, reason and
`updated_at` still match the ledger. It preserves pre-existing rows and later
operator edits, including enables. An identical no-op disable cannot be
distinguished from an untouched seed and will be removed. Remaining operator
`free_unverified` reasons become `unavailable` to satisfy the parent constraint;
the disabled state survives, but that reason conversion is lossy. Downgrade drops
the seed ledger. Re-upgrade seeds missing rows again and preserves retained
operator rows. This is a scoped policy rollback, not an exact data snapshot restore.
Direct SQL edits must update `updated_at` to be distinguishable from original seeds.

Downgrading further removes the entire policy table and all disable enforcement;
that requires separate operational acceptance. No deployment, database connection,
automatic downgrade or live toggle is part of this finishing pass. Root must
validate the revision runner and transaction rollback against a verified disposable
PostgreSQL target. Added integration tests exercise the seed and revision functions
on the fixture-created DB; they do not prove a full Alembic version-table cycle.

Current queued publication handles generated artifacts and rejects prompt-only
posts. Availability does not block publication of completed artifacts based on
current preferences, which are not artifact provenance. Any future queued generation
must enter the guarded generation service.
