"""Seed initial model policy without overwriting operator decisions.

The ledger records only rows inserted by this revision for a scoped downgrade.
"""

import sqlalchemy as sa

from alembic import op

revision = "91d4f7a2c830"
down_revision = "7b3d2e8a610f"
branch_labels = None
depends_on = None

SEEDS = (
    ("text", "hf_deepseek", "free_unverified"),
    ("text", "hf_llama", "free_unverified"),
    ("text", "hf_qwen", "free_unverified"),
    ("text", "hf_phi", "free_unverified"),
    ("image", "pollen_flux", "free_unverified"),
    ("image", "pollen_flux_realism", "free_unverified"),
    ("image", "pollen_turbo", "free_unverified"),
    ("image", "hf_sd_spaces", "free_unverified"),
    ("text", "or_gemini", "unavailable"),
    ("text", "or_mistral", "unavailable"),
)
LEDGER = "model_availability_initial_seed"
CONSTRAINT = "ck_model_availability_reason"
OLD_CHECK = (
    "(enabled AND reason IS NULL) OR "
    "(NOT enabled AND reason IS NOT NULL AND reason IN ('maintenance', 'unavailable'))"
)
NEW_CHECK = (
    "(enabled AND reason IS NULL) OR "
    "(NOT enabled AND reason IS NOT NULL AND reason IN "
    "('maintenance', 'unavailable', 'free_unverified'))"
)


def upgrade() -> None:
    op.drop_constraint(CONSTRAINT, "model_availability", type_="check")
    op.create_check_constraint(CONSTRAINT, "model_availability", NEW_CHECK)
    op.create_table(
        LEDGER,
        sa.Column("kind", sa.String(5), primary_key=True),
        sa.Column("model_key", sa.String(64), primary_key=True),
        sa.Column("reason", sa.String(16), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    seed_initial_policy()


def seed_initial_policy() -> None:
    """Insert missing initial rows only; safe to repeat after operator overrides."""
    for kind, key, reason in SEEDS:
        op.execute(
            sa.text(
                "WITH seeded AS ("
                " INSERT INTO model_availability (kind, model_key, enabled, reason)"
                " VALUES (:kind, :key, false, :reason)"
                " ON CONFLICT (kind, model_key) DO NOTHING"
                " RETURNING kind, model_key, reason, updated_at"
                ") INSERT INTO model_availability_initial_seed"
                " SELECT kind, model_key, reason, updated_at FROM seeded"
                " ON CONFLICT (kind, model_key) DO NOTHING"
            ).bindparams(kind=kind, key=key, reason=reason)
        )


def downgrade() -> None:
    # Keep pre-existing rows and operator changes (including explicit enables).
    op.execute(
        sa.text(
            "DELETE FROM model_availability AS policy"
            " USING model_availability_initial_seed AS seed"
            " WHERE policy.kind = seed.kind AND policy.model_key = seed.model_key"
            " AND NOT policy.enabled AND policy.reason = seed.reason"
            " AND policy.updated_at = seed.updated_at"
        )
    )
    # The parent cannot represent this reason. Retain the disabled state.
    op.execute(
        sa.text(
            "UPDATE model_availability SET reason = 'unavailable', updated_at = now()"
            " WHERE reason = 'free_unverified'"
        )
    )
    op.drop_table(LEDGER)
    op.drop_constraint(CONSTRAINT, "model_availability", type_="check")
    op.create_check_constraint(CONSTRAINT, "model_availability", OLD_CHECK)
