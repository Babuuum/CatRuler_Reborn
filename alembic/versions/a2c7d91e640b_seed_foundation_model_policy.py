"""Seed foundation candidates disabled; preserve all operator decisions.

Offline-authored data revision. No existing ledger or schema is modified.
"""

import sqlalchemy as sa

from alembic import op

revision = "a2c7d91e640b"
down_revision = "91d4f7a2c830"
branch_labels = None
depends_on = None

SEEDS = (
    ("text", "cf_glm_flash"),
    ("text", "zveno_gemma4"),
    ("image", "cf_flux_klein"),
    ("image", "cf_flux_schnell"),
    ("image", "kandinsky_k6"),
)
LEDGER = "model_availability_foundation_seed"


def upgrade() -> None:
    op.create_table(
        LEDGER,
        sa.Column("kind", sa.String(5), primary_key=True),
        sa.Column("model_key", sa.String(64), primary_key=True),
        sa.Column("reason", sa.String(16), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    seed_foundation_policy()


def seed_foundation_policy() -> None:
    for kind, key in SEEDS:
        op.execute(
            sa.text(
                "WITH seeded AS ("
                " INSERT INTO model_availability (kind, model_key, enabled, reason)"
                " VALUES (:kind, :key, false, 'free_unverified')"
                " ON CONFLICT (kind, model_key) DO NOTHING"
                " RETURNING kind, model_key, reason, updated_at"
                ") INSERT INTO model_availability_foundation_seed"
                " SELECT kind, model_key, reason, updated_at FROM seeded"
                " ON CONFLICT (kind, model_key) DO NOTHING"
            ).bindparams(kind=kind, key=key)
        )


def downgrade() -> None:
    op.execute(
        sa.text(
            "DELETE FROM model_availability AS policy"
            " USING model_availability_foundation_seed AS seed"
            " WHERE policy.kind = seed.kind AND policy.model_key = seed.model_key"
            " AND NOT policy.enabled AND policy.reason = seed.reason"
            " AND policy.updated_at = seed.updated_at"
        )
    )
    op.drop_table(LEDGER)
