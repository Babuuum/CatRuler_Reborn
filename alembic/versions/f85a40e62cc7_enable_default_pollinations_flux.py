"""Enable the untouched initial Pollinations FLUX selection."""

import sqlalchemy as sa

from alembic import op

revision = "f85a40e62cc7"
down_revision = "f5e21b894e10"
branch_labels = None
depends_on = None

LEDGER = "model_availability_pollinations_default"


def upgrade() -> None:
    op.create_table(
        LEDGER,
        sa.Column("kind", sa.String(5), primary_key=True),
        sa.Column("model_key", sa.String(64), primary_key=True),
        sa.Column("previous_reason", sa.String(16), nullable=False),
        sa.Column("previous_updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("applied_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.execute(
        sa.text(
            "WITH changed AS ("
            " UPDATE model_availability AS policy"
            " SET enabled = true, reason = NULL, updated_at = clock_timestamp()"
            " FROM model_availability_initial_seed AS seed"
            " WHERE policy.kind = 'image' AND policy.model_key = 'pollen_flux'"
            " AND policy.kind = seed.kind AND policy.model_key = seed.model_key"
            " AND NOT policy.enabled AND policy.reason = seed.reason"
            " AND policy.updated_at = seed.updated_at"
            " RETURNING policy.kind, policy.model_key, seed.reason, seed.updated_at,"
            " policy.updated_at AS applied_at"
            f") INSERT INTO {LEDGER} SELECT * FROM changed"
        )
    )


def downgrade() -> None:
    op.execute(
        sa.text(
            "UPDATE model_availability AS policy"
            " SET enabled = false, reason = ledger.previous_reason,"
            " updated_at = ledger.previous_updated_at"
            f" FROM {LEDGER} AS ledger"
            " WHERE policy.kind = ledger.kind AND policy.model_key = ledger.model_key"
            " AND policy.enabled AND policy.reason IS NULL"
            " AND policy.updated_at = ledger.applied_at"
        )
    )
    op.drop_table(LEDGER)
