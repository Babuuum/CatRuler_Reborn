"""Store provider-account billing evidence separately from authorization."""

import sqlalchemy as sa

from alembic import op

revision = "620fc1579fbd"
down_revision = "d61121e2c38a"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "provider_account_billing",
        sa.Column("provider", sa.String(32), primary_key=True),
        sa.Column("account_id", sa.String(32), primary_key=True),
        sa.Column(
            "zero_cost_guaranteed",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
        sa.Column("dashboard_status", sa.String(8), nullable=True),
        sa.Column("dashboard_observed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "machine_status", sa.String(12), nullable=False, server_default="unverified"
        ),
        sa.Column("machine_source", sa.String(40), nullable=True),
        sa.Column("machine_verified_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("machine_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "provider = 'cloudflare' AND account_id ~ '^[0-9a-f]{32}$'",
            name="ck_provider_billing_normalized_account",
        ),
        sa.CheckConstraint(
            "(dashboard_status IS NULL AND dashboard_observed_at IS NULL) OR "
            "(dashboard_status IS NOT NULL AND "
            " dashboard_status IN ('free', 'paid', 'unknown') AND "
            " dashboard_observed_at IS NOT NULL)",
            name="ck_provider_billing_dashboard_observation",
        ),
        sa.CheckConstraint(
            "(machine_status = 'unverified' AND machine_source IS NULL AND "
            " machine_verified_at IS NULL AND machine_expires_at IS NULL) OR "
            "(machine_status IN ('free', 'paid', 'unknown') AND "
            " machine_source IS NOT NULL AND machine_source = 'official_provider_billing' "
            " AND machine_verified_at IS NOT NULL AND machine_expires_at IS NOT NULL "
            " AND machine_expires_at > machine_verified_at)",
            name="ck_provider_billing_machine_proof",
        ),
        sa.CheckConstraint(
            "zero_cost_guaranteed = (machine_status = 'free')",
            name="ck_provider_billing_affirmative_proof",
        ),
    )


def downgrade() -> None:
    op.drop_table("provider_account_billing")
