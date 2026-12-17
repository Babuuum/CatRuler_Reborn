"""Add local per-model inference analytics, with no backfill."""

import sqlalchemy as sa

from alembic import op

revision = "f5e21b894e10"
down_revision = "a2c7d91e640b"
branch_labels = None
depends_on = None


def identity():
    return (
        sa.Column("kind", sa.String(5), nullable=False),
        sa.Column("model_key", sa.String(64), nullable=False),
        sa.Column("provider", sa.String(40), nullable=False),
        sa.Column("canonical_model", sa.String(180), nullable=False),
    )


def upgrade():
    op.create_table(
        "model_call_attempt",
        sa.Column("attempt_id", sa.Uuid(), primary_key=True),
        *identity(),
        sa.Column("attempted_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("moscow_day", sa.Date(), nullable=False),
        sa.Column(
            "response_observed", sa.Boolean(), nullable=False, server_default=sa.false()
        ),
        sa.CheckConstraint("kind IN ('text', 'image')", name="ck_model_attempt_kind"),
    )
    op.create_index(
        "ix_model_call_attempt_moscow_day",
        "model_call_attempt",
        ["kind", "model_key", "provider", "canonical_model", "moscow_day"],
    )
    op.create_table(
        "model_call_blocker",
        *identity(),
        sa.Column("blocked_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("blocker", sa.String(40), nullable=False),
        sa.Column("day_attempts", sa.BigInteger(), nullable=False),
        sa.Column("month_attempts", sa.BigInteger(), nullable=False),
        sa.PrimaryKeyConstraint("kind", "model_key", "provider", "canonical_model"),
        sa.CheckConstraint("kind IN ('text', 'image')", name="ck_model_blocker_kind"),
        sa.CheckConstraint(
            "day_attempts >= 0 AND month_attempts >= day_attempts",
            name="ck_model_blocker_counts",
        ),
        sa.CheckConstraint(
            "blocker IN ('model_disabled','availability_unknown','plan_daily_limit','plan_daily_limit_pair',"
            "'free_policy','provider_auth','provider_limit','provider_billing','provider_failure','provider_result_failure',"
            "'transport_unknown')",
            name="ck_model_blocker_type",
        ),
    )


def downgrade():
    op.drop_table("model_call_blocker")
    op.drop_index("ix_model_call_attempt_moscow_day", table_name="model_call_attempt")
    op.drop_table("model_call_attempt")
