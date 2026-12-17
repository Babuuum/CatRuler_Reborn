"""Add global model availability overrides, without changing user selections."""

import sqlalchemy as sa

from alembic import op

revision = "7b3d2e8a610f"
down_revision = "5e2a7b1c4d90"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "model_availability",
        sa.Column("kind", sa.String(5), primary_key=True),
        sa.Column("model_key", sa.String(64), primary_key=True),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("reason", sa.String(16), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.CheckConstraint(
            "kind IN ('text', 'image')", name="ck_model_availability_kind"
        ),
        sa.CheckConstraint(
            "(enabled AND reason IS NULL) OR "
            "(NOT enabled AND reason IS NOT NULL AND reason IN ('maintenance', 'unavailable'))",
            name="ck_model_availability_reason",
        ),
    )


def downgrade() -> None:
    # Operational acceptance required: this removes all disable policy records.
    op.drop_table("model_availability")
