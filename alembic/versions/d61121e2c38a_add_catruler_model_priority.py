"""Add optional autonomous CatRuler routing priorities; no seed data."""

import sqlalchemy as sa

from alembic import op

revision = "d61121e2c38a"
down_revision = "f85a40e62cc7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "catruler_model_priority",
        sa.Column(
            "channel_id",
            sa.Uuid(),
            sa.ForeignKey("channels.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("kind", sa.String(5), primary_key=True),
        sa.Column("position", sa.SmallInteger(), primary_key=True),
        sa.Column("model_key", sa.String(64), nullable=False),
        sa.CheckConstraint(
            "kind IN ('text', 'image')", name="ck_catruler_priority_kind"
        ),
        sa.CheckConstraint(
            "position BETWEEN 1 AND 3", name="ck_catruler_priority_position"
        ),
        sa.UniqueConstraint(
            "channel_id", "kind", "model_key", name="uq_catruler_priority_key"
        ),
    )


def downgrade() -> None:
    op.drop_table("catruler_model_priority")
