from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    SmallInteger,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.core.db.base import Base


class CatRulerModelPriority(Base):
    __tablename__ = "catruler_model_priority"
    __table_args__ = (
        CheckConstraint("kind IN ('text', 'image')", name="ck_catruler_priority_kind"),
        CheckConstraint(
            "position BETWEEN 1 AND 3", name="ck_catruler_priority_position"
        ),
        UniqueConstraint(
            "channel_id", "kind", "model_key", name="uq_catruler_priority_key"
        ),
    )
    channel_id: Mapped[UUID] = mapped_column(
        ForeignKey("channels.id", ondelete="CASCADE"), primary_key=True
    )
    kind: Mapped[str] = mapped_column(String(5), primary_key=True)
    position: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    model_key: Mapped[str] = mapped_column(String(64), nullable=False)
