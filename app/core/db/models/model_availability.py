"""Global operator overrides; absence means enabled after a successful read."""

from datetime import datetime

from sqlalchemy import Boolean, CheckConstraint, DateTime, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.core.db.base import Base


class ModelAvailability(Base):
    __tablename__ = "model_availability"
    __table_args__ = (
        CheckConstraint("kind IN ('text', 'image')", name="ck_model_availability_kind"),
        CheckConstraint(
            "(enabled AND reason IS NULL) OR "
            "(NOT enabled AND reason IS NOT NULL AND reason IN ('maintenance', 'unavailable', 'free_unverified'))",
            name="ck_model_availability_reason",
        ),
    )

    kind: Mapped[str] = mapped_column(String(5), primary_key=True)
    model_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False)
    reason: Mapped[str | None] = mapped_column(String(16), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
