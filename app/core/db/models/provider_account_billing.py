from datetime import datetime

from sqlalchemy import Boolean, CheckConstraint, DateTime, String, false, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.db.base import Base


class ProviderAccountBilling(Base):
    __tablename__ = "provider_account_billing"
    __table_args__ = (
        CheckConstraint(
            "provider = 'cloudflare' AND account_id ~ '^[0-9a-f]{32}$'",
            name="ck_provider_billing_normalized_account",
        ),
        CheckConstraint(
            "(dashboard_status IS NULL AND dashboard_observed_at IS NULL) OR "
            "(dashboard_status IS NOT NULL AND "
            " dashboard_status IN ('free', 'paid', 'unknown') AND "
            " dashboard_observed_at IS NOT NULL)",
            name="ck_provider_billing_dashboard_observation",
        ),
        CheckConstraint(
            "(machine_status = 'unverified' AND machine_source IS NULL AND "
            " machine_verified_at IS NULL AND machine_expires_at IS NULL) OR "
            "(machine_status IN ('free', 'paid', 'unknown') AND "
            " machine_source IS NOT NULL AND machine_source = 'official_provider_billing' "
            " AND machine_verified_at IS NOT NULL AND machine_expires_at IS NOT NULL "
            " AND machine_expires_at > machine_verified_at)",
            name="ck_provider_billing_machine_proof",
        ),
        CheckConstraint(
            "zero_cost_guaranteed = (machine_status = 'free')",
            name="ck_provider_billing_affirmative_proof",
        ),
    )
    provider: Mapped[str] = mapped_column(String(32), primary_key=True)
    account_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    zero_cost_guaranteed: Mapped[bool] = mapped_column(
        Boolean(), nullable=False, server_default=false()
    )
    dashboard_status: Mapped[str | None] = mapped_column(String(8), nullable=True)
    dashboard_observed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    machine_status: Mapped[str] = mapped_column(
        String(12), nullable=False, server_default=text("'unverified'")
    )
    machine_source: Mapped[str | None] = mapped_column(String(40), nullable=True)
    machine_verified_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    machine_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
