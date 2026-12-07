from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import BigInteger, CheckConstraint, DateTime, ForeignKey, Numeric, String
from sqlalchemy.orm import Mapped, mapped_column, relationship

from .database import Base


def utcnow():
    return datetime.now(timezone.utc)


class Portfolio(Base):
    __tablename__ = "portfolios"
    user_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    user_email: Mapped[str] = mapped_column(String(320), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="ACTIVE")
    cash: Mapped[Decimal] = mapped_column(Numeric(18, 4), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    positions: Mapped[list["Position"]] = relationship(cascade="all, delete-orphan", lazy="selectin")
    # Invariante 1 e stato di chiusura garantiti anche dal database
    __table_args__ = (
        CheckConstraint("cash >= 0", name="ck_cash_non_negative"),
        CheckConstraint("status IN ('ACTIVE', 'CLOSING')", name="ck_portfolio_status"),
    )


class PortfolioLifecycle(Base):
    """Persistent per-user gate; CLOSED prevents delayed requests recreating a portfolio."""

    __tablename__ = "portfolio_lifecycle"
    user_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="OPEN")
    __table_args__ = (
        CheckConstraint("status IN ('OPEN', 'CLOSING', 'CLOSED')", name="ck_portfolio_lifecycle_status"),
    )


class Position(Base):
    __tablename__ = "positions"
    user_id: Mapped[str] = mapped_column(
        ForeignKey("portfolios.user_id", ondelete="CASCADE"), primary_key=True
    )
    symbol: Mapped[str] = mapped_column(String(16), primary_key=True)
    quantity: Mapped[int] = mapped_column(BigInteger, nullable=False)
    __table_args__ = (CheckConstraint("quantity >= 0", name="ck_qty_non_negative"),)


class AppliedOrder(Base):
    """Registro degli ordini elaborati: base dell'idempotenza (invariante 2)."""
    __tablename__ = "applied_orders"
    order_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    user_id: Mapped[str] = mapped_column(String(36), index=True, nullable=False)
    symbol: Mapped[str] = mapped_column(String(16))
    side: Mapped[str] = mapped_column(String(8))
    quantity: Mapped[int] = mapped_column(BigInteger)
    price: Mapped[Decimal] = mapped_column(Numeric(18, 4))
    status: Mapped[str] = mapped_column(String(40))
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
