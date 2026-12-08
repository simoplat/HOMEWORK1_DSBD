from datetime import date as dt_date
from datetime import datetime, timezone

from sqlalchemy import (
    JSON,
    BigInteger,
    CheckConstraint,
    Date,
    DateTime,
    Float,
    Integer,
    PrimaryKeyConstraint,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from .database import Base


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class WatchlistItem(Base):
    __tablename__ = "watchlist"
    user_id: Mapped[str] = mapped_column(String(36), nullable=False)
    symbol: Mapped[str] = mapped_column(String(16), nullable=False)
    __table_args__ = (PrimaryKeyConstraint("user_id", "symbol"),)


class WatchlistLifecycle(Base):
    __tablename__ = "watchlist_lifecycle"
    user_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="OPEN")
    __table_args__ = (
        CheckConstraint("status IN ('OPEN', 'CLOSED')", name="ck_watchlist_lifecycle_status"),
    )


class Price(Base):
    __tablename__ = "prices"
    symbol: Mapped[str] = mapped_column(String(16), nullable=False)
    date: Mapped[dt_date] = mapped_column(Date, nullable=False)
    open: Mapped[float] = mapped_column(Float, nullable=False)
    high: Mapped[float] = mapped_column(Float, nullable=False)
    low: Mapped[float] = mapped_column(Float, nullable=False)
    close: Mapped[float] = mapped_column(Float, nullable=False)
    volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    __table_args__ = (
        PrimaryKeyConstraint("symbol", "date", name="pk_prices"),
        UniqueConstraint("symbol", "date", name="uq_prices_symbol_date"),
    )


# Alias di compatibilita' interna se referenziato
DailyPrice = Price


class SymbolState(Base):
    __tablename__ = "symbol_state"
    symbol: Mapped[str] = mapped_column(String(16), primary_key=True)
    last_saved_date: Mapped[dt_date | None] = mapped_column(Date, nullable=True)
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending_history")
    __table_args__ = (
        CheckConstraint(
            "status IN ('ok', 'pending_history', 'invalid')",
            name="ck_symbol_state_status",
        ),
    )


class CollectionRun(Base):
    __tablename__ = "collection_runs"
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    trigger: Mapped[str] = mapped_column(String(32), nullable=False, default="manual")
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="in_progress")
    collected_symbols: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)
    missing_symbols: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)
    credits_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    __table_args__ = (
        CheckConstraint(
            "status IN ('in_progress', 'success', 'partial', 'failed')",
            name="ck_collection_runs_status",
        ),
    )


class CreditUsage(Base):
    __tablename__ = "credit_usage"
    quota_date: Mapped[dt_date] = mapped_column(Date, primary_key=True)
    credits_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
