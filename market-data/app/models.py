from datetime import date as dt_date

from sqlalchemy import BigInteger, CheckConstraint, Date, Float, PrimaryKeyConstraint, String
from sqlalchemy.orm import Mapped, mapped_column

from .database import Base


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


class DailyPrice(Base):
    __tablename__ = "daily_prices"
    symbol: Mapped[str] = mapped_column(String(16), nullable=False)
    date: Mapped[dt_date] = mapped_column(Date, nullable=False)
    open: Mapped[float] = mapped_column(Float, nullable=False)
    high: Mapped[float] = mapped_column(Float, nullable=False)
    low: Mapped[float] = mapped_column(Float, nullable=False)
    close: Mapped[float] = mapped_column(Float, nullable=False)
    volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    __table_args__ = (PrimaryKeyConstraint("symbol", "date"),)
