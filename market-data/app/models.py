from datetime import date as dt_date

from sqlalchemy import BigInteger, Date, Float, PrimaryKeyConstraint, String
from sqlalchemy.orm import Mapped, mapped_column

from .database import Base


class WatchlistItem(Base):
    __tablename__ = "watchlist"
    user_email: Mapped[str] = mapped_column(String(320), nullable=False)
    symbol: Mapped[str] = mapped_column(String(16), nullable=False)
    __table_args__ = (PrimaryKeyConstraint("user_email", "symbol"),)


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
