from sqlalchemy import Column, String, Float, BigInteger, Date, PrimaryKeyConstraint
from .database import Base


class WatchlistItem(Base):
    __tablename__ = "watchlist"
    user_email = Column(String, nullable=False)
    symbol = Column(String, nullable=False)
    __table_args__ = (PrimaryKeyConstraint("user_email", "symbol"),)


class DailyPrice(Base):
    __tablename__ = "daily_prices"
    symbol = Column(String, nullable=False)
    date = Column(Date, nullable=False)
    open = Column(Float, nullable=False)
    high = Column(Float, nullable=False)
    low = Column(Float, nullable=False)
    close = Column(Float, nullable=False)
    volume = Column(BigInteger, nullable=False)
    __table_args__ = (PrimaryKeyConstraint("symbol", "date"),)
