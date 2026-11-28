from datetime import date
from pydantic import BaseModel


class WatchlistRequest(BaseModel):
    user_email: str
    symbol: str


class OHLCVResponse(BaseModel):
    symbol: str
    date: date
    open: float
    high: float
    low: float
    close: float
    volume: int


class AveragePriceResponse(BaseModel):
    symbol: str
    days_requested: int
    days_used: int
    average_close: float
