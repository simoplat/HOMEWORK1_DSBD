from datetime import date
from typing import Literal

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


class PriceCollectionResult(BaseModel):
    symbol: str
    status: Literal["UPDATED", "NO_DATA", "PROVIDER_ERROR"]
    rows_saved: int = 0


class PriceCollectionSummary(BaseModel):
    status: Literal["COMPLETED", "PARTIAL_FAILURE"]
    results: list[PriceCollectionResult]
