from datetime import date
from typing import Literal

from pydantic import BaseModel, ConfigDict, EmailStr, Field


class WatchlistRequest(BaseModel):
    user_id: str
    user_email: EmailStr
    symbol: str = Field(min_length=1, max_length=16)


class OHLCVResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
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
