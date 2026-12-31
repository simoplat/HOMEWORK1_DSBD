from datetime import date, datetime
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


class LatestPriceResponse(OHLCVResponse):
    stale: bool
    expected_market_date: date
    last_successful_collection: datetime | None = None


class AveragePriceResponse(BaseModel):
    symbol: str
    days_requested: int
    days_used: int
    average_close: float


class CollectionRunSummary(BaseModel):
    run_id: str
    trigger: str
    status: Literal["in_progress", "success", "partial", "failed"]
    started_at: datetime
    finished_at: datetime | None = None
    collected_symbols: list[str]
    missing_symbols: list[str]
    credits_used: int
    error_summary: str | None = None


class ManualCollectionResponse(BaseModel):
    status: Literal["COMPLETED", "PARTIAL_FAILURE", "FAILED"]
    run: CollectionRunSummary


class OutdatedSymbolInfo(BaseModel):
    symbol: str
    status: Literal["ok", "pending_history", "invalid"]
    last_saved_date: date | None = None
    last_attempt_at: datetime | None = None
    last_error: str | None = None
    reason: str
    expected_market_date: date | None = None


class CreditUsageStatus(BaseModel):
    quota_date: date
    credits_used: int
    daily_limit: int
    daily_reserve: int
    collection_budget: int
    collection_budget_remaining: int
    total_remaining: int


class MarketDataStatusResponse(BaseModel):
    last_run: CollectionRunSummary | None = None
    last_successful_collection: datetime | None = None
    latest_market_date: date | None = None
    expected_market_date: date
    outdated_symbols: list[OutdatedSymbolInfo]
    credit_usage: CreditUsageStatus
    provider_breaker_state: str | None = None
