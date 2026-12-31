from datetime import date, datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, EmailStr, Field


class OrderCreate(BaseModel):
    user_id: str
    user_email: EmailStr
    symbol: str = Field(min_length=1, max_length=16)
    side: Literal["BUY", "SELL"]
    quantity: int = Field(gt=0)


class OrderOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    user_id: str
    user_email: str
    symbol: str
    side: str
    quantity: int
    status: str
    reason: str | None
    price: Decimal
    price_date: date
    created_at: datetime
    updated_at: datetime
