from decimal import Decimal

from pydantic import BaseModel, ConfigDict, EmailStr


class PortfolioCreate(BaseModel):
    email: EmailStr


class PositionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    symbol: str
    quantity: int


class PortfolioOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    user_email: str
    initial_cash: Decimal
    cash: Decimal
    positions: list[PositionOut]


class CashWithdrawalOut(BaseModel):
    withdrawn: Decimal
