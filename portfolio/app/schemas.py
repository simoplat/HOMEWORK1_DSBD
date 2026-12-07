from decimal import Decimal

from pydantic import BaseModel, ConfigDict, EmailStr, field_validator


class PortfolioCreate(BaseModel):
    user_id: str
    email: EmailStr


class PositionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    symbol: str
    quantity: int


class PortfolioOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    user_id: str
    user_email: str
    status: str
    cash: Decimal
    positions: list[PositionOut]

    @field_validator("positions")
    @classmethod
    def exclude_empty_positions(cls, positions: list[PositionOut]) -> list[PositionOut]:
        return [position for position in positions if position.quantity > 0]


class CashWithdrawalOut(BaseModel):
    withdrawn: Decimal
