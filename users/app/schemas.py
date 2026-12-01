from datetime import datetime

from pydantic import BaseModel, EmailStr, field_validator

from .models import UserStatus


class UserCreate(BaseModel):
    email: EmailStr

    @field_validator("email")
    @classmethod
    def lowercase(cls, v: str) -> str:
        return v.strip().lower()


class UserResponse(BaseModel):
    email: str
    created_at: datetime
    status: UserStatus

    model_config = {"from_attributes": True}

