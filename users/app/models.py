import uuid
from datetime import datetime, timezone

from sqlalchemy import Boolean, CheckConstraint, DateTime, Index, String, text
from sqlalchemy.orm import Mapped, mapped_column

from .database import Base


def utcnow():
    return datetime.now(timezone.utc)


class User(Base):
    """Utente registrato con ID univoco e ciclo di vita ACTIVE -> DELETING -> DELETED."""

    __tablename__ = "users"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    email: Mapped[str] = mapped_column(String(320), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="ACTIVE")
    portfolio_deleted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    # Al piu' un solo account non-DELETED (ACTIVE o DELETING) puo' esistere per una stessa email.
    __table_args__ = (
        CheckConstraint("status IN ('ACTIVE', 'DELETING', 'DELETED')", name="ck_user_status"),
        Index(
            "uq_users_active_email",
            "email",
            unique=True,
            postgresql_where=text("status != 'DELETED'"),
        ),
    )
