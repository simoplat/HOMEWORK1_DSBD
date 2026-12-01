from datetime import datetime
from enum import Enum

from sqlalchemy import DateTime, Enum as SqlEnum, String, func
from sqlalchemy.orm import Mapped, mapped_column

from .database import Base


class UserStatus(str, Enum):
    ATTIVO = "ATTIVO"
    IN_CHIUSURA = "IN CHIUSURA"


class User(Base):
    """Utente registrato, identificato dall'email (minuscola)."""

    __tablename__ = "users"

    # L'email è la chiave primaria: nessun contatore, quindi nessun "buco" nei
    # numeri. La PK è il vincolo che decide le registrazioni concorrenti.
    email: Mapped[str] = mapped_column(String(320), primary_key=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    status: Mapped[UserStatus] = mapped_column(
        SqlEnum(
            UserStatus,
            name="ck_users_status",
            native_enum=False,
            create_constraint=True,
            length=16,
            values_callable=lambda enum_type: [status.value for status in enum_type],
        ),
        default=UserStatus.ATTIVO,
        server_default=UserStatus.ATTIVO.value,
        nullable=False,
    )
