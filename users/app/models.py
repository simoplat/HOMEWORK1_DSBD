from datetime import datetime

from sqlalchemy import DateTime, String, func
from sqlalchemy.orm import Mapped, mapped_column

from .database import Base


class User(Base):
    """Utente registrato, identificato dall'email (minuscola)."""

    __tablename__ = "users"

    # L'email è la chiave primaria: nessun contatore, quindi nessun "buco" nei
    # numeri. La PK è il vincolo che decide le registrazioni concorrenti.
    email: Mapped[str] = mapped_column(String(320), primary_key=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
