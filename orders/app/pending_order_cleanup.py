import logging
import os
from datetime import datetime, timedelta, timezone

from sqlalchemy import delete

from . import database
from .models import Order

logger = logging.getLogger("orders")

PENDING_ORDER_TTL_MINUTES = int(os.getenv("PENDING_ORDER_TTL_MINUTES", "10"))
PENDING_ORDER_CLEANUP_INTERVAL_SECONDS = 30
if PENDING_ORDER_TTL_MINUTES < 1:
    raise ValueError("PENDING_ORDER_TTL_MINUTES deve essere >= 1")


def expire_pending_orders(*, now: datetime | None = None) -> int:
    """Elimina gli ordini ancora PENDING oltre il TTL configurato."""
    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None:
        current_time = current_time.replace(tzinfo=timezone.utc)
    cutoff = current_time - timedelta(minutes=PENDING_ORDER_TTL_MINUTES)

    with database.SessionLocal() as db:
        result = db.execute(
            delete(Order).where(
                Order.status == "PENDING",
                Order.created_at < cutoff,
            )
        )
        deleted_count = result.rowcount or 0
        db.commit()

    if deleted_count:
        logger.info(
            "Eliminati %d ordini PENDING oltre il TTL di %d minuti",
            deleted_count,
            PENDING_ORDER_TTL_MINUTES,
        )
    return deleted_count
