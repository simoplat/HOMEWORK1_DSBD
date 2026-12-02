import logging
import os
import time

from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import DeclarativeBase, sessionmaker

logger = logging.getLogger(__name__)

DATABASE_URL = os.environ["DATABASE_URL"]
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)


class Base(DeclarativeBase):
    pass


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db(retries: int = 30):
    """Attende il database e crea le tabelle (come fa users)."""
    from . import models  # noqa: F401
    for attempt in range(1, retries + 1):
        try:
            Base.metadata.create_all(engine)
            with engine.begin() as connection:
                connection.execute(
                    text("ALTER TABLE portfolios DROP COLUMN IF EXISTS initial_cash")
                )
            logger.info("Database pronto, tabelle create/verificate")
            return
        except OperationalError as exc:
            logger.warning("Database non pronto (tentativo %d/%d): %s", attempt, retries, type(exc).__name__)
            if attempt == retries:
                raise
            time.sleep(2)
