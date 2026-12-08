import logging
import os
import time
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker
from sqlalchemy.pool import StaticPool

logger = logging.getLogger("market-data.database")

_DEFAULT_DB_URL = "sqlite+pysqlite:///:memory:"
DATABASE_URL = os.getenv("DATABASE_URL", _DEFAULT_DB_URL)


def _make_engine(database_url: str):
    kwargs: dict = {"pool_pre_ping": True}
    if database_url.startswith("sqlite"):
        kwargs["connect_args"] = {"check_same_thread": False}
        if ":memory:" in database_url:
            kwargs["poolclass"] = StaticPool
    return create_engine(database_url, **kwargs)


engine = _make_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)


class Base(DeclarativeBase):
    pass


def configure_database(database_url: str) -> None:
    """Reimposta engine e SessionLocal (utile in avvio o nei test)."""
    global DATABASE_URL, engine, SessionLocal
    DATABASE_URL = database_url
    engine = _make_engine(database_url)
    SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def dialect_insert(db: Session, model):
    """Restituisce insert() con supporto on_conflict per PostgreSQL o SQLite."""
    dialect_name = db.bind.dialect.name if db.bind is not None else "postgresql"
    if dialect_name == "sqlite":
        return sqlite_insert(model)
    return pg_insert(model)


def run_migrations() -> None:
    """Esegue le migrazioni Alembic fino a head sulla connessione corrente."""
    from . import models  # noqa: F401

    base_dir = Path(__file__).resolve().parent.parent
    alembic_ini = base_dir / "alembic.ini"
    cfg = Config(str(alembic_ini))
    cfg.set_main_option("script_location", str(base_dir / "alembic"))
    cfg.set_main_option("sqlalchemy.url", DATABASE_URL)

    with engine.begin() as connection:
        cfg.attributes["connection"] = connection
        command.upgrade(cfg, "head")


def init_db(retries: int = 30) -> None:
    """Attende il database ed esegue le migrazioni Alembic."""
    if not os.getenv("DATABASE_URL") and DATABASE_URL == _DEFAULT_DB_URL:
        logger.warning("DATABASE_URL non impostata: uso SQLite in memoria")
    for attempt in range(1, retries + 1):
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            run_migrations()
            logger.info("Database pronto, migrazioni Alembic applicate")
            return
        except OperationalError as exc:
            logger.warning(
                "Database non pronto (tentativo %d/%d): %s",
                attempt,
                retries,
                type(exc).__name__,
            )
            if attempt == retries:
                raise
            time.sleep(2)
