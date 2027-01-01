"""
Microservizio portfolio (REST 8003, Kafka consumer group 'portfolio').

REST:
  POST   /portfolios                  Apre un portafoglio (10.000 USD) per un utente ACTIVE
  GET    /portfolios/by-id/{user_id}   Cash e quantita' per simbolo
  POST   /portfolios/by-id/{user_id}/withdraw Preleva tutto il cash se non ci sono azioni
  DELETE /portfolios/by-id/{user_id}  Elimina solo se saldo e posizioni sono a zero (409 altrimenti, marcando CLOSING)
  GET    /health
Kafka:
  orders.commands -> applica l'ordine (idempotente su order_id) -> orders.results
"""
import asyncio
import logging
import os
import uuid
from contextlib import asynccontextmanager
from decimal import Decimal

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session

from .database import get_db, init_db
from .kafka_worker import PortfolioKafkaWorker
from .models import AppliedOrder, Portfolio, PortfolioLifecycle
from .request_id import request_id_var, setup_logging
from .schemas import CashWithdrawalOut, PortfolioCreate, PortfolioOut
from .users_client import UsersServiceUnavailable, fetch_user_by_id

setup_logging()
logger = logging.getLogger("portfolio")

INITIAL_CASH = Decimal(os.getenv("INITIAL_CASH", "10000"))
KAFKA_ENABLED = os.getenv("KAFKA_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(init_db)
    worker = PortfolioKafkaWorker()
    if KAFKA_ENABLED:
        worker.start()
    try:
        yield
    finally:
        if KAFKA_ENABLED:
            worker.stop()


app = FastAPI(title="Servizio portfolio", version="2.0.0", lifespan=lifespan)


@app.middleware("http")
async def request_id_middleware(request: Request, call_next):
    rid = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    request_id_var.set(rid)
    try:
        response = await call_next(request)
    except Exception:
        logger.exception("Errore non gestito: %s %s", request.method, request.url.path)
        response = JSONResponse({"detail": "Errore interno"}, status_code=500)
    logger.info("%s %s -> %d", request.method, request.url.path, response.status_code)
    response.headers["X-Request-ID"] = rid
    return response


async def db_unavailable(_request: Request, exc: Exception):
    logger.error("Database non raggiungibile: %s", type(exc).__name__)
    return JSONResponse({"detail": "Database non raggiungibile"}, status_code=503)


app.add_exception_handler(OperationalError, db_unavailable)
app.add_exception_handler(PoolTimeoutError, db_unavailable)


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/portfolios", response_model=PortfolioOut, status_code=201)
def open_portfolio(body: PortfolioCreate, db: Session = Depends(get_db)):
    email = body.email.strip().lower()
    user_id = body.user_id.strip()
    try:
        user = fetch_user_by_id(user_id)
    except UsersServiceUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc
    if user is None or user.get("status") == "DELETED":
        raise HTTPException(404, "Utente non trovato")
    if user.get("email", "").strip().lower() != email:
        raise HTTPException(409, "user_id non corrisponde all'email")
    if user["status"] != "ACTIVE":
        raise HTTPException(403, "Account in fase di cancellazione: impossibile aprire un portafoglio")

    lifecycle = lock_portfolio_lifecycle(db, user_id)
    if lifecycle.status != "OPEN":
        db.rollback()
        raise HTTPException(403, "Portafoglio in chiusura o gia' eliminato")

    pf = Portfolio(user_id=user_id, user_email=email, status="ACTIVE", cash=INITIAL_CASH)
    db.add(pf)
    try:
        db.commit()  # la PK su user_id decide tra due aperture concorrenti: ne vince una sola
    except IntegrityError:
        db.rollback()
        raise HTTPException(409, "Portafoglio gia' esistente")

    # Doppia verifica anti-TOCTOU: se l'utente ha avviato la cancellazione durante il commit,
    # elimina subito l'eventuale portafoglio appena creato (se nessun ordine e' stato applicato).
    try:
        latest = fetch_user_by_id(user_id)
    except UsersServiceUnavailable as exc:
        _cleanup_untouched_portfolio(db, user_id)
        raise HTTPException(503, str(exc)) from exc

    if latest is None or latest.get("status") != "ACTIVE":
        _cleanup_untouched_portfolio(db, user_id)
        raise HTTPException(403, "Account in fase di cancellazione: impossibile aprire un portafoglio")

    db.refresh(pf)
    logger.info("Portafoglio aperto per user_id=%s (%s) con %s USD", user_id, email, INITIAL_CASH)
    return pf


def _cleanup_untouched_portfolio(db: Session, user_id: str) -> None:
    lock_portfolio_lifecycle(db, user_id)
    pf = db.execute(select(Portfolio).where(Portfolio.user_id == user_id).with_for_update()).scalar_one_or_none()
    if pf is None:
        db.commit()
        return
    applied_count = db.execute(
        select(func.count()).select_from(AppliedOrder).where(AppliedOrder.user_id == user_id)
    ).scalar()
    if applied_count == 0 and pf.cash == INITIAL_CASH and not pf.positions:
        db.delete(pf)
    db.commit()


def lock_portfolio_lifecycle(db: Session, user_id: str) -> PortfolioLifecycle:
    db.execute(
        pg_insert(PortfolioLifecycle)
        .values(user_id=user_id, status="OPEN")
        .on_conflict_do_nothing(index_elements=["user_id"])
    )
    return db.execute(
        select(PortfolioLifecycle)
        .where(PortfolioLifecycle.user_id == user_id)
        .with_for_update()
    ).scalar_one()


@app.get("/portfolios/by-id/{user_id}", response_model=PortfolioOut)
def get_portfolio_by_id(user_id: str, db: Session = Depends(get_db)):
    pf = db.get(Portfolio, user_id)
    if pf is None:
        raise HTTPException(404, "Portafoglio non trovato")
    return pf


@app.post("/portfolios/by-id/{user_id}/withdraw", response_model=CashWithdrawalOut)
def withdraw_cash(user_id: str, db: Session = Depends(get_db)):
    """Simula il ritiro di tutto il cash: consentito in ACTIVE o DELETING solo senza azioni."""
    try:
        user = fetch_user_by_id(user_id)
    except UsersServiceUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc
    if user is None or user.get("status") == "DELETED":
        raise HTTPException(404, "Utente non trovato")
    lifecycle = lock_portfolio_lifecycle(db, user_id)
    if lifecycle.status == "CLOSED":
        db.rollback()
        raise HTTPException(404, "Portafoglio non trovato")
    pf = db.execute(
        select(Portfolio).where(Portfolio.user_id == user_id).with_for_update()
    ).scalar_one_or_none()
    if pf is None:
        raise HTTPException(404, "Portafoglio non trovato")
    if any(position.quantity != 0 for position in pf.positions):
        raise HTTPException(409, "Vendere tutte le azioni prima di ritirare il cash")

    withdrawn = pf.cash
    pf.cash = Decimal("0")
    db.commit()
    logger.info("Ritirati %s USD dal portafoglio di user_id=%s", withdrawn, user_id)
    return CashWithdrawalOut(withdrawn=withdrawn)


@app.delete("/portfolios/by-id/{user_id}", status_code=204)
def delete_portfolio_by_id(user_id: str, db: Session = Depends(get_db)):
    """
    Elimina il portafoglio solo se saldo e posizioni sono a zero.
    In caso contrario marca il portafoglio come CLOSING (bloccando nuovi BUY su Kafka) e risponde 409.
    """
    lifecycle = lock_portfolio_lifecycle(db, user_id)
    if lifecycle.status == "CLOSED":
        db.commit()
        return Response(status_code=204)

    pf = db.execute(
        select(Portfolio).where(Portfolio.user_id == user_id).with_for_update()
    ).scalar_one_or_none()
    if pf is not None:
        if pf.cash != Decimal("0") or any(position.quantity != 0 for position in pf.positions):
            lifecycle.status = "CLOSING"
            pf.status = "CLOSING"
            db.commit()
            raise HTTPException(
                status_code=409,
                detail="Portafoglio non vuoto: saldo e quantita' delle azioni devono essere zero",
            )
        db.delete(pf)
    lifecycle.status = "CLOSED"
    db.commit()
    logger.info("Portafoglio eliminato per user_id=%s", user_id)
    return Response(status_code=204)
