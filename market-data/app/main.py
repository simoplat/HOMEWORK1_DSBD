"""
Microservizio market-data (porta 8002).

POST   /watchlist                  Aggiunge un simbolo alla watchlist (201 se nuovo, 200 se gia' seguito; solo utenti ACTIVE)
GET    /watchlist/{email}          Restituisce i simboli seguiti dall'account corrente dell'utente
DELETE /watchlist/by-id/{user_id}  Elimina l'intera watchlist di un user_id (idempotente, uso interno)
DELETE /watchlist/by-id/{user_id}/{symbol} Rimuove un simbolo dalla watchlist
GET    /watchlist/by-id/{user_id}  Restituisce la watchlist dell'identita' esatta
GET    /prices/{symbol}/latest     Ultima chiusura OHLCV + data
GET    /prices/{symbol}/history    Storico recente (default 30 giorni)
GET    /prices/{symbol}/average    Media delle chiusure degli ultimi N giorni
POST   /collect                    Avvia manualmente la raccolta giornaliera
GET    /health
"""
import asyncio
import logging
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager

import httpx
import yfinance as yf
from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from fastapi.responses import JSONResponse
from pydantic import EmailStr
from sqlalchemy import delete, func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session

from .database import SessionLocal, get_db, init_db
from .models import DailyPrice, WatchlistItem, WatchlistLifecycle
from .request_id import request_id_var, setup_logging
from .schemas import (
    AveragePriceResponse,
    OHLCVResponse,
    PriceCollectionResult,
    PriceCollectionSummary,
    WatchlistRequest,
)

setup_logging()
logger = logging.getLogger("market-data")

USERS_SERVICE_URL = os.getenv("USERS_SERVICE_URL", "http://users:8001")
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "3"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))

# Mantiene distinte le eccezioni del provider da uno storico vuoto.
yf.config.debug.hide_exceptions = False

scheduler = BackgroundScheduler(timezone="Europe/Rome")


def fetch_and_store_prices(symbol: str, period: str = "5d") -> PriceCollectionResult:
    """Scarica i dati OHLCV da yfinance e li salva con upsert idempotente su (symbol, date)."""
    sym = symbol.upper().strip()
    try:
        hist = yf.Ticker(sym).history(period=period, interval="1d", auto_adjust=False)
    except (
        yf.exceptions.YFTickerMissingError,
        yf.exceptions.YFPricesMissingError,
        yf.exceptions.YFTzMissingError,
    ) as exc:
        logger.warning("Nessuno storico restituito per %s: %s", sym, type(exc).__name__)
        return PriceCollectionResult(symbol=sym, status="NO_DATA")
    except Exception as exc:
        logger.error("Provider prezzi non disponibile per %s: %s", sym, type(exc).__name__)
        return PriceCollectionResult(symbol=sym, status="PROVIDER_ERROR")

    if hist is None or hist.empty:
        logger.warning("Nessun dato restituito da yfinance per %s", sym)
        return PriceCollectionResult(symbol=sym, status="NO_DATA")

    rows_saved = 0
    with SessionLocal() as db:
        for idx, row in hist.iterrows():
            values = {
                "symbol": sym,
                "date": idx.date(),
                "open": float(row["Open"]),
                "high": float(row["High"]),
                "low": float(row["Low"]),
                "close": float(row["Close"]),
                "volume": int(row["Volume"]),
            }
            stmt = pg_insert(DailyPrice).values(**values).on_conflict_do_update(
                index_elements=["symbol", "date"],
                set_={k: values[k] for k in ("open", "high", "low", "close", "volume")},
            )
            db.execute(stmt)
            rows_saved += 1
        db.commit()

    logger.info("Salvate/aggiornate %d righe per %s (period=%s)", rows_saved, sym, period)
    return PriceCollectionResult(symbol=sym, status="UPDATED", rows_saved=rows_saved)


def collect_all_watched_symbols() -> list[PriceCollectionResult]:
    """Job giornaliero: raccoglie i prezzi di tutti i simboli unici presenti nelle watchlist."""
    logger.info("Avvio raccolta giornaliera prezzi watchlist...")
    with SessionLocal() as db:
        symbols = db.execute(select(WatchlistItem.symbol).distinct()).scalars().all()

    if not symbols:
        logger.info("Nessun simbolo presente nelle watchlist.")
        return []

    results = [fetch_and_store_prices(sym, period="5d") for sym in symbols]
    updated = sum(r.status == "UPDATED" for r in results)
    no_data = sum(r.status == "NO_DATA" for r in results)
    failures = [r.symbol for r in results if r.status == "PROVIDER_ERROR"]
    if failures:
        logger.error("Raccolta parziale: aggiornati=%d senza_dati=%d errori=%s", updated, no_data, ",".join(failures))
    else:
        logger.info("Raccolta completata: aggiornati=%d senza_dati=%d", updated, no_data)
    return results


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(init_db)
    # NYSE chiude alle 16:00 NY (22:00 Italia) -> raccolta alle 22:15 Europe/Rome
    scheduler.add_job(
        collect_all_watched_symbols, "cron", hour=22, minute=15, id="daily_collection", replace_existing=True
    )
    scheduler.start()
    logger.info("Scheduler avviato (raccolta giornaliera alle 22:15 Europe/Rome)")
    yield
    scheduler.shutdown()


app = FastAPI(title="Servizio market-data", version="1.0.0", lifespan=lifespan)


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


_symbol_locks_guard = threading.Lock()
_symbol_locks: dict[str, threading.Lock] = {}


def _get_symbol_lock(sym: str) -> threading.Lock:
    with _symbol_locks_guard:
        lock = _symbol_locks.get(sym)
        if lock is None:
            lock = threading.Lock()
            _symbol_locks[sym] = lock
        return lock


def _get_users(path: str) -> httpx.Response:
    """GET idempotente su users con retry su errori di rete o 5xx."""
    headers = {"X-Request-ID": request_id_var.get()}
    delay = 0.3
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            resp = httpx.get(f"{USERS_SERVICE_URL}{path}", timeout=HTTP_TIMEOUT, headers=headers)
            if resp.status_code < 500:
                return resp
            logger.warning("users ha risposto %s (tentativo %d)", resp.status_code, attempt)
        except httpx.HTTPError as exc:
            logger.warning("users non raggiungibile (tentativo %d): %s", attempt, type(exc).__name__)
        if attempt < MAX_ATTEMPTS:
            time.sleep(delay)
            delay *= 2
    raise HTTPException(status_code=503, detail="Servizio users temporaneamente non disponibile")


def resolve_user(email: str) -> dict:
    resp = _get_users(f"/users/{email}")
    if resp.status_code == 200:
        return resp.json()
    if resp.status_code == 404:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    raise HTTPException(status_code=502, detail="Errore nella verifica utente")


def get_user_by_id(user_id: str) -> dict | None:
    resp = _get_users(f"/users/by-id/{user_id}")
    if resp.status_code == 200:
        return resp.json()
    if resp.status_code == 404:
        return None
    raise HTTPException(status_code=502, detail="Errore nella verifica utente")


def lock_watchlist_lifecycle(db: Session, user_id: str) -> WatchlistLifecycle:
    db.execute(
        pg_insert(WatchlistLifecycle)
        .values(user_id=user_id, status="OPEN")
        .on_conflict_do_nothing(index_elements=["user_id"])
    )
    return db.execute(
        select(WatchlistLifecycle)
        .where(WatchlistLifecycle.user_id == user_id)
        .with_for_update()
    ).scalar_one()


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.post(
    "/watchlist",
    status_code=status.HTTP_201_CREATED,
    responses={status.HTTP_200_OK: {"description": "Simbolo gia' presente nella watchlist"}},
)
def add_to_watchlist(item: WatchlistRequest, response: Response, db: Session = Depends(get_db)):
    email = item.user_email.lower().strip()
    sym = item.symbol.upper().strip()
    user_id = item.user_id.strip()

    user = get_user_by_id(user_id)
    if user is None:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    if user["email"].strip().lower() != email:
        raise HTTPException(status_code=409, detail="user_id non corrisponde all'email")
    if user["status"] != "ACTIVE":
        raise HTTPException(
            status_code=403,
            detail="Account in fase di cancellazione: impossibile modificare la watchlist",
        )

    existing_count = db.execute(
        select(func.count()).select_from(DailyPrice).where(DailyPrice.symbol == sym)
    ).scalar()

    if existing_count == 0:
        with _get_symbol_lock(sym):
            existing_count = db.execute(
                select(func.count()).select_from(DailyPrice).where(DailyPrice.symbol == sym)
            ).scalar()
            if existing_count == 0:
                collection = fetch_and_store_prices(sym, period="1mo")
                if collection.status == "PROVIDER_ERROR":
                    raise HTTPException(status_code=503, detail="Provider prezzi temporaneamente non disponibile")
                if collection.status == "NO_DATA":
                    raise HTTPException(status_code=404, detail=f"Nessuno storico disponibile per '{sym}'")

    lifecycle = lock_watchlist_lifecycle(db, user_id)
    if lifecycle.status != "OPEN":
        db.rollback()
        raise HTTPException(status_code=403, detail="Watchlist chiusa per questo account")

    latest_user = get_user_by_id(user_id)
    if latest_user is None or latest_user.get("status") != "ACTIVE":
        db.rollback()
        raise HTTPException(status_code=403, detail="Account in fase di cancellazione")

    stmt = (
        pg_insert(WatchlistItem)
        .values(user_id=user_id, symbol=sym)
        .on_conflict_do_nothing()
        .returning(WatchlistItem.symbol)
    )
    inserted = db.execute(stmt).scalar_one_or_none() is not None
    db.commit()

    if not inserted:
        response.status_code = status.HTTP_200_OK
        return {"user_id": user_id, "user_email": email, "symbol": sym, "status": "already_following"}
    return {"user_id": user_id, "user_email": email, "symbol": sym, "status": "added"}


@app.delete("/watchlist/by-id/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
def remove_user_watchlist_by_id(user_id: str, db: Session = Depends(get_db)):
    lifecycle = lock_watchlist_lifecycle(db, user_id)
    lifecycle.status = "CLOSED"
    db.execute(delete(WatchlistItem).where(WatchlistItem.user_id == user_id))
    db.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@app.get("/watchlist/by-id/{user_id}")
def get_watchlist_by_id(user_id: str, db: Session = Depends(get_db)):
    user = get_user_by_id(user_id)
    if user is None or user.get("status") == "DELETED":
        raise HTTPException(status_code=404, detail="Utente non trovato")
    symbols = db.execute(
        select(WatchlistItem.symbol).where(WatchlistItem.user_id == user_id)
    ).scalars().all()
    return {"user_id": user_id, "user_email": user["email"], "symbols": list(symbols)}


@app.get("/watchlist/{email}")
def get_watchlist(email: EmailStr, db: Session = Depends(get_db)):
    email_clean = email.lower().strip()
    user = resolve_user(email_clean)
    symbols = db.execute(
        select(WatchlistItem.symbol).where(WatchlistItem.user_id == user["id"])
    ).scalars().all()
    return {"user_id": user["id"], "user_email": email_clean, "symbols": list(symbols)}


@app.delete("/watchlist/by-id/{user_id}/{symbol}", status_code=status.HTTP_204_NO_CONTENT)
def remove_from_watchlist_by_id(user_id: str, symbol: str, db: Session = Depends(get_db)):
    lifecycle = lock_watchlist_lifecycle(db, user_id)
    if lifecycle.status == "CLOSED":
        db.rollback()
        raise HTTPException(status_code=404, detail="Watchlist non trovata")
    res = db.execute(
        delete(WatchlistItem).where(
            WatchlistItem.user_id == user_id,
            WatchlistItem.symbol == symbol.upper().strip(),
        )
    )
    db.commit()
    if res.rowcount == 0:
        raise HTTPException(status_code=404, detail="Simbolo non presente nella watchlist dell'utente")
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@app.get("/prices/{symbol}/latest", response_model=OHLCVResponse)
def get_latest_price(symbol: str, db: Session = Depends(get_db)):
    sym = symbol.upper().strip()
    row = db.execute(
        select(DailyPrice).where(DailyPrice.symbol == sym).order_by(DailyPrice.date.desc()).limit(1)
    ).scalar_one_or_none()
    if row is None:
        raise HTTPException(status_code=404, detail=f"Nessun prezzo disponibile per {sym}")
    return row


@app.get("/prices/{symbol}/history", response_model=list[OHLCVResponse])
def get_price_history(
    symbol: str,
    days: int = Query(30, gt=0, le=365, description="Numero di giornate storiche da restituire"),
    db: Session = Depends(get_db),
):
    sym = symbol.upper().strip()
    rows = db.execute(
        select(DailyPrice).where(DailyPrice.symbol == sym).order_by(DailyPrice.date.desc()).limit(days)
    ).scalars().all()
    if not rows:
        raise HTTPException(status_code=404, detail=f"Nessun dato storico disponibile per {sym}")
    return rows


@app.get("/prices/{symbol}/average", response_model=AveragePriceResponse)
def get_average_close(
    symbol: str,
    days: int = Query(..., gt=0, le=365, description="Numero N di giorni di borsa"),
    db: Session = Depends(get_db),
):
    sym = symbol.upper().strip()
    closes = db.execute(
        select(DailyPrice.close).where(DailyPrice.symbol == sym).order_by(DailyPrice.date.desc()).limit(days)
    ).scalars().all()
    if not closes:
        raise HTTPException(status_code=404, detail=f"Nessun dato storico disponibile per {sym}")
    avg = sum(closes) / len(closes)
    return AveragePriceResponse(
        symbol=sym,
        days_requested=days,
        days_used=len(closes),
        average_close=round(avg, 4),
    )


@app.post(
    "/collect",
    response_model=PriceCollectionSummary,
    responses={status.HTTP_207_MULTI_STATUS: {"model": PriceCollectionSummary}},
)
def trigger_manual_collection(response: Response):
    results = collect_all_watched_symbols()
    has_failures = any(r.status == "PROVIDER_ERROR" for r in results)
    if has_failures:
        response.status_code = status.HTTP_207_MULTI_STATUS
    return PriceCollectionSummary(
        status="PARTIAL_FAILURE" if has_failures else "COMPLETED",
        results=results,
    )
