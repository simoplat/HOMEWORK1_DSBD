import os
import logging
import uuid
from contextlib import asynccontextmanager
import httpx
import yfinance as yf
from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import FastAPI, Depends, HTTPException, Query, Response, status
from pydantic import EmailStr
from sqlalchemy import select, func
from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert

from .database import Base, engine, SessionLocal, get_db
from .models import WatchlistItem, DailyPrice
from .schemas import (
    AveragePriceResponse,
    OHLCVResponse,
    PriceCollectionResult,
    PriceCollectionSummary,
    WatchlistRequest,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [MARKET-DATA] %(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

USERS_SERVICE_URL = os.getenv("USERS_SERVICE_URL", "http://users:8001")
INTERNAL_OPERATIONS_TOKEN = os.getenv("INTERNAL_OPERATIONS_TOKEN", "")
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "3"))
# Keep provider failures distinct from an empty history response.
yf.config.debug.hide_exceptions = False


# --- Funzioni di raccolta da Yahoo Finance ---

def fetch_and_store_prices(symbol: str, period: str = "5d") -> PriceCollectionResult:
    """Scarica i dati OHLCV da yfinance e li salva in modo idempotente (1 riga per symbol e date)."""
    sym = symbol.upper().strip()
    try:
        ticker = yf.Ticker(sym)
        hist = ticker.history(period=period, interval="1d", auto_adjust=False)
    except (
        yf.exceptions.YFTickerMissingError,
        yf.exceptions.YFPricesMissingError,
        yf.exceptions.YFTzMissingError,
    ) as exc:
        logger.warning("Nessuno storico restituito per %s: %s", sym, type(exc).__name__)
        return PriceCollectionResult(symbol=sym, status="NO_DATA")
    except (yf.exceptions.YFException, OSError) as exc:
        logger.error("Provider prezzi non disponibile per %s: %s", sym, type(exc).__name__)
        return PriceCollectionResult(symbol=sym, status="PROVIDER_ERROR")

    if hist.empty:
        logger.warning(f"Nessun dato restituito da yfinance per {sym}")
        return PriceCollectionResult(symbol=sym, status="NO_DATA")

    rows_saved = 0
    with SessionLocal() as db:
        for idx, row in hist.iterrows():
            trade_date = idx.date()
            stmt = pg_insert(DailyPrice).values(
                symbol=sym,
                date=trade_date,
                open=float(row["Open"]),
                high=float(row["High"]),
                low=float(row["Low"]),
                close=float(row["Close"]),
                volume=int(row["Volume"]),
            ).on_conflict_do_update(
                index_elements=["symbol", "date"],
                set_={
                    "open": float(row["Open"]),
                    "high": float(row["High"]),
                    "low": float(row["Low"]),
                    "close": float(row["Close"]),
                    "volume": int(row["Volume"]),
                },
            )
            db.execute(stmt)
            rows_saved += 1
        db.commit()

    logger.info(f"Salvate/aggiornate {rows_saved} righe per {sym} (period={period})")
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
    updated = sum(result.status == "UPDATED" for result in results)
    no_data = sum(result.status == "NO_DATA" for result in results)
    failures = [result.symbol for result in results if result.status == "PROVIDER_ERROR"]
    if failures:
        logger.error(
            "Raccolta giornaliera parziale: aggiornati=%d senza_dati=%d errori=%s",
            updated,
            no_data,
            ",".join(failures),
        )
    else:
        logger.info(
            "Raccolta giornaliera completata: aggiornati=%d senza_dati=%d",
            updated,
            no_data,
        )
    return results


# --- Lifespan (creazione tabelle + avvio scheduler alle 22:15 ora italiana) ---

scheduler = BackgroundScheduler(timezone="Europe/Rome")


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    # NYSE chiude alle 22:00 ora italiana -> raccolta ogni giorno alle 22:15
    scheduler.add_job(collect_all_watched_symbols, "cron", hour=22, minute=15, id="daily_collection", replace_existing=True)
    scheduler.start()
    logger.info("Scheduler avviato (raccolta giornaliera alle 22:15 Europe/Rome).")
    yield
    scheduler.shutdown()


app = FastAPI(title="Market Data Service", lifespan=lifespan)


# --- Helper verifica utente ---

def verify_user_exists(email: str):
    try:
        resp = httpx.get(f"{USERS_SERVICE_URL}/users/{email.lower()}", timeout=HTTP_TIMEOUT)
    except httpx.RequestError as e:
        logger.error(f"Servizio users non raggiungibile: {e}")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Servizio users temporaneamente non disponibile",
        )
    if resp.status_code == 404:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Utente non trovato")
    if resp.status_code != 200:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Errore nella verifica utente")
    try:
        user = resp.json()
    except ValueError:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Risposta non valida dal servizio users")
    if not isinstance(user, dict) or user.get("status") not in (
        "ATTIVO", "IN CHIUSURA", "FINALIZZAZIONE"
    ):
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Stato utente non valido")
    if user["status"] != "ATTIVO":
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Utente non trovato")


def reserve_user_operation(email: str, operation_type: str) -> str:
    operation_id = str(uuid.uuid4())
    if not INTERNAL_OPERATIONS_TOKEN:
        logger.error("INTERNAL_OPERATIONS_TOKEN non configurato")
        raise HTTPException(503, "Servizio users temporaneamente non disponibile")
    try:
        resp = httpx.post(
            f"{USERS_SERVICE_URL}/users/{email}/operations/{operation_id}",
            json={"operation_type": operation_type},
            timeout=HTTP_TIMEOUT,
            headers={
                "X-Request-ID": operation_id,
                "X-Internal-Operations-Token": INTERNAL_OPERATIONS_TOKEN,
            },
        )
    except httpx.RequestError as exc:
        logger.error("Prenotazione operazione users non riuscita (operation_id=%s): %s",
                     operation_id, type(exc).__name__)
        raise HTTPException(503, "Servizio users temporaneamente non disponibile")
    if resp.status_code not in (200, 201):
        if resp.status_code in (404, 409):
            raise HTTPException(resp.status_code, "Operazione non consentita per l'utente")
        logger.error("Prenotazione users operation_id=%s ha risposto %s",
                     operation_id, resp.status_code)
        raise HTTPException(503, "Servizio users temporaneamente non disponibile")
    return operation_id


def release_user_operation(email: str, operation_id: str):
    if not INTERNAL_OPERATIONS_TOKEN:
        logger.error("INTERNAL_OPERATIONS_TOKEN non configurato (operation_id=%s)", operation_id)
        raise HTTPException(503, "Prenotazione operazione non rilasciata; riprovare la chiusura")
    try:
        resp = httpx.delete(
            f"{USERS_SERVICE_URL}/users/{email}/operations/{operation_id}",
            timeout=HTTP_TIMEOUT,
            headers={
                "X-Request-ID": operation_id,
                "X-Internal-Operations-Token": INTERNAL_OPERATIONS_TOKEN,
            },
        )
    except httpx.RequestError as exc:
        logger.error("Rilascio prenotazione users non riuscito (operation_id=%s): %s",
                     operation_id, type(exc).__name__)
        raise HTTPException(503, "Prenotazione operazione non rilasciata; riprovare la chiusura")
    if resp.status_code not in (204, 404):
        logger.error("Rilascio prenotazione users ha risposto %s", resp.status_code)
        raise HTTPException(503, "Prenotazione operazione non rilasciata; riprovare la chiusura")


# --- Endpoint Watchlist ---

@app.post("/watchlist", status_code=status.HTTP_201_CREATED)
def add_to_watchlist(item: WatchlistRequest, db: Session = Depends(get_db)):
    email = item.user_email.lower().strip()
    sym = item.symbol.upper().strip()

    operation_id = reserve_user_operation(email, "WATCHLIST_ADD")
    try:
        stmt = pg_insert(WatchlistItem).values(user_email=email, symbol=sym).on_conflict_do_nothing()
        db.execute(stmt)
        db.commit()

        existing_count = db.execute(
            select(func.count()).select_from(DailyPrice).where(DailyPrice.symbol == sym)
        ).scalar()

        if existing_count == 0:
            collection = fetch_and_store_prices(sym, period="1mo")
            if collection.status == "PROVIDER_ERROR":
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Provider prezzi temporaneamente non disponibile",
                )
            if collection.status == "NO_DATA":
                db.query(WatchlistItem).filter_by(user_email=email, symbol=sym).delete()
                db.commit()
                raise HTTPException(
                    status_code=400,
                    detail=f"Nessuno storico disponibile per il simbolo '{sym}'",
                )

        return {"user_email": email, "symbol": sym, "status": "added"}
    finally:
        release_user_operation(email, operation_id)


@app.get("/watchlist/{email}")
def get_watchlist(email: str, db: Session = Depends(get_db)):
    email_clean = email.lower().strip()
    verify_user_exists(email_clean)
    symbols = db.execute(
        select(WatchlistItem.symbol).where(WatchlistItem.user_email == email_clean)
    ).scalars().all()
    return {"user_email": email_clean, "symbols": list(symbols)}


@app.delete("/watchlist/{email}/{symbol}", status_code=status.HTTP_204_NO_CONTENT)
def remove_from_watchlist(email: str, symbol: str, db: Session = Depends(get_db)):
    deleted = db.query(WatchlistItem).filter_by(
        user_email=email.lower().strip(),
        symbol=symbol.upper().strip()
    ).delete()
    db.commit()
    if deleted == 0:
        raise HTTPException(status_code=404, detail="Simbolo non presente nella watchlist dell'utente")


@app.delete("/watchlist/{email}", status_code=status.HTTP_204_NO_CONTENT)
def remove_user_watchlist(email: EmailStr, db: Session = Depends(get_db)):
    db.query(WatchlistItem).filter_by(
        user_email=email.strip().lower()
    ).delete(synchronize_session=False)
    db.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


# --- Endpoint Prezzi (usati da Client e da Orders) ---

@app.get("/prices/{symbol}/latest", response_model=OHLCVResponse)
def get_latest_price(symbol: str, db: Session = Depends(get_db)):
    """Restituisce l'ultima giornata disponibile con simbolo, data e tutti i valori OHLCV."""
    sym = symbol.upper().strip()
    row = db.execute(
        select(DailyPrice)
        .where(DailyPrice.symbol == sym)
        .order_by(DailyPrice.date.desc())
        .limit(1)
    ).scalar_one_or_none()

    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Nessun prezzo disponibile per {sym}",
        )

    return OHLCVResponse(
        symbol=row.symbol,
        date=row.date,
        open=row.open,
        high=row.high,
        low=row.low,
        close=row.close,
        volume=row.volume,
    )


@app.get("/prices/{symbol}/history", response_model=list[OHLCVResponse])
def get_price_history(
    symbol: str,
    days: int = Query(30, gt=0, le=365, description="Numero di giornate storiche da restituire"),
    db: Session = Depends(get_db),
):
    """Restituisce lo storico recente (es. ultimi 30 giorni) con tutti i valori OHLCV per il simbolo."""
    sym = symbol.upper().strip()
    rows = db.execute(
        select(DailyPrice)
        .where(DailyPrice.symbol == sym)
        .order_by(DailyPrice.date.desc())
        .limit(days)
    ).scalars().all()

    if not rows:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Nessun dato storico disponibile per {sym}",
        )

    return [
        OHLCVResponse(
            symbol=r.symbol,
            date=r.date,
            open=r.open,
            high=r.high,
            low=r.low,
            close=r.close,
            volume=r.volume,
        )
        for r in rows
    ]


@app.get("/prices/{symbol}/average", response_model=AveragePriceResponse)
def get_average_close(
    symbol: str,
    days: int = Query(..., gt=0, le=365, description="Numero N di giorni di borsa"),
    db: Session = Depends(get_db),
):
    """Restituisce la media delle chiusure degli ultimi N giorni disponibili."""
    sym = symbol.upper().strip()
    closes = db.execute(
        select(DailyPrice.close)
        .where(DailyPrice.symbol == sym)
        .order_by(DailyPrice.date.desc())
        .limit(days)
    ).scalars().all()

    if not closes:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Nessun dato storico disponibile per {sym}",
        )

    avg = sum(closes) / len(closes)
    return AveragePriceResponse(
        symbol=sym,
        days_requested=days,
        days_used=len(closes),
        average_close=round(avg, 4),
    )


# --- Endpoint manuale per forzare la raccolta in fase di test/demo ---

@app.post(
    "/collect",
    response_model=PriceCollectionSummary,
    responses={
        status.HTTP_207_MULTI_STATUS: {
            "model": PriceCollectionSummary,
            "description": "Raccolta parziale con errori del provider",
        }
    },
)
def trigger_manual_collection(response: Response):
    results = collect_all_watched_symbols()
    has_failures = any(result.status == "PROVIDER_ERROR" for result in results)
    if has_failures:
        response.status_code = status.HTTP_207_MULTI_STATUS
    return PriceCollectionSummary(
        status="PARTIAL_FAILURE" if has_failures else "COMPLETED",
        results=results,
    )
