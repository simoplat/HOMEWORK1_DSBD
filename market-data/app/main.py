"""
Microservizio market-data (porta 8002).

POST   /watchlist                        Verifica il simbolo prima di aggiungerlo (201 se valido, 200 se gia' seguito; solo utenti ACTIVE)
GET    /watchlist/{email}                Restituisce i simboli seguiti dall'account corrente dell'utente
DELETE /watchlist/by-id/{user_id}        Elimina l'intera watchlist di un user_id (idempotente, uso interno)
DELETE /watchlist/by-id/{user_id}/{symbol} Rimuove un simbolo dalla watchlist
GET    /watchlist/by-id/{user_id}        Restituisce la watchlist dell'identita' esatta
GET    /prices/{symbol}/latest           Ultima chiusura OHLCV + data + stale + ultima raccolta riuscita
GET    /internal/prices/{symbol}/latest  Ultima chiusura solo-DB (uso interno orders, mai chiamate esterne)
GET    /prices/{symbol}/history          Storico recente (default 30 giorni)
GET    /prices/{symbol}/average          Media delle chiusure degli ultimi N giorni
POST   /collect                          Avvia manualmente la raccolta giornaliera
GET    /status                           Stato ultima raccolta, simboli non aggiornati e crediti usati
GET    /health
"""
from __future__ import annotations

import asyncio
import logging
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import date as dt_date
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx
from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import EmailStr
from sqlalchemy import delete, func, select, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session, sessionmaker

from . import database
from .collector import PriceCollector
from .config import Settings, load_settings
from .database import dialect_insert, get_db, init_db
from .models import CollectionRun, Price, SymbolState, WatchlistItem, WatchlistLifecycle
from .rate_limiter import TokenBucket
from .request_id import request_id_var, setup_logging
from .schemas import (
    AveragePriceResponse,
    CollectionRunSummary,
    CreditUsageStatus,
    LatestPriceResponse,
    ManualCollectionResponse,
    MarketDataStatusResponse,
    OHLCVResponse,
    OutdatedSymbolInfo,
    WatchlistRequest,
)
from .twelve_data import TwelveDataClient

setup_logging()
logger = logging.getLogger("market-data")


def _get_users(settings: Settings, path: str) -> httpx.Response:
    """GET idempotente su users con retry su errori di rete o 5xx."""
    headers = {"X-Request-ID": request_id_var.get()}
    delay = 0.3
    for attempt in range(1, settings.max_attempts + 1):
        try:
            resp = httpx.get(
                f"{settings.users_service_url}{path}",
                timeout=settings.http_timeout,
                headers=headers,
            )
            if resp.status_code < 500:
                return resp
            logger.warning("users ha risposto %s (tentativo %d)", resp.status_code, attempt)
        except httpx.HTTPError as exc:
            logger.warning("users non raggiungibile (tentativo %d): %s", attempt, type(exc).__name__)
        if attempt < settings.max_attempts:
            time.sleep(delay)
            delay *= 2
    raise HTTPException(status_code=503, detail="Servizio users temporaneamente non disponibile")


def resolve_user(settings: Settings, email: str) -> dict:
    resp = _get_users(settings, f"/users/{email}")
    if resp.status_code == 200:
        return resp.json()
    if resp.status_code == 404:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    raise HTTPException(status_code=502, detail="Errore nella verifica utente")


def get_user_by_id(settings: Settings, user_id: str) -> dict | None:
    resp = _get_users(settings, f"/users/by-id/{user_id}")
    if resp.status_code == 200:
        return resp.json()
    if resp.status_code == 404:
        return None
    raise HTTPException(status_code=502, detail="Errore nella verifica utente")


def lock_watchlist_lifecycle(db: Session, user_id: str) -> WatchlistLifecycle:
    db.execute(
        dialect_insert(db, WatchlistLifecycle)
        .values(user_id=user_id, status="OPEN")
        .on_conflict_do_nothing(index_elements=["user_id"])
    )
    return db.execute(
        select(WatchlistLifecycle)
        .where(WatchlistLifecycle.user_id == user_id)
        .with_for_update()
    ).scalar_one()


def _to_run_summary(run: CollectionRun) -> CollectionRunSummary:
    return CollectionRunSummary(
        run_id=run.id,
        trigger=run.trigger,
        status=run.status,
        started_at=run.started_at,
        finished_at=run.finished_at,
        collected_symbols=list(run.collected_symbols or []),
        missing_symbols=list(run.missing_symbols or []),
        credits_used=run.credits_used,
        error_summary=run.error_summary,
    )


def _compute_staleness(
    db: Session,
    symbol: str,
    symbol_date: dt_date,
    collector: PriceCollector,
) -> tuple[bool, datetime | None, dt_date]:
    last_success = db.execute(
        select(CollectionRun)
        .where(CollectionRun.status == "success")
        .order_by(CollectionRun.started_at.desc())
        .limit(1)
    ).scalar_one_or_none()
    sym_state = db.get(SymbolState, symbol)

    last_successful_collection = (
        (last_success.finished_at or last_success.started_at) if last_success is not None else None
    )
    expected_date = collector.expected_market_date()
    is_stale = symbol_date < expected_date or (sym_state is not None and sym_state.status != "ok")
    return is_stale, last_successful_collection, expected_date


def create_app(
    *,
    settings: Settings | None = None,
    session_factory: sessionmaker[Session] | None = None,
    td_client: TwelveDataClient | None = None,
    run_init_db: bool = True,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        active_settings = settings or load_settings(require_api_key=True)
        if run_init_db:
            await asyncio.to_thread(init_db)

        active_session_factory = session_factory or database.SessionLocal
        active_td_client = td_client or TwelveDataClient(
            active_settings,
            rate_limiter=TokenBucket(capacity=active_settings.twelve_data_credits_per_minute),
        )
        collector = PriceCollector(active_settings, active_session_factory, active_td_client)

        app_instance.state.settings = active_settings
        app_instance.state.collector = collector

        scheduler: BackgroundScheduler | None = None
        if active_settings.enable_scheduler:
            scheduler = BackgroundScheduler(timezone=ZoneInfo(active_settings.market_timezone))
            scheduler.add_job(
                collector.run_collection,
                "cron",
                day_of_week="mon-fri",
                hour=active_settings.collection_hour,
                minute=active_settings.collection_minute,
                kwargs={"trigger": "scheduled_primary"},
                id="daily_collection",
                replace_existing=True,
            )
            scheduler.add_job(
                collector.run_retry_if_needed,
                "cron",
                day_of_week="mon-fri",
                hour=active_settings.retry_collection_hour,
                minute=active_settings.retry_collection_minute,
                id="retry_collection",
                replace_existing=True,
            )
            scheduler.start()
            logger.info(
                "Scheduler avviato (%02d:%02d e retry %02d:%02d %s)",
                active_settings.collection_hour,
                active_settings.collection_minute,
                active_settings.retry_collection_hour,
                active_settings.retry_collection_minute,
                active_settings.market_timezone,
            )

            if collector.should_run_startup_recovery():
                logger.info("Avvio raccolta di recupero allo startup")
                threading.Thread(
                    target=collector.run_collection,
                    kwargs={"trigger": "startup_recovery"},
                    daemon=True,
                    name="startup-recovery",
                ).start()

        try:
            yield
        finally:
            if scheduler is not None:
                scheduler.shutdown(wait=False)
            collector.shutdown()

    application = FastAPI(title="Servizio market-data", version="2.0.0", lifespan=lifespan)

    @application.middleware("http")
    async def request_id_middleware(request: Request, call_next):
        rid = request.headers.get("X-Request-ID") or str(uuid.uuid4())
        token = request_id_var.set(rid)
        try:
            response = await call_next(request)
        except Exception:
            logger.exception("Errore non gestito: %s %s", request.method, request.url.path)
            response = JSONResponse({"detail": "Errore interno"}, status_code=500)
        finally:
            logger.info("%s %s -> %d", request.method, request.url.path, response.status_code)
            response.headers["X-Request-ID"] = rid
            request_id_var.reset(token)
        return response

    async def db_unavailable(_request: Request, exc: Exception):
        logger.error("Database non raggiungibile: %s", type(exc).__name__)
        return JSONResponse({"detail": "Database non raggiungibile"}, status_code=503)

    application.add_exception_handler(OperationalError, db_unavailable)
    application.add_exception_handler(PoolTimeoutError, db_unavailable)

    def get_settings_dep(request: Request) -> Settings:
        return request.app.state.settings

    def get_collector_dep(request: Request) -> PriceCollector:
        return request.app.state.collector

    @application.get("/health")
    def health(db: Session = Depends(get_db)):
        db.execute(text("SELECT 1"))
        return {"status": "ok"}

    @application.get("/metrics", include_in_schema=False)
    def metrics():
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @application.post(
        "/watchlist",
        status_code=status.HTTP_201_CREATED,
        responses={status.HTTP_200_OK: {"description": "Simbolo gia' presente nella watchlist"}},
    )
    def add_to_watchlist(
        item: WatchlistRequest,
        response: Response,
        db: Session = Depends(get_db),
        cfg: Settings = Depends(get_settings_dep),
        collector: PriceCollector = Depends(get_collector_dep),
    ):
        email = item.user_email.lower().strip()
        sym = item.symbol.upper().strip()
        user_id = item.user_id.strip()

        user = get_user_by_id(cfg, user_id)
        if user is None:
            raise HTTPException(status_code=404, detail="Utente non trovato")
        if user["email"].strip().lower() != email:
            raise HTTPException(status_code=409, detail="user_id non corrisponde all'email")
        if user["status"] != "ACTIVE":
            raise HTTPException(
                status_code=403,
                detail="Account in fase di cancellazione: impossibile modificare la watchlist",
            )

        lifecycle = lock_watchlist_lifecycle(db, user_id)
        if lifecycle.status != "OPEN":
            db.rollback()
            raise HTTPException(status_code=403, detail="Watchlist chiusa per questo account")

        latest_user = get_user_by_id(cfg, user_id)
        if latest_user is None or latest_user.get("status") != "ACTIVE":
            db.rollback()
            raise HTTPException(status_code=403, detail="Account in fase di cancellazione")

        already_user_following = (
            db.execute(
                select(WatchlistItem).where(
                    WatchlistItem.user_id == user_id,
                    WatchlistItem.symbol == sym,
                )
            ).scalar_one_or_none()
            is not None
        )
        if already_user_following:
            db.commit()
            response.status_code = status.HTTP_200_OK
            return {
                "user_id": user_id,
                "user_email": email,
                "symbol": sym,
                "status": "already_following",
            }

        already_watched_globally = (
            db.execute(
                select(func.count()).select_from(WatchlistItem).where(WatchlistItem.symbol == sym)
            ).scalar_one()
            > 0
        )

        existing_state = db.get(SymbolState, sym)
        if existing_state is not None and existing_state.status == "invalid":
            db.rollback()
            raise HTTPException(status_code=422, detail=f"Simbolo '{sym}' inesistente")

        if not already_watched_globally:
            # Controllo di ammissione sul budget giornaliero della raccolta
            active_distinct = collector.count_active_watched_symbols(db)
            projected_cost = (active_distinct + 1) * cfg.twelve_data_time_series_credit_cost
            if projected_cost > cfg.daily_collection_budget:
                db.rollback()
                raise HTTPException(
                    status_code=422,
                    detail=(
                        f"Impossibile aggiungere '{sym}': la raccolta giornaliera richiederebbe "
                        f"{projected_cost} crediti superando il budget disponibile "
                        f"({cfg.daily_collection_budget}, riserva={cfg.twelve_data_daily_reserve})"
                    ),
                )

        if (
            existing_state is None
            or existing_state.status != "ok"
            or existing_state.last_saved_date is None
        ):
            fetch_status = collector.fetch_initial_history(sym)
            if fetch_status == "invalid":
                db.rollback()
                raise HTTPException(status_code=422, detail=f"Simbolo '{sym}' inesistente")
            if fetch_status == "no_data":
                db.rollback()
                raise HTTPException(
                    status_code=422,
                    detail=f"Nessun dato di mercato disponibile per '{sym}'",
                )
            if fetch_status not in {"ok", "already_ok"}:
                db.rollback()
                raise HTTPException(
                    status_code=503,
                    detail=f"Impossibile verificare il simbolo '{sym}': {fetch_status}",
                )

        stmt = (
            dialect_insert(db, WatchlistItem)
            .values(user_id=user_id, symbol=sym)
            .on_conflict_do_nothing(index_elements=["user_id", "symbol"])
        )
        db.execute(stmt)
        db.commit()

        return {
            "user_id": user_id,
            "user_email": email,
            "symbol": sym,
            "status": "added",
            "symbol_status": "ok",
        }

    @application.delete("/watchlist/by-id/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
    def remove_user_watchlist_by_id(user_id: str, db: Session = Depends(get_db)):
        lifecycle = lock_watchlist_lifecycle(db, user_id)
        lifecycle.status = "CLOSED"
        db.execute(delete(WatchlistItem).where(WatchlistItem.user_id == user_id))
        db.commit()
        return Response(status_code=status.HTTP_204_NO_CONTENT)

    @application.get("/watchlist/by-id/{user_id}")
    def get_watchlist_by_id(
        user_id: str,
        db: Session = Depends(get_db),
        cfg: Settings = Depends(get_settings_dep),
    ):
        user = get_user_by_id(cfg, user_id)
        if user is None or user.get("status") == "DELETED":
            raise HTTPException(status_code=404, detail="Utente non trovato")
        symbols = db.execute(
            select(WatchlistItem.symbol).where(WatchlistItem.user_id == user_id)
        ).scalars().all()
        return {"user_id": user_id, "user_email": user["email"], "symbols": list(symbols)}

    @application.get("/watchlist/{email}")
    def get_watchlist(
        email: EmailStr,
        db: Session = Depends(get_db),
        cfg: Settings = Depends(get_settings_dep),
    ):
        email_clean = email.lower().strip()
        user = resolve_user(cfg, email_clean)
        symbols = db.execute(
            select(WatchlistItem.symbol).where(WatchlistItem.user_id == user["id"])
        ).scalars().all()
        return {"user_id": user["id"], "user_email": email_clean, "symbols": list(symbols)}

    @application.delete("/watchlist/by-id/{user_id}/{symbol}", status_code=status.HTTP_204_NO_CONTENT)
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

    @application.get("/internal/prices/{symbol}/latest", response_model=LatestPriceResponse)
    def get_internal_latest_price(
        symbol: str,
        db: Session = Depends(get_db),
        collector: PriceCollector = Depends(get_collector_dep),
    ):
        """Endpoint interno solo-DB per orders: nessuna chiamata verso Twelve Data."""
        sym = symbol.upper().strip()
        symbol_state = db.get(SymbolState, sym)
        if symbol_state is not None and symbol_state.status == "invalid":
            raise HTTPException(status_code=404, detail=f"Simbolo '{sym}' inesistente")
        row = db.execute(
            select(Price).where(Price.symbol == sym).order_by(Price.date.desc()).limit(1)
        ).scalar_one_or_none()
        if row is None:
            raise HTTPException(status_code=404, detail=f"Nessun prezzo disponibile per {sym}")

        stale, last_success_at, expected_date = _compute_staleness(db, sym, row.date, collector)
        return LatestPriceResponse(
            symbol=row.symbol,
            date=row.date,
            open=row.open,
            high=row.high,
            low=row.low,
            close=row.close,
            volume=row.volume,
            stale=stale,
            expected_market_date=expected_date,
            last_successful_collection=last_success_at,
        )

    @application.get("/prices/{symbol}/latest", response_model=LatestPriceResponse)
    def get_latest_price(
        symbol: str,
        refresh_if_stale: bool = Query(
            False,
            description="Aggiorna dal provider solo se l'ultima barra e' stale",
        ),
        db: Session = Depends(get_db),
        collector: PriceCollector = Depends(get_collector_dep),
    ):
        sym = symbol.upper().strip()
        row = db.execute(
            select(Price).where(Price.symbol == sym).order_by(Price.date.desc()).limit(1)
        ).scalar_one_or_none()
        if row is None:
            symbol_state = db.get(SymbolState, sym)
            if symbol_state is None or symbol_state.status != "invalid":
                fetch_status = collector.fetch_initial_history(sym)
                if fetch_status not in {"ok", "already_ok"}:
                    if fetch_status in {"invalid", "no_data"}:
                        raise HTTPException(
                            status_code=404,
                            detail=f"Nessun prezzo disponibile per {sym}",
                        )
                    raise HTTPException(
                        status_code=503,
                        detail=f"Impossibile recuperare il prezzo di {sym}: {fetch_status}",
                    )

                row = db.execute(
                    select(Price).where(Price.symbol == sym).order_by(Price.date.desc()).limit(1)
                ).scalar_one_or_none()
            if row is None:
                raise HTTPException(status_code=404, detail=f"Nessun prezzo disponibile per {sym}")

        stale, last_success_at, expected_date = _compute_staleness(db, sym, row.date, collector)
        if stale and refresh_if_stale:
            refresh_status = collector.refresh_stale_symbol(sym, expected_date)
            if refresh_status == "invalid":
                raise HTTPException(status_code=404, detail=f"Simbolo '{sym}' inesistente")
            if refresh_status != "fresh":
                raise HTTPException(
                    status_code=503,
                    detail=f"Prezzo aggiornato non disponibile per {sym}: {refresh_status}",
                )
            db.expire_all()
            row = db.execute(
                select(Price).where(Price.symbol == sym).order_by(Price.date.desc()).limit(1)
            ).scalar_one_or_none()
            if row is None:
                raise HTTPException(status_code=404, detail=f"Nessun prezzo disponibile per {sym}")
            stale, last_success_at, expected_date = _compute_staleness(
                db,
                sym,
                row.date,
                collector,
            )
            if stale:
                raise HTTPException(
                    status_code=503,
                    detail=f"Prezzo aggiornato non disponibile per {sym}: sessione attesa {expected_date}",
                )

        return LatestPriceResponse(
            symbol=row.symbol,
            date=row.date,
            open=row.open,
            high=row.high,
            low=row.low,
            close=row.close,
            volume=row.volume,
            stale=stale,
            expected_market_date=expected_date,
            last_successful_collection=last_success_at,
        )

    @application.get("/prices/{symbol}/history", response_model=list[OHLCVResponse])
    def get_price_history(
        symbol: str,
        days: int = Query(30, gt=0, le=365, description="Numero di giornate storiche da restituire"),
        db: Session = Depends(get_db),
    ):
        sym = symbol.upper().strip()
        rows = db.execute(
            select(Price).where(Price.symbol == sym).order_by(Price.date.desc()).limit(days)
        ).scalars().all()
        if not rows:
            raise HTTPException(status_code=404, detail=f"Nessun dato storico disponibile per {sym}")
        return rows

    @application.get("/prices/{symbol}/average", response_model=AveragePriceResponse)
    def get_average_close(
        symbol: str,
        days: int = Query(..., gt=0, le=365, description="Numero N di giorni di borsa"),
        db: Session = Depends(get_db),
    ):
        sym = symbol.upper().strip()
        closes = db.execute(
            select(Price.close).where(Price.symbol == sym).order_by(Price.date.desc()).limit(days)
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

    @application.post(
        "/collect",
        response_model=ManualCollectionResponse,
        responses={
            status.HTTP_207_MULTI_STATUS: {"model": ManualCollectionResponse},
            status.HTTP_409_CONFLICT: {"description": "Raccolta gia' in corso"},
        },
    )
    def trigger_manual_collection(
        response: Response,
        collector: PriceCollector = Depends(get_collector_dep),
    ):
        run = collector.run_collection(trigger="manual")
        if run is None:
            raise HTTPException(status_code=409, detail="Raccolta gia' in corso")
        if run.status == "success":
            summary_status = "COMPLETED"
        elif run.status == "partial":
            summary_status = "PARTIAL_FAILURE"
            response.status_code = status.HTTP_207_MULTI_STATUS
        else:
            summary_status = "FAILED"
            response.status_code = status.HTTP_207_MULTI_STATUS
        return ManualCollectionResponse(status=summary_status, run=_to_run_summary(run))

    @application.get("/status", response_model=MarketDataStatusResponse)
    def get_status(
        db: Session = Depends(get_db),
        cfg: Settings = Depends(get_settings_dep),
        collector: PriceCollector = Depends(get_collector_dep),
    ):
        last_run = db.execute(
            select(CollectionRun).order_by(CollectionRun.started_at.desc()).limit(1)
        ).scalar_one_or_none()
        last_success = db.execute(
            select(CollectionRun)
            .where(CollectionRun.status == "success")
            .order_by(CollectionRun.started_at.desc())
            .limit(1)
        ).scalar_one_or_none()
        latest_market_date = db.execute(select(func.max(Price.date))).scalar_one_or_none()

        watched_symbols = set(db.execute(select(WatchlistItem.symbol).distinct()).scalars().all())
        states = {st.symbol: st for st in db.execute(select(SymbolState)).scalars().all()}
        symbol_dates = dict(
            db.execute(
                select(Price.symbol, func.max(Price.date))
                .where(Price.symbol.in_(watched_symbols))
                .group_by(Price.symbol)
            ).all()
        ) if watched_symbols else {}

        outdated: list[OutdatedSymbolInfo] = []
        expected_date = collector.expected_market_date()

        for sym in sorted(watched_symbols):
            st = states.get(sym)
            if st is None:
                outdated.append(
                    OutdatedSymbolInfo(
                        symbol=sym,
                        status="pending_history",
                        reason="pending_history",
                        expected_market_date=expected_date,
                    )
                )
                continue

            reason: str | None = None
            if st.status == "invalid":
                reason = "invalid"
            elif st.status == "pending_history":
                reason = "pending_history"
            elif symbol_dates.get(sym) is None:
                reason = "no_saved_price"
            elif symbol_dates[sym] < expected_date:
                reason = "missing_market_session"

            if reason is not None:
                outdated.append(
                    OutdatedSymbolInfo(
                        symbol=sym,
                        status=st.status,
                        last_saved_date=st.last_saved_date,
                        last_attempt_at=st.last_attempt_at,
                        last_error=st.last_error,
                        reason=reason,
                        expected_market_date=expected_date,
                    )
                )

        quota_date = collector.current_quota_date()
        credits_used = collector.get_credits_used_today(db)
        collection_budget = cfg.daily_collection_budget
        credit_status = CreditUsageStatus(
            quota_date=quota_date,
            credits_used=credits_used,
            daily_limit=cfg.twelve_data_credits_per_day,
            daily_reserve=cfg.twelve_data_daily_reserve,
            collection_budget=collection_budget,
            collection_budget_remaining=max(0, collection_budget - credits_used),
            total_remaining=max(0, cfg.twelve_data_credits_per_day - credits_used),
        )

        return MarketDataStatusResponse(
            last_run=_to_run_summary(last_run) if last_run is not None else None,
            last_successful_collection=(
                (last_success.finished_at or last_success.started_at)
                if last_success is not None
                else None
            ),
            latest_market_date=latest_market_date,
            expected_market_date=expected_date,
            outdated_symbols=outdated,
            credit_usage=credit_status,
            provider_breaker_state=collector.td_client.breaker_state,
        )

    return application


app = create_app()
