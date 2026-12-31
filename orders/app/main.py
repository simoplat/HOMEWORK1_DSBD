"""
Microservizio orders (porta 8004).

POST   /orders                   Inserisce un ordine in modo asincrono (transactional outbox).
                                 Header obbligatorio: Idempotency-Key (UUID).
                                 202 nuovo ordine PENDING con prezzo fissato (Location: /orders/{id})
                                     o replay ancora PENDING (nessun secondo messaggio)
                                 200 replay di ordine terminale (EXECUTED o REJECTED)
                                 403 lifecycle chiuso, acquisto in DELETING / account in chiusura finale
                                 404 utente non trovato o DELETED
                                 409 chiave riusata con payload diverso o mismatch user_id/email
                                 422 payload/chiave invalidi, NO_PRICE, INVALID_PRICE (non salvato)
                                 503 users/market-data non disponibili, breaker aperto o prezzo stale
                                     (con Retry-After, senza salvare l'ordine)
GET    /orders/{id}              Un ordine
GET    /orders?user_id=          Ordini dell'identita' esatta dell'utente
DELETE /orders/by-user/{user_id} Elimina ordini ed eventi outbox di un user_id (cancellazione utente)
GET    /health                   Readiness check + stato circuit breaker market-data
"""
import asyncio
import logging
import math
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from urllib.parse import quote

import grpc
import httpx
import pybreaker
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from sqlalchemy import delete, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session

from .database import SessionLocal, get_db, init_db
from .generated import portfolio_pb2 as pb2
from .generated import portfolio_pb2_grpc as pb2_grpc
from .models import Order, OrderUserLifecycle, OutboxEvent
from .request_id import request_id_var, setup_logging
from .schemas import OrderCreate, OrderOut

setup_logging()
logger = logging.getLogger("orders")

USERS_URL = os.getenv("USERS_SERVICE_URL", "http://users:8001").rstrip("/")
MARKET_URL = os.getenv("MARKET_DATA_SERVICE_URL", "http://market-data:8002").rstrip("/")
PORTFOLIO_GRPC = os.getenv("PORTFOLIO_GRPC", "portfolio:50051")
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "3"))
MARKET_DATA_TIMEOUT = float(os.getenv("MARKET_DATA_TIMEOUT", "3"))
MARKET_DATA_MAX_ATTEMPTS = max(1, int(os.getenv("MARKET_DATA_MAX_ATTEMPTS", "1")))
GRPC_TIMEOUT = float(os.getenv("GRPC_TIMEOUT", "3"))
MAX_ATTEMPTS = max(1, int(os.getenv("MAX_ATTEMPTS", "3")))
RETRY_AFTER_SECONDS = max(1, int(os.getenv("RETRY_AFTER_SECONDS", "30")))

MD_CB_FAIL_MAX = max(1, int(os.getenv("MD_CB_FAIL_MAX", "5")))
MD_CB_RESET_TIMEOUT = max(1, int(os.getenv("MD_CB_RESET_TIMEOUT", "30")))
MD_CB_SUCCESS_THRESHOLD = max(1, int(os.getenv("MD_CB_SUCCESS_THRESHOLD", "2")))

OUTBOX_RELAY_ENABLED = os.getenv("OUTBOX_RELAY_ENABLED", "true").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
OUTBOX_POLL_INTERVAL = float(os.getenv("OUTBOX_POLL_INTERVAL", "2"))
OUTBOX_BATCH_SIZE = max(1, int(os.getenv("OUTBOX_BATCH_SIZE", "10")))
OUTBOX_LEASE_SECONDS = max(5, int(os.getenv("OUTBOX_LEASE_SECONDS", "30")))
OUTBOX_RETRY_BASE_SECONDS = float(os.getenv("OUTBOX_RETRY_BASE_SECONDS", "2"))
OUTBOX_RETRY_MAX_SECONDS = float(os.getenv("OUTBOX_RETRY_MAX_SECONDS", "60"))

Q = Decimal("0.0001")
RETRYABLE = (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED)
DEFINITIVE_FAILURES = (
    grpc.StatusCode.INVALID_ARGUMENT,
    grpc.StatusCode.NOT_FOUND,
    grpc.StatusCode.FAILED_PRECONDITION,
    grpc.StatusCode.PERMISSION_DENIED,
    grpc.StatusCode.UNAUTHENTICATED,
    grpc.StatusCode.UNIMPLEMENTED,
)


class DefinitivePortfolioError(Exception):
    def __init__(self, code: grpc.StatusCode):
        self.code = code
        super().__init__(code.name)


class _MarketDataUnavailableError(RuntimeError):
    """Errore transitorio verso market-data: incrementa il circuit breaker."""


class _BreakerLogListener(pybreaker.CircuitBreakerListener):
    def state_change(self, cb, old_state, new_state):
        logger.warning(
            "Circuit breaker %s: %s -> %s (fail_counter=%d)",
            cb.name,
            old_state.name,
            new_state.name,
            cb.fail_counter,
        )


def _remaining_reset_seconds(breaker: pybreaker.CircuitBreaker) -> int:
    opened_at = getattr(breaker._state_storage, "opened_at", None)
    if opened_at is None:
        return max(1, int(math.ceil(breaker.reset_timeout)))
    now = (
        datetime.now(timezone.utc)
        if opened_at.tzinfo is not None
        else datetime.now(timezone.utc).replace(tzinfo=None)
    )
    elapsed = (now - opened_at).total_seconds()
    return max(1, int(math.ceil(breaker.reset_timeout - elapsed)))


def _retry_after_headers(seconds: int) -> dict[str, str]:
    return {"Retry-After": str(max(1, int(seconds)))}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


market_data_breaker = pybreaker.CircuitBreaker(
    fail_max=MD_CB_FAIL_MAX,
    reset_timeout=MD_CB_RESET_TIMEOUT,
    success_threshold=MD_CB_SUCCESS_THRESHOLD,
    listeners=[_BreakerLogListener()],
    name="market-data",
)

channel = grpc.insecure_channel(PORTFOLIO_GRPC)
stub = pb2_grpc.PortfolioStub(channel)

_outbox_stop = threading.Event()
_outbox_wakeup = threading.Event()


def _outbox_relay_loop() -> None:
    logger.info("Relay outbox avviato (poll=%.1fs, lease=%ds)", OUTBOX_POLL_INTERVAL, OUTBOX_LEASE_SECONDS)
    while not _outbox_stop.is_set():
        _outbox_wakeup.clear()
        try:
            processed = process_outbox_batch()
        except Exception:
            logger.exception("Errore inatteso nel ciclo relay outbox")
            processed = 0
        if processed > 0 and not _outbox_stop.is_set():
            continue
        _outbox_wakeup.wait(timeout=OUTBOX_POLL_INTERVAL)
    logger.info("Relay outbox terminato")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(init_db)
    _outbox_stop.clear()
    _outbox_wakeup.clear()
    relay_thread: threading.Thread | None = None
    if OUTBOX_RELAY_ENABLED:
        relay_thread = threading.Thread(
            target=_outbox_relay_loop,
            daemon=True,
            name="orders-outbox-relay",
        )
        relay_thread.start()
    try:
        yield
    finally:
        _outbox_stop.set()
        _outbox_wakeup.set()
        if relay_thread is not None:
            relay_thread.join(timeout=5)
        channel.close()


app = FastAPI(title="Servizio orders", version="2.0.0", lifespan=lifespan)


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
    return JSONResponse(
        {"detail": "Database non raggiungibile"},
        status_code=503,
        headers=_retry_after_headers(RETRY_AFTER_SECONDS),
    )


app.add_exception_handler(OperationalError, db_unavailable)
app.add_exception_handler(PoolTimeoutError, db_unavailable)


def http_get(
    url: str,
    *,
    timeout: float = HTTP_TIMEOUT,
    max_attempts: int = MAX_ATTEMPTS,
):
    """GET idempotente con retry e backoff su errori di rete e 5xx."""
    headers = {"X-Request-ID": request_id_var.get()}
    delay = 0.3
    for attempt in range(1, max_attempts + 1):
        try:
            r = httpx.get(url, timeout=timeout, headers=headers)
            if r.status_code < 500:
                return r
            logger.warning("%s -> %s (tentativo %d)", url, r.status_code, attempt)
        except httpx.HTTPError as exc:
            logger.warning("%s errore %s (tentativo %d)", url, type(exc).__name__, attempt)
        if attempt < max_attempts:
            time.sleep(delay)
            delay *= 2
    return None


def get_user_by_id(user_id: str) -> dict | None:
    r = http_get(f"{USERS_URL}/users/by-id/{user_id}")
    if r is None:
        raise HTTPException(
            503,
            "Servizio users temporaneamente non disponibile",
            headers=_retry_after_headers(RETRY_AFTER_SECONDS),
        )
    if r.status_code == 404:
        return None
    if r.status_code != 200:
        raise HTTPException(502, "Errore nella verifica utente")
    return r.json()


def _request_internal_latest_price(symbol: str) -> httpx.Response:
    """Chiama l'endpoint interno solo-DB di market-data. Solo errori rete/timeout/5xx alzano eccezione."""
    encoded = quote(symbol, safe="")
    r = http_get(
        f"{MARKET_URL}/internal/prices/{encoded}/latest",
        timeout=MARKET_DATA_TIMEOUT,
        max_attempts=MARKET_DATA_MAX_ATTEMPTS,
    )
    if r is None:
        raise _MarketDataUnavailableError("market-data non raggiungibile o errore 5xx")
    return r


def fetch_fresh_price(symbol: str) -> tuple[Decimal, date]:
    """
    Legge il prezzo solo-DB da market-data attraverso il circuit breaker.
    - breaker aperto / rete / timeout / 5xx -> 503 (+ Retry-After)
    - prezzo stale -> 503 (+ Retry-After), NON apre il breaker
    - 404 (NO_PRICE) / prezzo invalido -> 422, NON apre il breaker
    """
    try:
        r = market_data_breaker.call(_request_internal_latest_price, symbol)
    except pybreaker.CircuitBreakerError:
        retry_after = _remaining_reset_seconds(market_data_breaker)
        logger.warning("market-data breaker OPEN: richiesta rifiutata fail-fast (retry_after=%ds)", retry_after)
        raise HTTPException(
            503,
            f"Servizio market-data temporaneamente non disponibile (circuit breaker aperto); riprovare tra {retry_after}s",
            headers=_retry_after_headers(retry_after),
        )
    except _MarketDataUnavailableError:
        raise HTTPException(
            503,
            "Servizio market-data temporaneamente non disponibile",
            headers=_retry_after_headers(RETRY_AFTER_SECONDS),
        )

    if r.status_code == 404:
        raise HTTPException(422, f"Nessun prezzo disponibile per {symbol} (NO_PRICE)")
    if r.status_code != 200:
        if r.status_code < 500:
            raise HTTPException(422, f"Richiesta prezzo non valida per {symbol}")
        raise HTTPException(
            503,
            "Servizio market-data temporaneamente non disponibile",
            headers=_retry_after_headers(RETRY_AFTER_SECONDS),
        )

    try:
        data = r.json()
        price = Decimal(str(data["close"])).quantize(Q)
        price_date = date.fromisoformat(data["date"])
        is_stale = data.get("stale") is True
    except (KeyError, ValueError, InvalidOperation, TypeError):
        raise HTTPException(422, f"Prezzo non valido per {symbol} (INVALID_PRICE)")

    if not price.is_finite() or price <= 0:
        raise HTTPException(422, f"Prezzo non valido per {symbol} (INVALID_PRICE)")
    if is_stale:
        raise HTTPException(
            503,
            f"Prezzo non aggiornato per {symbol}; riprovare dopo la raccolta",
            headers=_retry_after_headers(RETRY_AFTER_SECONDS),
        )
    return price, price_date


def apply_on_portfolio_payload(payload: dict):
    """ApplyOrder e' idempotente su order_id: il retry e' sicuro anche dopo DEADLINE_EXCEEDED."""
    req = pb2.ApplyOrderRequest(
        order_id=payload["order_id"],
        user_id=payload["user_id"],
        symbol=payload["symbol"],
        side=pb2.Side.Value(payload["side"]),
        quantity=int(payload["quantity"]),
        price=str(payload["price"]),
    )
    meta = (("x-request-id", request_id_var.get()),)
    delay = 0.3
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return stub.ApplyOrder(req, timeout=GRPC_TIMEOUT, metadata=meta)
        except grpc.RpcError as exc:
            logger.warning("gRPC ApplyOrder %s (tentativo %d)", exc.code().name, attempt)
            if exc.code() in DEFINITIVE_FAILURES:
                raise DefinitivePortfolioError(exc.code()) from exc
            if exc.code() not in RETRYABLE or attempt == MAX_ATTEMPTS:
                return None
            time.sleep(delay)
            delay *= 2


def _schedule_outbox_retry(event: OutboxEvent, attempts: int, error_msg: str) -> None:
    delay = min(
        OUTBOX_RETRY_MAX_SECONDS,
        OUTBOX_RETRY_BASE_SECONDS * (2 ** min(max(0, attempts - 1), 6)),
    )
    event.status = "PENDING"
    event.last_error = error_msg[:1000]
    event.next_attempt_at = _utcnow() + timedelta(seconds=delay)


def _mark_outbox_published(event: OutboxEvent) -> None:
    event.status = "PUBLISHED"
    event.published_at = _utcnow()
    event.last_error = None


def _deliver_outbox_event(event_id: str, order_id: str, payload: dict, attempts: int) -> None:
    rid = payload.get("request_id") or f"outbox-{event_id}"
    token = request_id_var.set(rid)
    try:
        try:
            res = apply_on_portfolio_payload(payload)
            rpc_error_code: str | None = None
        except DefinitivePortfolioError as exc:
            res = None
            rpc_error_code = exc.code.name

        user_deleted_for_missing_pf = False
        if res is not None and res.status == pb2.PORTFOLIO_NOT_FOUND:
            try:
                u = get_user_by_id(payload["user_id"])
            except HTTPException:
                u = None
            if u is not None and (u.get("status") == "DELETED" or u.get("portfolio_deleted")):
                user_deleted_for_missing_pf = True

        with SessionLocal() as db:
            order = db.execute(
                select(Order).where(Order.id == order_id).with_for_update()
            ).scalar_one_or_none()
            event = db.execute(
                select(OutboxEvent).where(OutboxEvent.id == event_id).with_for_update()
            ).scalar_one_or_none()

            if order is None:
                if event is not None:
                    db.delete(event)
                db.commit()
                return

            if order.status != "PENDING":
                if event is not None:
                    _mark_outbox_published(event)
                db.commit()
                return

            if rpc_error_code is not None:
                order.status = "REJECTED"
                order.reason = f"PORTFOLIO_RPC_{rpc_error_code}"
                if event is not None:
                    _mark_outbox_published(event)
                db.commit()
                logger.info("order=%s -> REJECTED %s", order.id, order.reason)
                return

            if res is None:
                if event is not None:
                    _schedule_outbox_retry(event, attempts, "portfolio gRPC temporaneamente non disponibile")
                db.commit()
                logger.warning("order=%s consegna rinviata (attempt=%d)", order.id, attempts)
                return

            if res.status == pb2.PORTFOLIO_NOT_FOUND and user_deleted_for_missing_pf:
                if event is not None:
                    db.delete(event)
                db.delete(order)
                db.commit()
                logger.info("order=%s rimosso: account eliminato o portafoglio chiuso", order.id)
                return

            if res.status == pb2.APPLIED:
                order.status, order.reason = "EXECUTED", None
            else:
                order.status, order.reason = "REJECTED", pb2.Status.Name(res.status)

            if event is not None:
                _mark_outbox_published(event)
            db.commit()
            logger.info(
                "order=%s -> %s %s (replayed=%s)",
                order.id,
                order.status,
                order.reason or "",
                res.replayed,
            )
    finally:
        request_id_var.reset(token)


def process_outbox_batch(batch_size: int = OUTBOX_BATCH_SIZE) -> int:
    """Esegue il lease e la consegna idempotente di un lotto di eventi outbox PENDING."""
    now = _utcnow()
    lease_until = now + timedelta(seconds=OUTBOX_LEASE_SECONDS)
    claimed: list[tuple[str, str, dict, int]] = []

    with SessionLocal() as db:
        rows = db.execute(
            select(OutboxEvent)
            .where(
                OutboxEvent.status == "PENDING",
                OutboxEvent.next_attempt_at <= now,
            )
            .order_by(OutboxEvent.created_at.asc())
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        ).scalars().all()
        for ev in rows:
            ev.attempts += 1
            ev.next_attempt_at = lease_until
            claimed.append((ev.id, ev.order_id, dict(ev.payload), ev.attempts))
        db.commit()

    for event_id, order_id, payload, attempts in claimed:
        _deliver_outbox_event(event_id, order_id, payload, attempts)

    return len(claimed)


def same_payload(order: Order, user_id: str, email: str, symbol: str, body: OrderCreate) -> bool:
    return (order.user_id, order.user_email, order.symbol, order.side, order.quantity) == (
        user_id,
        email,
        symbol,
        body.side,
        body.quantity,
    )


def lock_order_user_lifecycle(db: Session, user_id: str) -> OrderUserLifecycle:
    db.execute(
        pg_insert(OrderUserLifecycle)
        .values(user_id=user_id, status="OPEN")
        .on_conflict_do_nothing(index_elements=["user_id"])
    )
    return db.execute(
        select(OrderUserLifecycle)
        .where(OrderUserLifecycle.user_id == user_id)
        .with_for_update()
    ).scalar_one()


def _status_code_for_order(order: Order) -> int:
    if order.status == "PENDING":
        return 202
    return 200


def _apply_order_response(order: Order, response: Response) -> Order:
    status_code = _status_code_for_order(order)
    response.status_code = status_code
    if status_code == 202:
        response.headers["Location"] = f"/orders/{order.id}"
    return order


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok", "market_data_breaker": market_data_breaker.current_state}


@app.post("/orders", response_model=OrderOut, status_code=202)
def create_order(
    body: OrderCreate,
    response: Response,
    db: Session = Depends(get_db),
    idempotency_key: uuid.UUID = Header(..., alias="Idempotency-Key"),
):
    key = str(idempotency_key)
    email, symbol = body.user_email.strip().lower(), body.symbol.strip().upper()
    user_id = body.user_id.strip()

    # 1) Lookup idempotente locale prima delle chiamate esterne:
    #    un replay restituisce sempre lo stato attuale anche se users o market-data sono giu'.
    existing = db.get(Order, key)
    if existing is not None:
        if not same_payload(existing, user_id, email, symbol, body):
            raise HTTPException(409, "Idempotency-Key gia' usata con un payload diverso")
        return _apply_order_response(existing, response)
    db.rollback()

    # 2) Verifica utente e regole di ammissione (senza salvare nulla in caso di rifiuto/503)
    user = get_user_by_id(user_id)
    if user is None or user.get("status") == "DELETED":
        raise HTTPException(404, "Utente non trovato")
    if user.get("email", "").strip().lower() != email:
        raise HTTPException(409, "user_id non corrisponde all'email")
    if body.side == "BUY" and user["status"] != "ACTIVE":
        raise HTTPException(403, "Account in fase di cancellazione: acquisti non consentiti")
    if body.side == "SELL" and user.get("portfolio_deleted"):
        raise HTTPException(403, "Account in chiusura finale: portafoglio gia' eliminato")

    # Controllo rapido locale per evitare chiamate inutili se l'account e' gia' CLOSED
    lifecycle_preview = db.get(OrderUserLifecycle, user_id)
    lifecycle_closed = lifecycle_preview is not None and lifecycle_preview.status != "OPEN"
    db.rollback()
    if lifecycle_closed:
        raise HTTPException(403, "Account in chiusura finale: nuovi ordini non consentiti")

    # 3) Lettura prezzo solo-DB via endpoint interno + circuit breaker (zero chiamate a Twelve Data)
    price, price_date = fetch_fresh_price(symbol)

    # 4) Transazione atomica locale: Order (PENDING con prezzo fissato) + OutboxEvent
    lifecycle = lock_order_user_lifecycle(db, user_id)
    if lifecycle.status != "OPEN":
        db.rollback()
        raise HTTPException(403, "Account in chiusura finale: nuovi ordini non consentiti")

    order = Order(
        id=key,
        user_id=user_id,
        user_email=email,
        symbol=symbol,
        side=body.side,
        quantity=body.quantity,
        status="PENDING",
        reason=None,
        price=price,
        price_date=price_date,
    )
    outbox_event = OutboxEvent(
        id=str(uuid.uuid4()),
        order_id=key,
        event_type="OrderRequested",
        payload={
            "order_id": key,
            "user_id": user_id,
            "user_email": email,
            "symbol": symbol,
            "side": body.side,
            "quantity": body.quantity,
            "price": str(price),
            "price_date": price_date.isoformat(),
            "request_id": request_id_var.get(),
        },
        status="PENDING",
    )
    db.add(order)
    db.add(outbox_event)
    try:
        db.commit()
        db.refresh(order)
    except IntegrityError:
        db.rollback()
        # Richiesta concorrente con la stessa Idempotency-Key: restituisce lo stato attuale
        # senza creare un secondo messaggio.
        existing = db.execute(
            select(Order).where(Order.id == key).with_for_update()
        ).scalar_one_or_none()
        if existing is None:
            raise HTTPException(
                503,
                "Ordine non disponibile; riprovare",
                headers=_retry_after_headers(RETRY_AFTER_SECONDS),
            )
        if not same_payload(existing, user_id, email, symbol, body):
            raise HTTPException(409, "Idempotency-Key gia' usata con un payload diverso")
        return _apply_order_response(existing, response)

    _outbox_wakeup.set()
    return _apply_order_response(order, response)


@app.delete("/orders/by-user/{user_id}", status_code=204)
def delete_user_orders(user_id: str, db: Session = Depends(get_db)):
    lifecycle = lock_order_user_lifecycle(db, user_id)
    lifecycle.status = "CLOSED"
    order_ids = select(Order.id).where(Order.user_id == user_id)
    db.execute(delete(OutboxEvent).where(OutboxEvent.order_id.in_(order_ids)))
    db.execute(delete(Order).where(Order.user_id == user_id))
    db.commit()
    logger.info("Ordini ed eventi outbox eliminati per user_id=%s", user_id)
    return Response(status_code=204)


@app.get("/orders/{order_id}", response_model=OrderOut)
def get_order(order_id: str, db: Session = Depends(get_db)):
    order = db.get(Order, order_id)
    if order is None:
        raise HTTPException(404, "Ordine non trovato")
    return order


@app.get("/orders", response_model=list[OrderOut])
def list_orders(user_id: str, db: Session = Depends(get_db)):
    user = get_user_by_id(user_id)
    if user is None:
        raise HTTPException(404, "Utente non trovato")
    q = select(Order).where(Order.user_id == user_id).order_by(Order.created_at.desc())
    return db.execute(q).scalars().all()
