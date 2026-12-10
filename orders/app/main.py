"""
Microservizio orders (porta 8004).

POST   /orders                  Inserisce un ordine. Header obbligatorio: Idempotency-Key (UUID).
                                201 nuovo | 200 replay | 202 PENDING (riprovare con stessa chiave)
                                403 acquisto in DELETING / account in chiusura finale
                                404 utente, portafoglio o prezzo (NO_PRICE) non trovato
                                409 chiave riusata con payload diverso
                                422 payload/chiave/prezzo non validi, fondi o azioni insufficienti
                                502 errori definitivi gRPC verso portfolio (diversi da INVALID_ARGUMENT)
GET    /orders/{id}             Un ordine
GET    /orders?user_id=         Ordini dell'identita' esatta dell'utente
DELETE /orders/by-user/{user_id} Elimina gli ordini di un user_id (usato alla cancellazione utente)
GET    /health
"""
import asyncio
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import date
from decimal import Decimal, InvalidOperation

import grpc
import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from sqlalchemy import delete, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError, OperationalError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session

from .database import get_db, init_db
from .generated import portfolio_pb2 as pb2
from .generated import portfolio_pb2_grpc as pb2_grpc
from .models import Order, OrderUserLifecycle
from .pending_order_cleanup import (
    PENDING_ORDER_CLEANUP_INTERVAL_SECONDS,
    expire_pending_orders,
)
from .request_id import request_id_var, setup_logging
from .schemas import OrderCreate, OrderOut

setup_logging()
logger = logging.getLogger("orders")

USERS_URL = os.getenv("USERS_SERVICE_URL", "http://users:8001")
MARKET_URL = os.getenv("MARKET_DATA_SERVICE_URL", "http://market-data:8002")
PORTFOLIO_GRPC = os.getenv("PORTFOLIO_GRPC", "portfolio:50051")
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "3"))
MARKET_DATA_TIMEOUT = float(os.getenv("MARKET_DATA_TIMEOUT", "90"))
GRPC_TIMEOUT = float(os.getenv("GRPC_TIMEOUT", "3"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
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


channel = grpc.insecure_channel(PORTFOLIO_GRPC)
stub = pb2_grpc.PortfolioStub(channel)


async def pending_order_cleanup_worker() -> None:
    while True:
        await asyncio.sleep(PENDING_ORDER_CLEANUP_INTERVAL_SECONDS)
        try:
            await asyncio.to_thread(expire_pending_orders)
        except SQLAlchemyError:
            logger.exception("Pulizia periodica degli ordini PENDING non riuscita")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    cleanup_task = None
    try:
        await asyncio.to_thread(init_db)
        await asyncio.to_thread(expire_pending_orders)
        cleanup_task = asyncio.create_task(pending_order_cleanup_worker())
        yield
    finally:
        try:
            if cleanup_task is not None:
                cleanup_task.cancel()
                try:
                    await cleanup_task
                except asyncio.CancelledError:
                    pass
        finally:
            channel.close()


app = FastAPI(title="Servizio orders", version="1.0.0", lifespan=lifespan)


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
        raise HTTPException(503, "Servizio users temporaneamente non disponibile")
    if r.status_code == 404:
        return None
    if r.status_code != 200:
        raise HTTPException(502, "Errore nella verifica utente")
    return r.json()


def apply_on_portfolio(order: Order):
    """ApplyOrder e' idempotente su order_id: il retry e' sicuro anche dopo DEADLINE_EXCEEDED."""
    req = pb2.ApplyOrderRequest(
        order_id=order.id,
        user_id=order.user_id,
        symbol=order.symbol,
        side=pb2.Side.Value(order.side),
        quantity=order.quantity,
        price=str(order.price),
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


def reject(order: Order, db: Session, reason: str) -> Order:
    order.status, order.reason = "REJECTED", reason
    db.commit()
    logger.info("order=%s REJECTED %s", order.id, reason)
    return order


def process(order: Order, db: Session) -> Order:
    # 1) Fissa il prezzo letto da market-data sull'ordine prima della chiamata gRPC,
    #    cosi' un eventuale retry usa esattamente lo stesso prezzo e la stessa data.
    if order.price is None:
        r = http_get(
            f"{MARKET_URL}/prices/{order.symbol}/latest?refresh_if_stale=true",
            timeout=MARKET_DATA_TIMEOUT,
            max_attempts=1,
        )
        if r is None:
            return order  # market-data non raggiungibile -> resta PENDING
        if r.status_code >= 500:
            return order  # refresh non riuscito -> resta PENDING per il retry
        if r.status_code != 200:
            return reject(order, db, "NO_PRICE")
        try:
            data = r.json()
            if data.get("stale") is True:
                return order
            price = Decimal(str(data["close"])).quantize(Q)
            price_date = date.fromisoformat(data["date"])
        except (KeyError, ValueError, InvalidOperation):
            return reject(order, db, "INVALID_PRICE")
        if price <= 0:
            return reject(order, db, "INVALID_PRICE")
        order.price = price
        order.price_date = price_date
        db.commit()

    # 2) Applica l'ordine al portafoglio via gRPC
    try:
        res = apply_on_portfolio(order)
    except DefinitivePortfolioError as exc:
        return reject(order, db, f"PORTFOLIO_RPC_{exc.code.name}")
    if res is None:
        return order  # esito ambiguo/timeout -> resta PENDING

    if res.status == pb2.PORTFOLIO_NOT_FOUND:
        # Se il portafoglio non esiste perche' l'account e' gia' in chiusura finale o DELETED,
        # rimuove l'ordine non eseguito per non lasciare record orfani in db-orders.
        try:
            u = get_user_by_id(order.user_id)
        except HTTPException:
            u = None
        if u is not None and (u.get("status") == "DELETED" or u.get("portfolio_deleted")):
            db.delete(order)
            db.commit()
            raise HTTPException(403, "Account eliminato o in chiusura finale")

    if res.status == pb2.APPLIED:
        order.status, order.reason = "EXECUTED", None
    else:
        order.status, order.reason = "REJECTED", pb2.Status.Name(res.status)
    db.commit()
    logger.info("order=%s -> %s %s (replayed=%s)", order.id, order.status, order.reason or "", res.replayed)
    return order


def same_payload(order: Order, user_id: str, email: str, symbol: str, body: OrderCreate) -> bool:
    return (order.user_id, order.user_email, order.symbol, order.side, order.quantity) == (
        user_id, email, symbol, body.side, body.quantity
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


def _status_code_for_order(order: Order, created: bool) -> int:
    if order.status == "PENDING":
        return 202
    if order.status == "EXECUTED":
        return 201 if created else 200
    if order.reason in ("NO_PRICE", "PORTFOLIO_NOT_FOUND"):
        return 404
    if order.reason in ("USER_DELETING", "REJECTED_USER_DELETING"):
        return 403
    if order.reason in (
        "REJECTED_INSUFFICIENT_CASH",
        "REJECTED_INSUFFICIENT_SHARES",
        "INVALID_PRICE",
        "STALE_PRICE",
        "PORTFOLIO_RPC_INVALID_ARGUMENT",
    ):
        return 422
    if order.reason and order.reason.startswith("PORTFOLIO_RPC_"):
        return 502
    return 422


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.post("/orders", response_model=OrderOut, status_code=201)
def create_order(
    body: OrderCreate,
    response: Response,
    db: Session = Depends(get_db),
    idempotency_key: uuid.UUID = Header(..., alias="Idempotency-Key"),
):
    key = str(idempotency_key)
    email, symbol = body.user_email.strip().lower(), body.symbol.strip().upper()
    user_id = body.user_id.strip()
    user = get_user_by_id(user_id)
    if user is None or user.get("status") == "DELETED":
        raise HTTPException(404, "Utente non trovato")
    if user.get("email", "").strip().lower() != email:
        raise HTTPException(409, "user_id non corrisponde all'email")

    # Inserisce l'ordine o recupera quello esistente (la PK risolve le richieste concorrenti).
    created = False
    order = db.get(Order, key)
    if order is None:
        lifecycle = lock_order_user_lifecycle(db, user_id)
        if lifecycle.status != "OPEN":
            db.rollback()
            raise HTTPException(403, "Account in chiusura finale: nuovi ordini non consentiti")
        if body.side == "BUY" and user["status"] != "ACTIVE":
            db.rollback()
            raise HTTPException(403, "Account in fase di cancellazione: acquisti non consentiti")
        if body.side == "SELL" and user.get("portfolio_deleted"):
            db.rollback()
            raise HTTPException(403, "Account in chiusura finale: portafoglio gia' eliminato")
        order = Order(
            id=key,
            user_id=user_id,
            user_email=email,
            symbol=symbol,
            side=body.side,
            quantity=body.quantity,
        )
        db.add(order)
        try:
            db.commit()
            created = True
        except IntegrityError:
            db.rollback()

    # Lock sulla riga dell'ordine per serializzare eventuali retry concorrenti con la stessa chiave.
    order = db.execute(select(Order).where(Order.id == key).with_for_update()).scalar_one_or_none()
    if order is None:
        raise HTTPException(503, "Ordine non disponibile; riprovare")
    if not same_payload(order, user_id, email, symbol, body):
        raise HTTPException(409, "Idempotency-Key gia' usata con un payload diverso")

    if order.status != "PENDING":
        response.status_code = _status_code_for_order(order, created=False)
        return order

    # Anche un PENDING durante DELETING va risolto via gRPC: potrebbe essere gia'
    # stato applicato prima di un timeout. ApplyOrder restituisce il replay registrato
    # oppure rifiuta l'operazione non ancora applicata in base al lifecycle del portfolio.
    order = process(order, db)
    response.status_code = _status_code_for_order(order, created=created)
    return order


@app.delete("/orders/by-user/{user_id}", status_code=204)
def delete_user_orders(user_id: str, db: Session = Depends(get_db)):
    lifecycle = lock_order_user_lifecycle(db, user_id)
    lifecycle.status = "CLOSED"
    db.execute(delete(Order).where(Order.user_id == user_id))
    db.commit()
    logger.info("Ordini eliminati per user_id=%s", user_id)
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
