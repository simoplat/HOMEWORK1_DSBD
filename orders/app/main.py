"""
Microservizio orders (porta 8004).

POST /orders                Inserisce un ordine. Header obbligatorio: Idempotency-Key (UUID).
                            201 nuovo ordine | 200 replay di un ordine gia' noto | 202 esito non ancora noto
                            (riprovare con la stessa chiave) | 404 utente | 409 chiave riusata con altro payload
                            | 422 header assente o UUID non valido
GET  /orders/{id}           Un ordine
GET  /orders?user_email=    Ordini di un utente
GET  /health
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
from pydantic import EmailStr
from sqlalchemy import delete, select, text, update
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session

from .database import get_db, init_db
from .generated import portfolio_pb2 as pb2
from .generated import portfolio_pb2_grpc as pb2_grpc
from .models import Order
from .request_id import request_id_var, setup_logging
from .schemas import OrderCreate, OrderOut

setup_logging()
logger = logging.getLogger("orders")

USERS_URL = os.getenv("USERS_SERVICE_URL", "http://users:8001")
INTERNAL_OPERATIONS_TOKEN = os.getenv("INTERNAL_OPERATIONS_TOKEN", "")
MARKET_URL = os.getenv("MARKET_DATA_SERVICE_URL", "http://market-data:8002")
PORTFOLIO_GRPC = os.getenv("PORTFOLIO_GRPC", "portfolio:50051")
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "3"))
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


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(init_db)
    yield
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


# ---------------- chiamate remote ----------------
def http_get(url: str):
    """GET idempotente: retry con backoff su errori di rete e 5xx. None se il servizio non risponde."""
    headers = {"X-Request-ID": request_id_var.get()}
    delay = 0.3
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            r = httpx.get(url, timeout=HTTP_TIMEOUT, headers=headers)
            if r.status_code < 500:
                return r
            logger.warning("%s -> %s (tentativo %d)", url, r.status_code, attempt)
        except httpx.HTTPError as exc:
            logger.warning("%s errore %s (tentativo %d)", url, type(exc).__name__, attempt)
        if attempt < MAX_ATTEMPTS:
            time.sleep(delay)
            delay *= 2
    return None


def reserve_user_operation(email: str, side: str) -> str:
    operation_id = str(uuid.uuid4())
    operation_type = "ORDER_SELL" if side == "SELL" else "ORDER_BUY"
    if not INTERNAL_OPERATIONS_TOKEN:
        logger.error("INTERNAL_OPERATIONS_TOKEN non configurato")
        raise HTTPException(503, "Servizio users temporaneamente non disponibile")
    try:
        r = httpx.post(
            f"{USERS_URL}/users/{email}/operations/{operation_id}",
            json={"operation_type": operation_type},
            timeout=HTTP_TIMEOUT,
            headers={
                "X-Request-ID": request_id_var.get(),
                "X-Internal-Operations-Token": INTERNAL_OPERATIONS_TOKEN,
            },
        )
    except httpx.RequestError as exc:
        logger.error("Prenotazione ordine non riuscita (operation_id=%s): %s",
                     operation_id, type(exc).__name__)
        raise HTTPException(503, "Servizio users temporaneamente non disponibile")
    if r.status_code not in (200, 201):
        if r.status_code in (404, 409):
            raise HTTPException(r.status_code, "Operazione non consentita per l'utente")
        logger.error("Prenotazione ordine operation_id=%s ha risposto %s",
                     operation_id, r.status_code)
        raise HTTPException(503, "Servizio users temporaneamente non disponibile")
    return operation_id


def release_user_operation(email: str, operation_id: str):
    if not INTERNAL_OPERATIONS_TOKEN:
        logger.error("INTERNAL_OPERATIONS_TOKEN non configurato (operation_id=%s)", operation_id)
        raise HTTPException(503, "Prenotazione ordine non rilasciata; riprovare la chiusura")
    try:
        r = httpx.delete(
            f"{USERS_URL}/users/{email}/operations/{operation_id}",
            timeout=HTTP_TIMEOUT,
            headers={
                "X-Request-ID": request_id_var.get(),
                "X-Internal-Operations-Token": INTERNAL_OPERATIONS_TOKEN,
            },
        )
    except httpx.RequestError as exc:
        logger.error("Rilascio prenotazione ordine non riuscito (operation_id=%s): %s",
                     operation_id, type(exc).__name__)
        raise HTTPException(503, "Prenotazione ordine non rilasciata; riprovare la chiusura")
    if r.status_code not in (204, 404):
        logger.error("Rilascio prenotazione %s ha risposto %s", operation_id, r.status_code)
        raise HTTPException(503, "Prenotazione ordine non rilasciata; riprovare la chiusura")


def apply_on_portfolio(order: Order):
    """ApplyOrder e' idempotente (order_id): il retry e' sicuro anche dopo DEADLINE_EXCEEDED."""
    req = pb2.ApplyOrderRequest(order_id=order.id, user_email=order.user_email, symbol=order.symbol,
                                side=pb2.Side.Value(order.side), quantity=order.quantity,
                                price=str(order.price))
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


# ---------------- logica ordine ----------------
def reject(order: Order, db: Session, reason: str) -> Order:
    order.status, order.reason = "REJECTED", reason
    db.commit()
    logger.info("order=%s REJECTED %s", order.id, reason)
    return order


def process(order: Order, db: Session) -> Order:
    # 1) Prezzo: letto una volta e fissato sull'ordine. Un retry riusa quello salvato, cosi' l'esito
    #    registrato coincide sempre con il prezzo applicato dal portfolio. Se due richieste
    #    concorrenti lo leggono insieme, vince la prima scrittura (WHERE price IS NULL).
    if order.price is None:
        r = http_get(f"{MARKET_URL}/prices/{order.symbol}/latest")
        if r is None:
            return order  # market-data giu': resta PENDING, il client riprova con la stessa chiave
        if r.status_code != 200:
            return reject(order, db, "NO_PRICE")
        try:
            data = r.json()
            price = Decimal(str(data["close"])).quantize(Q)
            price_date = date.fromisoformat(data["date"])
        except (KeyError, ValueError, InvalidOperation):
            return reject(order, db, "INVALID_PRICE")
        if price <= 0:
            return reject(order, db, "INVALID_PRICE")
        db.execute(update(Order).where(Order.id == order.id, Order.price.is_(None))
                   .values(price=price, price_date=price_date))
        db.commit()
        db.refresh(order)

    # 2) Applicazione al portafoglio (gRPC)
    try:
        res = apply_on_portfolio(order)
    except DefinitivePortfolioError as exc:
        return reject(order, db, f"PORTFOLIO_RPC_{exc.code.name}")
    if res is None:
        return order  # esito ambiguo: PENDING, ripetere con la stessa chiave
    if res.status == pb2.APPLIED:
        order.status, order.reason = "EXECUTED", None
    else:
        order.status, order.reason = "REJECTED", pb2.Status.Name(res.status)
    db.commit()
    logger.info("order=%s -> %s %s (replayed=%s)", order.id, order.status, order.reason or "", res.replayed)
    return order


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.post("/orders", response_model=OrderOut, status_code=201)
def create_order(body: OrderCreate, response: Response, db: Session = Depends(get_db),
                 idempotency_key: uuid.UUID = Header(..., alias="Idempotency-Key")):
    key = str(idempotency_key)
    email, symbol = body.user_email.strip().lower(), body.symbol.strip().upper()

    order = db.get(Order, key)
    if order is not None:
        if (order.user_email, order.symbol, order.side, order.quantity) != (
                email, symbol, body.side, body.quantity):
            raise HTTPException(409, "Idempotency-Key gia' usata con un payload diverso")
        if order.status != "PENDING":
            response.status_code = 200
            return order  # replay: stesso esito, nessuna nuova applicazione

    operation_id = reserve_user_operation(email, body.side)
    try:
        created = False
        if order is None:
            order = Order(id=key, user_email=email, symbol=symbol, side=body.side, quantity=body.quantity)
            db.add(order)
            try:
                db.commit()  # la PK decide tra due richieste concorrenti con la stessa chiave
                created = True
            except IntegrityError:
                db.rollback()
                order = db.get(Order, key)

        if not created:
            if order is None:
                raise HTTPException(503, "Ordine concorrente non disponibile; riprovare")
            if (order.user_email, order.symbol, order.side, order.quantity) != (
                    email, symbol, body.side, body.quantity):
                raise HTTPException(409, "Idempotency-Key gia' usata con un payload diverso")
            response.status_code = 200
            if order.status != "PENDING":
                return order

        order = process(order, db)
        if order.status == "PENDING":
            response.status_code = 202  # esito non noto: riprovare con la stessa Idempotency-Key
        return order
    finally:
        release_user_operation(email, operation_id)


@app.delete("/orders/users/{email}", status_code=204)
def delete_user_orders(email: EmailStr, db: Session = Depends(get_db)):
    db.execute(delete(Order).where(Order.user_email == email.strip().lower()))
    db.commit()
    logger.info("Ordini eliminati per l'utente")
    return Response(status_code=204)


@app.get("/orders/{order_id}", response_model=OrderOut)
def get_order(order_id: str, db: Session = Depends(get_db)):
    order = db.get(Order, order_id)
    if order is None:
        raise HTTPException(404, "Ordine non trovato")
    return order


@app.get("/orders", response_model=list[OrderOut])
def list_orders(user_email: str, db: Session = Depends(get_db)):
    q = select(Order).where(Order.user_email == user_email.strip().lower()).order_by(Order.created_at.desc())
    return db.execute(q).scalars().all()
