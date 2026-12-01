"""
Microservizio portfolio.

REST (porta 8003)
  POST   /portfolios          Apre un portafoglio (capitale iniziale 10.000 USD) per un utente esistente
  GET    /portfolios/{email}  Cash e quantita' per simbolo
  DELETE /portfolios/{email}  Elimina solo se saldo e posizioni sono a zero (409 altrimenti)
  GET    /health
gRPC (porta 50051, solo rete interna)
  ApplyOrder                  Applica un ordine, idempotente sull'order_id
"""
import asyncio
import logging
import os
import uuid
from contextlib import asynccontextmanager
from decimal import Decimal

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import EmailStr
from sqlalchemy import delete, select, text
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session

from .database import get_db, init_db
from .grpc_server import start_grpc
from .models import AppliedOrder, Portfolio
from .request_id import request_id_var, setup_logging
from .schemas import PortfolioCreate, PortfolioOut

setup_logging()
logger = logging.getLogger("portfolio")

USERS_SERVICE_URL = os.getenv("USERS_SERVICE_URL", "http://users:8001")
INITIAL_CASH = Decimal(os.getenv("INITIAL_CASH", "10000"))
GRPC_PORT = int(os.getenv("GRPC_PORT", "50051"))
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "3"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(init_db)
    server = start_grpc(GRPC_PORT)
    yield
    server.stop(grace=5)


app = FastAPI(title="Servizio portfolio", version="1.0.0", lifespan=lifespan)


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


def user_exists(email: str) -> bool:
    """GET idempotente: retry sicuro. Se users e' giu' non si crea nulla (503)."""
    headers = {"X-Request-ID": request_id_var.get()}
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            r = httpx.get(f"{USERS_SERVICE_URL}/users/{email}", timeout=HTTP_TIMEOUT, headers=headers)
            if r.status_code == 200:
                try:
                    user = r.json()
                except ValueError:
                    logger.warning("users ha restituito JSON non valido (tentativo %d)", attempt)
                    continue
                if isinstance(user, dict) and user.get("status") == "ATTIVO":
                    return True
                if isinstance(user, dict) and user.get("status") == "IN CHIUSURA":
                    return False
                logger.warning("users ha restituito uno stato utente non valido (tentativo %d)", attempt)
            if r.status_code == 404:
                return False
            logger.warning("users ha risposto %s (tentativo %d)", r.status_code, attempt)
        except httpx.HTTPError as exc:
            logger.warning("users non raggiungibile (tentativo %d): %s", attempt, type(exc).__name__)
    raise HTTPException(503, "Servizio users temporaneamente non disponibile")


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.post("/portfolios", response_model=PortfolioOut, status_code=201)
def open_portfolio(body: PortfolioCreate, db: Session = Depends(get_db)):
    email = body.email.strip().lower()
    if not user_exists(email):
        raise HTTPException(404, "Utente non trovato")
    pf = Portfolio(user_email=email, initial_cash=INITIAL_CASH, cash=INITIAL_CASH)
    db.add(pf)
    try:
        db.commit()  # la PK decide tra due aperture concorrenti: ne vince una sola
    except IntegrityError:
        db.rollback()
        raise HTTPException(409, "Portafoglio gia' esistente")
    db.refresh(pf)
    logger.info("Portafoglio aperto con %s USD", INITIAL_CASH)
    return pf


@app.get("/portfolios/{email}", response_model=PortfolioOut)
def get_portfolio(email: EmailStr, db: Session = Depends(get_db)):
    pf = db.get(Portfolio, email.strip().lower())
    if pf is None:
        raise HTTPException(404, "Portafoglio non trovato")
    return pf


@app.delete("/portfolios/{email}", status_code=204)
def delete_portfolio(email: EmailStr, db: Session = Depends(get_db)):
    """Elimina il portafoglio solo quando saldo e posizioni sono a zero."""
    normalized_email = email.strip().lower()
    pf = db.execute(
        select(Portfolio)
        .where(Portfolio.user_email == normalized_email)
        .with_for_update()
    ).scalar_one_or_none()
    if pf is not None:
        if pf.cash != Decimal("0") or any(position.quantity != 0 for position in pf.positions):
            raise HTTPException(
                status_code=409,
                detail="Portafoglio non vuoto: saldo e quantità delle azioni devono essere zero",
            )
        db.delete(pf)
    db.execute(delete(AppliedOrder).where(AppliedOrder.user_email == normalized_email))
    db.commit()
    logger.info("Portafoglio e ordini applicati eliminati")
    return Response(status_code=204)
