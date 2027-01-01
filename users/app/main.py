"""
Microservizio users (porta 8001).

POST   /users                  Registra un utente (201, 409 se email gia' attiva/in cancellazione)
GET    /users/by-id/{user_id}  Restituisce i dati dell'utente per ID (anche se DELETED)
GET    /users/{email}          Verifica esistenza dell'account corrente (ACTIVE/DELETING) e restituisce i dati (200, 404)
DELETE /users/by-id/{user_id}  Avvia/completa la cancellazione: ACTIVE -> DELETING -> DELETED
                               (409 se portafoglio non vuoto restando in DELETING, 503 se servizio giu')
GET    /health
"""
import asyncio
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import EmailStr
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session

from .database import get_db, init_db
from .models import User, utcnow
from .request_id import request_id_var, setup_logging
from .schemas import UserCreate, UserResponse

setup_logging()
logger = logging.getLogger("users")

PORTFOLIO_SERVICE_URL = os.getenv("PORTFOLIO_SERVICE_URL", "http://portfolio:8003")
MARKET_DATA_SERVICE_URL = os.getenv("MARKET_DATA_SERVICE_URL", "http://market-data:8002")
ORDERS_SERVICE_URL = os.getenv("ORDERS_SERVICE_URL", "http://orders:8004")
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "3"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(init_db)
    yield


app = FastAPI(title="Servizio users", version="1.0.0", lifespan=lifespan)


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


def norm(email: str) -> str:
    return email.strip().lower()


def delete_remote_user_data(url: str, service_name: str, propagate_409: bool = False) -> bool:
    """DELETE idempotente (204 o 404 = successo) con retry su errori transitori."""
    headers = {"X-Request-ID": request_id_var.get()}
    delay = 0.3
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            r = httpx.delete(url, timeout=HTTP_TIMEOUT, headers=headers)
            if r.status_code in (204, 404):
                return True
            if propagate_409 and r.status_code == 409:
                detail = "Portafoglio non vuoto: vendere le azioni rimaste e ritirare il cash (account in stato DELETING)"
                raise HTTPException(status_code=409, detail=detail)
            logger.warning("%s ha risposto %s (tentativo %d)", service_name, r.status_code, attempt)
        except httpx.HTTPError as exc:
            logger.warning("%s non raggiungibile (tentativo %d): %s", service_name, attempt, type(exc).__name__)
        if attempt < MAX_ATTEMPTS:
            time.sleep(delay)
            delay *= 2
    logger.error("Pulizia dati fallita su %s", service_name)
    return False


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/users", response_model=UserResponse, status_code=201)
def create_user(body: UserCreate, db: Session = Depends(get_db)):
    user = User(email=body.email, status="ACTIVE")
    db.add(user)
    try:
        db.commit()  # l'indice univoco parziale (status != 'DELETED') decide tra registrazioni concorrenti
    except IntegrityError:
        db.rollback()
        existing = db.execute(
            select(User).where(User.email == body.email, User.status != "DELETED")
        ).scalar_one_or_none()
        detail = (
            "Account con questa email in fase di cancellazione"
            if existing is not None and existing.status == "DELETING"
            else "Email gia' registrata"
        )
        return JSONResponse({"detail": detail}, status_code=409)
    db.refresh(user)
    logger.info("Utente creato: %s (id=%s)", user.email, user.id)
    return user


@app.get("/users/by-id/{user_id}", response_model=UserResponse)
def get_user_by_id(user_id: str, db: Session = Depends(get_db)):
    user = db.get(User, user_id)
    if user is None:
        return JSONResponse({"detail": "Utente non trovato"}, status_code=404)
    return user


@app.get("/users/{email}", response_model=UserResponse)
def get_user(email: EmailStr, db: Session = Depends(get_db)):
    user = db.execute(
        select(User).where(User.email == norm(email), User.status != "DELETED")
    ).scalar_one_or_none()
    if user is None:
        return JSONResponse({"detail": "Utente non trovato"}, status_code=404)
    return user


@app.delete("/users/by-id/{user_id}", status_code=204)
def delete_user(user_id: str, db: Session = Depends(get_db)):
    """
    Macchina a stati ACTIVE -> DELETING -> DELETED:
    1) Porta subito l'utente in DELETING (bloccando acquisti, nuovi portafogli e aggiunte watchlist).
    2) Elimina il portafoglio per user_id (rifiuta con 409 restando in DELETING se cash o azioni != 0).
    3) Segna portfolio_deleted=True, poi pulisce watchlist e ordini per user_id.
    4) Porta l'utente in DELETED (liberando l'email per una eventuale nuova registrazione con nuovo ID).
    """
    user = db.execute(
        select(User)
        .where(User.id == user_id, User.status != "DELETED")
        .with_for_update()
    ).scalar_one_or_none()
    if user is None:
        return JSONResponse({"detail": "Utente non trovato"}, status_code=404)

    normalized_email = user.email
    user_id = user.id
    if user.status == "ACTIVE":
        user.status = "DELETING"
        db.commit()
        logger.info("Utente in cancellazione (DELETING): %s (id=%s)", normalized_email, user_id)
    else:
        db.commit()

    if not delete_remote_user_data(
        f"{PORTFOLIO_SERVICE_URL}/portfolios/by-id/{user_id}",
        "portfolio",
        propagate_409=True,
    ):
        return JSONResponse(
            {"detail": "Servizio portfolio non raggiungibile, riprovare"},
            status_code=503,
        )

    user = db.execute(select(User).where(User.id == user_id).with_for_update()).scalar_one_or_none()
    if user is not None and not user.portfolio_deleted:
        user.portfolio_deleted = True
    db.commit()

    for service_name, url in (
        ("market-data", f"{MARKET_DATA_SERVICE_URL}/watchlist/by-id/{user_id}"),
        ("orders", f"{ORDERS_SERVICE_URL}/orders/by-user/{user_id}"),
    ):
        if not delete_remote_user_data(url, service_name):
            return JSONResponse(
                {"detail": f"Servizio {service_name} non raggiungibile, riprovare"},
                status_code=503,
            )

    user = db.execute(select(User).where(User.id == user_id).with_for_update()).scalar_one_or_none()
    if user is not None and user.status != "DELETED":
        user.status = "DELETED"
        user.deleted_at = utcnow()
    db.commit()
    logger.info("Utente eliminato (DELETED): %s (id=%s)", normalized_email, user_id)
    return Response(status_code=204)
