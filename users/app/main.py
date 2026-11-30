"""
Microservizio users.

POST   /users                 Registra un utente (409 se l'email esiste già)
GET    /users/{email}         Dati di un utente (200, 404 se non esiste);
                              usato anche dagli altri servizi per verificare l'esistenza
DELETE /users/{email}         Elimina l'utente (204, 404 se non esiste)
GET    /health                Controlla servizio e database

Email non valida (nel body o nel path): 422 su tutti gli endpoint.
Database non raggiungibile: 503 su tutti gli endpoint.
"""

import asyncio
import logging
import uuid
import os
import httpx
from contextlib import asynccontextmanager
from contextvars import ContextVar

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import EmailStr
from sqlalchemy import delete, select, text
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession

from .database import Base, engine, get_db
from .models import User
from .schemas import UserCreate, UserResponse

# ── Log con request id ──────────────────────────────────────────────
# Il middleware imposta il rid; il filtro lo aggiunge a OGNI riga di log
# della richiesta, così si può correlare tutto ciò che è successo.
request_id_var: ContextVar[str] = ContextVar("request_id", default="-")


class RequestIdFilter(logging.Filter):
    def filter(self, record):
        record.rid = request_id_var.get()
        return True


handler = logging.StreamHandler()
handler.addFilter(RequestIdFilter())
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s [%(name)s] rid=%(rid)s %(message)s",
    handlers=[handler],
)
logger = logging.getLogger("users")
PORTFOLIO_SERVICE_URL = os.getenv("PORTFOLIO_SERVICE_URL", "http://portfolio:8003")
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "3"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))


async def delete_portfolio_best_effort(email: str):
    """DELETE idempotente su portfolio: retry sicuro. Se fallisce il portafoglio resta orfano."""
    headers = {"X-Request-ID": request_id_var.get()}
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as client:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                r = await client.delete(f"{PORTFOLIO_SERVICE_URL}/portfolios/{email}", headers=headers)
                if r.status_code in (204, 404):
                    return
                logger.warning("portfolio ha risposto %s (tentativo %d)", r.status_code, attempt)
            except httpx.HTTPError as exc:
                logger.warning("portfolio non raggiungibile (tentativo %d): %s", attempt, type(exc).__name__)
            await asyncio.sleep(0.3 * attempt)
    logger.error("Portafoglio NON eliminato: resta orfano")


# ── Avvio: attende il database e crea le tabelle ────────────────────
@asynccontextmanager
async def lifespan(_app: FastAPI):
    for attempt in range(1, 31):
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            break
        except Exception as exc:
            logger.warning("Database non pronto (tentativo %d/30): %s", attempt, exc)
            if attempt == 30:
                raise
            await asyncio.sleep(2)
    logger.info("Database pronto, tabelle create/verificate")
    yield
    await engine.dispose()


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


# Database non raggiungibile (connessione rifiutata, caduta, pool esaurito): 503
# su qualsiasi endpoint, così il client sa che può ritentare.
async def db_unavailable(_request: Request, exc: Exception):
    logger.error("Database non raggiungibile: %s", type(exc).__name__)
    return JSONResponse({"detail": "Database non raggiungibile"}, status_code=503)


app.add_exception_handler(OperationalError, db_unavailable)
app.add_exception_handler(PoolTimeoutError, db_unavailable)


def norm(email: str) -> str:
    return email.strip().lower()


# ── Endpoint ────────────────────────────────────────────────────────
@app.post("/users", response_model=UserResponse, status_code=201)
async def create_user(body: UserCreate, db: AsyncSession = Depends(get_db)):
    """A decidere tra due registrazioni concorrenti è il vincolo UNIQUE su email."""
    user = User(email=body.email)
    db.add(user)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail="Email già registrata")
    await db.refresh(user)
    logger.info("Utente creato")
    return user


@app.get("/users/{email}", response_model=UserResponse)
async def get_user(email: EmailStr, db: AsyncSession = Depends(get_db)):
    """Una GET: sicura da ritentare."""
    result = await db.execute(select(User).where(User.email == norm(email)))
    user = result.scalar_one_or_none()
    if user is None:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    return user


@app.delete("/users/{email}", status_code=204)
async def delete_user(email: EmailStr, db: AsyncSession = Depends(get_db)):
    """
    204 se l'utente è stato eliminato, 404 se non esisteva.
    Un solo DELETE atomico: con due richieste concorrenti una sola ottiene 204.
    Lo stato finale è idempotente; la risposta a un retry è 404.
    """
    result = await db.execute(delete(User).where(User.email == norm(email)))
    await db.commit()
    await delete_portfolio_best_effort(norm(email))
    if result.rowcount == 0:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    logger.info("Utente eliminato")
    return Response(status_code=204)


@app.get("/health")
async def health(db: AsyncSession = Depends(get_db)):
    """Readiness: se il DB non risponde, l'handler globale restituisce 503."""
    await db.execute(text("SELECT 1"))
    return {"status": "ok"}
