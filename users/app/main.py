"""
Microservizio users.

POST   /users                 Registra un utente (409 se l'email esiste già)
GET    /users/{email}         Dati e stato dell'utente (200, 404 se non esiste);
                              usato anche dagli altri servizi per verificare l'esistenza
DELETE /users/{email}         Elimina l'utente (204, 404, 409 operazioni in corso/portafoglio non vuoto)
POST   /users/{email}/operations/{operation_id} Prenota una scrittura nei servizi collegati
DELETE /users/{email}/operations/{operation_id} Rilascia una prenotazione

Email non valida (nel body o nel path): 422 su tutti gli endpoint.
Database non raggiungibile: 503 su tutti gli endpoint.
Una chiusura blocca le nuove scritture e rifiuta con 409 se ci sono prenotazioni
attive; dopo il loro rilascio, ripetere DELETE per pulire i servizi collegati.
Se il portafoglio non è vuoto, l'utente torna IN CHIUSURA:
sono consentiti ordini SELL e prelievi, quindi si può ripetere DELETE.
Le prenotazioni non scadono: recuperare manualmente quelle orfane solo dopo aver
verificato che il servizio proprietario non stia più eseguendo l'operazione.
Se un servizio collegato non è disponibile, risponde 503 e la chiusura è ripetibile.
"""

import asyncio
import logging
import uuid
import os
import secrets
import httpx
from contextlib import asynccontextmanager
from contextvars import ContextVar
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import EmailStr
from sqlalchemy import delete, select, text
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession

from .database import Base, engine, get_db
from .models import User, UserOperation, UserStatus
from .schemas import OperationReservationRequest, UserCreate, UserResponse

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
MARKET_DATA_SERVICE_URL = os.getenv("MARKET_DATA_SERVICE_URL", "http://market-data:8002")
ORDERS_SERVICE_URL = os.getenv("ORDERS_SERVICE_URL", "http://orders:8004")
INTERNAL_OPERATIONS_TOKEN = os.getenv("INTERNAL_OPERATIONS_TOKEN", "")
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "3"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))


async def delete_user_data(service_url: str, path: str, service_name: str) -> bool:
    """DELETE idempotente dei dati utente nei servizi collegati."""
    headers = {"X-Request-ID": request_id_var.get()}
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as client:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                r = await client.delete(f"{service_url}{path}", headers=headers)
                if r.status_code in (204, 404):
                    return True
                logger.warning(
                    "%s ha risposto %s (tentativo %d)",
                    service_name,
                    r.status_code,
                    attempt,
                )
            except httpx.HTTPError as exc:
                logger.warning(
                    "%s non raggiungibile (tentativo %d): %s",
                    service_name,
                    attempt,
                    type(exc).__name__,
                )
            if attempt < MAX_ATTEMPTS:
                await asyncio.sleep(0.3 * attempt)
    logger.error("Dati utente non eliminati nel servizio %s", service_name)
    return False


async def delete_portfolio(email: str) -> bool:
    """DELETE idempotente; segnala se è riuscito o il portafoglio non è vuoto."""
    headers = {"X-Request-ID": request_id_var.get()}
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as client:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                r = await client.delete(f"{PORTFOLIO_SERVICE_URL}/portfolios/{email}", headers=headers)
                if r.status_code in (204, 404):
                    return True
                if r.status_code == 409:
                    raise HTTPException(
                        status_code=409,
                        detail="Portafoglio non vuoto: saldo e quantità delle azioni devono essere zero",
                    )
                logger.warning("portfolio ha risposto %s (tentativo %d)", r.status_code, attempt)
            except httpx.HTTPError as exc:
                logger.warning("portfolio non raggiungibile (tentativo %d): %s", attempt, type(exc).__name__)
            if attempt < MAX_ATTEMPTS:
                await asyncio.sleep(0.3 * attempt)
    logger.error("Portafoglio NON eliminato: utente resta IN CHIUSURA")
    return False


# ── Avvio: attende il database e crea le tabelle ────────────────────
@asynccontextmanager
async def lifespan(_app: FastAPI):
    for attempt in range(1, 31):
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
                await conn.execute(
                    text(
                        "ALTER TABLE users ADD COLUMN IF NOT EXISTS "
                        "status VARCHAR(16) NOT NULL DEFAULT 'ATTIVO'"
                    )
                )
                await conn.execute(
                    text(
                        """
                        DO $$
                        DECLARE
                            constraint_definition TEXT;
                        BEGIN
                            PERFORM pg_advisory_xact_lock(16418, 901);
                            SELECT pg_get_constraintdef(oid)
                            INTO constraint_definition
                            FROM pg_constraint
                            WHERE conname = 'ck_users_status'
                              AND conrelid = 'users'::regclass;
                            IF constraint_definition IS NULL THEN
                                ALTER TABLE users
                                ADD CONSTRAINT ck_users_status
                                CHECK (status IN ('ATTIVO', 'IN CHIUSURA', 'FINALIZZAZIONE'));
                            ELSIF POSITION('FINALIZZAZIONE' IN constraint_definition) = 0 THEN
                                ALTER TABLE users DROP CONSTRAINT ck_users_status;
                                ALTER TABLE users
                                ADD CONSTRAINT ck_users_status
                                CHECK (status IN ('ATTIVO', 'IN CHIUSURA', 'FINALIZZAZIONE'));
                            END IF;
                        END $$;
                        """
                    )
                )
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


def verify_internal_operations_token(
    token: str | None = Header(default=None, alias="X-Internal-Operations-Token"),
):
    if not INTERNAL_OPERATIONS_TOKEN:
        logger.error("INTERNAL_OPERATIONS_TOKEN non configurato")
        raise HTTPException(status_code=503, detail="Servizio interno non configurato")
    if token is None or not secrets.compare_digest(token, INTERNAL_OPERATIONS_TOKEN):
        raise HTTPException(status_code=403, detail="Operazione interna non autorizzata")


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
    """Restituisce i dati e lo stato dell'utente, anche se in chiusura."""
    result = await db.execute(select(User).where(User.email == norm(email)))
    user = result.scalar_one_or_none()
    if user is None:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    return user


@app.post("/users/{email}/operations/{operation_id}", status_code=201)
async def reserve_user_operation(
    email: EmailStr,
    operation_id: UUID,
    body: OperationReservationRequest,
    response: Response,
    _authorized: None = Depends(verify_internal_operations_token),
    db: AsyncSession = Depends(get_db),
):
    normalized_email = norm(email)
    user = await db.scalar(
        select(User).where(User.email == normalized_email).with_for_update()
    )
    if user is None:
        raise HTTPException(status_code=404, detail="Utente non trovato")

    operation_id = str(operation_id)
    existing = await db.get(UserOperation, operation_id)
    if existing is not None:
        if existing.user_email != normalized_email or existing.operation_type != body.operation_type:
            raise HTTPException(status_code=409, detail="ID operazione già usato")
        response.status_code = 200
        return {"operation_id": operation_id, "status": "RESERVED"}

    allowed_while_closing = body.operation_type in ("ORDER_SELL", "CASH_WITHDRAW")
    if user.status != UserStatus.ATTIVO and not (
        user.status == UserStatus.IN_CHIUSURA and allowed_while_closing
    ):
        raise HTTPException(status_code=409, detail="Utente non accetta nuove operazioni")

    db.add(
        UserOperation(
            operation_id=operation_id,
            user_email=normalized_email,
            operation_type=body.operation_type,
        )
    )
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail="ID operazione già usato")
    return {"operation_id": operation_id, "status": "RESERVED"}


@app.delete("/users/{email}/operations/{operation_id}", status_code=204)
async def release_user_operation(
    email: EmailStr,
    operation_id: UUID,
    _authorized: None = Depends(verify_internal_operations_token),
    db: AsyncSession = Depends(get_db),
):
    await db.execute(
        delete(UserOperation).where(
            UserOperation.operation_id == str(operation_id),
            UserOperation.user_email == norm(email),
        )
    )
    await db.commit()
    return Response(status_code=204)


@app.delete("/users/{email}", status_code=204)
async def delete_user(email: EmailStr, db: AsyncSession = Depends(get_db)):
    """
    Blocca le scritture e rifiuta con 409 finché esistono prenotazioni attive.
    Se il portafoglio non è vuoto, riapre la fase di chiusura per consentire vendite.
    """
    normalized_email = norm(email)
    user = await db.scalar(
        select(User).where(User.email == normalized_email).with_for_update()
    )
    if user is None:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    if user.status in (UserStatus.ATTIVO, UserStatus.IN_CHIUSURA):
        user.status = UserStatus.IN_CHIUSURA
        operations = (
            await db.execute(
                select(UserOperation).where(UserOperation.user_email == normalized_email)
            )
        ).scalars().all()
        if operations:
            pending = [
                {"id": op.operation_id, "type": op.operation_type}
                for op in operations
            ]
            await db.commit()
            raise HTTPException(
                status_code=409,
                detail={
                    "message": "Operazioni in corso; riprovare la chiusura dopo il loro rilascio",
                    "operations": pending,
                },
            )
        user.status = UserStatus.FINALIZZAZIONE
    elif user.status != UserStatus.FINALIZZAZIONE:
        raise HTTPException(status_code=409, detail="Stato utente non valido")
    await db.commit()

    if not await delete_user_data(
        MARKET_DATA_SERVICE_URL,
        f"/watchlist/{normalized_email}",
        "market-data",
    ):
        raise HTTPException(
            status_code=503,
            detail="Chiusura in corso: watchlist non eliminata, riprovare",
        )

    if not await delete_user_data(
        ORDERS_SERVICE_URL,
        f"/orders/users/{normalized_email}",
        "orders",
    ):
        raise HTTPException(
            status_code=503,
            detail="Chiusura in corso: ordini non eliminati, riprovare",
        )

    try:
        portfolio_deleted = await delete_portfolio(normalized_email)
    except HTTPException as exc:
        if exc.status_code == 409:
            await db.execute(
                text(
                    "UPDATE users SET status = :status "
                    "WHERE email = :email AND status = :finalizing"
                ),
                {
                    "status": UserStatus.IN_CHIUSURA.value,
                    "email": normalized_email,
                    "finalizing": UserStatus.FINALIZZAZIONE.value,
                },
            )
            await db.commit()
        raise
    if not portfolio_deleted:
        raise HTTPException(
            status_code=503,
            detail="Chiusura in corso: servizio portfolio non disponibile, riprovare",
        )

    await db.execute(
        delete(User).where(
            User.email == normalized_email,
            User.status == UserStatus.FINALIZZAZIONE,
        )
    )
    await db.commit()
    logger.info("Utente eliminato definitivamente")
    return Response(status_code=204)
