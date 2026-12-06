import logging
import os
import time

import httpx
from fastapi import HTTPException

from .request_id import request_id_var

logger = logging.getLogger("portfolio.users_client")

USERS_SERVICE_URL = os.getenv("USERS_SERVICE_URL", "http://users:8001")
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "3"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))


class UsersServiceUnavailable(Exception):
    """Sollevata quando il servizio users non risponde dopo i retry."""


def _get_with_retry(url: str) -> httpx.Response:
    """GET idempotente verso users con retry su errori di rete o 5xx."""
    headers = {"X-Request-ID": request_id_var.get()}
    delay = 0.3
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            r = httpx.get(url, timeout=HTTP_TIMEOUT, headers=headers)
            if r.status_code < 500:
                return r
            logger.warning("users ha risposto %s (tentativo %d)", r.status_code, attempt)
        except httpx.HTTPError as exc:
            logger.warning("users non raggiungibile (tentativo %d): %s", attempt, type(exc).__name__)
        if attempt < MAX_ATTEMPTS:
            time.sleep(delay)
            delay *= 2
    raise UsersServiceUnavailable("Servizio users temporaneamente non disponibile")


def resolve_user(email: str) -> dict:
    """Risolve l'account attivo/in cancellazione tramite email."""
    try:
        r = _get_with_retry(f"{USERS_SERVICE_URL}/users/{email}")
    except UsersServiceUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc
    if r.status_code == 200:
        return r.json()
    if r.status_code == 404:
        raise HTTPException(404, "Utente non trovato")
    raise HTTPException(502, "Errore nella verifica utente")


def fetch_user_by_id(user_id: str) -> dict | None:
    """Recupera lo stato dell'utente per ID (None se 404)."""
    r = _get_with_retry(f"{USERS_SERVICE_URL}/users/by-id/{user_id}")
    if r.status_code == 200:
        return r.json()
    if r.status_code == 404:
        return None
    raise UsersServiceUnavailable(f"Risposta inattesa da users: {r.status_code}")
