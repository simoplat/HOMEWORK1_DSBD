"""Configurazione del microservizio market-data da variabili d'ambiente."""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from zoneinfo import ZoneInfo

logger = logging.getLogger("market-data.config")


class ConfigurationError(RuntimeError):
    """Errore fatale di configurazione (fail fast all'avvio)."""


def _get_int(name: str, default: int, minimum: int = 0, maximum: int | None = None) -> int:
    raw = os.getenv(name)
    value = default if raw is None or raw.strip() == "" else int(raw.strip())
    if value < minimum:
        raise ConfigurationError(f"{name}={value} deve essere >= {minimum}")
    if maximum is not None and value > maximum:
        raise ConfigurationError(f"{name}={value} deve essere <= {maximum}")
    return value


def _get_float(name: str, default: float, minimum: float = 0.0) -> float:
    raw = os.getenv(name)
    value = default if raw is None or raw.strip() == "" else float(raw.strip())
    if value <= minimum and minimum == 0.0:
        raise ConfigurationError(f"{name}={value} deve essere > 0")
    if value < minimum:
        raise ConfigurationError(f"{name}={value} deve essere >= {minimum}")
    return value


def _get_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    twelve_data_api_key: str
    twelve_data_base_url: str = "https://api.twelvedata.com"
    twelve_data_timeout: float = 10.0
    twelve_data_credits_per_minute: int = 8
    twelve_data_credits_per_day: int = 800
    twelve_data_time_series_credit_cost: int = 1
    twelve_data_daily_reserve: int = 50
    twelve_data_quota_timezone: str = "UTC"
    twelve_data_max_batch_size: int = 8
    twelve_data_max_retries: int = 3
    twelve_data_retry_base_delay: float = 1.0
    twelve_data_retry_max_delay: float = 30.0
    twelve_data_rate_limit_wait_seconds: float = 61.0
    twelve_data_history_days: int = 30
    td_cb_fail_max: int = 3
    td_cb_reset_timeout: int = 60
    td_cb_success_threshold: int = 2

    users_service_url: str = "http://users:8001"
    http_timeout: float = 3.0
    max_attempts: int = 3

    market_timezone: str = "America/New_York"
    collection_hour: int = 17
    collection_minute: int = 0
    retry_collection_hour: int = 20
    retry_collection_minute: int = 0
    enable_scheduler: bool = True

    @property
    def daily_collection_budget(self) -> int:
        return max(0, self.twelve_data_credits_per_day - self.twelve_data_daily_reserve)

    @property
    def effective_batch_size(self) -> int:
        return max(1, min(self.twelve_data_max_batch_size, self.twelve_data_credits_per_minute))


def load_settings(*, require_api_key: bool = True) -> Settings:
    """Carica e valida tutte le variabili d'ambiente. Fail fast se manca la API key."""
    api_key = os.getenv("TWELVE_DATA_API_KEY", "").strip()
    if require_api_key and not api_key:
        msg = (
            "TWELVE_DATA_API_KEY non impostata o vuota. "
            "Impostare la variabile d'ambiente TWELVE_DATA_API_KEY prima di avviare market-data."
        )
        logger.critical(msg)
        raise ConfigurationError(msg)

    try:
        credits_per_minute = _get_int("TWELVE_DATA_CREDITS_PER_MINUTE", 8, minimum=1)
        credits_per_day = _get_int("TWELVE_DATA_CREDITS_PER_DAY", 800, minimum=1)
        daily_reserve = _get_int("TWELVE_DATA_DAILY_RESERVE", 50, minimum=0)
        if daily_reserve >= credits_per_day:
            raise ConfigurationError(
                f"TWELVE_DATA_DAILY_RESERVE ({daily_reserve}) deve essere inferiore a "
                f"TWELVE_DATA_CREDITS_PER_DAY ({credits_per_day})"
            )

        quota_tz = os.getenv("TWELVE_DATA_QUOTA_TIMEZONE", "UTC").strip() or "UTC"
        market_tz = os.getenv("MARKET_TIMEZONE", "America/New_York").strip() or "America/New_York"
        ZoneInfo(quota_tz)
        ZoneInfo(market_tz)

        return Settings(
            twelve_data_api_key=api_key,
            twelve_data_base_url=os.getenv("TWELVE_DATA_BASE_URL", "https://api.twelvedata.com").rstrip("/"),
            twelve_data_timeout=_get_float("TWELVE_DATA_TIMEOUT", 10.0),
            twelve_data_credits_per_minute=credits_per_minute,
            twelve_data_credits_per_day=credits_per_day,
            twelve_data_time_series_credit_cost=_get_int("TWELVE_DATA_TIME_SERIES_CREDIT_COST", 1, minimum=1),
            twelve_data_daily_reserve=daily_reserve,
            twelve_data_quota_timezone=quota_tz,
            twelve_data_max_batch_size=_get_int("TWELVE_DATA_MAX_BATCH_SIZE", 8, minimum=1),
            twelve_data_max_retries=_get_int("TWELVE_DATA_MAX_RETRIES", 3, minimum=1),
            twelve_data_retry_base_delay=_get_float("TWELVE_DATA_RETRY_BASE_DELAY", 1.0),
            twelve_data_retry_max_delay=_get_float("TWELVE_DATA_RETRY_MAX_DELAY", 30.0),
            twelve_data_rate_limit_wait_seconds=_get_float("TWELVE_DATA_RATE_LIMIT_WAIT_SECONDS", 61.0),
            twelve_data_history_days=_get_int("TWELVE_DATA_HISTORY_DAYS", 30, minimum=1),
            td_cb_fail_max=_get_int("TD_CB_FAIL_MAX", 3, minimum=1),
            td_cb_reset_timeout=_get_int("TD_CB_RESET_TIMEOUT", 60, minimum=1),
            td_cb_success_threshold=_get_int("TD_CB_SUCCESS_THRESHOLD", 2, minimum=1),
            users_service_url=os.getenv("USERS_SERVICE_URL", "http://users:8001").rstrip("/"),
            http_timeout=_get_float("HTTP_TIMEOUT", 3.0),
            max_attempts=_get_int("MAX_ATTEMPTS", 3, minimum=1),
            market_timezone=market_tz,
            collection_hour=_get_int("COLLECTION_HOUR", 17, minimum=0, maximum=23),
            collection_minute=_get_int("COLLECTION_MINUTE", 0, minimum=0, maximum=59),
            retry_collection_hour=_get_int("RETRY_COLLECTION_HOUR", 20, minimum=0, maximum=23),
            retry_collection_minute=_get_int("RETRY_COLLECTION_MINUTE", 0, minimum=0, maximum=59),
            enable_scheduler=_get_bool("ENABLE_SCHEDULER", True),
        )
    except ConfigurationError:
        raise
    except Exception as exc:
        msg = f"Configurazione non valida: {exc}"
        logger.critical(msg)
        raise ConfigurationError(msg) from exc
