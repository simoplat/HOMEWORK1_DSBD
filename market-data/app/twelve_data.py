"""Client HTTP per Twelve Data API (/time_series) con gestione errori, retry e logging."""
from __future__ import annotations

import logging
import math
import random
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Callable
from zoneinfo import ZoneInfo

import httpx
import pybreaker

from .config import Settings
from .metrics import (
    CIRCUIT_BREAKER_OPEN_TOTAL,
    MARKET_DATA_EXTERNAL_CALLS_TOTAL,
    record_breaker_state,
)
from .rate_limiter import TokenBucket

logger = logging.getLogger("market-data.twelvedata")


class _TwelveDataTransientError(RuntimeError):
    """Errore transitorio esauriti i retry: alimenta il circuit breaker verso Twelve Data."""

    def __init__(self, result: "BatchFetchResult") -> None:
        self.result = result
        super().__init__(result.error_message or "Errore transitorio Twelve Data")


class _BreakerLogListener(pybreaker.CircuitBreakerListener):
    def state_change(self, cb, old_state, new_state):
        record_breaker_state(cb.name, new_state.name)
        if new_state.name == "open":
            CIRCUIT_BREAKER_OPEN_TOTAL.labels(name=cb.name).inc()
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


@dataclass(frozen=True)
class OHLCVBar:
    symbol: str
    date: date
    open: float
    high: float
    low: float
    close: float
    volume: int


@dataclass
class SymbolFetchResult:
    symbol: str
    status: str  # "ok" | "invalid" | "error"
    bars: list[OHLCVBar] = field(default_factory=list)
    error: str | None = None
    discarded_rows: int = 0


@dataclass
class BatchFetchResult:
    per_symbol: dict[str, SymbolFetchResult]
    credits_consumed: int = 0
    daily_quota_exhausted: bool = False
    fatal_error: str | None = None
    error_message: str | None = None


def _is_finite_number(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str) and value.strip() == "":
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return num


def _parse_volume(value: object) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str) and value.strip() == "":
        return None
    try:
        dec = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite() or dec < 0:
        return None
    return int(dec)


def _normalize_ny_date(raw_dt: object, source_tz: str, ny_tz: str) -> date | None:
    if not isinstance(raw_dt, str):
        return None
    text = raw_dt.strip()
    if not text:
        return None
    try:
        if len(text) == 10:
            return date.fromisoformat(text)
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ZoneInfo(source_tz))
        return dt.astimezone(ZoneInfo(ny_tz)).date()
    except Exception:
        return None


def _is_daily_quota_message(message: str) -> bool:
    msg = message.lower()
    return (
        "per day" in msg
        or "for the day" in msg
        or "current day" in msg
        or "daily" in msg
        or "day limit" in msg
    )


def _is_minute_quota_message(message: str) -> bool:
    msg = message.lower()
    return "minute" in msg or "current minute" in msg or "per minute" in msg


def _is_auth_error(code: int | None, message: str) -> bool:
    msg = message.lower()
    return code in (401, 403) or "apikey" in msg or "api key" in msg or "unauthorized" in msg


def _is_invalid_symbol_error(code: int | None, message: str) -> bool:
    msg = message.lower()
    if code == 404:
        return True
    if code == 400 and (
        "symbol" in msg
        or "not found" in msg
        or "does not exist" in msg
        or "figi" in msg
        or "isin" in msg
        or "invalid" in msg
    ):
        return True
    return "symbol" in msg and ("not found" in msg or "does not exist" in msg or "invalid" in msg)


class TwelveDataClient:
    """Wrapper Twelve Data con rate limiter, backoff+jitter, timeout e parsing batch."""

    def __init__(
        self,
        settings: Settings,
        *,
        rate_limiter: TokenBucket | None = None,
        http_client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
        circuit_breaker: pybreaker.CircuitBreaker | None = None,
    ) -> None:
        self.settings = settings
        self.rate_limiter = rate_limiter or TokenBucket(
            capacity=settings.twelve_data_credits_per_minute,
            sleep_fn=sleep_fn,
        )
        self._external_client = http_client
        self._sleep = sleep_fn
        self._rng = rng or random.Random()
        self.circuit_breaker = circuit_breaker or pybreaker.CircuitBreaker(
            fail_max=settings.td_cb_fail_max,
            reset_timeout=settings.td_cb_reset_timeout,
            success_threshold=settings.td_cb_success_threshold,
            listeners=[_BreakerLogListener()],
            name="twelve-data",
        )
        record_breaker_state(self.circuit_breaker.name, self.circuit_breaker.current_state)
        CIRCUIT_BREAKER_OPEN_TOTAL.labels(name=self.circuit_breaker.name)

    @property
    def breaker_state(self) -> str:
        return self.circuit_breaker.current_state

    def _log_call(
        self,
        *,
        symbols: list[str],
        outcome: str,
        credits_consumed: int,
        attempt: int,
        http_status: int | None = None,
        td_code: int | None = None,
        detail: str | None = None,
    ) -> None:
        extra = {
            "symbol": ",".join(symbols),
            "outcome": outcome,
            "credits_consumed": credits_consumed,
            "attempt": attempt,
        }
        if http_status is not None:
            extra["http_status"] = http_status
        if td_code is not None:
            extra["td_code"] = td_code
        if detail:
            extra["detail"] = detail
        level = logging.INFO if outcome == "ok" else logging.WARNING
        logger.log(
            level,
            "Twelve Data time_series symbol=%s outcome=%s credits=%d attempt=%d",
            extra["symbol"],
            outcome,
            credits_consumed,
            attempt,
            extra=extra,
        )

    def _backoff_delay(self, attempt: int) -> float:
        base = self.settings.twelve_data_retry_base_delay * (2 ** (attempt - 1))
        capped = min(self.settings.twelve_data_retry_max_delay, base)
        jitter = self._rng.uniform(0.0, self.settings.twelve_data_retry_base_delay * 0.5)
        return capped + jitter

    def _parse_symbol_payload(self, symbol: str, payload: object) -> tuple[SymbolFetchResult, bool]:
        """
        Analizza il payload di un singolo simbolo (da risposta singola o sotto-oggetto batch).
        Restituisce (SymbolFetchResult, retryable_transient).
        """
        if not isinstance(payload, dict):
            return SymbolFetchResult(symbol=symbol, status="error", error="Payload simbolo non valido"), False

        td_status = str(payload.get("status", "")).lower()
        td_code = payload.get("code")
        td_message = str(payload.get("message", "") or "")

        if td_status == "error" or (td_code is not None and "values" not in payload):
            code_int = int(td_code) if isinstance(td_code, (int, float, str)) and str(td_code).isdigit() else None
            if code_int is not None and code_int >= 500:
                return SymbolFetchResult(symbol=symbol, status="error", error=td_message or f"TD {code_int}"), True
            if _is_invalid_symbol_error(code_int, td_message):
                return SymbolFetchResult(symbol=symbol, status="invalid", error=td_message or "Simbolo non valido"), False
            return SymbolFetchResult(symbol=symbol, status="error", error=td_message or f"TD error {td_code}"), False

        meta = payload.get("meta") if isinstance(payload.get("meta"), dict) else {}
        source_tz = str(meta.get("exchange_timezone") or self.settings.market_timezone)
        try:
            ZoneInfo(source_tz)
        except Exception:
            source_tz = self.settings.market_timezone

        raw_values = payload.get("values")
        if raw_values is None:
            return SymbolFetchResult(symbol=symbol, status="ok", bars=[]), False
        if not isinstance(raw_values, list):
            return SymbolFetchResult(symbol=symbol, status="error", error="Campo values non valido"), False

        bars: list[OHLCVBar] = []
        discarded = 0
        for row in raw_values:
            if not isinstance(row, dict):
                discarded += 1
                continue
            bar_date = _normalize_ny_date(row.get("datetime"), source_tz, self.settings.market_timezone)
            open_p = _is_finite_number(row.get("open"))
            high_p = _is_finite_number(row.get("high"))
            low_p = _is_finite_number(row.get("low"))
            close_p = _is_finite_number(row.get("close"))
            vol = _parse_volume(row.get("volume"))
            if (
                bar_date is None
                or open_p is None
                or high_p is None
                or low_p is None
                or close_p is None
                or vol is None
            ):
                discarded += 1
                continue
            bars.append(
                OHLCVBar(
                    symbol=symbol,
                    date=bar_date,
                    open=open_p,
                    high=high_p,
                    low=low_p,
                    close=close_p,
                    volume=vol,
                )
            )

        if discarded > 0:
            logger.warning(
                "Scartate %d righe incomplete per %s",
                discarded,
                symbol,
                extra={"symbol": symbol, "discarded_rows": discarded},
            )

        return SymbolFetchResult(symbol=symbol, status="ok", bars=bars, discarded_rows=discarded), False

    def _do_request(self, params: dict[str, str]) -> httpx.Response:
        url = f"{self.settings.twelve_data_base_url}/time_series"
        if self._external_client is not None:
            return self._external_client.get(
                url,
                params=params,
                timeout=self.settings.twelve_data_timeout,
            )
        with httpx.Client(timeout=self.settings.twelve_data_timeout) as client:
            return client.get(url, params=params, timeout=self.settings.twelve_data_timeout)

    def fetch_time_series(
        self,
        symbols: list[str],
        *,
        start_date: date,
        end_date: date,
    ) -> BatchFetchResult:
        clean_symbols = [s.upper().strip() for s in symbols if s.strip()]
        if not clean_symbols:
            return BatchFetchResult(per_symbol={}, credits_consumed=0)

        credits_needed = len(clean_symbols) * self.settings.twelve_data_time_series_credit_cost
        params = {
            "symbol": ",".join(clean_symbols),
            "interval": "1day",
            "start_date": start_date.isoformat(),
            "end_date": f"{end_date.isoformat()} 23:59:59",
            "timezone": self.settings.market_timezone,
            "outputsize": "5000",
            "apikey": self.settings.twelve_data_api_key,
        }

        try:
            return self.circuit_breaker.call(
                self._fetch_time_series_with_retries,
                clean_symbols,
                credits_needed,
                params,
            )
        except pybreaker.CircuitBreakerError:
            retry_after = _remaining_reset_seconds(self.circuit_breaker)
            msg = f"Circuit breaker Twelve Data aperto; riprovare tra {retry_after}s"
            self._log_call(
                symbols=clean_symbols,
                outcome="circuit_breaker_open",
                credits_consumed=0,
                attempt=0,
                detail=msg,
            )
            return BatchFetchResult(
                per_symbol={
                    sym: SymbolFetchResult(symbol=sym, status="error", error=msg)
                    for sym in clean_symbols
                },
                credits_consumed=0,
                fatal_error="circuit_breaker_open",
                error_message=msg,
            )
        except _TwelveDataTransientError as exc:
            return exc.result

    def _fetch_time_series_with_retries(
        self,
        clean_symbols: list[str],
        credits_needed: int,
        params: dict[str, str],
    ) -> BatchFetchResult:
        max_retries = self.settings.twelve_data_max_retries
        rate_limit_waits = 0
        max_rate_limit_waits = max_retries
        transient_attempt = 0
        total_attempt = 0

        while True:
            total_attempt += 1
            self.rate_limiter.acquire(credits_needed)

            try:
                resp = self._do_request(params)
            except httpx.TimeoutException as exc:
                MARKET_DATA_EXTERNAL_CALLS_TOTAL.labels(outcome="failed").inc()
                transient_attempt += 1
                self._log_call(
                    symbols=clean_symbols,
                    outcome="timeout",
                    credits_consumed=0,
                    attempt=total_attempt,
                    detail=type(exc).__name__,
                )
                if transient_attempt < max_retries:
                    self._sleep(self._backoff_delay(transient_attempt))
                    continue
                raise _TwelveDataTransientError(
                    BatchFetchResult(
                        per_symbol={
                            sym: SymbolFetchResult(symbol=sym, status="error", error=f"Timeout Twelve Data: {type(exc).__name__}")
                            for sym in clean_symbols
                        },
                        credits_consumed=0,
                        error_message="Timeout persistente su Twelve Data",
                    )
                ) from exc
            except httpx.HTTPError as exc:
                MARKET_DATA_EXTERNAL_CALLS_TOTAL.labels(outcome="failed").inc()
                transient_attempt += 1
                self._log_call(
                    symbols=clean_symbols,
                    outcome="network_error",
                    credits_consumed=0,
                    attempt=total_attempt,
                    detail=type(exc).__name__,
                )
                if transient_attempt < max_retries:
                    self._sleep(self._backoff_delay(transient_attempt))
                    continue
                raise _TwelveDataTransientError(
                    BatchFetchResult(
                        per_symbol={
                            sym: SymbolFetchResult(symbol=sym, status="error", error=f"Errore rete Twelve Data: {type(exc).__name__}")
                            for sym in clean_symbols
                        },
                        credits_consumed=0,
                        error_message="Errore di rete persistente su Twelve Data",
                    )
                ) from exc

            try:
                payload = resp.json()
            except ValueError:
                payload = None

            if resp.status_code >= 500:
                MARKET_DATA_EXTERNAL_CALLS_TOTAL.labels(outcome="failed").inc()
                transient_attempt += 1
                self._log_call(
                    symbols=clean_symbols,
                    outcome=f"http_{resp.status_code}",
                    credits_consumed=0,
                    attempt=total_attempt,
                    http_status=resp.status_code,
                )
                if transient_attempt < max_retries:
                    self._sleep(self._backoff_delay(transient_attempt))
                    continue
                raise _TwelveDataTransientError(
                    BatchFetchResult(
                        per_symbol={
                            sym: SymbolFetchResult(symbol=sym, status="error", error=f"HTTP {resp.status_code} da Twelve Data")
                            for sym in clean_symbols
                        },
                        credits_consumed=0,
                        error_message=f"HTTP {resp.status_code} persistente da Twelve Data",
                    )
                )

            if not isinstance(payload, dict):
                MARKET_DATA_EXTERNAL_CALLS_TOTAL.labels(outcome="failed").inc()
                self._log_call(
                    symbols=clean_symbols,
                    outcome="invalid_json",
                    credits_consumed=0,
                    attempt=total_attempt,
                    http_status=resp.status_code,
                )
                return BatchFetchResult(
                    per_symbol={
                        sym: SymbolFetchResult(symbol=sym, status="error", error="Risposta JSON non valida")
                        for sym in clean_symbols
                    },
                    credits_consumed=0,
                    error_message="Risposta JSON non valida da Twelve Data",
                )

            # Controllo errori a livello top-level (anche con HTTP 200!)
            top_status = str(payload.get("status", "")).lower()
            top_code = payload.get("code")
            top_code_int = (
                int(top_code)
                if isinstance(top_code, (int, float, str)) and str(top_code).isdigit()
                else None
            )
            top_message = str(payload.get("message", "") or "")

            if top_status == "error" or resp.status_code >= 400:
                MARKET_DATA_EXTERNAL_CALLS_TOTAL.labels(outcome="failed").inc()
                effective_code = top_code_int or resp.status_code

                if _is_auth_error(effective_code, top_message):
                    self._log_call(
                        symbols=clean_symbols,
                        outcome="auth_error",
                        credits_consumed=0,
                        attempt=total_attempt,
                        http_status=resp.status_code,
                        td_code=effective_code,
                        detail=top_message,
                    )
                    return BatchFetchResult(
                        per_symbol={
                            sym: SymbolFetchResult(symbol=sym, status="error", error=top_message or "API key non valida")
                            for sym in clean_symbols
                        },
                        credits_consumed=0,
                        fatal_error="auth_error",
                        error_message=top_message or "Autenticazione Twelve Data fallita",
                    )

                if effective_code == 429:
                    if _is_daily_quota_message(top_message):
                        self._log_call(
                            symbols=clean_symbols,
                            outcome="daily_quota_exhausted",
                            credits_consumed=0,
                            attempt=total_attempt,
                            http_status=resp.status_code,
                            td_code=429,
                            detail=top_message,
                        )
                        return BatchFetchResult(
                            per_symbol={
                                sym: SymbolFetchResult(symbol=sym, status="error", error=top_message or "Quota giornaliera esaurita")
                                for sym in clean_symbols
                            },
                            credits_consumed=0,
                            daily_quota_exhausted=True,
                            error_message=top_message or "Quota giornaliera Twelve Data esaurita",
                        )

                    # Limite al minuto superato (o 429 non giornaliero)
                    self.rate_limiter.drain()
                    rate_limit_waits += 1
                    self._log_call(
                        symbols=clean_symbols,
                        outcome="minute_rate_limit",
                        credits_consumed=0,
                        attempt=total_attempt,
                        http_status=resp.status_code,
                        td_code=429,
                        detail=top_message,
                    )
                    if rate_limit_waits <= max_rate_limit_waits:
                        self._sleep(self.settings.twelve_data_rate_limit_wait_seconds)
                        continue
                    return BatchFetchResult(
                        per_symbol={
                            sym: SymbolFetchResult(symbol=sym, status="error", error=top_message or "Limite al minuto superato")
                            for sym in clean_symbols
                        },
                        credits_consumed=0,
                        error_message=top_message or "Limite al minuto Twelve Data persistente",
                    )

                if effective_code is not None and effective_code >= 500:
                    transient_attempt += 1
                    self._log_call(
                        symbols=clean_symbols,
                        outcome=f"td_error_{effective_code}",
                        credits_consumed=0,
                        attempt=total_attempt,
                        http_status=resp.status_code,
                        td_code=effective_code,
                        detail=top_message,
                    )
                    if transient_attempt < max_retries:
                        self._sleep(self._backoff_delay(transient_attempt))
                        continue
                    raise _TwelveDataTransientError(
                        BatchFetchResult(
                            per_symbol={
                                sym: SymbolFetchResult(symbol=sym, status="error", error=top_message or f"Errore {effective_code}")
                                for sym in clean_symbols
                            },
                            credits_consumed=0,
                            error_message=top_message or f"Errore {effective_code} persistente",
                        )
                    )

                # Altro errore permanente (400/404/414/422) senza retry
                self._log_call(
                    symbols=clean_symbols,
                    outcome=f"permanent_error_{effective_code}",
                    credits_consumed=credits_needed if resp.status_code == 200 else 0,
                    attempt=total_attempt,
                    http_status=resp.status_code,
                    td_code=effective_code,
                    detail=top_message,
                )
                if len(clean_symbols) == 1 and _is_invalid_symbol_error(effective_code, top_message):
                    sym = clean_symbols[0]
                    return BatchFetchResult(
                        per_symbol={
                            sym: SymbolFetchResult(
                                symbol=sym,
                                status="invalid",
                                error=top_message or "Simbolo inesistente",
                            )
                        },
                        credits_consumed=credits_needed if resp.status_code == 200 else 0,
                        error_message=top_message,
                    )
                return BatchFetchResult(
                    per_symbol={
                        sym: SymbolFetchResult(
                            symbol=sym,
                            status="error",
                            error=top_message or f"Errore permanente {effective_code}",
                        )
                        for sym in clean_symbols
                    },
                    credits_consumed=credits_needed if resp.status_code == 200 else 0,
                    error_message=top_message or f"Errore permanente {effective_code}",
                )

            # Risposta HTTP 200 OK: puo' essere singola o batch (dizionari per simbolo)
            MARKET_DATA_EXTERNAL_CALLS_TOTAL.labels(outcome="success").inc()
            per_symbol: dict[str, SymbolFetchResult] = {}
            is_single_payload = len(clean_symbols) == 1 and (
                "values" in payload or "meta" in payload
            )

            if is_single_payload:
                sym = clean_symbols[0]
                sym_res, _ = self._parse_symbol_payload(sym, payload)
                per_symbol[sym] = sym_res
                self._log_call(
                    symbols=[sym],
                    outcome="ok" if sym_res.status == "ok" else sym_res.status,
                    credits_consumed=credits_needed,
                    attempt=total_attempt,
                    http_status=resp.status_code,
                )
                return BatchFetchResult(per_symbol=per_symbol, credits_consumed=credits_needed)

            # Risposta batch (chiavi = simboli)
            daily_exhausted_in_batch = False
            batch_err_msg: str | None = None
            for sym in clean_symbols:
                if sym not in payload:
                    per_symbol[sym] = SymbolFetchResult(
                        symbol=sym,
                        status="error",
                        error="Simbolo assente nella risposta batch",
                    )
                    continue
                sub = payload[sym]
                if isinstance(sub, dict) and str(sub.get("status", "")).lower() == "error":
                    sub_code = sub.get("code")
                    sub_msg = str(sub.get("message", "") or "")
                    if str(sub_code) == "429" and _is_daily_quota_message(sub_msg):
                        daily_exhausted_in_batch = True
                        batch_err_msg = sub_msg
                sym_res, _ = self._parse_symbol_payload(sym, sub)
                per_symbol[sym] = sym_res

            # Log per ciascun simbolo nella risposta batch
            for sym in clean_symbols:
                sym_res = per_symbol[sym]
                self._log_call(
                    symbols=[sym],
                    outcome="ok" if sym_res.status == "ok" else f"batch_{sym_res.status}",
                    credits_consumed=self.settings.twelve_data_time_series_credit_cost,
                    attempt=total_attempt,
                    http_status=resp.status_code,
                    detail=sym_res.error,
                )

            return BatchFetchResult(
                per_symbol=per_symbol,
                credits_consumed=credits_needed,
                daily_quota_exhausted=daily_exhausted_in_batch,
                error_message=batch_err_msg,
            )
