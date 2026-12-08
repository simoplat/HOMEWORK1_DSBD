"""Rate limiter lato client (token bucket) per rispettare il limite al minuto di Twelve Data."""
from __future__ import annotations

import threading
import time
from typing import Callable


class TokenBucket:
    """Token bucket thread-safe con capacita' e refill configurabili."""

    def __init__(
        self,
        capacity: int,
        refill_per_second: float | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if capacity < 1:
            raise ValueError("capacity deve essere >= 1")
        self.capacity = float(capacity)
        self.refill_per_second = (
            refill_per_second if refill_per_second is not None else float(capacity) / 60.0
        )
        if self.refill_per_second <= 0:
            raise ValueError("refill_per_second deve essere > 0")
        self._tokens = float(capacity)
        self._clock = clock
        self._sleep = sleep_fn
        self._last_refill = self._clock()
        self._lock = threading.Lock()

    def _refill_locked(self, now: float) -> None:
        elapsed = max(0.0, now - self._last_refill)
        if elapsed > 0:
            self._tokens = min(self.capacity, self._tokens + elapsed * self.refill_per_second)
            self._last_refill = now

    def available_tokens(self) -> float:
        with self._lock:
            self._refill_locked(self._clock())
            return self._tokens

    def drain(self) -> None:
        """Svuota il bucket (es. dopo un 429 per-minute ricevuto dal server)."""
        with self._lock:
            self._tokens = 0.0
            self._last_refill = self._clock()

    def acquire(self, tokens: int = 1) -> float:
        """Acquisisce `tokens` crediti bloccando finche' disponibili. Ritorna i secondi attesi."""
        if tokens <= 0:
            return 0.0
        if tokens > self.capacity:
            raise ValueError(f"Richiesti {tokens} token ma la capacita' massima e' {self.capacity}")

        waited = 0.0
        while True:
            with self._lock:
                now = self._clock()
                self._refill_locked(now)
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return waited
                deficit = tokens - self._tokens
                sleep_seconds = deficit / self.refill_per_second
            self._sleep(sleep_seconds)
            waited += sleep_seconds
