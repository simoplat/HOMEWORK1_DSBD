"""Metriche Prometheus per il servizio market-data."""
from prometheus_client import Counter, Gauge

BREAKER_STATE_MAP = {
    "closed": 0,
    "open": 1,
    "half-open": 2,
    "half_open": 2,
}

MARKET_DATA_EXTERNAL_CALLS_TOTAL = Counter(
    "market_data_external_calls_total",
    "Numero di tentativi HTTP verso la fonte esterna Twelve Data",
    ["outcome"],
)
for _outcome in ("success", "failed"):
    MARKET_DATA_EXTERNAL_CALLS_TOTAL.labels(outcome=_outcome)

CIRCUIT_BREAKER_STATE = Gauge(
    "circuit_breaker_state",
    "Stato del circuit breaker (0=closed, 1=open, 2=half_open)",
    ["name"],
)

CIRCUIT_BREAKER_OPEN_TOTAL = Counter(
    "circuit_breaker_open_total",
    "Numero di aperture del circuit breaker",
    ["name"],
)


def record_breaker_state(name: str, state_name: str) -> None:
    CIRCUIT_BREAKER_STATE.labels(name=name).set(
        BREAKER_STATE_MAP.get(state_name.lower(), -1)
    )
