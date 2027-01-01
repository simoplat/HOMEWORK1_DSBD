"""Metriche Prometheus per il servizio orders."""
from prometheus_client import Counter, Gauge, Histogram

BREAKER_STATE_MAP = {
    "closed": 0,
    "open": 1,
    "half-open": 2,
    "half_open": 2,
}

ORDERS_TOTAL = Counter(
    "orders_total",
    "Numero di ordini per stato/esito",
    ["status"],
)
for _status in ("PENDING", "EXECUTED", "REJECTED"):
    ORDERS_TOTAL.labels(status=_status)

ORDER_PROCESSING_DURATION_SECONDS = Histogram(
    "order_processing_duration_seconds",
    "Tempo trascorso tra la risposta 202 (PENDING) e l'esito finale dell'ordine (EXECUTED/REJECTED)",
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0),
)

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
