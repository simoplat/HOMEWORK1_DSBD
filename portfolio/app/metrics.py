"""Metriche Prometheus per il servizio portfolio."""
from prometheus_client import Counter

PORTFOLIO_MESSAGES_RECEIVED_TOTAL = Counter(
    "portfolio_messages_received_total",
    "Numero totale di messaggi Kafka ricevuti su orders.commands",
)

PORTFOLIO_MESSAGES_DISCARDED_DUPLICATE_TOTAL = Counter(
    "portfolio_messages_discarded_duplicate_total",
    "Numero di messaggi Kafka scartati perche' gia' applicati",
)
