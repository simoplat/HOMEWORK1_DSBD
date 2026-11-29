"""Request id nei log: stessa convenzione del servizio users (rid=... su ogni riga)."""
import logging
from contextvars import ContextVar

request_id_var: ContextVar[str] = ContextVar("request_id", default="-")


class RequestIdFilter(logging.Filter):
    def filter(self, record):
        record.rid = request_id_var.get()
        return True


def setup_logging():
    handler = logging.StreamHandler()
    handler.addFilter(RequestIdFilter())
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s [%(name)s] rid=%(rid)s %(message)s",
        handlers=[handler],
        force=True,
    )
