"""Consumer Kafka (orders.commands) e producer (orders.results) per portfolio."""
from __future__ import annotations

import json
import logging
import os
import threading
import uuid
from datetime import date
from decimal import Decimal, InvalidOperation

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from .database import SessionLocal
from .metrics import (
    PORTFOLIO_MESSAGES_DISCARDED_DUPLICATE_TOTAL,
    PORTFOLIO_MESSAGES_RECEIVED_TOTAL,
)
from .models import AppliedOrder, Portfolio, PortfolioLifecycle, Position
from .request_id import request_id_var
from .users_client import UsersServiceUnavailable, fetch_user_by_id

logger = logging.getLogger("portfolio.kafka")
Q = Decimal("0.0001")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_COMMANDS_TOPIC = os.getenv("KAFKA_COMMANDS_TOPIC", "orders.commands")
KAFKA_RESULTS_TOPIC = os.getenv("KAFKA_RESULTS_TOPIC", "orders.results")
KAFKA_PORTFOLIO_GROUP = os.getenv("KAFKA_PORTFOLIO_GROUP", "portfolio")
KAFKA_PUBLISH_TIMEOUT = float(os.getenv("KAFKA_PUBLISH_TIMEOUT", "10"))
KAFKA_RETRY_BASE_SECONDS = float(os.getenv("KAFKA_RETRY_BASE_SECONDS", "1"))
KAFKA_RETRY_MAX_SECONDS = float(os.getenv("KAFKA_RETRY_MAX_SECONDS", "10"))


class _ConflictingReplayError(Exception):
    """order_id gia' presente in applied_orders con parametri diversi."""


class _InvalidCommandError(ValueError):
    """Messaggio malformato o privo dei campi richiesti."""


def _extract_request_id(headers) -> str:
    if headers:
        for k, v in headers:
            if k and k.lower() == "x-request-id" and v is not None:
                if isinstance(v, bytes):
                    rid = v.decode("utf-8", errors="replace").strip()
                else:
                    rid = str(v).strip()
                if rid:
                    return rid
    return str(uuid.uuid4())


def _parse_command(raw_value: bytes | None) -> dict:
    if raw_value is None:
        raise _InvalidCommandError("Payload vuoto")
    try:
        data = json.loads(raw_value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise _InvalidCommandError(f"JSON non valido: {exc}") from exc
    if not isinstance(data, dict):
        raise _InvalidCommandError("Il payload JSON deve essere un oggetto")

    order_id = str(data.get("order_id") or "").strip()
    user_id = str(data.get("user_id") or "").strip()
    symbol = str(data.get("symbol") or "").strip().upper()
    side = str(data.get("side") or "").strip().upper()
    raw_qty = data.get("quantity")
    raw_price = data.get("price")
    raw_date = data.get("price_date")

    if not order_id or not user_id or not symbol or side not in ("BUY", "SELL"):
        raise _InvalidCommandError("Campi obbligatori mancanti o non validi (order_id/user_id/symbol/side)")
    if isinstance(raw_qty, bool) or not isinstance(raw_qty, int) or raw_qty <= 0:
        raise _InvalidCommandError("quantity deve essere un intero positivo")
    try:
        price = Decimal(str(raw_price)).quantize(Q)
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise _InvalidCommandError("price non valido") from exc
    if not price.is_finite() or price <= 0:
        raise _InvalidCommandError("price deve essere positivo")
    try:
        price_date = date.fromisoformat(str(raw_date)).isoformat()
    except (ValueError, TypeError) as exc:
        raise _InvalidCommandError("price_date non valida") from exc

    return {
        "order_id": order_id,
        "user_id": user_id,
        "user_email": str(data.get("user_email") or "").strip().lower(),
        "symbol": symbol,
        "side": side,
        "quantity": raw_qty,
        "price": price,
        "price_date": price_date,
    }


def _validate_replay(done: AppliedOrder, user_id: str, symbol: str, side: str, qty: int, price: Decimal) -> None:
    if (
        done.user_id != user_id
        or done.symbol != symbol
        or done.side != side
        or done.quantity != qty
        or done.price != price
    ):
        raise _ConflictingReplayError(f"order_id={done.order_id} gia' usato con dati diversi")


def _build_result(
    cmd: dict,
    *,
    status: str,
    cash: Decimal,
    held: int,
    replayed: bool = False,
    message: str = "",
) -> dict:
    return {
        "order_id": cmd["order_id"],
        "user_id": cmd["user_id"],
        "symbol": cmd["symbol"],
        "side": cmd["side"],
        "quantity": cmd["quantity"],
        "price": str(cmd["price"]),
        "price_date": cmd["price_date"],
        "status": status,
        "cash": str(cash),
        "position_quantity": held,
        "replayed": replayed,
        "message": message,
    }


def apply_order_command(cmd: dict) -> dict:
    """Applica il comando in modo idempotente su order_id (invariante 2)."""
    order_id = cmd["order_id"]
    user_id = cmd["user_id"]
    symbol = cmd["symbol"]
    side = cmd["side"]
    qty = cmd["quantity"]
    price = cmd["price"]
    total = (price * qty).quantize(Q)

    # Replay veloce prima della chiamata HTTP a users.
    with SessionLocal() as db:
        done = db.get(AppliedOrder, order_id)
        if done is not None:
            _validate_replay(done, user_id, symbol, side, qty, price)
            pf = db.get(Portfolio, user_id)
            pos = db.get(Position, (user_id, symbol))
            cash = pf.cash if pf else Decimal("0")
            held = pos.quantity if pos else 0
            logger.info("order=%s duplicato -> replay (%s)", done.order_id, done.status)
            PORTFOLIO_MESSAGES_DISCARDED_DUPLICATE_TOTAL.inc()
            return _build_result(cmd, status=done.status, cash=cash, held=held, replayed=True, message="duplicato")

    # Per i BUY verifica su users fuori dal lock DB che l'account sia ancora ACTIVE.
    user_active = True
    if side == "BUY":
        user = fetch_user_by_id(user_id)
        user_active = user is not None and user.get("status") == "ACTIVE"

    with SessionLocal() as db, db.begin():
        db.execute(
            pg_insert(PortfolioLifecycle)
            .values(user_id=user_id, status="OPEN")
            .on_conflict_do_nothing(index_elements=["user_id"])
        )
        lifecycle = db.execute(
            select(PortfolioLifecycle)
            .where(PortfolioLifecycle.user_id == user_id)
            .with_for_update()
        ).scalar_one()
        if lifecycle.status == "CLOSED":
            return _build_result(cmd, status="PORTFOLIO_NOT_FOUND", cash=Decimal("0"), held=0, message="portafoglio chiuso")

        pf = db.execute(
            select(Portfolio).where(Portfolio.user_id == user_id).with_for_update()
        ).scalar_one_or_none()
        if pf is None:
            logger.info("order=%s portafoglio non trovato", order_id)
            return _build_result(
                cmd,
                status="PORTFOLIO_NOT_FOUND",
                cash=Decimal("0"),
                held=0,
                message="portafoglio inesistente",
            )

        done = db.get(AppliedOrder, order_id)
        pos = db.get(Position, (user_id, symbol))
        held = pos.quantity if pos else 0
        if done is not None:
            _validate_replay(done, user_id, symbol, side, qty, price)
            logger.info("order=%s duplicato -> replay (%s)", done.order_id, done.status)
            PORTFOLIO_MESSAGES_DISCARDED_DUPLICATE_TOTAL.inc()
            return _build_result(cmd, status=done.status, cash=pf.cash, held=held, replayed=True, message="duplicato")

        if side == "BUY":
            if not user_active or lifecycle.status != "OPEN" or pf.status != "ACTIVE":
                status = "REJECTED_USER_DELETING"
            elif pf.cash < total:
                status = "REJECTED_INSUFFICIENT_CASH"
            else:
                pf.cash -= total
                if pos is not None:
                    pos.quantity += qty
                else:
                    db.add(Position(user_id=user_id, symbol=symbol, quantity=qty))
                held += qty
                status = "APPLIED"
        else:
            if held < qty:
                status = "REJECTED_INSUFFICIENT_SHARES"
            else:
                pf.cash += total
                pos.quantity -= qty
                held -= qty
                status = "APPLIED"

        db.add(
            AppliedOrder(
                order_id=order_id,
                user_id=user_id,
                symbol=symbol,
                side=side,
                quantity=qty,
                price=price,
                status=status,
            )
        )
        logger.info("order=%s %s %s x%s @%s -> %s", order_id, side, symbol, qty, price, status)
        return _build_result(cmd, status=status, cash=pf.cash, held=held)


def publish_result_sync(
    producer: Producer,
    topic: str,
    key: str,
    result: dict,
    request_id: str,
    timeout: float = KAFKA_PUBLISH_TIMEOUT,
) -> None:
    """Pubblica l'esito su orders.results attendendo l'ack del broker (acks=all)."""
    delivered = {"done": False, "error": None}

    def _on_delivery(err, _msg):
        delivered["done"] = True
        delivered["error"] = err

    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=json.dumps(result).encode("utf-8"),
        headers=[("X-Request-ID", request_id.encode("utf-8"))],
        on_delivery=_on_delivery,
    )
    remaining = producer.flush(timeout)
    if remaining > 0 or not delivered["done"] or delivered["error"] is not None:
        raise RuntimeError(f"Consegna Kafka fallita su {topic}: {delivered['error'] or 'timeout'}")


class PortfolioKafkaWorker:
    """Thread consumer su orders.commands con commit manuale dopo publish ack su orders.results."""

    def __init__(self) -> None:
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._consumer: Consumer | None = None
        self._producer: Producer | None = None

    def start(self) -> None:
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run,
            daemon=True,
            name="portfolio-kafka-consumer",
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=10)

    def _create_producer(self) -> Producer:
        return Producer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
                "delivery.timeout.ms": 15000,
            }
        )

    def _create_consumer(self) -> Consumer:
        return Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "group.id": KAFKA_PORTFOLIO_GROUP,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )

    def _seek_retry(self, consumer: Consumer, msg, attempt: int) -> int:
        delay = min(KAFKA_RETRY_MAX_SECONDS, KAFKA_RETRY_BASE_SECONDS * (2 ** min(attempt, 4)))
        consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
        self._stop.wait(timeout=delay)
        return attempt + 1

    def _run(self) -> None:
        logger.info(
            "Avvio consumer Kafka portfolio (group=%s, in=%s, out=%s)",
            KAFKA_PORTFOLIO_GROUP,
            KAFKA_COMMANDS_TOPIC,
            KAFKA_RESULTS_TOPIC,
        )
        self._producer = self._create_producer()
        self._consumer = self._create_consumer()
        self._consumer.subscribe([KAFKA_COMMANDS_TOPIC])
        retry_attempt = 0

        try:
            while not self._stop.is_set():
                msg = self._consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                err = msg.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.warning("Errore consumer Kafka: %s", err)
                    self._stop.wait(timeout=1.0)
                    continue

                PORTFOLIO_MESSAGES_RECEIVED_TOTAL.inc()

                rid = _extract_request_id(msg.headers())
                token = request_id_var.set(rid)
                try:
                    cmd = _parse_command(msg.value())
                except _InvalidCommandError as exc:
                    logger.error(
                        "Comando Kafka malformato scartato (topic=%s p=%d off=%d): %s",
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                        exc,
                    )
                    try:
                        self._consumer.commit(message=msg, asynchronous=False)
                    except KafkaException as commit_exc:
                        logger.warning("Commit offset fallito dopo messaggio malformato: %s", commit_exc)
                    retry_attempt = 0
                    continue
                finally:
                    request_id_var.reset(token)

                token = request_id_var.set(rid)
                try:
                    result = apply_order_command(cmd)
                except _ConflictingReplayError as exc:
                    logger.error(
                        "Conflitto replay scartato (topic=%s p=%d off=%d): %s",
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                        exc,
                    )
                    try:
                        self._consumer.commit(message=msg, asynchronous=False)
                    except KafkaException as commit_exc:
                        logger.warning("Commit offset fallito dopo conflitto replay: %s", commit_exc)
                    retry_attempt = 0
                    continue
                except (UsersServiceUnavailable, OperationalError, PoolTimeoutError) as exc:
                    logger.warning(
                        "Errore transitorio su order=%s (%s), riprovo stesso offset",
                        cmd["order_id"],
                        type(exc).__name__,
                    )
                    retry_attempt = self._seek_retry(self._consumer, msg, retry_attempt)
                    continue
                except Exception:
                    logger.exception("Errore imprevisto applicando order=%s, riprovo stesso offset", cmd["order_id"])
                    retry_attempt = self._seek_retry(self._consumer, msg, retry_attempt)
                    continue
                finally:
                    request_id_var.reset(token)

                # Publish diretto su orders.results; commit offset SOLO dopo ack del broker.
                token = request_id_var.set(rid)
                try:
                    publish_result_sync(
                        self._producer,
                        KAFKA_RESULTS_TOPIC,
                        cmd["user_id"],
                        result,
                        rid,
                    )
                    self._consumer.commit(message=msg, asynchronous=False)
                    retry_attempt = 0
                except (KafkaException, RuntimeError) as exc:
                    logger.warning(
                        "Publish/commit fallito per order=%s (%s), riprovo stesso offset",
                        cmd["order_id"],
                        exc,
                    )
                    retry_attempt = self._seek_retry(self._consumer, msg, retry_attempt)
                finally:
                    request_id_var.reset(token)
        finally:
            try:
                if self._producer is not None:
                    self._producer.flush(5)
            except Exception:
                logger.exception("Errore nel flush del producer portfolio")
            try:
                if self._consumer is not None:
                    self._consumer.close()
            except Exception:
                logger.exception("Errore nella chiusura del consumer portfolio")
            logger.info("Consumer Kafka portfolio terminato")
