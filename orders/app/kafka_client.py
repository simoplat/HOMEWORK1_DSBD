"""Producer Kafka (orders.commands) e consumer esiti (orders.results) per orders."""
from __future__ import annotations

import json
import logging
import os
import threading
import uuid
from datetime import datetime, timezone
from typing import Callable

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from fastapi import HTTPException
from sqlalchemy import delete, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from .database import SessionLocal
from .metrics import ORDERS_TOTAL, ORDER_PROCESSING_DURATION_SECONDS
from .models import Order, OutboxEvent
from .request_id import request_id_var

logger = logging.getLogger("orders.kafka")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_COMMANDS_TOPIC = os.getenv("KAFKA_COMMANDS_TOPIC", "orders.commands")
KAFKA_RESULTS_TOPIC = os.getenv("KAFKA_RESULTS_TOPIC", "orders.results")
KAFKA_ORDERS_GROUP = os.getenv("KAFKA_ORDERS_GROUP", "orders")
KAFKA_PUBLISH_TIMEOUT = float(os.getenv("KAFKA_PUBLISH_TIMEOUT", "10"))
KAFKA_RETRY_BASE_SECONDS = float(os.getenv("KAFKA_RETRY_BASE_SECONDS", "1"))
KAFKA_RETRY_MAX_SECONDS = float(os.getenv("KAFKA_RETRY_MAX_SECONDS", "10"))


class _InvalidResultError(ValueError):
    """Messaggio di esito Kafka malformato."""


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


def _parse_result(raw_value: bytes | None) -> dict:
    if raw_value is None:
        raise _InvalidResultError("Payload vuoto")
    try:
        data = json.loads(raw_value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise _InvalidResultError(f"JSON non valido: {exc}") from exc
    if not isinstance(data, dict):
        raise _InvalidResultError("Il payload JSON deve essere un oggetto")

    order_id = str(data.get("order_id") or "").strip()
    user_id = str(data.get("user_id") or "").strip()
    status = str(data.get("status") or "").strip()
    if not order_id or not status:
        raise _InvalidResultError("Campi obbligatori mancanti (order_id/status)")

    return {
        "order_id": order_id,
        "user_id": user_id,
        "status": status,
        "replayed": bool(data.get("replayed", False)),
        "message": str(data.get("message") or ""),
    }


def create_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "acks": "all",
            "enable.idempotence": True,
            "retries": 5,
            "delivery.timeout.ms": 15000,
        }
    )


def publish_command_sync(
    producer: Producer,
    key: str,
    payload: dict,
    request_id: str,
    *,
    topic: str = KAFKA_COMMANDS_TOPIC,
    timeout: float = KAFKA_PUBLISH_TIMEOUT,
) -> None:
    """Pubblica un comando su orders.commands con chiave user_id e X-Request-ID solo negli header."""
    delivered = {"done": False, "error": None}

    def _on_delivery(err, _msg):
        delivered["done"] = True
        delivered["error"] = err

    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
        headers=[("X-Request-ID", request_id.encode("utf-8"))],
        on_delivery=_on_delivery,
    )
    remaining = producer.flush(timeout)
    if remaining > 0 or not delivered["done"] or delivered["error"] is not None:
        raise RuntimeError(f"Consegna Kafka fallita su {topic}: {delivered['error'] or 'timeout'}")


class OrdersResultConsumer:
    """Consumer group 'orders' su orders.results con aggiornamento idempotente e commit manuale."""

    def __init__(self, get_user_by_id_fn: Callable[[str], dict | None]) -> None:
        self._get_user_by_id = get_user_by_id_fn
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._consumer: Consumer | None = None

    def start(self) -> None:
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run,
            daemon=True,
            name="orders-kafka-results",
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=10)

    def _create_consumer(self) -> Consumer:
        return Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "group.id": KAFKA_ORDERS_GROUP,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )

    def _seek_retry(self, consumer: Consumer, msg, attempt: int) -> int:
        delay = min(KAFKA_RETRY_MAX_SECONDS, KAFKA_RETRY_BASE_SECONDS * (2 ** min(attempt, 4)))
        consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
        self._stop.wait(timeout=delay)
        return attempt + 1

    def _apply_result(self, result: dict) -> None:
        order_id = result["order_id"]
        status = result["status"]
        user_deleted_for_missing_pf = False

        if status == "PORTFOLIO_NOT_FOUND" and result["user_id"]:
            u = self._get_user_by_id(result["user_id"])
            if u is not None and (u.get("status") == "DELETED" or u.get("portfolio_deleted")):
                user_deleted_for_missing_pf = True

        with SessionLocal() as db:
            order = db.execute(
                select(Order).where(Order.id == order_id).with_for_update()
            ).scalar_one_or_none()
            if order is None:
                logger.info("Esito per order=%s gia' rimosso (no-op)", order_id)
                db.commit()
                return
            if order.status != "PENDING":
                logger.info("Esito duplicato per order=%s (gia' %s)", order_id, order.status)
                db.commit()
                return

            if status == "PORTFOLIO_NOT_FOUND" and user_deleted_for_missing_pf:
                db.execute(delete(OutboxEvent).where(OutboxEvent.order_id == order_id))
                db.delete(order)
                db.commit()
                logger.info("order=%s rimosso: account eliminato o portafoglio chiuso", order_id)
                return

            if status == "APPLIED":
                order.status, order.reason = "EXECUTED", None
            else:
                order.status, order.reason = "REJECTED", status
            created_at = order.created_at
            final_status = order.status
            db.commit()
            ORDERS_TOTAL.labels(status=final_status).inc()
            if created_at is not None:
                now = datetime.now(timezone.utc)
                if created_at.tzinfo is None:
                    created_at = created_at.replace(tzinfo=timezone.utc)
                duration = max(0.0, (now - created_at).total_seconds())
                ORDER_PROCESSING_DURATION_SECONDS.observe(duration)
            logger.info(
                "order=%s -> %s %s (replayed=%s)",
                order.id,
                order.status,
                order.reason or "",
                result["replayed"],
            )

    def _run(self) -> None:
        logger.info(
            "Avvio consumer esiti Kafka orders (group=%s, topic=%s)",
            KAFKA_ORDERS_GROUP,
            KAFKA_RESULTS_TOPIC,
        )
        self._consumer = self._create_consumer()
        self._consumer.subscribe([KAFKA_RESULTS_TOPIC])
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
                    logger.warning("Errore consumer Kafka orders: %s", err)
                    self._stop.wait(timeout=1.0)
                    continue

                rid = _extract_request_id(msg.headers())
                token = request_id_var.set(rid)
                try:
                    result = _parse_result(msg.value())
                except _InvalidResultError as exc:
                    logger.error(
                        "Esito Kafka malformato scartato (topic=%s p=%d off=%d): %s",
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                        exc,
                    )
                    try:
                        self._consumer.commit(message=msg, asynchronous=False)
                    except KafkaException as commit_exc:
                        logger.warning("Commit offset fallito dopo esito malformato: %s", commit_exc)
                    retry_attempt = 0
                    continue
                finally:
                    request_id_var.reset(token)

                token = request_id_var.set(rid)
                try:
                    self._apply_result(result)
                    self._consumer.commit(message=msg, asynchronous=False)
                    retry_attempt = 0
                except (HTTPException, OperationalError, PoolTimeoutError, KafkaException) as exc:
                    if isinstance(exc, HTTPException) and exc.status_code < 500:
                        logger.error(
                            "Errore definitivo verifica utente per esito order=%s (HTTP %d), scarto",
                            result["order_id"],
                            exc.status_code,
                        )
                        try:
                            self._consumer.commit(message=msg, asynchronous=False)
                        except KafkaException as commit_exc:
                            logger.warning("Commit offset fallito dopo errore definitivo: %s", commit_exc)
                        retry_attempt = 0
                        continue
                    logger.warning(
                        "Errore transitorio applicando esito order=%s (%s), riprovo stesso offset",
                        result["order_id"],
                        type(exc).__name__,
                    )
                    retry_attempt = self._seek_retry(self._consumer, msg, retry_attempt)
                except Exception:
                    logger.exception(
                        "Errore imprevisto applicando esito order=%s, riprovo stesso offset",
                        result["order_id"],
                    )
                    retry_attempt = self._seek_retry(self._consumer, msg, retry_attempt)
                finally:
                    request_id_var.reset(token)
        finally:
            try:
                if self._consumer is not None:
                    self._consumer.close()
            except Exception:
                logger.exception("Errore nella chiusura del consumer orders")
            logger.info("Consumer esiti Kafka orders terminato")
