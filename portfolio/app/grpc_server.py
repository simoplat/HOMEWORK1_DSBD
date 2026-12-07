import logging
from concurrent import futures
from decimal import Decimal, InvalidOperation

import grpc
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from .database import SessionLocal
from .generated import portfolio_pb2 as pb2
from .generated import portfolio_pb2_grpc as pb2_grpc
from .models import AppliedOrder, Portfolio, PortfolioLifecycle, Position
from .request_id import request_id_var
from .users_client import UsersServiceUnavailable, fetch_user_by_id

logger = logging.getLogger("portfolio.grpc")
Q = Decimal("0.0001")


def _reply(status_name, cash, qty, replayed=False, msg=""):
    return pb2.ApplyOrderReply(status=pb2.Status.Value(status_name), cash=str(cash),
                               position_quantity=qty, replayed=replayed, message=msg)


def _validate_replay(done, user_id, symbol, side, quantity, price, context):
    if (
        done.user_id != user_id
        or done.symbol != symbol
        or done.side != side
        or done.quantity != quantity
        or done.price != price
    ):
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, "order_id gia' usato con dati diversi")


class PortfolioService(pb2_grpc.PortfolioServicer):
    def ApplyOrder(self, request, context):
        # il request id arriva nei metadata gRPC e finisce in ogni riga di log
        rid = dict(context.invocation_metadata()).get("x-request-id", "-")
        token = request_id_var.set(rid)
        try:
            return self._apply(request, context)
        finally:
            request_id_var.reset(token)

    def _apply(self, request, context):
        try:
            price = Decimal(request.price).quantize(Q)
        except (InvalidOperation, ValueError):
            price = None
        if (price is None or price <= 0 or request.quantity <= 0 or not request.order_id
                or not request.user_id or request.side not in (pb2.BUY, pb2.SELL)):
            logger.warning("richiesta non valida")
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "richiesta non valida")

        user_id, symbol, qty = request.user_id.strip(), request.symbol.strip().upper(), request.quantity
        side = pb2.Side.Name(request.side)
        total = (price * qty).quantize(Q)

        # Replay veloce se l'ordine e' gia' stato registrato (evita chiamate HTTP inutili).
        with SessionLocal() as db:
            done = db.get(AppliedOrder, request.order_id)
            if done:
                _validate_replay(done, user_id, symbol, side, qty, price, context)
                pf = db.get(Portfolio, user_id)
                pos = db.get(Position, (user_id, symbol))
                cash = pf.cash if pf else Decimal("0")
                held = pos.quantity if pos else 0
                logger.info("order=%s duplicato -> replay (%s)", done.order_id, done.status)
                return _reply(done.status, cash, held, replayed=True, msg="duplicato")

        # Per i BUY verifica su users fuori dal lock DB che l'account sia ancora ACTIVE.
        user_active = True
        if request.side == pb2.BUY:
            try:
                user = fetch_user_by_id(user_id)
            except UsersServiceUnavailable:
                logger.warning("order=%s users non raggiungibile in ApplyOrder", request.order_id)
                context.abort(grpc.StatusCode.UNAVAILABLE, "servizio users temporaneamente non disponibile")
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
                return _reply("PORTFOLIO_NOT_FOUND", "0", 0, msg="portafoglio chiuso")

            # Lock di riga sul portafoglio: serializza gli ordini dello stesso utente.
            pf = db.execute(select(Portfolio).where(Portfolio.user_id == user_id)
                            .with_for_update()).scalar_one_or_none()
            if pf is None:
                logger.info("order=%s portafoglio non trovato", request.order_id)
                return _reply("PORTFOLIO_NOT_FOUND", "0", 0, msg="portafoglio inesistente")

            # Idempotenza sotto lock: ordine gia' visto => stesso esito, nessuna modifica.
            done = db.get(AppliedOrder, request.order_id)
            pos = db.get(Position, (user_id, symbol))
            held = pos.quantity if pos else 0
            if done:
                _validate_replay(done, user_id, symbol, side, qty, price, context)
                logger.info("order=%s duplicato -> replay (%s)", done.order_id, done.status)
                return _reply(done.status, pf.cash, held, replayed=True, msg="duplicato")

            if request.side == pb2.BUY:
                if not user_active or lifecycle.status != "OPEN" or pf.status != "ACTIVE":
                    status = "REJECTED_USER_DELETING"
                elif pf.cash < total:
                    status = "REJECTED_INSUFFICIENT_CASH"
                else:
                    pf.cash -= total
                    if pos:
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

            # Anche i rifiuti sono registrati: un retry riceve lo stesso esito.
            db.add(AppliedOrder(order_id=request.order_id, user_id=user_id, symbol=symbol,
                                side=side, quantity=qty, price=price, status=status))
            logger.info("order=%s %s %s x%s @%s -> %s", request.order_id, side, symbol, qty, price, status)
            return _reply(status, pf.cash, held)


def start_grpc(port: int = 50051) -> grpc.Server:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    pb2_grpc.add_PortfolioServicer_to_server(PortfolioService(), server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    logger.info("gRPC in ascolto su :%s", port)
    return server
