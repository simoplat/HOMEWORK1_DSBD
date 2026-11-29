import logging
from concurrent import futures
from decimal import Decimal, InvalidOperation

import grpc
from sqlalchemy import select

from .database import SessionLocal
from .generated import portfolio_pb2 as pb2
from .generated import portfolio_pb2_grpc as pb2_grpc
from .models import AppliedOrder, Portfolio, Position
from .request_id import request_id_var

logger = logging.getLogger("portfolio.grpc")
Q = Decimal("0.0001")


def _reply(status_name, cash, qty, replayed=False, msg=""):
    return pb2.ApplyOrderReply(status=pb2.Status.Value(status_name), cash=str(cash),
                               position_quantity=qty, replayed=replayed, message=msg)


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
                or request.side not in (pb2.BUY, pb2.SELL)):
            logger.warning("richiesta non valida")
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "richiesta non valida")

        email, symbol, qty = request.user_email.lower(), request.symbol.upper(), request.quantity
        side = pb2.Side.Name(request.side)
        total = (price * qty).quantize(Q)

        with SessionLocal() as db, db.begin():
            # Lock di riga sul portafoglio: serializza gli ordini dello stesso utente.
            pf = db.execute(select(Portfolio).where(Portfolio.user_email == email)
                            .with_for_update()).scalar_one_or_none()
            if pf is None:
                logger.info("order=%s portafoglio non trovato", request.order_id)
                return _reply("PORTFOLIO_NOT_FOUND", "0", 0, msg="portafoglio inesistente")

            # Idempotenza: ordine gia' visto => stesso esito, nessuna modifica.
            done = db.get(AppliedOrder, request.order_id)
            pos = db.get(Position, (email, symbol))
            held = pos.quantity if pos else 0
            if done:
                logger.info("order=%s duplicato -> replay (%s)", done.order_id, done.status)
                return _reply(done.status, pf.cash, held, replayed=True, msg="duplicato")

            if request.side == pb2.BUY:
                if pf.cash < total:
                    status = "REJECTED_INSUFFICIENT_CASH"
                else:
                    pf.cash -= total
                    if pos:
                        pos.quantity += qty
                    else:
                        db.add(Position(user_email=email, symbol=symbol, quantity=qty))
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
            db.add(AppliedOrder(order_id=request.order_id, user_email=email, symbol=symbol,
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
