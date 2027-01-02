"""Orchestratore della raccolta prezzi OHLCV, budget crediti e recupero asincrono."""
from __future__ import annotations

import logging
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time as dt_time, timedelta, timezone
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from .config import Settings
from .database import dialect_insert
from .market_calendar import MarketCalendar
from .models import CollectionRun, CreditUsage, Price, SymbolState, WatchlistItem
from .request_id import run_id_var
from .twelve_data import OHLCVBar, TwelveDataClient

logger = logging.getLogger("market-data.collector")


class PriceCollector:
    """Gestisce raccolta pianificata/manuale, storico iniziale, lock e budget crediti."""

    def __init__(
        self,
        settings: Settings,
        session_factory: sessionmaker[Session],
        td_client: TwelveDataClient,
        *,
        now_fn=None,
        market_calendar: MarketCalendar | None = None,
    ) -> None:
        self.settings = settings
        self.session_factory = session_factory
        self.td_client = td_client
        self._now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self.market_calendar = market_calendar or MarketCalendar()
        self._collection_lock = threading.Lock()
        self._history_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="history-backfill")
        self._symbol_locks_guard = threading.Lock()
        self._symbol_locks: dict[str, threading.Lock] = {}

    def shutdown(self) -> None:
        self._history_executor.shutdown(wait=False)

    def _get_symbol_lock(self, symbol: str) -> threading.Lock:
        with self._symbol_locks_guard:
            lock = self._symbol_locks.get(symbol)
            if lock is None:
                lock = threading.Lock()
                self._symbol_locks[symbol] = lock
            return lock

    def is_collection_running(self) -> bool:
        return self._collection_lock.locked()

    def current_utc(self) -> datetime:
        now = self._now_fn()
        if now.tzinfo is None:
            return now.replace(tzinfo=timezone.utc)
        return now.astimezone(timezone.utc)

    def current_ny_date(self) -> date:
        return self.current_utc().astimezone(ZoneInfo(self.settings.market_timezone)).date()

    def expected_market_date(self, now: datetime | None = None) -> date:
        current = now or self.current_utc()
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        market_now = current.astimezone(ZoneInfo(self.settings.market_timezone))
        today = market_now.date()
        collection_time = dt_time(self.settings.collection_hour, self.settings.collection_minute)
        if self.market_calendar.is_session(today) and market_now.time().replace(tzinfo=None) >= collection_time:
            return today

        candidate = today - timedelta(days=1) if self.market_calendar.is_session(today) else today
        return self.market_calendar.previous_session_on_or_before(candidate)

    def current_quota_date(self) -> date:
        return self.current_utc().astimezone(ZoneInfo(self.settings.twelve_data_quota_timezone)).date()

    def get_credits_used_today(self, db: Session) -> int:
        qdate = self.current_quota_date()
        row = db.get(CreditUsage, qdate)
        return row.credits_used if row is not None else 0

    def record_credits_used(self, db: Session, delta: int) -> int:
        if delta <= 0:
            return self.get_credits_used_today(db)
        qdate = self.current_quota_date()
        now = self.current_utc()
        stmt = (
            dialect_insert(db, CreditUsage)
            .values(quota_date=qdate, credits_used=delta, updated_at=now)
            .on_conflict_do_update(
                index_elements=["quota_date"],
                set_={
                    "credits_used": CreditUsage.credits_used + delta,
                    "updated_at": now,
                },
            )
        )
        db.execute(stmt)
        db.commit()
        return self.get_credits_used_today(db)

    def upsert_prices(self, db: Session, symbol: str, bars: list[OHLCVBar]) -> tuple[int, date | None]:
        if not bars:
            return 0, None
        max_bar_date: date | None = None
        for bar in bars:
            values = {
                "symbol": symbol,
                "date": bar.date,
                "open": bar.open,
                "high": bar.high,
                "low": bar.low,
                "close": bar.close,
                "volume": bar.volume,
            }
            stmt = (
                dialect_insert(db, Price)
                .values(**values)
                .on_conflict_do_update(
                    index_elements=["symbol", "date"],
                    set_={k: values[k] for k in ("open", "high", "low", "close", "volume")},
                )
            )
            db.execute(stmt)
            if max_bar_date is None or bar.date > max_bar_date:
                max_bar_date = bar.date
        db.commit()
        return len(bars), max_bar_date

    def _upsert_symbol_state(
        self,
        db: Session,
        symbol: str,
        *,
        status: str,
        last_saved_date: date | None = None,
        last_error: str | None = None,
        last_attempt_at: datetime | None = None,
    ) -> None:
        existing = db.get(SymbolState, symbol)
        effective_date = last_saved_date
        if existing is not None and existing.last_saved_date is not None:
            if effective_date is None or existing.last_saved_date > effective_date:
                effective_date = existing.last_saved_date

        stmt = (
            dialect_insert(db, SymbolState)
            .values(
                symbol=symbol,
                last_saved_date=effective_date,
                last_attempt_at=last_attempt_at,
                last_error=last_error,
                status=status,
            )
            .on_conflict_do_update(
                index_elements=["symbol"],
                set_={
                    "last_saved_date": effective_date,
                    "last_attempt_at": last_attempt_at,
                    "last_error": last_error,
                    "status": status,
                },
            )
        )
        db.execute(stmt)
        db.commit()

    def enqueue_initial_history(self, symbol: str) -> None:
        sym = symbol.upper().strip()
        self._history_executor.submit(self.fetch_initial_history, sym)

    def fetch_initial_history(self, symbol: str) -> str:
        """Recupera lo storico iniziale (default 30 giorni) per un simbolo in pending_history."""
        sym = symbol.upper().strip()
        token = run_id_var.set(f"init-{sym}-{uuid.uuid4().hex[:8]}")
        try:
            with self._get_symbol_lock(sym):
                with self.session_factory() as db:
                    state = db.get(SymbolState, sym)
                    if state is not None and state.status == "ok" and state.last_saved_date is not None:
                        return "already_ok"

                    cost = self.settings.twelve_data_time_series_credit_cost
                    used = self.get_credits_used_today(db)
                    if used + cost > self.settings.twelve_data_credits_per_day:
                        self._upsert_symbol_state(
                            db,
                            sym,
                            status="pending_history",
                            last_attempt_at=self.current_utc(),
                            last_error="Limite crediti giornaliero raggiunto per storico iniziale",
                        )
                        logger.warning(
                            "Storico iniziale rinviato per %s: quota giornaliera raggiunta (%d/%d)",
                            sym,
                            used,
                            self.settings.twelve_data_credits_per_day,
                            extra={"symbol": sym},
                        )
                        return "Limite crediti giornaliero raggiunto"

                    end_d = self.current_ny_date()
                    start_d = end_d - timedelta(days=self.settings.twelve_data_history_days)

                batch_res = self.td_client.fetch_time_series(
                    [sym],
                    start_date=start_d,
                    end_date=end_d,
                )

                with self.session_factory() as db:
                    if batch_res.credits_consumed > 0:
                        self.record_credits_used(db, batch_res.credits_consumed)

                    sym_res = batch_res.per_symbol.get(sym)
                    now = self.current_utc()
                    if sym_res is None:
                        err_msg = batch_res.error_message or "Risposta mancante da Twelve Data"
                        self._upsert_symbol_state(
                            db,
                            sym,
                            status="pending_history",
                            last_attempt_at=now,
                            last_error=err_msg,
                        )
                        return err_msg

                    if sym_res.status == "invalid":
                        self._upsert_symbol_state(
                            db,
                            sym,
                            status="invalid",
                            last_attempt_at=now,
                            last_error=sym_res.error or "Simbolo inesistente",
                        )
                        logger.warning("Simbolo %s marcato invalid: %s", sym, sym_res.error, extra={"symbol": sym})
                        return "invalid"

                    if sym_res.status == "ok":
                        saved_count, _ = self.upsert_prices(db, sym, sym_res.bars)
                        max_date = db.execute(
                            select(func.max(Price.date)).where(Price.symbol == sym)
                        ).scalar_one_or_none()
                        if max_date is not None:
                            self._upsert_symbol_state(
                                db,
                                sym,
                                status="ok",
                                last_saved_date=max_date,
                                last_attempt_at=now,
                                last_error=None,
                            )
                            logger.info(
                                "Storico iniziale completato per %s (%d righe, ultima data %s)",
                                sym,
                                saved_count,
                                max_date,
                                extra={"symbol": sym},
                            )
                            return "ok"

                        self._upsert_symbol_state(
                            db,
                            sym,
                            status="pending_history",
                            last_attempt_at=now,
                            last_error="Nessuna barra OHLCV restituita nello storico iniziale",
                        )
                        return "no_data"

                    err_msg = sym_res.error or batch_res.error_message or "Errore recupero storico"
                    self._upsert_symbol_state(
                        db,
                        sym,
                        status="pending_history",
                        last_attempt_at=now,
                        last_error=err_msg,
                    )
                    return err_msg
        except Exception as exc:
            logger.exception("Errore inatteso nel recupero storico iniziale per %s", sym, extra={"symbol": sym})
            return f"Errore interno: {type(exc).__name__}"
        finally:
            run_id_var.reset(token)

    def refresh_stale_symbol(self, symbol: str, expected_date: date) -> str:
        """Aggiorna un simbolo stale con una richiesta mirata prima dell'uso in un ordine."""
        sym = symbol.upper().strip()
        with self._get_symbol_lock(sym):
            with self.session_factory() as db:
                state = db.get(SymbolState, sym)
                if state is not None and state.status == "invalid":
                    return "invalid"
                last_saved_date = db.execute(
                    select(func.max(Price.date)).where(Price.symbol == sym)
                ).scalar_one_or_none()
                if (
                    last_saved_date is not None
                    and last_saved_date >= expected_date
                    and state is not None
                    and state.status == "ok"
                ):
                    return "fresh"

                cost = self.settings.twelve_data_time_series_credit_cost
                used = self.get_credits_used_today(db)
                if used + cost > self.settings.twelve_data_credits_per_day:
                    self._upsert_symbol_state(
                        db,
                        sym,
                        status=state.status if state is not None else "pending_history",
                        last_attempt_at=self.current_utc(),
                        last_error="Limite crediti giornaliero raggiunto per il refresh del prezzo",
                    )
                    return "quota"
                start_date = (
                    last_saved_date
                    if last_saved_date is not None
                    else expected_date - timedelta(days=self.settings.twelve_data_history_days)
                )

            batch_res = self.td_client.fetch_time_series(
                [sym],
                start_date=start_date,
                end_date=expected_date,
            )

            with self.session_factory() as db:
                if batch_res.credits_consumed > 0:
                    self.record_credits_used(db, batch_res.credits_consumed)

                result = batch_res.per_symbol.get(sym)
                state = db.get(SymbolState, sym)
                previous_status = state.status if state is not None else "pending_history"
                now = self.current_utc()

                if result is None or result.status == "error":
                    self._upsert_symbol_state(
                        db,
                        sym,
                        status=previous_status,
                        last_attempt_at=now,
                        last_error=(
                            result.error if result is not None else batch_res.error_message
                        ) or "Risposta Twelve Data mancante",
                    )
                    return "unavailable"
                if result.status == "invalid":
                    self._upsert_symbol_state(
                        db,
                        sym,
                        status="invalid",
                        last_attempt_at=now,
                        last_error=result.error or "Simbolo inesistente",
                    )
                    return "invalid"

                self.upsert_prices(db, sym, result.bars)
                max_date = db.execute(
                    select(func.max(Price.date)).where(Price.symbol == sym)
                ).scalar_one_or_none()
                if max_date is not None and max_date >= expected_date:
                    self._upsert_symbol_state(
                        db,
                        sym,
                        status="ok",
                        last_saved_date=max_date,
                        last_attempt_at=now,
                        last_error=None,
                    )
                    return "fresh"

                self._upsert_symbol_state(
                    db,
                    sym,
                    status=previous_status,
                    last_attempt_at=now,
                    last_error=f"Nessun dato per la sessione attesa {expected_date.isoformat()}",
                )
                return "no_data"

    def count_active_watched_symbols(self, db: Session) -> int:
        """Conta i simboli distinti seguiti non marcati invalid."""
        invalid_subq = select(SymbolState.symbol).where(SymbolState.status == "invalid")
        count = db.execute(
            select(func.count(func.distinct(WatchlistItem.symbol))).where(
                WatchlistItem.symbol.notin_(invalid_subq)
            )
        ).scalar_one()
        return int(count or 0)

    def _collect_watched_symbols(self, db: Session, target_symbols: list[str] | None = None) -> list[str]:
        invalid_subq = select(SymbolState.symbol).where(SymbolState.status == "invalid")
        q = select(WatchlistItem.symbol).distinct().where(WatchlistItem.symbol.notin_(invalid_subq))
        if target_symbols is not None:
            clean = [s.upper().strip() for s in target_symbols if s.strip()]
            q = q.where(WatchlistItem.symbol.in_(clean))
        symbols = list(db.execute(q.order_by(WatchlistItem.symbol)).scalars().all())
        return symbols

    def run_collection(
        self,
        *,
        trigger: str = "manual",
        target_symbols: list[str] | None = None,
    ) -> CollectionRun | None:
        """Esegue la raccolta giornaliera con backfill, batching, budget e lock anti-sovrapposizione."""
        if trigger != "manual" and not self.market_calendar.is_session(self.current_ny_date()):
            logger.info("Raccolta (%s) saltata: oggi non e' una sessione di mercato", trigger)
            return None

        if not self._collection_lock.acquire(blocking=False):
            logger.warning("Raccolta (%s) saltata: altra esecuzione gia' in corso", trigger)
            return None

        run_id = str(uuid.uuid4())
        token = run_id_var.set(run_id)
        try:
            started_at = self.current_utc()
            today_ny = self.current_ny_date()
            expected_date = self.expected_market_date(started_at)

            with self.session_factory() as db:
                symbols = self._collect_watched_symbols(db, target_symbols=target_symbols)
                run = CollectionRun(
                    id=run_id,
                    trigger=trigger,
                    started_at=started_at,
                    status="in_progress",
                    collected_symbols=[],
                    missing_symbols=[],
                    credits_used=0,
                )
                db.add(run)
                db.commit()

                if not symbols:
                    run.status = "success"
                    run.finished_at = self.current_utc()
                    db.commit()
                    db.refresh(run)
                    logger.info("Raccolta completata: nessun simbolo attivo nelle watchlist")
                    return run

                # Raggruppa i simboli per start_date cosi' da poter usare chiamate batch omogenee
                groups: dict[date, list[str]] = {}
                existing_states: dict[str, SymbolState] = {}
                for sym in symbols:
                    st = db.get(SymbolState, sym)
                    if st is not None:
                        existing_states[sym] = st
                    if st is not None and st.last_saved_date is not None:
                        start_d = min(st.last_saved_date, today_ny)
                    else:
                        start_d = today_ny - timedelta(days=self.settings.twelve_data_history_days)
                    groups.setdefault(start_d, []).append(sym)

            collected: list[str] = []
            missing: list[str] = []
            error_notes: list[str] = []
            stop_reason: str | None = None

            # Elabora ogni gruppo in chunk <= effective_batch_size
            ordered_groups = sorted(groups.items(), key=lambda item: item[0])
            batch_size = self.settings.effective_batch_size
            cost_per_symbol = self.settings.twelve_data_time_series_credit_cost
            collection_budget = self.settings.daily_collection_budget

            for g_idx, (start_d, group_symbols) in enumerate(ordered_groups):
                if stop_reason is not None:
                    missing.extend(group_symbols)
                    continue

                pos = 0
                while pos < len(group_symbols):
                    chunk = group_symbols[pos : pos + batch_size]

                    with self.session_factory() as db:
                        used_today = self.get_credits_used_today(db)
                    remaining_budget = collection_budget - used_today
                    max_affordable = remaining_budget // cost_per_symbol
                    if max_affordable <= 0:
                        stop_reason = (
                            f"Budget raccolta giornaliero esaurito ({used_today}/{collection_budget}, "
                            f"riserva={self.settings.twelve_data_daily_reserve})"
                        )
                        error_notes.append(stop_reason)
                        logger.warning(stop_reason)
                        missing.extend(group_symbols[pos:])
                        break

                    if len(chunk) > max_affordable:
                        chunk = chunk[:max_affordable]

                    pos += len(chunk)

                    batch_res = self.td_client.fetch_time_series(
                        chunk,
                        start_date=start_d,
                        end_date=today_ny,
                    )

                    now = self.current_utc()
                    with self.session_factory() as db:
                        if batch_res.credits_consumed > 0:
                            self.record_credits_used(db, batch_res.credits_consumed)
                            run_row = db.get(CollectionRun, run_id)
                            if run_row is not None:
                                run_row.credits_used += batch_res.credits_consumed
                                db.commit()

                        for sym in chunk:
                            sym_res = batch_res.per_symbol.get(sym)
                            prev_state = existing_states.get(sym)
                            prev_status = prev_state.status if prev_state is not None else "pending_history"

                            if sym_res is None:
                                self._upsert_symbol_state(
                                    db,
                                    sym,
                                    status=prev_status,
                                    last_attempt_at=now,
                                    last_error=batch_res.error_message or "Risposta mancante",
                                )
                                missing.append(sym)
                                continue

                            if sym_res.status == "invalid":
                                self._upsert_symbol_state(
                                    db,
                                    sym,
                                    status="invalid",
                                    last_attempt_at=now,
                                    last_error=sym_res.error or "Simbolo inesistente",
                                )
                                missing.append(sym)
                                error_notes.append(f"{sym}: invalid")
                                continue

                            if sym_res.status == "ok":
                                _, _ = self.upsert_prices(db, sym, sym_res.bars)
                                max_date = db.execute(
                                    select(func.max(Price.date)).where(Price.symbol == sym)
                                ).scalar_one_or_none()
                                if max_date is not None and max_date >= expected_date:
                                    self._upsert_symbol_state(
                                        db,
                                        sym,
                                        status="ok",
                                        last_saved_date=max_date,
                                        last_attempt_at=now,
                                        last_error=None,
                                    )
                                    collected.append(sym)
                                else:
                                    self._upsert_symbol_state(
                                        db,
                                        sym,
                                        status=prev_status,
                                        last_attempt_at=now,
                                        last_error=(
                                            f"Nessun dato per la sessione attesa "
                                            f"{expected_date.isoformat()}"
                                        ),
                                    )
                                    missing.append(sym)
                                    error_notes.append(f"{sym}: missing session {expected_date.isoformat()}")
                                continue

                            # sym_res.status == "error"
                            self._upsert_symbol_state(
                                db,
                                sym,
                                status=prev_status,
                                last_attempt_at=now,
                                last_error=sym_res.error or "Errore raccolta",
                            )
                            missing.append(sym)
                            if sym_res.error:
                                error_notes.append(f"{sym}: {sym_res.error}")

                    if batch_res.daily_quota_exhausted:
                        stop_reason = batch_res.error_message or "Quota giornaliera Twelve Data esaurita"
                        error_notes.append(stop_reason)
                        logger.warning("Raccolta interrotta per quota giornaliera esaurita: %s", stop_reason)
                        missing.extend(group_symbols[pos:])
                        break

                    if batch_res.fatal_error:
                        stop_reason = batch_res.error_message or batch_res.fatal_error
                        error_notes.append(stop_reason)
                        logger.error("Raccolta interrotta per errore fatale: %s", stop_reason)
                        missing.extend(group_symbols[pos:])
                        break

            # Finalizza collection_runs
            with self.session_factory() as db:
                run_row = db.get(CollectionRun, run_id)
                assert run_row is not None
                run_row.finished_at = self.current_utc()
                run_row.collected_symbols = collected
                run_row.missing_symbols = missing
                if not missing:
                    run_row.status = "success"
                elif collected:
                    run_row.status = "partial"
                else:
                    run_row.status = "failed"
                run_row.error_summary = "; ".join(dict.fromkeys(error_notes))[:1000] if error_notes else None
                db.commit()
                db.refresh(run_row)

                logger.info(
                    "Raccolta %s terminata: status=%s raccolti=%d mancanti=%d crediti=%d",
                    trigger,
                    run_row.status,
                    len(collected),
                    len(missing),
                    run_row.credits_used,
                    extra={
                        "trigger": trigger,
                        "status": run_row.status,
                        "collected_count": len(collected),
                        "missing_count": len(missing),
                        "credits_consumed": run_row.credits_used,
                    },
                )
                return run_row
        finally:
            run_id_var.reset(token)
            self._collection_lock.release()

    def should_run_retry_collection(self) -> bool:
        """Il secondo tentativo parte solo se la raccolta di oggi non ha completato tutti i simboli."""
        if not self.market_calendar.is_session(self.current_ny_date()):
            return False

        ny_tz = ZoneInfo(self.settings.market_timezone)
        now_ny = self.current_utc().astimezone(ny_tz)
        day_start_ny = now_ny.replace(hour=0, minute=0, second=0, microsecond=0)
        day_start_utc = day_start_ny.astimezone(timezone.utc)

        with self.session_factory() as db:
            symbols = self._collect_watched_symbols(db)
            if not symbols:
                return False

            # Se ci sono simboli ancora in pending_history, il retry e' utile
            pending_count = db.execute(
                select(func.count())
                .select_from(SymbolState)
                .where(
                    SymbolState.symbol.in_(symbols),
                    SymbolState.status == "pending_history",
                )
            ).scalar_one()
            if pending_count > 0:
                return True

            latest_today = db.execute(
                select(CollectionRun)
                .where(
                    CollectionRun.started_at >= day_start_utc,
                    CollectionRun.status != "in_progress",
                )
                .order_by(CollectionRun.started_at.desc())
                .limit(1)
            ).scalar_one_or_none()

            if latest_today is None:
                return True
            if latest_today.status == "success" and not latest_today.missing_symbols:
                return False
            return True

    def should_run_startup_recovery(self) -> bool:
        """All'avvio verifica se l'ultima raccolta riuscita e' piu' vecchia dell'ultima esecuzione prevista."""
        expected_date = self.expected_market_date()

        with self.session_factory() as db:
            symbols = self._collect_watched_symbols(db)
            if not symbols:
                return False

            pending_count = db.execute(
                select(func.count())
                .select_from(SymbolState)
                .where(
                    SymbolState.symbol.in_(symbols),
                    SymbolState.status == "pending_history",
                )
            ).scalar_one()
            if pending_count > 0:
                return True

            latest_success = db.execute(
                select(CollectionRun)
                .where(CollectionRun.status == "success")
                .order_by(CollectionRun.started_at.desc())
                .limit(1)
            ).scalar_one_or_none()

            if latest_success is None:
                return True

            started = latest_success.started_at
            if started.tzinfo is None:
                started = started.replace(tzinfo=timezone.utc)
            started_market_date = started.astimezone(ZoneInfo(self.settings.market_timezone)).date()
            return started_market_date < expected_date

    def run_retry_if_needed(self) -> CollectionRun | None:
        if not self.should_run_retry_collection():
            logger.info("Secondo tentativo saltato: raccolta precedente gia' completata con successo")
            return None

        # Raccoglie prioritariamente i simboli mancanti dell'ultima esecuzione o in pending_history
        with self.session_factory() as db:
            latest_run = db.execute(
                select(CollectionRun)
                .where(CollectionRun.status != "in_progress")
                .order_by(CollectionRun.started_at.desc())
                .limit(1)
            ).scalar_one_or_none()
            target_symbols: list[str] | None = None
            if latest_run is not None and latest_run.status == "partial" and latest_run.missing_symbols:
                pending_syms = list(
                    db.execute(
                        select(SymbolState.symbol).where(SymbolState.status == "pending_history")
                    ).scalars().all()
                )
                target_symbols = sorted(set(latest_run.missing_symbols) | set(pending_syms))
        return self.run_collection(trigger="scheduled_retry", target_symbols=target_symbols)
