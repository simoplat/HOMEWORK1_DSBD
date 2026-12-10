"""Calendario delle sessioni di mercato USA."""
from __future__ import annotations

from datetime import date

import exchange_calendars as xcals


class MarketCalendar:
    """Espone sessioni e date attese per il calendario NYSE."""

    def __init__(self) -> None:
        self._calendar = xcals.get_calendar("XNYS")

    def is_session(self, day: date) -> bool:
        return bool(self._calendar.is_session(day.isoformat()))

    def previous_session_on_or_before(self, day: date) -> date:
        session = self._calendar.date_to_session(day.isoformat(), direction="previous")
        return session.date()

    def next_session_after(self, day: date) -> date:
        session = self._calendar.date_to_session(day.isoformat(), direction="next")
        if session.date() == day:
            session = self._calendar.next_session(session)
        return session.date()

    def sessions_between(self, start: date, end: date) -> list[date]:
        if start > end:
            return []
        return [session.date() for session in self._calendar.sessions_in_range(
            start.isoformat(),
            end.isoformat(),
        )]
