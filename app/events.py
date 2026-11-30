from dataclasses import dataclass
from threading import Lock
from time import monotonic

import psycopg

from app.settings import EVENT_CATALOG_CACHE_SECONDS, RELATIONAL_DATABASE_URL


@dataclass(frozen=True)
class EventRule:
    is_critical: bool
    severity: str


_catalog: dict[str, EventRule] = {}
_expires_at = 0.0
_catalog_lock = Lock()


def _refresh_catalog() -> None:
    global _catalog, _expires_at
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        rows = connection.execute(
            """SELECT event_code, is_critical, severity
               FROM ami_event_catalog
               WHERE enabled = TRUE"""
        ).fetchall()
    _catalog = {
        event_code.strip().upper(): EventRule(is_critical, severity)
        for event_code, is_critical, severity in rows
    }
    _expires_at = monotonic() + EVENT_CATALOG_CACHE_SECONDS


def classify_event(event_code: str | None) -> EventRule:
    """Classify using the editable catalog, refreshed at a short interval."""
    global _expires_at
    if monotonic() >= _expires_at:
        with _catalog_lock:
            if monotonic() >= _expires_at:
                _refresh_catalog()

    normalized = (event_code or "").strip().upper()
    return _catalog.get(normalized, EventRule(False, "INFO"))
