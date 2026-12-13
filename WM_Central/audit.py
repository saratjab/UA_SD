from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import re
import threading
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any


LOGGER = logging.getLogger("wm_central.audit")

GENESIS_HASH = "0" * 64
OUTCOMES = frozenset({"SUCCESS", "FAILURE", "INFO", "ALERT"})
MAX_QUERY_LIMIT = 500

AUTH = "AUTH"
REGISTRY = "REGISTRY"
KEYS = "KEYS"
SECURITY = "SECURITY"
STATION = "STATION"
IRRIGATION = "IRRIGATION"
ADMIN = "ADMIN"
API = "API"
WEATHER = "WEATHER"
SYSTEM = "SYSTEM"


@dataclass(frozen=True)
class Actor:

    type: str
    id: str | None = None
    ip: str | None = None


CENTRAL = Actor("CENTRAL", "WM_Central")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


_DATE_ONLY = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SPACE_OFFSET = re.compile(r"(?<=\d) (\d{2}:?\d{2})$")


def _format_ts(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_query_time(value: str | None, *, end_of_day: bool = False) -> str | None:
    if value is None or not value.strip():
        return None
    text = value.strip()
    try:
        if _DATE_ONLY.match(text):
            day = datetime.fromisoformat(text).date()
            moment = datetime.combine(day, time.max if end_of_day else time.min, tzinfo=timezone.utc)
            if end_of_day:
                moment = moment.replace(microsecond=999000)
        else:
            text = _SPACE_OFFSET.sub(r"+\1", text)
            moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if moment.tzinfo is None:
                moment = moment.replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise ValueError(f"invalid date or time {value!r}: use YYYY-MM-DD or ISO 8601") from exc
    return _format_ts(moment)


def _canonical(row: dict[str, Any]) -> str:
    fields = ("ts", "category", "action", "outcome", "actor_type", "actor_id", "source_ip", "ws_id", "details")
    return json.dumps([row[name] for name in fields], separators=(",", ":"), ensure_ascii=False)


def _hash(prev_hash: str, row: dict[str, Any]) -> str:
    return hashlib.sha256(f"{prev_hash}|{_canonical(row)}".encode("utf-8")).hexdigest()


class AuditLog:
    def __init__(self, db: Any, jsonl_path: str | Path | None = None) -> None:
        self._db = db
        self._jsonl_path = Path(jsonl_path) if jsonl_path else None
        self._file_lock = threading.Lock()

    def set_jsonl_path(self, path: str | Path | None) -> None:
        self._jsonl_path = Path(path) if path else None
        if self._jsonl_path is not None:
            self._jsonl_path.parent.mkdir(parents=True, exist_ok=True)

    def record(self, category: str, action: str, outcome: str = "INFO", *, actor: Actor = CENTRAL,
               ws_id: str | None = None, **details: Any) -> int | None:
        if outcome not in OUTCOMES:
            outcome = "INFO"
        clean = {key: value for key, value in details.items() if value is not None}
        row = {
            "ts": _now(), "category": category, "action": action, "outcome": outcome,
            "actor_type": actor.type, "actor_id": actor.id, "source_ip": actor.ip, "ws_id": ws_id,
            "details": json.dumps(clean, separators=(",", ":"), sort_keys=True, default=str),
        }
        try:
            audit_id = self._insert(row)
        except Exception:
            LOGGER.exception("Could not write audit entry %s/%s", category, action)
            return None
        log = LOGGER.warning if outcome in {"FAILURE", "ALERT"} else LOGGER.info
        log("AUDIT %s %s %s by %s%s%s%s %s", category, action, outcome, actor.type,
            f":{actor.id}" if actor.id else "", f"@{actor.ip}" if actor.ip else "",
            f" ws={ws_id}" if ws_id else "", row["details"])
        self._append_jsonl(dict(row, audit_id=audit_id, details=clean))
        return audit_id

    def _insert(self, row: dict[str, Any]) -> int:
        with self._db._lock:
            conn: sqlite3.Connection = self._db._conn()
            own_transaction = not conn.in_transaction
            if own_transaction:
                conn.execute("BEGIN IMMEDIATE")
            try:
                last = conn.execute("SELECT hash FROM audit_log ORDER BY audit_id DESC LIMIT 1").fetchone()
                prev_hash = last["hash"] if last else GENESIS_HASH
                cursor = conn.execute(
                    "INSERT INTO audit_log (ts, category, action, outcome, actor_type, actor_id, source_ip, ws_id, "
                    "details, prev_hash, hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (row["ts"], row["category"], row["action"], row["outcome"], row["actor_type"], row["actor_id"],
                     row["source_ip"], row["ws_id"], row["details"], prev_hash, _hash(prev_hash, row)),
                )
                if own_transaction:
                    conn.execute("COMMIT")
            except BaseException:
                if own_transaction:
                    conn.execute("ROLLBACK")
                raise
            return int(cursor.lastrowid)

    def _append_jsonl(self, entry: dict[str, Any]) -> None:
        if self._jsonl_path is None:
            return
        try:
            with self._file_lock, self._jsonl_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(entry, separators=(",", ":"), ensure_ascii=False, default=str) + "\n")
        except OSError:
            LOGGER.exception("Could not append to audit file %s", self._jsonl_path)


    def query(self, *, limit: int = 100, after: int | None = None, ws_id: str | None = None,
              category: str | None = None, outcome: str | None = None, action: str | None = None,
              outcomes: tuple[str, ...] | None = None, before: int | None = None,
              actor: str | None = None, text: str | None = None, since: str | None = None,
              until: str | None = None) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), MAX_QUERY_LIMIT))
        where, params = [], []
        if since:
            where.append("ts >= ?")
            params.append(since)
        if until:
            where.append("ts <= ?")
            params.append(until)
        for column, value in (("ws_id", ws_id), ("category", category), ("outcome", outcome), ("action", action),
                              ("actor_id", actor)):
            if value:
                where.append(f"{column} = ?")
                params.append(value)
        if outcomes:
            where.append("outcome IN (" + ",".join("?" * len(outcomes)) + ")")
            params.extend(outcomes)
        if text:
            pattern = "%" + text.lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            where.append("(LOWER(action) LIKE ? ESCAPE '\\' OR LOWER(COALESCE(ws_id, '')) LIKE ? ESCAPE '\\' "
                         "OR LOWER(COALESCE(actor_id, '')) LIKE ? ESCAPE '\\' OR LOWER(details) LIKE ? ESCAPE '\\')")
            params.extend([pattern] * 4)
        if after is not None:
            where.append("audit_id > ?")
            params.append(int(after))
        if before is not None:
            where.append("audit_id < ?")
            params.append(int(before))
        sql = "SELECT * FROM audit_log" + (" WHERE " + " AND ".join(where) if where else "")
        sql += " ORDER BY audit_id " + ("ASC" if after is not None else "DESC") + " LIMIT ?"
        rows = self._db._all(sql, (*params, limit))
        return [self._row(row) for row in rows]

    @staticmethod
    def _row(row: sqlite3.Row) -> dict[str, Any]:
        try:
            details = json.loads(row["details"])
        except (TypeError, ValueError):
            details = {"raw": row["details"]}
        return {
            "audit_id": row["audit_id"], "ts": row["ts"], "category": row["category"], "action": row["action"],
            "outcome": row["outcome"], "actor_type": row["actor_type"], "actor_id": row["actor_id"],
            "source_ip": row["source_ip"], "ws_id": row["ws_id"], "details": details, "hash": row["hash"],
        }

    def verify(self) -> dict[str, Any]:
        prev_hash = GENESIS_HASH
        count = 0
        for row in self._db._all("SELECT * FROM audit_log ORDER BY audit_id"):
            entry = {name: row[name] for name in ("ts", "category", "action", "outcome", "actor_type", "actor_id",
                                                  "source_ip", "ws_id", "details")}
            if row["prev_hash"] != prev_hash or row["hash"] != _hash(prev_hash, entry):
                return {"ok": False, "entries": count, "first_bad_id": row["audit_id"]}
            prev_hash = row["hash"]
            count += 1
        return {"ok": True, "entries": count, "first_bad_id": None, "head": prev_hash}

    def actions(self) -> list[str]:
        return [row["action"] for row in self._db._all("SELECT DISTINCT action FROM audit_log ORDER BY action")]

    def counts(self) -> dict[str, int]:
        rows = self._db._all("SELECT outcome, COUNT(*) AS n FROM audit_log GROUP BY outcome")
        return {row["outcome"]: int(row["n"]) for row in rows}
