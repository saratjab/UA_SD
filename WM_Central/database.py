from __future__ import annotations

import logging
import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

from common.kafka_contract import CENTRAL_OPERATOR_ID, LOCAL_OPERATOR_ID, message_key

from .models import (
    WeatherAlert,
    AdminState,
    DenyReason,
    EndReason,
    Fault,
    IrrigationRecord,
    IrrigationStatus,
    Operator,
    RegistrationResult,
    RegistryResult,
    Station,
    StationCredential,
)
from common.message_crypto import new_station_key

from .audit import AuditLog
from common.security import (
    DEFAULT_PBKDF2_ITERATIONS,
    clean_location,
    derive_verifier,
    new_credential,
    new_salt,
    valid_ws_id,
)


LOGGER = logging.getLogger(__name__)

DB_DIR = Path(__file__).resolve().parent / "db"
SCHEMA_PATH = DB_DIR / "schema.sql"
SEED_DEV_PATH = DB_DIR / "seed_dev.sql"

MAX_WS_ID_LENGTH = 64
RESERVED_WS_IDS = frozenset({"all"})

_LIVE_SQL = "('AUTHORIZED', 'WATERING')"


def location_key(location: str | None) -> str:
    return (location or "").split(",", 1)[0].strip().casefold()


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class Database:
    def __init__(self, path: str | Path, *, clock: Callable[[], str] = utc_now) -> None:
        self._path = str(path)
        self._clock = clock
        self._lock = threading.RLock()
        self._connection: sqlite3.Connection | None = None
        self._closed = False
        self.audit = AuditLog(self)


    def _conn(self) -> sqlite3.Connection:
        if self._closed:
            raise RuntimeError("database is closed")
        if self._connection is None:
            conn = sqlite3.connect(
                self._path,
                isolation_level=None,
                check_same_thread=False,
                timeout=5.0,
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("PRAGMA journal_mode = WAL")
            self._connection = conn
        return self._connection

    def _one(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Row | None:
        with self._lock:
            return self._conn().execute(sql, params).fetchone()

    def _all(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn().execute(sql, params).fetchall()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = self._conn()
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            else:
                conn.execute("COMMIT")

    def close(self) -> None:
        with self._lock:
            self._closed = True
            if self._connection is not None:
                try:
                    self._connection.close()
                except sqlite3.Error:
                    LOGGER.exception("Error closing SQLite connection")
                self._connection = None

    def initialize(self) -> None:
        with self._lock:
            conn = self._conn()
            self._migrate_engine_rejection_reasons(conn)
            self._migrate_requested_volume(conn)
            self._migrate_operator_last_seen(conn)
            conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
            self._migrate_outbox_keys(conn)
            conn.executemany(
                "INSERT OR IGNORE INTO operators (operator_id, name, active) VALUES (?, ?, 1)",
                [(CENTRAL_OPERATOR_ID, "WM_Central"), (LOCAL_OPERATOR_ID, "Watering Station (local menu)")],
            )

    @staticmethod
    def _migrate_requested_volume(conn: sqlite3.Connection) -> None:
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(irrigations)")}
        if columns and "requested_volume_l" not in columns:
            conn.execute("ALTER TABLE irrigations ADD COLUMN requested_volume_l REAL CHECK (requested_volume_l IS NULL OR requested_volume_l > 0)")

    @staticmethod
    def _migrate_operator_last_seen(conn: sqlite3.Connection) -> None:
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(operators)")}
        if columns and "last_seen_at" not in columns:
            conn.execute("ALTER TABLE operators ADD COLUMN last_seen_at TEXT")
        if columns and "last_seen_ip" not in columns:
            conn.execute("ALTER TABLE operators ADD COLUMN last_seen_ip TEXT")

    @staticmethod
    def _migrate_outbox_keys(conn: sqlite3.Connection) -> None:
        rows = conn.execute("SELECT message_id, topic, message_json FROM kafka_outbox WHERE message_key IS NULL").fetchall()
        for row in rows:
            try:
                key = message_key(row["topic"], json.loads(row["message_json"]))
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if key is not None:
                conn.execute("UPDATE kafka_outbox SET message_key=? WHERE message_id=?", (key, row["message_id"]))

    @staticmethod
    def _insert_outgoing(conn: sqlite3.Connection, outgoing: list[tuple[str, str, str | None, dict[str, Any]]]) -> None:
        import json
        for message_id, topic, key, message in outgoing:
            conn.execute(
                "INSERT OR IGNORE INTO kafka_outbox (message_id, topic, message_key, message_json, created_at) VALUES (?, ?, ?, ?, ?)",
                (message_id, topic, key, json.dumps(message, separators=(",", ":"), sort_keys=True), utc_now()),
            )

    def pending_outgoing(self, limit: int = 100) -> list[tuple[str, str, str | None, dict[str, Any]]]:
        rows = self._all("SELECT message_id, topic, message_key, message_json FROM kafka_outbox WHERE delivered_at IS NULL ORDER BY rowid LIMIT ?", (limit,))
        return [(r["message_id"], r["topic"], r["message_key"], json.loads(r["message_json"])) for r in rows]

    def mark_outgoing_delivered(self, message_id: str) -> None:
        with self.transaction() as conn:
            conn.execute("UPDATE kafka_outbox SET delivered_at = ? WHERE message_id = ? AND delivered_at IS NULL", (self._clock(), message_id))

    def prune_delivered(self, delivered_before: str) -> int:
        with self.transaction() as conn:
            cursor = conn.execute(
                "DELETE FROM kafka_outbox WHERE delivered_at IS NOT NULL AND delivered_at < ?",
                (delivered_before,),
            )
        return cursor.rowcount

    def add_outgoing(self, message_id: str, topic: str, key: str | None, message: dict[str, Any]) -> None:
        with self.transaction() as conn:
            self._insert_outgoing(conn, [(message_id, topic, key, message)])

    @staticmethod
    def _migrate_engine_rejection_reasons(conn: sqlite3.Connection) -> None:
        row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='irrigations'"
        ).fetchone()
        if row is None or all(reason in row["sql"] for reason in (
            "ENGINE_BLOCKED", "ENGINE_FAILED", "MONITOR_UNAVAILABLE", "TARGET_VOLUME", "WEATHER_ALERT",
        )):
            return
        legacy_columns = {r["name"] for r in conn.execute("PRAGMA table_info(irrigations)")}
        volume = "requested_volume_l" if "requested_volume_l" in legacy_columns else "NULL"
        conn.execute("PRAGMA foreign_keys = OFF")
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("ALTER TABLE irrigations RENAME TO irrigations_legacy")
            conn.execute("""CREATE TABLE irrigations (
                irrigation_id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL UNIQUE,
                ws_id TEXT NOT NULL REFERENCES watering_stations (ws_id),
                operator_id TEXT REFERENCES operators (operator_id),
                status TEXT NOT NULL CHECK (status IN ('DENIED', 'AUTHORIZED', 'WATERING', 'ENDED')),
                deny_reason TEXT CHECK (deny_reason IN ('WS_DISCONNECTED', 'WS_LEAK', 'WS_OUT_OF_SERVICE', 'WS_BUSY', 'OPERATOR_INACTIVE', 'ENGINE_BLOCKED', 'ENGINE_FAILED', 'MONITOR_UNAVAILABLE', 'WEATHER_ALERT')),
                requested_duration_s INTEGER CHECK (requested_duration_s IS NULL OR requested_duration_s > 0),
                requested_volume_l REAL CHECK (requested_volume_l IS NULL OR requested_volume_l > 0),
                requested_at TEXT NOT NULL,
                started_at TEXT,
                ended_at TEXT,
                duration_s REAL,
                total_volume_l REAL CHECK (total_volume_l IS NULL OR total_volume_l >= 0),
                end_reason TEXT CHECK (end_reason IN ('DURATION', 'TARGET_VOLUME', 'MANUAL', 'LEAK', 'BLOCKED', 'DISCONNECTED', 'CENTRAL_RESTART')),
                CHECK ((status = 'DENIED') = (deny_reason IS NOT NULL)),
                CHECK ((status = 'ENDED') = (end_reason IS NOT NULL)),
                CHECK (status <> 'ENDED' OR ended_at IS NOT NULL)
            )""")
            conn.execute("""INSERT INTO irrigations
                (irrigation_id, request_id, ws_id, operator_id, status, deny_reason,
                 requested_duration_s, requested_volume_l, requested_at, started_at, ended_at, duration_s,
                 total_volume_l, end_reason)
                SELECT irrigation_id, request_id, ws_id, operator_id, status, deny_reason,
                       requested_duration_s, {volume}, requested_at, started_at, ended_at, duration_s,
                       total_volume_l, end_reason FROM irrigations_legacy""".format(volume=volume))
            conn.execute("DROP TABLE irrigations_legacy")
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.execute("PRAGMA foreign_keys = ON")

    def load_seed_file(self, path: str | Path = SEED_DEV_PATH) -> None:
        with self._lock:
            self._conn().executescript(Path(path).read_text(encoding="utf-8"))

    def recover_open_irrigations(self) -> int:
        return 0

    def add_operator(self, operator_id: str, name: str | None = None, active: bool = True) -> None:
        with self.transaction() as conn:
            conn.execute(
                "INSERT INTO operators (operator_id, name, active) VALUES (?, ?, ?) "
                "ON CONFLICT (operator_id) DO UPDATE SET name = excluded.name, active = excluded.active",
                (operator_id, name, int(active)),
            )

    def get_operator(self, operator_id: str) -> Operator | None:
        row = self._one("SELECT * FROM operators WHERE operator_id = ?", (operator_id,))
        return _operator(row) if row else None

    def touch_operator(self, operator_id: str, ip: str | None = None) -> bool:
        with self.transaction() as conn:
            cursor = conn.execute(
                "UPDATE operators SET last_seen_at = ?, last_seen_ip = COALESCE(?, last_seen_ip) WHERE operator_id = ?",
                (self._clock(), ip, operator_id),
            )
        return cursor.rowcount == 1

    def list_operators(self) -> list[Operator]:
        return [_operator(row) for row in self._all("SELECT * FROM operators ORDER BY operator_id")]



    def registry_register(self, ws_id: str, location: str,
                          *, iterations: int = DEFAULT_PBKDF2_ITERATIONS) -> RegistryResult:

        if not valid_ws_id(ws_id):
            return RegistryResult(False, "invalid_ws_id")
        if ws_id.lower() in RESERVED_WS_IDS:
            return RegistryResult(False, "reserved_ws_id")
        clean = clean_location(location)
        if clean is None:
            return RegistryResult(False, "invalid_location")
        credential = new_credential()
        salt = new_salt()
        verifier = derive_verifier(credential, salt, iterations)
        now = self._clock()
        with self.transaction() as conn:
            if conn.execute("SELECT 1 FROM station_credentials WHERE ws_id = ?", (ws_id,)).fetchone():
                return RegistryResult(False, "already_registered")
            conn.execute(
                "INSERT INTO watering_stations (ws_id, location, admin_state, registered_at) "
                "VALUES (?, ?, 'ACTIVE', ?) "
                "ON CONFLICT (ws_id) DO UPDATE SET location = excluded.location, registered_at = excluded.registered_at",
                (ws_id, clean, now),
            )
            conn.execute(
                "INSERT INTO station_credentials (ws_id, salt, verifier, iterations, issued_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (ws_id, salt, verifier, iterations, now),
            )
            station = _station(conn.execute("SELECT * FROM watering_stations WHERE ws_id = ?", (ws_id,)).fetchone())
        return RegistryResult(True, None, station, credential, created=True)

    def registry_update_location(self, ws_id: str, location: str) -> RegistryResult:
        clean = clean_location(location)
        if clean is None:
            return RegistryResult(False, "invalid_location")
        with self.transaction() as conn:
            if not conn.execute("SELECT 1 FROM station_credentials WHERE ws_id = ?", (ws_id,)).fetchone():
                return RegistryResult(False, "not_registered")
            conn.execute("UPDATE watering_stations SET location = ? WHERE ws_id = ?", (clean, ws_id))
            station = _station(conn.execute("SELECT * FROM watering_stations WHERE ws_id = ?", (ws_id,)).fetchone())
        return RegistryResult(True, None, station)

    def registry_unregister(self, ws_id: str) -> bool:
        with self.transaction() as conn:
            cursor = conn.execute("DELETE FROM station_credentials WHERE ws_id = ?", (ws_id,))
            conn.execute("DELETE FROM station_keys WHERE ws_id = ?", (ws_id,))
        return cursor.rowcount > 0


    def raise_weather_alert(self, location: str, reason: str, temperature_c: float | None = None,
                            conditions: str | None = None, source_ip: str | None = None) -> bool:
        key = location_key(location)
        if not key:
            raise ValueError("location is required")
        with self.transaction() as conn:
            row = conn.execute("SELECT reason FROM weather_alerts WHERE location_key = ?", (key,)).fetchone()
            if row is None:
                conn.execute("INSERT INTO weather_alerts (location_key, location, reason, temperature_c, conditions, "
                             "raised_at, raised_by_ip) VALUES (?, ?, ?, ?, ?, ?, ?)",
                             (key, location.strip(), reason, temperature_c, conditions, self._clock(), source_ip))
                return True
            conn.execute("UPDATE weather_alerts SET reason = ?, temperature_c = ?, conditions = ? WHERE location_key = ?",
                         (reason, temperature_c, conditions, key))
            return row["reason"] != reason

    def cancel_weather_alert(self, location: str) -> WeatherAlert | None:
        key = location_key(location)
        with self.transaction() as conn:
            row = conn.execute("SELECT * FROM weather_alerts WHERE location_key = ?", (key,)).fetchone()
            if row is None:
                return None
            conn.execute("DELETE FROM weather_alerts WHERE location_key = ?", (key,))
        return _weather_alert(row)

    def weather_alerts(self) -> dict[str, WeatherAlert]:
        rows = self._all("SELECT * FROM weather_alerts ORDER BY location_key")
        return {row["location_key"]: _weather_alert(row) for row in rows}

    def issue_station_key(self, ws_id: str, *, renew: bool = False) -> tuple[str, int | None, bytes | None]:
        now = self._clock()
        with self.transaction() as conn:
            row = conn.execute("SELECT key, key_version FROM station_keys WHERE ws_id = ?", (ws_id,)).fetchone()
            if row is None:
                key = new_station_key()
                conn.execute("INSERT INTO station_keys (ws_id, key, key_version, issued_at) VALUES (?, ?, 1, ?)",
                             (ws_id, key, now))
                return "issued", 1, key
            if row["key"] is not None:
                return "existing", int(row["key_version"]), bytes(row["key"])
            if not renew:
                return "revoked", None, None
            key = new_station_key()
            version = int(row["key_version"]) + 1
            conn.execute("UPDATE station_keys SET key = ?, key_version = ?, issued_at = ?, revoked_at = NULL "
                         "WHERE ws_id = ?", (key, version, now, ws_id))
            return "renewed", version, key

    def revoke_station_key(self, ws_id: str) -> int | None:
        with self.transaction() as conn:
            row = conn.execute("SELECT key, key_version FROM station_keys WHERE ws_id = ?", (ws_id,)).fetchone()
            if row is None or row["key"] is None:
                return None
            conn.execute("UPDATE station_keys SET key = NULL, revoked_at = ? WHERE ws_id = ?", (self._clock(), ws_id))
        return int(row["key_version"])

    def current_station_key(self, ws_id: str) -> tuple[int, bytes] | None:
        row = self._one("SELECT key, key_version FROM station_keys WHERE ws_id = ? AND key IS NOT NULL", (ws_id,))
        return (int(row["key_version"]), bytes(row["key"])) if row else None

    def station_key_info(self, ws_id: str) -> dict[str, Any]:
        row = self._one("SELECT key IS NOT NULL AS active, key_version, issued_at, revoked_at "
                        "FROM station_keys WHERE ws_id = ?", (ws_id,))
        if row is None:
            return {"state": "NONE", "key_version": None, "issued_at": None, "revoked_at": None}
        return {"state": "ACTIVE" if row["active"] else "REVOKED", "key_version": int(row["key_version"]),
                "issued_at": row["issued_at"], "revoked_at": row["revoked_at"]}

    def get_credential(self, ws_id: str) -> StationCredential | None:
        row = self._one("SELECT * FROM station_credentials WHERE ws_id = ?", (ws_id,))
        if row is None:
            return None
        return StationCredential(row["ws_id"], bytes(row["salt"]), bytes(row["verifier"]),
                                 int(row["iterations"]), int(row["key_version"]), row["issued_at"])

    def keyring(self) -> "DatabaseKeyring":
        return DatabaseKeyring(self)

    def is_registered(self, ws_id: str) -> bool:
        return self._one("SELECT 1 FROM station_credentials WHERE ws_id = ?", (ws_id,)) is not None

    def authenticated_station(self, ws_id: str) -> RegistrationResult:
        if not valid_ws_id(ws_id):
            return RegistrationResult(False, "invalid_ws_id", None)
        with self.transaction() as conn:
            if not conn.execute("SELECT 1 FROM station_credentials WHERE ws_id = ?", (ws_id,)).fetchone():
                return RegistrationResult(False, "not_registered", None)
            conn.execute("UPDATE watering_stations SET last_seen_at = ? WHERE ws_id = ?", (self._clock(), ws_id))
            station = _station(conn.execute("SELECT * FROM watering_stations WHERE ws_id = ?", (ws_id,)).fetchone())
        return RegistrationResult(True, None, station)

    def get_station(self, ws_id: str) -> Station | None:
        row = self._one("SELECT * FROM watering_stations WHERE ws_id = ?", (ws_id,))
        return _station(row) if row else None

    def list_stations(self, registered_only: bool = False) -> list[Station]:
        if registered_only:
            sql = ("SELECT s.* FROM watering_stations s "
                   "JOIN station_credentials c ON c.ws_id = s.ws_id ORDER BY s.ws_id")
        else:
            sql = "SELECT * FROM watering_stations ORDER BY ws_id"
        return [_station(row) for row in self._all(sql)]

    def set_admin_state(self, ws_id: str, state: AdminState, outgoing: list[tuple[str, str, str | None, dict[str, Any]]] | None = None) -> bool:
        with self.transaction() as conn:
            cursor = conn.execute(
                "UPDATE watering_stations SET admin_state = ? WHERE ws_id = ?",
                (state.value, ws_id),
            )
            self._insert_outgoing(conn, outgoing or [])
        return cursor.rowcount == 1

    def touch_last_seen(self, ws_id: str) -> None:
        with self.transaction() as conn:
            conn.execute(
                "UPDATE watering_stations SET last_seen_at = ? WHERE ws_id = ?",
                (self._clock(), ws_id),
            )

    def open_fault(
        self,
        ws_id: str,
        fault_type: str,
        details: str = "",
        detected_at: str | None = None,
    ) -> bool:
        with self.transaction() as conn:
            cursor = conn.execute(
                "INSERT OR IGNORE INTO faults (ws_id, fault_type, details, detected_at) "
                "VALUES (?, ?, ?, ?)",
                (ws_id, fault_type, details, detected_at or self._clock()),
            )
        return cursor.rowcount == 1

    def resolve_fault(self, ws_id: str, resolved_at: str | None = None) -> bool:
        with self.transaction() as conn:
            cursor = conn.execute(
                "UPDATE faults SET resolved_at = ? WHERE ws_id = ? AND resolved_at IS NULL",
                (resolved_at or self._clock(), ws_id),
            )
        return cursor.rowcount == 1

    def get_open_fault(self, ws_id: str) -> Fault | None:
        row = self._one("SELECT * FROM faults WHERE ws_id = ? AND resolved_at IS NULL", (ws_id,))
        return _fault(row) if row else None

    def open_faults(self) -> dict[str, Fault]:
        rows = self._all("SELECT * FROM faults WHERE resolved_at IS NULL")
        return {row["ws_id"]: _fault(row) for row in rows}

    def record_irrigation_request(
        self,
        request_id: str,
        ws_id: str,
        operator_id: str | None,
        requested_duration_s: int | None,
        deny_reason: DenyReason | None = None,
        outgoing: list[tuple[str, str, str | None, dict[str, Any]]] | None = None,
        denied_outgoing: list[tuple[str, str, str | None, dict[str, Any]]] | None = None,
        requested_volume_l: float | None = None,
    ) -> IrrigationRecord:
        with self.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM irrigations WHERE request_id = ?", (request_id,)
            ).fetchone()
            if existing is not None:
                return _irrigation(existing)

            if deny_reason is None and conn.execute(
                f"SELECT 1 FROM irrigations WHERE ws_id = ? AND status IN {_LIVE_SQL}", (ws_id,)
            ).fetchone():
                deny_reason = DenyReason.WS_BUSY

            status = IrrigationStatus.DENIED if deny_reason else IrrigationStatus.AUTHORIZED
            conn.execute(
                "INSERT INTO irrigations "
                "(request_id, ws_id, operator_id, status, deny_reason, requested_duration_s, requested_volume_l, requested_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    request_id,
                    ws_id,
                    operator_id,
                    status.value,
                    deny_reason.value if deny_reason else None,
                    requested_duration_s,
                    requested_volume_l,
                    self._clock(),
                ),
            )
            row = conn.execute(
                "SELECT * FROM irrigations WHERE request_id = ?", (request_id,)
            ).fetchone()
            self._insert_outgoing(conn, (denied_outgoing if deny_reason else outgoing) or [])
        return _irrigation(row)

    def mark_irrigation_started(self, request_id: str, started_at: str | None = None, outgoing: list[tuple[str, str, str | None, dict[str, Any]]] | None = None) -> bool:
        with self.transaction() as conn:
            cursor = conn.execute(
                "UPDATE irrigations SET status = 'WATERING', started_at = ? "
                "WHERE request_id = ? AND status = 'AUTHORIZED'",
                (started_at or self._clock(), request_id),
            )
            self._insert_outgoing(conn, outgoing or [])
        return cursor.rowcount == 1

    def reject_authorized_irrigation(self, request_id: str, reason: DenyReason, outgoing: list[tuple[str, str, str | None, dict[str, Any]]] | None = None) -> bool:
        if reason not in {DenyReason.ENGINE_BLOCKED, DenyReason.ENGINE_FAILED, DenyReason.MONITOR_UNAVAILABLE,
                          DenyReason.WS_BUSY}:
            raise ValueError("reason must describe an Engine start rejection")
        with self.transaction() as conn:
            cursor = conn.execute(
                "UPDATE irrigations SET status = 'DENIED', deny_reason = ? "
                "WHERE request_id = ? AND status = 'AUTHORIZED'",
                (reason.value, request_id),
            )
            self._insert_outgoing(conn, outgoing or [])
        return cursor.rowcount == 1

    def expire_stale_authorizations(
        self,
        older_than_s: float,
        now: datetime,
        outgoing_factory: Callable[[IrrigationRecord], list[tuple[str, str, str | None, dict[str, Any]]]],
    ) -> list[IrrigationRecord]:
        expired: list[IrrigationRecord] = []
        with self.transaction() as conn:
            rows = conn.execute("SELECT * FROM irrigations WHERE status = 'AUTHORIZED'").fetchall()
            for row in rows:
                requested = datetime.fromisoformat(row["requested_at"].replace("Z", "+00:00"))
                if (now - requested).total_seconds() <= older_than_s:
                    continue
                conn.execute(
                    "UPDATE irrigations SET status = 'DENIED', deny_reason = 'ENGINE_FAILED' "
                    "WHERE irrigation_id = ? AND status = 'AUTHORIZED'",
                    (row["irrigation_id"],),
                )
                record = _irrigation(conn.execute(
                    "SELECT * FROM irrigations WHERE irrigation_id = ?", (row["irrigation_id"],)
                ).fetchone())
                self._insert_outgoing(conn, outgoing_factory(record))
                expired.append(record)
        return expired

    def end_irrigation(
        self,
        request_id: str,
        end_reason: EndReason,
        *,
        duration_s: float | None = None,
        total_volume_l: float | None = None,
        ended_at: str | None = None,
        outgoing: list[tuple[str, str, str | None, dict[str, Any]]] | None = None,
    ) -> bool:
        with self.transaction() as conn:
            cursor = conn.execute(
                "UPDATE irrigations SET status = 'ENDED', end_reason = ?, ended_at = ?, "
                "duration_s = ?, total_volume_l = ? "
                f"WHERE request_id = ? AND status IN {_LIVE_SQL}",
                (
                    end_reason.value,
                    ended_at or self._clock(),
                    duration_s,
                    total_volume_l,
                    request_id,
                ),
            )
            self._insert_outgoing(conn, outgoing or [])
        return cursor.rowcount == 1

    def add_terminal_measurements(
        self, request_id: str, *, duration_s: float, total_volume_l: float,
        ended_at: str | None = None,
    ) -> bool:
        with self.transaction() as conn:
            cursor = conn.execute(
                "UPDATE irrigations SET duration_s = COALESCE(duration_s, ?), "
                "total_volume_l = COALESCE(total_volume_l, ?), "
                "ended_at = COALESCE(?, ended_at) "
                "WHERE request_id = ? AND status = 'ENDED'",
                (duration_s, total_volume_l, ended_at, request_id),
            )
        return cursor.rowcount == 1

    def end_live_irrigation(
        self,
        ws_id: str,
        end_reason: EndReason,
        outgoing_factory: Callable[[IrrigationRecord], list[tuple[str, str, str | None, dict[str, Any]]]] | None = None,
    ) -> IrrigationRecord | None:
        now = self._clock()
        with self.transaction() as conn:
            row = conn.execute(
                f"SELECT * FROM irrigations WHERE ws_id = ? AND status IN {_LIVE_SQL}", (ws_id,)
            ).fetchone()
            if row is None:
                return None
            conn.execute(
                "UPDATE irrigations SET status = 'ENDED', end_reason = ?, ended_at = ? "
                "WHERE irrigation_id = ?",
                (end_reason.value, now, row["irrigation_id"]),
            )
            ended = _irrigation(conn.execute(
                "SELECT * FROM irrigations WHERE irrigation_id = ?", (row["irrigation_id"],)
            ).fetchone())
            if outgoing_factory is not None:
                self._insert_outgoing(conn, outgoing_factory(ended))
        return ended

    def get_irrigation(self, request_id: str) -> IrrigationRecord | None:
        row = self._one("SELECT * FROM irrigations WHERE request_id = ?", (request_id,))
        return _irrigation(row) if row else None

    def list_irrigations(self) -> list[IrrigationRecord]:
        return [_irrigation(row) for row in self._all("SELECT * FROM irrigations ORDER BY irrigation_id")]

    def get_live_irrigation(self, ws_id: str) -> IrrigationRecord | None:
        row = self._one(
            f"SELECT * FROM irrigations WHERE ws_id = ? AND status IN {_LIVE_SQL}", (ws_id,)
        )
        return _irrigation(row) if row else None

    def live_irrigations(self) -> dict[str, IrrigationRecord]:
        rows = self._all(f"SELECT * FROM irrigations WHERE status IN {_LIVE_SQL}")
        return {row["ws_id"]: _irrigation(row) for row in rows}


def _operator(row: sqlite3.Row) -> Operator:
    keys = row.keys()
    return Operator(row["operator_id"], row["name"], bool(row["active"]),
                    row["last_seen_at"] if "last_seen_at" in keys else None,
                    row["last_seen_ip"] if "last_seen_ip" in keys else None)


class DatabaseKeyring:
    def __init__(self, db: Database) -> None:
        self._db = db

    def current(self, ws_id: str) -> tuple[int, bytes] | None:
        return self._db.current_station_key(ws_id)

    def get(self, ws_id: str, key_version: int) -> bytes | None:
        current = self._db.current_station_key(ws_id)
        return current[1] if current is not None and current[0] == key_version else None


def _station(row: sqlite3.Row) -> Station:
    return Station(
        ws_id=row["ws_id"],
        location=row["location"],
        admin_state=AdminState(row["admin_state"]),
        registered_at=row["registered_at"],
        last_seen_at=row["last_seen_at"],
    )


def _fault(row: sqlite3.Row) -> Fault:
    return Fault(
        fault_id=row["fault_id"],
        ws_id=row["ws_id"],
        fault_type=row["fault_type"],
        details=row["details"],
        detected_at=row["detected_at"],
        resolved_at=row["resolved_at"],
    )


def _irrigation(row: sqlite3.Row) -> IrrigationRecord:
    return IrrigationRecord(
        irrigation_id=row["irrigation_id"],
        request_id=row["request_id"],
        ws_id=row["ws_id"],
        operator_id=row["operator_id"],
        status=IrrigationStatus(row["status"]),
        deny_reason=DenyReason(row["deny_reason"]) if row["deny_reason"] else None,
        requested_duration_s=row["requested_duration_s"],
        requested_at=row["requested_at"],
        started_at=row["started_at"],
        ended_at=row["ended_at"],
        duration_s=row["duration_s"],
        total_volume_l=row["total_volume_l"],
        end_reason=EndReason(row["end_reason"]) if row["end_reason"] else None,
        requested_volume_l=row["requested_volume_l"] if "requested_volume_l" in row.keys() else None,
    )


def _weather_alert(row: Any) -> WeatherAlert:
    return WeatherAlert(location_key=row["location_key"], location=row["location"], reason=row["reason"],
                        temperature_c=row["temperature_c"], conditions=row["conditions"],
                        raised_at=row["raised_at"])
