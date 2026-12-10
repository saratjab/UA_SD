from __future__ import annotations

import logging
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator

from .audit import CENTRAL, KEYS
from .database import Database, location_key
from .models import (
    AdminState,
    EndReason,
    IrrigationStatus,
    StationCredential,
    StationStatus,
    StationView,
    WeatherAlert,
)


LOGGER = logging.getLogger(__name__)


def effective_status(
    *,
    connected: bool,
    admin_state: AdminState,
    has_open_fault: bool,
    irrigation_status: IrrigationStatus | None,
    weather_hold: bool = False,
) -> StationStatus:
    if not connected:
        return StationStatus.DISCONNECTED
    if has_open_fault:
        return StationStatus.LEAK
    if admin_state is AdminState.BLOCKED:
        return StationStatus.OUT_OF_SERVICE
    if irrigation_status is IrrigationStatus.WATERING:
        return StationStatus.WATERING
    if weather_hold:
        return StationStatus.OUT_OF_SERVICE
    return StationStatus.AVAILABLE


@dataclass(frozen=True)
class RegisterOutcome:
    ok: bool
    reason: str | None = None
    ws_id: str | None = None
    replaced: Any = None


@dataclass(frozen=True)
class DisconnectOutcome:
    was_current: bool
    ended_request_id: str | None = None


@dataclass(frozen=True)
class FaultOutcome:
    ok: bool
    reason: str | None = None
    is_new: bool = False
    ended_request_id: str | None = None


@dataclass(frozen=True)
class CommandOutcome:
    ok: bool
    ended_request_id: str | None = None


class StateManager:
    def __init__(self, db: Database) -> None:
        self._db = db
        self._lock = threading.RLock()
        self._connections: dict[str, Any] = {}
        self._telemetry: dict[str, tuple[float | None, float | None]] = {}
        self._termination_outgoing: Any = None
        self._weather_readings: dict[str, dict[str, Any]] = {}
        self._crypto_errors: dict[str, str] = {}
        self._weather_office: dict[str, Any] | None = None

        for irrigation in self._db.list_irrigations():
            if irrigation.total_volume_l is not None:
                self._telemetry[irrigation.ws_id] = (
                    None,
                    irrigation.total_volume_l,
                )

    def set_termination_outgoing(self, factory: Any) -> None:
        with self._lock:
            self._termination_outgoing = factory

    @contextmanager
    def exclusive(self) -> Iterator[None]:
        with self._lock:
            yield

    def register(self, ws_id: str, connection: Any) -> RegisterOutcome:
        ws_id = ws_id.strip()
        with self._lock:
            previous = self._connections.get(ws_id)
            if previous is not None and previous is not connection:
                LOGGER.warning("WS %s is already connected; rejecting a second registration", ws_id)
                return RegisterOutcome(False, "already_connected")
            result = self._db.authenticated_station(ws_id)
            if not result.ok:
                return RegisterOutcome(False, result.reason)
            self._connections[ws_id] = connection
        LOGGER.info("WS %s authenticated (%s)", ws_id, result.station.location if result.station else "?")
        return RegisterOutcome(True, None, ws_id)

    def is_registered(self, ws_id: str) -> bool:
        return self._db.is_registered(ws_id)

    def audit(self, category: str, action: str, outcome: str = "INFO", **kwargs: Any) -> int | None:
        return self._db.audit.record(category, action, outcome, **kwargs)

    def issue_station_key(self, ws_id: str, *, renew: bool = False) -> tuple[str, int | None, bytes | None]:
        return self._db.issue_station_key(ws_id, renew=renew)

    def restore_keys(self, ws_id: str, actor: Any = None) -> int | None:
        revoked = self._db.revoke_station_key(ws_id)
        if revoked is None:
            return None
        self.audit(KEYS, "KEYS_RESTORED", "ALERT", actor=actor or CENTRAL, ws_id=ws_id, revoked_key_version=revoked,
                   effect="key deleted, station taken offline until it authenticates again")
        with self._lock:
            connection = self._connections.get(ws_id)
        LOGGER.warning("Keys of WS %s restored: key v%s revoked, station taken offline", ws_id, revoked)
        if connection is not None:
            outcome = self.disconnect(ws_id, connection)
            if outcome.was_current:
                self.audit("STATION", "WS_DISCONNECTED", "INFO", actor=actor or CENTRAL, ws_id=ws_id,
                           reason="keys restored", ended_request_id=outcome.ended_request_id)
            close = getattr(connection, "close", None)
            if callable(close):
                close()
        return revoked

    def restore_all_keys(self, actor: Any = None) -> list[tuple[str, int | None]]:
        return [(view.ws_id, self.restore_keys(view.ws_id, actor=actor))
                for view in self.snapshot(registered_only=True)]

    def key_info(self, ws_id: str) -> dict[str, Any]:
        info = self._db.station_key_info(ws_id)
        info["tampered_at_central"] = self._db.station_key_tampered(ws_id)
        return info


    def mark_crypto_error(self, ws_id: str, reason: str) -> bool:
        with self._lock:
            new = ws_id not in self._crypto_errors
            self._crypto_errors[ws_id] = reason
        return new

    def clear_crypto_error(self, ws_id: str) -> str | None:
        with self._lock:
            return self._crypto_errors.pop(ws_id, None)

    def crypto_error(self, ws_id: str) -> str | None:
        with self._lock:
            return self._crypto_errors.get(ws_id)

    def peer_ip(self, ws_id: str) -> str | None:
        with self._lock:
            connection = self._connections.get(ws_id)
        address = getattr(connection, "address", None)
        return address[0] if isinstance(address, tuple) and address else None

    def crypto_errors(self) -> dict[str, str]:
        with self._lock:
            return dict(self._crypto_errors)

    def location(self, ws_id: str) -> str:
        station = self._db.get_station(ws_id)
        return station.location if station is not None else ""

    def credential(self, ws_id: str) -> StationCredential | None:
        return self._db.get_credential(ws_id)

    def auth_token(self, ws_id: str):
        return self._db.get_auth_token(ws_id)

    def is_current(self, ws_id: str, connection: Any) -> bool:
        with self._lock:
            return self._connections.get(ws_id) is connection

    def disconnect(self, ws_id: str, connection: Any) -> DisconnectOutcome:
        with self._lock:
            if self._connections.get(ws_id) is not connection:
                return DisconnectOutcome(False)
            del self._connections[ws_id]
            self._db.touch_last_seen(ws_id)
            ended = self._db.end_live_irrigation(ws_id, EndReason.DISCONNECTED, self._termination_outgoing)
        LOGGER.warning("WS %s DISCONNECTED", ws_id)
        return DisconnectOutcome(True, ended.request_id if ended else None)

    def connected_ws_ids(self) -> set[str]:
        with self._lock:
            return set(self._connections)

    def operators(self):
        return self._db.list_operators()

    def irrigation(self, request_id: str):
        return self._db.get_irrigation(request_id)

    def report_fault(
        self,
        ws_id: str,
        connection: Any,
        fault_type: str,
        details: str = "",
        detected_at: str | None = None,
    ) -> FaultOutcome:
        with self._lock:
            if self._connections.get(ws_id) is not connection:
                return FaultOutcome(False, "not_registered")
            is_new = self._db.open_fault(ws_id, fault_type, details, detected_at)
            ended = self._db.end_live_irrigation(ws_id, EndReason.LEAK, self._termination_outgoing)
        LOGGER.error("WS %s LEAK (%s): %s%s", ws_id, fault_type, details, "" if is_new else " [repeat]")
        return FaultOutcome(True, None, is_new, ended.request_id if ended else None)

    def resolve_fault(self, ws_id: str, connection: Any = None) -> bool:
        with self._lock:
            if connection is not None and self._connections.get(ws_id) is not connection:
                return False
            resolved = self._db.resolve_fault(ws_id)
        if resolved:
            LOGGER.info("WS %s fault resolved", ws_id)
        return resolved

    def block_station(self, ws_id: str, outgoing=None) -> CommandOutcome:
        with self._lock:
            if not self._db.set_admin_state(ws_id, AdminState.BLOCKED, outgoing):
                return CommandOutcome(False)
            ended = self._db.end_live_irrigation(ws_id, EndReason.BLOCKED, self._termination_outgoing)
        LOGGER.info("WS %s BLOCKED", ws_id)
        return CommandOutcome(True, ended.request_id if ended else None)

    def activate_station(self, ws_id: str, outgoing=None) -> CommandOutcome:
        with self._lock:
            if ws_id not in self._connections or self._db.get_open_fault(ws_id) is not None:
                return CommandOutcome(False)
            ok = self._db.set_admin_state(ws_id, AdminState.ACTIVE, outgoing)
        if ok:
            LOGGER.info("WS %s ACTIVATED", ws_id)
        return CommandOutcome(ok)

    def weather_alert_for(self, location: str | None, alerts: dict[str, WeatherAlert] | None = None) -> WeatherAlert | None:
        alerts = self._db.weather_alerts() if alerts is None else alerts
        return alerts.get(location_key(location))

    def weather_hold_of(self, ws_id: str) -> WeatherAlert | None:
        station = self._db.get_station(ws_id)
        return self.weather_alert_for(station.location) if station is not None else None

    def stations_at(self, location: str) -> list[str]:
        key = location_key(location)
        return [s.ws_id for s in self._db.list_stations(registered_only=True) if location_key(s.location) == key]

    def set_weather_reading(self, location: str, reading: dict[str, Any]) -> None:
        with self._lock:
            self._weather_readings[location_key(location)] = {"location": location.strip(), **reading}

    def weather_readings(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for _, r in sorted(self._weather_readings.items())]

    WEATHER_OFFICE_STALE_SECONDS = 30.0

    def set_weather_office(self, openweather: str, error: str | None, interval: float | None) -> str | None:
        import time as _time
        with self._lock:
            before = self._weather_office["openweather"] if self._weather_office else None
            self._weather_office = {"openweather": openweather, "error": error, "interval_seconds": interval,
                                    "last_seen": _utc_now(), "_mono": _time.monotonic()}
        return before

    def weather_office(self) -> dict[str, Any] | None:
        import time as _time
        with self._lock:
            office = dict(self._weather_office) if self._weather_office else None
        if office is None:
            return None
        limit = max(self.WEATHER_OFFICE_STALE_SECONDS, 3 * (office.get("interval_seconds") or 0))
        office["connected"] = _time.monotonic() - office.pop("_mono") <= limit
        return office

    def forget_weather_reading(self, location: str) -> None:
        with self._lock:
            self._weather_readings.pop(location_key(location), None)

    def status_of(self, ws_id: str) -> StationStatus | None:
        for view in self.snapshot():
            if view.ws_id == ws_id:
                return view.status
        return None

    def snapshot(self, registered_only: bool = False) -> list[StationView]:
        with self._lock:
            stations = self._db.list_stations(registered_only=registered_only)
            faults = self._db.open_faults()
            live = self._db.live_irrigations()
            alerts = self._db.weather_alerts()
            connected = set(self._connections)

        views: list[StationView] = []
        for station in stations:
            irrigation = live.get(station.ws_id)
            fault = faults.get(station.ws_id)
            held = location_key(station.location) in alerts
            status = effective_status(
                connected=station.ws_id in connected,
                admin_state=station.admin_state,
                has_open_fault=fault is not None,
                irrigation_status=irrigation.status if irrigation else None,
                weather_hold=held,
            )
            views.append(
                StationView(
                    ws_id=station.ws_id,
                    location=station.location,
                    status=status,
                    admin_state=station.admin_state,
                    operator_id=(
                        irrigation.operator_id
                        if irrigation and status is StationStatus.WATERING
                        else None
                    ),
                    fault=f"{fault.fault_type}: {fault.details}" if fault else None,
                    flow_rate_lpm=self._telemetry.get(station.ws_id, (None, None))[0],
                    accumulated_volume_liters=self._telemetry.get(station.ws_id, (None, None))[1],
                    weather_hold=held,
                )
            )
        return views

    def update_telemetry(self, ws_id: str, flow_rate_lpm: float, accumulated_volume_liters: float) -> None:
        with self._lock:
            self._telemetry[ws_id] = (flow_rate_lpm, accumulated_volume_liters)


def _utc_now() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
