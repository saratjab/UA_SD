from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class StationStatus(str, Enum):
    AVAILABLE = "AVAILABLE"
    WATERING = "WATERING"
    LEAK = "LEAK"
    OUT_OF_SERVICE = "OUT_OF_SERVICE"
    DISCONNECTED = "DISCONNECTED"


class AdminState(str, Enum):
    ACTIVE = "ACTIVE"
    BLOCKED = "BLOCKED"


class IrrigationStatus(str, Enum):
    DENIED = "DENIED"
    AUTHORIZED = "AUTHORIZED"
    WATERING = "WATERING"
    ENDED = "ENDED"


class DenyReason(str, Enum):
    WS_DISCONNECTED = "WS_DISCONNECTED"
    WS_LEAK = "WS_LEAK"
    WS_OUT_OF_SERVICE = "WS_OUT_OF_SERVICE"
    WS_BUSY = "WS_BUSY"
    OPERATOR_INACTIVE = "OPERATOR_INACTIVE"
    ENGINE_BLOCKED = "ENGINE_BLOCKED"
    ENGINE_FAILED = "ENGINE_FAILED"
    MONITOR_UNAVAILABLE = "MONITOR_UNAVAILABLE"
    WEATHER_ALERT = "WEATHER_ALERT"


class EndReason(str, Enum):
    DURATION = "DURATION"
    TARGET_VOLUME = "TARGET_VOLUME"
    MANUAL = "MANUAL"
    LEAK = "LEAK"
    BLOCKED = "BLOCKED"
    DISCONNECTED = "DISCONNECTED"
    CENTRAL_RESTART = "CENTRAL_RESTART"


LIVE_IRRIGATION_STATUSES = (IrrigationStatus.AUTHORIZED, IrrigationStatus.WATERING)


@dataclass(frozen=True)
class Operator:
    operator_id: str
    name: str | None
    active: bool
    last_seen_at: str | None = None
    last_seen_ip: str | None = None


@dataclass(frozen=True)
class Station:
    ws_id: str
    location: str
    admin_state: AdminState
    registered_at: str
    last_seen_at: str | None


@dataclass(frozen=True)
class Fault:
    fault_id: int
    ws_id: str
    fault_type: str
    details: str | None
    detected_at: str
    resolved_at: str | None


@dataclass(frozen=True)
class IrrigationRecord:
    irrigation_id: int
    request_id: str
    ws_id: str
    operator_id: str | None
    status: IrrigationStatus
    deny_reason: DenyReason | None
    requested_duration_s: int | None
    requested_at: str
    started_at: str | None
    ended_at: str | None
    duration_s: float | None
    total_volume_l: float | None
    end_reason: EndReason | None
    requested_volume_l: float | None = None


@dataclass(frozen=True)
class RegistrationResult:
    ok: bool
    reason: str | None
    station: Station | None


@dataclass(frozen=True)
class StationCredential:
    ws_id: str
    salt: bytes
    verifier: bytes
    iterations: int
    key_version: int
    issued_at: str


@dataclass(frozen=True)
class StationToken:
    ws_id: str
    salt: bytes
    verifier: bytes
    iterations: int
    issued_at: str
    expires_at: str
    expires_epoch: float
    ttl_seconds: float

    def expired(self, now: float) -> bool:
        return now >= self.expires_epoch


@dataclass(frozen=True)
class IssuedToken:
    token: str
    issued_at: str
    expires_at: str
    expires_epoch: float
    ttl_seconds: float


@dataclass(frozen=True)
class RegistryResult:

    ok: bool
    reason: str | None = None
    station: Station | None = None
    credential: str | None = None
    created: bool = False
    token: IssuedToken | None = None


@dataclass(frozen=True)
class StationView:
    ws_id: str
    location: str
    status: StationStatus
    admin_state: AdminState
    operator_id: str | None
    fault: str | None
    flow_rate_lpm: float | None = None
    accumulated_volume_liters: float | None = None
    weather_hold: bool = False


@dataclass(frozen=True)
class WeatherAlert:
    location_key: str
    location: str
    reason: str
    temperature_c: float | None
    conditions: str | None
    raised_at: str
