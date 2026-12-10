from __future__ import annotations

import logging
import math
import threading
from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, uuid5
from uuid import uuid4
from dataclasses import dataclass
from typing import Any

from common.kafka_contract import (ACTIVATION_REQUESTS, CENTRAL_HEARTBEAT, CENTRAL_OPERATOR_ID, COMMAND_REJECTION_REASONS,
                                   IRRIGATION_STATUS_REQUEST, LOCAL_OPERATOR_ID, OPERATOR_EVENTS, RESERVED_OPERATOR_IDS, WS_COMMANDS,
                                   WS_EVENTS, MessageValidationError, decode, envelope, message_key, utc_timestamp)
from common.event_panel import describe, feed
from common.kafka_transport import KafkaPublisher, KafkaWorker
from common.message_crypto import MessageCipher, NoStationKey, UndecryptableMessage, is_sealed, parse_outer
from common import messages

from . import audit
from .audit import Actor
from .database import Database
from .models import AdminState, DenyReason, EndReason, IrrigationRecord, IrrigationStatus, StationStatus
from .state_manager import StateManager

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class LatestTelemetry:
    request_id: str
    sequence: int
    flow_rate_lpm: float
    accumulated_volume_liters: float
    duration_seconds: float


class CentralKafkaService:
    AUTHORIZATION_TIMEOUT_SECONDS = 90.0
    ACTIVATION_REQUEST_TTL_SECONDS = 60.0
    HEARTBEAT_INTERVAL_SECONDS = 2.0

    def __init__(self, db: Database, state: StateManager, publisher: KafkaPublisher,
                 cipher: MessageCipher | None = None) -> None:
        self.db, self.state, self.publisher = db, state, publisher
        self.cipher = cipher if cipher is not None else getattr(publisher, "cipher", None)
        self.latest_telemetry: dict[str, LatestTelemetry] = {}
        self.started_at = utc_timestamp()
        self._outbox_flush_lock = threading.Lock()
        self._weather_sent: dict[str, str | None] = {}
        self._weather_lock = threading.Lock()
        state.set_termination_outgoing(self._central_termination_outgoing)
        self.flush_outbox()

    _CENTRAL_END_REASONS = {
        EndReason.LEAK: "LEAK_DETECTED",
        EndReason.BLOCKED: "STATION_BLOCKED",
        EndReason.DISCONNECTED: "MONITOR_DISCONNECTED",
    }

    def _central_termination_outgoing(self, record: IrrigationRecord) -> list[tuple[str, str, str | None, dict[str, Any]]]:
        rows = []
        if record.end_reason is not EndReason.BLOCKED:
            rows.append(self._outgoing(WS_COMMANDS, "STOP_IRRIGATION", {}, f"central-stop:{record.request_id}",
                                       ws_id=record.ws_id, request_id=record.request_id))
        if record.operator_id:
            payload: dict[str, Any] = {
                "end_reason": self._CENTRAL_END_REASONS.get(record.end_reason, record.end_reason.value),
                "measured_by": "CENTRAL",
            }
            latest = self.latest_telemetry.get(record.ws_id)
            if latest is not None and latest.request_id == record.request_id:
                payload["duration_seconds"] = latest.duration_seconds
                payload["accumulated_volume_liters"] = latest.accumulated_volume_liters
            rows.append(self._outgoing(OPERATOR_EVENTS, "IRRIGATION_COMPLETED", payload, f"completed:{record.request_id}",
                                       operator_id=record.operator_id, ws_id=record.ws_id,
                                       request_id=record.request_id, key=record.operator_id))
        return rows

    def flush_outbox(self) -> None:
        with self._outbox_flush_lock:
            keyless: set[str] = set()
            for message_id, topic, key, message in self.db.pending_outgoing():
                ws_id = message.get("ws_id")
                if ws_id in keyless:
                    continue
                try:
                    self.publisher.publish(topic, message, key=key)
                    self.db.mark_outgoing_delivered(message_id)
                except NoStationKey as exc:
                    LOGGER.warning("Outbox message for %s held back: %s", exc.ws_id, exc)
                    keyless.add(ws_id)
                    continue
                except Exception:
                    LOGGER.exception("Central outbox item remains pending message_id=%s", message_id)
                    break
                self._record_out(topic, message)

    PARKABLE_REASONS = frozenset({"bad_ciphertext", "unknown_key"})

    def _open(self, topic: str, raw: bytes) -> dict[str, Any] | None:
        if self.cipher is None:
            return decode(raw)
        try:
            message = self.cipher.open_bytes(topic, raw)
        except UndecryptableMessage as exc:
            self._rejected(topic, raw, exc)
            return None
        if is_sealed(parse_outer(raw)) and isinstance(message.get("ws_id"), str):
            self._crypto_recovered(message["ws_id"])
        return message

    def _rejected(self, topic: str, raw: bytes, exc: UndecryptableMessage) -> None:
        ws_id = exc.ws_id
        parked = None
        if ws_id and exc.reason in self.PARKABLE_REASONS and self.db.is_registered(ws_id):
            parked = self.db.park_rejected(topic, ws_id, exc.key_version, exc.reason, raw)
        source_ip = self._source_ip(raw)
        LOGGER.warning("SECURITY: rejected %s message from station %s: %s%s", topic, ws_id, exc.reason,
                       f" ({parked} message(s) kept to replay once the keys match)" if parked else "")
        feed().record("IN", f"WM_WS_E {ws_id or '?'}", "MESSAGE_REJECTED", ws_id=ws_id,
                      detail=f"{exc.reason}" + (f" (key v{exc.key_version})" if exc.key_version else "")
                             + (f"; kept for replay ({parked})" if parked else ""))
        self.db.audit.record(audit.SECURITY, "MESSAGE_REJECTED", "ALERT", actor=Actor("WS", ws_id, source_ip),
                             ws_id=ws_id, topic=topic, reason=exc.reason,
                             key_version=exc.key_version, kept_for_replay=bool(parked))
        if ws_id and exc.reason in self.PARKABLE_REASONS and self.state.mark_crypto_error(ws_id, exc.reason):
            LOGGER.error("%s", messages.ws_unintelligible(ws_id))
            feed().record("LOCAL", f"WM_WS_E {ws_id}", "UNINTELLIGIBLE_MESSAGES", ws_id=ws_id,
                          detail=messages.ws_unintelligible(ws_id))

    def _source_ip(self, raw: bytes) -> str | None:
        try:
            outer = parse_outer(raw)
        except MessageValidationError:
            return None
        ws_id = outer.get("ws_id")
        return self.state.peer_ip(ws_id) if isinstance(ws_id, str) else None

    def _crypto_recovered(self, ws_id: str) -> None:
        reason = self.state.clear_crypto_error(ws_id)
        if reason is None:
            return
        LOGGER.warning("%s", messages.ws_intelligible_again(ws_id))
        feed().record("LOCAL", f"WM_WS_E {ws_id}", "MESSAGES_READABLE_AGAIN", ws_id=ws_id,
                      detail=messages.ws_intelligible_again(ws_id))
        self.db.audit.record(audit.SECURITY, "KEY_MISMATCH_RESOLVED", "SUCCESS", actor=Actor("WS", ws_id),
                             ws_id=ws_id, previous_reason=reason)

    def replay_parked(self, ws_id: str | None = None) -> int:
        if self.cipher is None:
            return 0
        replayed = 0
        still_closed: list[tuple[int, str | None]] = []
        for parked_id, topic, station, raw in self.db.parked_messages(ws_id):
            try:
                message = self.cipher.open_bytes(topic, raw)
            except UndecryptableMessage:
                still_closed.append((parked_id, station))
                continue
            except MessageValidationError:
                self.db.delete_parked(parked_id)
                continue
            self.db.delete_parked(parked_id)
            replayed += 1
            if isinstance(message.get("ws_id"), str):
                self._crypto_recovered(message["ws_id"])
            feed().record("IN", f"WM_WS_E {station or '?'}", "MESSAGE_REPLAYED", ws_id=station,
                          request_id=message.get("request_id"), detail=str(message.get("event_type")))
            try:
                if topic == WS_EVENTS:
                    self._dispatch_engine(message)
                else:
                    self._dispatch_activation(message)
            except MessageValidationError as exc:
                LOGGER.warning("Replayed message discarded: %s", exc)
        if replayed:
            LOGGER.warning("%d message(s) kept during the key mismatch were decrypted and processed (none lost)",
                           replayed)
            self.db.audit.record(audit.SECURITY, "REJECTED_MESSAGES_REPLAYED", "SUCCESS", ws_id=ws_id,
                                 count=replayed)
        self._discard_foreign_sealed(still_closed)
        return replayed

    def _discard_foreign_sealed(self, still_closed: list[tuple[int, str | None]]) -> None:
        dropped: dict[str, int] = {}
        for parked_id, station in still_closed:
            if (not station or self.state.crypto_error(station) is not None
                    or self.db.station_key_tampered(station)):
                continue
            self.db.delete_parked(parked_id)
            dropped[station] = dropped.get(station, 0) + 1
        for station, count in dropped.items():
            LOGGER.warning("WS %s: %d kept message(s) were sealed with a key WM_Central never had; discarded "
                           "(the station re-sends their originals with the agreed key)", station, count)
            self.db.audit.record(audit.SECURITY, "REJECTED_MESSAGES_DISCARDED", "INFO",
                                 actor=Actor("WS", station), ws_id=station, count=count,
                                 reason="sealed with a key changed at the station's end")


    def tamper_key(self, ws_id: str, actor: Actor | None = None) -> int | None:
        version = self.db.tamper_station_key(ws_id)
        if version is None:
            return None
        LOGGER.warning("Key v%s of WS %s CHANGED AT CENTRAL ONLY (simulated mismatch): messages with this "
                       "station are now unintelligible at both ends", version, ws_id)
        self.db.audit.record(audit.KEYS, "KEY_TAMPERED", "ALERT", actor=actor or audit.CENTRAL, ws_id=ws_id,
                             key_version=version, end="WM_Central")
        feed().record("LOCAL", f"WM_WS_E {ws_id}", "KEY_TAMPERED", ws_id=ws_id,
                      detail=f"key v{version} changed at WM_Central only")
        return version

    def untamper_key(self, ws_id: str, actor: Actor | None = None) -> int | None:
        restored = self.db.untamper_station_key(ws_id)
        if restored is None:
            return None
        version, since = restored
        resent = self.db.requeue_station_commands(ws_id, since)
        LOGGER.warning("Key v%s of WS %s restored at WM_Central; %d command(s) sent meanwhile will be re-sent",
                       version, ws_id, resent)
        self.db.audit.record(audit.KEYS, "KEY_UNTAMPERED", "SUCCESS", actor=actor or audit.CENTRAL, ws_id=ws_id,
                             key_version=version, resent_commands=resent)
        feed().record("LOCAL", f"WM_WS_E {ws_id}", "KEY_RESTORED", ws_id=ws_id,
                      detail=f"key v{version} restored at WM_Central; {resent} command(s) re-sent")
        self.replay_parked(ws_id)
        self.flush_outbox()
        return version

    @staticmethod
    def _peer(topic: str, message: dict[str, Any]) -> str:
        if topic == OPERATOR_EVENTS:
            return f"WM_FO {message.get('operator_id', '')}".strip()
        return f"WM_WS_E {message.get('ws_id', '')}".strip()

    def _record_out(self, topic: str, message: dict[str, Any]) -> None:
        feed().record("OUT", self._peer(topic, message), message.get("event_type", "?"),
                      ws_id=message.get("ws_id"), request_id=message.get("request_id"),
                      detail=describe(message.get("payload")))

    @staticmethod
    def _outgoing(topic: str, event_type: str, payload: dict[str, Any], identity: str,
                  *, operator_id: str | None = None, ws_id: str | None = None,
                  request_id: str | None = None, key: str | None = None):
        message_id = str(uuid5(NAMESPACE_URL, f"wm-outbox:{topic}:{identity}"))
        message = envelope(event_type, payload, operator_id=operator_id, ws_id=ws_id, request_id=request_id)
        message["message_id"] = message_id
        if key is None:
            key = message_key(topic, message)
        return (message_id, topic, key, message)

    def activation_worker(self, bootstrap: str, consumer: Any | None = None) -> KafkaWorker:
        return KafkaWorker(bootstrap, "wm-central-activation-v1", [ACTIVATION_REQUESTS], self.handle_activation_bytes,
                           consumer, group_instance_id="wm-central-activation-instance")

    def event_worker(self, bootstrap: str, consumer: Any | None = None) -> KafkaWorker:
        return KafkaWorker(bootstrap, "wm-central-events-v1", [WS_EVENTS], self.handle_engine_bytes,
                           consumer, group_instance_id="wm-central-events-instance")

    def handle_activation_bytes(self, raw: bytes) -> bool:
        try:
            message = self._open(ACTIVATION_REQUESTS, raw)
            if message is None:
                return True
            self._dispatch_activation(message)
            return True
        except MessageValidationError as exc:
            LOGGER.warning("Discarding malformed activation request: %s", exc)
            return True

    def _dispatch_activation(self, message: dict[str, Any]) -> None:
        feed().record("IN", f"WM_FO {message.get('operator_id', '')}".strip(), message["event_type"],
                      ws_id=message.get("ws_id"), request_id=message.get("request_id"),
                      detail=describe(message["payload"]))
        self._touch_operator(message)
        if message["event_type"] == "AVAILABLE_STATIONS_REQUEST":
            self.handle_available_stations_request(message)
        elif message["event_type"] == IRRIGATION_STATUS_REQUEST:
            self.handle_irrigation_status_request(message)
        else:
            self.handle_activation(message)

    def handle_available_stations_request(self, message: dict[str, Any]) -> None:
        if message.get("event_type") != "AVAILABLE_STATIONS_REQUEST":
            raise MessageValidationError("unsupported station discovery event_type")
        self._require(message, "operator_id", "request_id")
        operator_id, request_id = message["operator_id"], message["request_id"]
        operator = self.db.get_operator(operator_id)
        error = None
        stations: list[dict[str, str]] = []
        if operator is None:
            error = "UNKNOWN_OPERATOR"
        elif not operator.active:
            error = "OPERATOR_INACTIVE"
        else:
            live = self.db.live_irrigations()
            stations = [
                {"station_id": view.ws_id, "location": view.location}
                for view in self.state.snapshot()
                if view.status is StationStatus.AVAILABLE and view.ws_id not in live
            ]
        row = self._outgoing(
            OPERATOR_EVENTS,
            "AVAILABLE_STATIONS_RESPONSE",
            {"stations": stations, "error": error},
            f"available-stations:{request_id}",
            operator_id=operator_id,
            request_id=request_id,
            key=operator_id,
        )
        self.db.add_outgoing(*row)
        self.flush_outbox()

    def publish_heartbeat(self) -> bool:
        message = envelope(CENTRAL_HEARTBEAT,
                           {"central_started_at": self.started_at,
                            "interval_seconds": self.HEARTBEAT_INTERVAL_SECONDS},
                           operator_id=CENTRAL_OPERATOR_ID)
        return self.publisher.publish_nowait(OPERATOR_EVENTS, message, key=CENTRAL_OPERATOR_ID)

    _OPERATOR_END_REASONS = {
        EndReason.DURATION: "TIME_LIMIT", EndReason.TARGET_VOLUME: "TARGET_VOLUME",
        EndReason.MANUAL: "MANUAL_STOP", EndReason.LEAK: "LEAK_DETECTED",
        EndReason.BLOCKED: "STATION_BLOCKED", EndReason.DISCONNECTED: "MONITOR_DISCONNECTED",
        EndReason.CENTRAL_RESTART: "CENTRAL_RESTART",
    }

    def handle_irrigation_status_request(self, message: dict[str, Any]) -> None:

        self._require(message, "operator_id", "request_id")
        payload = message["payload"]
        target = payload.get("target_request_id")
        if not isinstance(target, str) or not target:
            raise MessageValidationError("missing payload.target_request_id")
        operator_id, query_id = message["operator_id"], message["request_id"]
        record = self.db.get_irrigation(target)
        identity = f"status-reply:{target}:{query_id}"
        common = {"operator_id": operator_id, "request_id": target, "key": operator_id}
        if record is None or record.operator_id != operator_id:
            row = self._outgoing(OPERATOR_EVENTS, "ACTIVATION_STATUS", {"status": "UNKNOWN", "reason": "NO_RECORD",
                                                                       "resync": True},
                                 identity, ws_id=message.get("ws_id"), **common)
        elif record.status is IrrigationStatus.ENDED:
            result: dict[str, Any] = {
                "end_reason": self._OPERATOR_END_REASONS.get(record.end_reason, record.end_reason.value if record.end_reason else "UNKNOWN"),
                "resync": True,
            }
            if record.duration_s is not None:
                result["duration_seconds"] = record.duration_s
            if record.total_volume_l is not None:
                result["accumulated_volume_liters"] = record.total_volume_l
            if record.requested_volume_l is not None:
                result["target_volume_liters"] = record.requested_volume_l
            row = self._outgoing(OPERATOR_EVENTS, "IRRIGATION_COMPLETED", result, identity, ws_id=record.ws_id, **common)
        elif record.status is IrrigationStatus.DENIED:
            row = self._outgoing(OPERATOR_EVENTS, "ACTIVATION_DENIED",
                                 {"reason": record.deny_reason.value if record.deny_reason else "DENIED", "resync": True},
                                 identity, ws_id=record.ws_id, **common)
        else:
            live: dict[str, Any] = {"status": record.status.value, "reason": None, "resync": True}
            latest = self.latest_telemetry.get(record.ws_id)
            if latest is not None and latest.request_id == record.request_id:
                live.update({"duration_seconds": latest.duration_seconds,
                             "accumulated_volume_liters": latest.accumulated_volume_liters,
                             "flow_rate_lpm": latest.flow_rate_lpm})
            row = self._outgoing(OPERATOR_EVENTS, "ACTIVATION_STATUS", live, identity, ws_id=record.ws_id, **common)
        self.db.add_outgoing(*row)
        self.flush_outbox()

    def handle_activation(self, message: dict[str, Any]) -> None:
        if message.get("event_type") != "ACTIVATION_REQUEST":
            raise MessageValidationError("unsupported activation event_type")
        self._require(message, "ws_id", "operator_id", "request_id")
        payload = message["payload"]
        unknown = set(payload) - {"duration_seconds", "target_volume_liters"}
        if unknown:
            raise MessageValidationError(f"unsupported activation payload field(s): {', '.join(sorted(unknown))}")
        has_duration = "duration_seconds" in payload
        has_target = "target_volume_liters" in payload
        duration = payload.get("duration_seconds")
        target_volume = payload.get("target_volume_liters")
        if has_duration and has_target:
            raise MessageValidationError("choose duration_seconds or target_volume_liters, not both")
        if has_duration:
            if isinstance(duration, bool) or not isinstance(duration, (int, float)) or not math.isfinite(duration) or duration <= 0:
                raise MessageValidationError("payload.duration_seconds must be positive")
            if int(duration) != duration:
                raise MessageValidationError("duration_seconds must be a whole number")
        if has_target and (isinstance(target_volume, bool) or not isinstance(target_volume, (int, float)) or not math.isfinite(target_volume) or target_volume <= 0):
            raise MessageValidationError("payload.target_volume_liters must be positive")
        mode_payload = ({"duration_seconds": int(duration)} if has_duration else
                        {"target_volume_liters": float(target_volume)} if has_target else {})
        ws_id, operator_id, request_id = message["ws_id"], message["operator_id"], message["request_id"]
        requester = self._requester(message)
        operator = self.db.get_operator(operator_id)
        station = self.db.get_station(ws_id)
        if operator is None or station is None:
            self._audit_activation(requester, ws_id, request_id, "DENIED", "UNKNOWN_OPERATOR_OR_STATION", mode_payload)
            self._notify(operator_id, request_id, ws_id, "ACTIVATION_DENIED", {"reason": "UNKNOWN_OPERATOR_OR_STATION"})
            return
        existing = self.db.get_irrigation(request_id)
        if existing is not None:
            outgoing = []
            if existing.status is IrrigationStatus.AUTHORIZED:
                existing_payload = ({"duration_seconds": existing.requested_duration_s} if existing.requested_duration_s is not None else
                                    {"target_volume_liters": existing.requested_volume_l} if existing.requested_volume_l is not None else {})
                outgoing.append(self._outgoing(WS_COMMANDS, "START_IRRIGATION", existing_payload, f"start:{request_id}", ws_id=ws_id, operator_id=operator_id, request_id=request_id))
            outgoing.append(self._outgoing(OPERATOR_EVENTS, "ACTIVATION_STATUS", {"status": existing.status.value, "reason": existing.deny_reason.value if existing.deny_reason else None}, f"activation-status:{request_id}", operator_id=operator_id, ws_id=ws_id, request_id=request_id, key=operator_id))
            for row in outgoing:
                self.db.add_outgoing(*row)
            self.flush_outbox()
            return
        age = self._message_age_seconds(message)
        if age is not None and age > self.ACTIVATION_REQUEST_TTL_SECONDS:
            LOGGER.warning("Denying activation %s: it waited %.0f s in Kafka (WM_Central was unavailable)",
                           request_id, age)
            feed().record("LOCAL", f"WM_FO {operator_id}", "ACTIVATION_EXPIRED", ws_id=ws_id, request_id=request_id,
                          detail=f"request waited {age:.0f} s while WM_Central was unavailable; not started late")
            self._notify(operator_id, request_id, ws_id, "ACTIVATION_DENIED", {"reason": "REQUEST_EXPIRED"})
            self._audit_activation(requester, ws_id, request_id, "DENIED", "REQUEST_EXPIRED", mode_payload)
            return
        with self.state.exclusive():
            reason = None
            if not operator.active:
                reason = DenyReason.OPERATOR_INACTIVE
            else:
                status = self.state.status_of(ws_id)
                reason = {StationStatus.DISCONNECTED: DenyReason.WS_DISCONNECTED,
                          StationStatus.LEAK: DenyReason.WS_LEAK,
                          StationStatus.OUT_OF_SERVICE: DenyReason.WS_OUT_OF_SERVICE,
                          StationStatus.WATERING: DenyReason.WS_BUSY}.get(status)
                if (reason is DenyReason.WS_OUT_OF_SERVICE and station.admin_state is AdminState.ACTIVE
                        and self.state.weather_hold_of(ws_id) is not None):
                    reason = DenyReason.WEATHER_ALERT
            outgoing = []
            if reason is None:
                outgoing.extend([
                    self._outgoing(WS_COMMANDS, "START_IRRIGATION", mode_payload, f"start:{request_id}", ws_id=ws_id, operator_id=operator_id, request_id=request_id),
                    self._outgoing(OPERATOR_EVENTS, "ACTIVATION_AUTHORIZED", mode_payload, f"authorized:{request_id}", operator_id=operator_id, ws_id=ws_id, request_id=request_id, key=operator_id),
                ])
            denied_outgoing = [self._outgoing(OPERATOR_EVENTS, "ACTIVATION_DENIED", {"reason": (reason or DenyReason.WS_BUSY).value}, f"denied:{request_id}", operator_id=operator_id, ws_id=ws_id, request_id=request_id, key=operator_id)]
            record = self.db.record_irrigation_request(request_id, ws_id, operator_id, int(duration) if has_duration else None, reason, outgoing, denied_outgoing, float(target_volume) if has_target else None)
        self._audit_activation(requester, ws_id, request_id, record.status.value,
                               record.deny_reason.value if record.deny_reason else None, mode_payload)
        if record.status is IrrigationStatus.DENIED:
            self.flush_outbox()
            return
        self.flush_outbox()

    def _touch_operator(self, message: dict[str, Any]) -> None:
        operator_id = message.get("operator_id")
        if not isinstance(operator_id, str) or operator_id in {LOCAL_OPERATOR_ID, CENTRAL_OPERATOR_ID}:
            return
        ip = message.get("source_ip") if isinstance(message.get("source_ip"), str) else None
        try:
            self.db.touch_operator(operator_id, ip)
        except Exception:
            LOGGER.exception("Could not record when operator %s was last seen", operator_id)

    @staticmethod
    def _requester(message: dict[str, Any]) -> Actor:
        operator_id = message.get("operator_id")
        ip = message.get("source_ip") if isinstance(message.get("source_ip"), str) else None
        if operator_id == LOCAL_OPERATOR_ID:
            return Actor("WS", f"{message.get('ws_id')} (local menu)", ip)
        if operator_id == CENTRAL_OPERATOR_ID:
            return Actor("ADMIN", CENTRAL_OPERATOR_ID, ip)
        return Actor("FO", operator_id if isinstance(operator_id, str) else None, ip)

    def _audit_activation(self, requester: Actor, ws_id: str, request_id: str, decision: str,
                          reason: str | None, mode: dict[str, Any]) -> None:
        self.db.audit.record(audit.IRRIGATION, "IRRIGATION_REQUESTED",
                             "SUCCESS" if decision == "AUTHORIZED" else "FAILURE", actor=requester, ws_id=ws_id,
                             request_id=request_id, decision=decision, reason=reason, **mode)

    def handle_engine_bytes(self, raw: bytes) -> bool:
        try:
            message = self._open(WS_EVENTS, raw)
            if message is None:
                return True
            self._dispatch_engine(message); return True
        except MessageValidationError as exc:
            LOGGER.warning("Discarding malformed Engine event: %s", exc); return True

    def _dispatch_engine(self, message: dict[str, Any]) -> None:
        feed().record("IN", f"WM_WS_E {message.get('ws_id', '')}".strip(), message["event_type"],
                      ws_id=message.get("ws_id"), request_id=message.get("request_id"),
                      detail=describe(message["payload"]))
        self.handle_engine_event(message)

    def handle_engine_event(self, message: dict[str, Any]) -> None:
        event_type = message.get("event_type")
        self._require(message, "ws_id", "request_id")
        request_id, ws_id, payload = message["request_id"], message["ws_id"], message["payload"]
        record = self.db.get_irrigation(request_id)
        if record is None or record.ws_id != ws_id:
            operator_id = message.get("operator_id")
            if (record is None and event_type == "IRRIGATION_COMPLETED" and isinstance(operator_id, str)
                    and operator_id and operator_id not in RESERVED_OPERATOR_IDS):
                LOGGER.warning("Relaying final summary of unknown request %s to %s", request_id, operator_id)
                feed().record("LOCAL", f"WM_FO {operator_id}", "COMPLETION_RELAYED", ws_id=ws_id,
                              request_id=request_id, detail="no Central record; Engine summary forwarded to the operator")
                self.db.add_outgoing(*self._outgoing(OPERATOR_EVENTS, "IRRIGATION_COMPLETED", payload,
                                                     f"completed:{request_id}", operator_id=operator_id,
                                                     ws_id=ws_id, request_id=request_id, key=operator_id))
                self.flush_outbox()
                return
            LOGGER.warning("Ignoring event for unknown/mismatched request %s", request_id); return
        engine = Actor("WS", ws_id, message.get("source_ip") if isinstance(message.get("source_ip"), str) else None)
        if event_type == "IRRIGATION_STARTED":
            if record.status is IrrigationStatus.AUTHORIZED:
                self.db.audit.record(audit.IRRIGATION, "IRRIGATION_STARTED", "INFO", actor=engine, ws_id=ws_id,
                                     request_id=request_id, operator_id=record.operator_id)
            outgoing = [self._outgoing(OPERATOR_EVENTS, "IRRIGATION_STARTED", {}, f"started:{request_id}", operator_id=record.operator_id, ws_id=ws_id, request_id=request_id, key=record.operator_id)] if record.operator_id else []
            self.db.mark_irrigation_started(request_id, message["timestamp"], outgoing)
            self.flush_outbox()
        elif event_type == "IRRIGATION_TELEMETRY":
            self._telemetry(record, message)
        elif event_type == "IRRIGATION_COMPLETED":
            reason = {"TIME_LIMIT": EndReason.DURATION, "TARGET_VOLUME": EndReason.TARGET_VOLUME, "MANUAL_STOP": EndReason.MANUAL,
                      "CENTRAL_STOP": EndReason.MANUAL, "STATION_BLOCKED": EndReason.BLOCKED,
                      "LEAK_DETECTED": EndReason.LEAK, "ENGINE_FAULT": EndReason.LEAK,
                      "MONITOR_DISCONNECTED": EndReason.DISCONNECTED}.get(payload.get("end_reason"))
            if reason is None: raise MessageValidationError("invalid completion end_reason")
            duration, volume = self._number(payload, "duration_seconds"), self._number(payload, "accumulated_volume_liters")
            outgoing = [self._outgoing(OPERATOR_EVENTS, "IRRIGATION_COMPLETED", payload, f"completed:{request_id}", operator_id=record.operator_id, ws_id=ws_id, request_id=request_id, key=record.operator_id)] if record.operator_id else []
            changed = self.db.end_irrigation(request_id, reason, duration_s=duration, total_volume_l=volume, ended_at=message["timestamp"], outgoing=outgoing)
            if changed or record.status is not IrrigationStatus.ENDED:
                self.db.audit.record(audit.IRRIGATION, "IRRIGATION_COMPLETED",
                                     "ALERT" if reason is EndReason.LEAK else "INFO", actor=engine, ws_id=ws_id,
                                     request_id=request_id, operator_id=record.operator_id,
                                     end_reason=payload.get("end_reason"), duration_seconds=duration,
                                     volume_liters=volume)
            if changed:
                self.state.update_telemetry(ws_id, 0.0, volume)
            else:
                self.db.add_terminal_measurements(
                    request_id, duration_s=duration, total_volume_l=volume, ended_at=message["timestamp"]
                )
                self.state.update_telemetry(ws_id, 0.0, volume)
                for row in outgoing:
                    self.db.add_outgoing(*row)
            self.flush_outbox()
        elif event_type == "COMMAND_REJECTED":
            reason = {"ENGINE_BLOCKED": DenyReason.ENGINE_BLOCKED,
                      "ENGINE_FAILED": DenyReason.ENGINE_FAILED,
                      "MONITOR_UNAVAILABLE": DenyReason.MONITOR_UNAVAILABLE,
                      "ENGINE_BUSY": DenyReason.WS_BUSY,
                      "COMMAND_EXPIRED": DenyReason.ENGINE_FAILED,
                      "WEATHER_ALERT": DenyReason.WEATHER_ALERT}.get(payload.get("reason"))
            if payload.get("reason") not in COMMAND_REJECTION_REASONS or reason is None:
                raise MessageValidationError("invalid command rejection reason")
            outgoing = [self._outgoing(OPERATOR_EVENTS, "COMMAND_REJECTED", payload, f"rejected:{request_id}", operator_id=record.operator_id, ws_id=ws_id, request_id=request_id, key=record.operator_id)] if record.operator_id else []
            self.db.reject_authorized_irrigation(request_id, reason, outgoing)
            self.db.audit.record(audit.IRRIGATION, "COMMAND_REJECTED", "FAILURE", actor=engine, ws_id=ws_id,
                                 request_id=request_id, reason=payload.get("reason"))
            self.flush_outbox()
        else: raise MessageValidationError("unsupported Engine event_type")

    def expire_stale_authorizations(self, now: datetime | None = None) -> int:
        def notify(record: IrrigationRecord) -> list[tuple[str, str, str | None, dict[str, Any]]]:
            LOGGER.warning("START for request %s on %s timed out; request denied", record.request_id, record.ws_id)
            if not record.operator_id:
                return []
            return [self._outgoing(OPERATOR_EVENTS, "COMMAND_REJECTED", {"reason": "START_TIMEOUT"},
                                   f"rejected:{record.request_id}", operator_id=record.operator_id,
                                   ws_id=record.ws_id, request_id=record.request_id, key=record.operator_id)]
        expired = self.db.expire_stale_authorizations(
            self.AUTHORIZATION_TIMEOUT_SECONDS, now or datetime.now(timezone.utc), notify)
        if expired:
            self.flush_outbox()
        return len(expired)

    DELIVERED_RETENTION = timedelta(hours=24)

    def prune_outbox(self, now: datetime | None = None) -> int:
        cutoff = (now or datetime.now(timezone.utc)) - self.DELIVERED_RETENTION
        return self.db.prune_delivered(cutoff.replace(microsecond=0).isoformat().replace("+00:00", "Z"))

    def _telemetry(self, record: Any, message: dict[str, Any]) -> None:
        p, seq = message["payload"], message["payload"].get("sequence")
        if not isinstance(seq, int) or seq < 0: raise MessageValidationError("telemetry sequence invalid")
        values = LatestTelemetry(message["request_id"], seq, self._number(p, "flow_rate_lpm"), self._number(p, "accumulated_volume_liters"), self._number(p, "duration_seconds"))
        old = self.latest_telemetry.get(record.ws_id)
        if record.status is IrrigationStatus.WATERING and (old is None or old.request_id != values.request_id or seq > old.sequence):
            self.latest_telemetry[record.ws_id] = values
            self.state.update_telemetry(record.ws_id, values.flow_rate_lpm, values.accumulated_volume_liters)
            if record.operator_id:
                progress = self._outgoing(OPERATOR_EVENTS, "IRRIGATION_PROGRESS", p,
                                          f"IRRIGATION_PROGRESS:{record.request_id}:{seq}",
                                          operator_id=record.operator_id, ws_id=record.ws_id,
                                          request_id=record.request_id, key=record.operator_id)
                if self.publisher.publish_nowait(OPERATOR_EVENTS, progress[3], key=record.operator_id):
                    self._record_out(OPERATOR_EVENTS, progress[3])

    def start_irrigation(self, ws_id: str, duration_seconds: int | None, operator_id: str,
                         target_volume_liters: float | None = None, *, request_id: str | None = None) -> str:
        request_id = request_id or str(uuid4())
        payload = ({"duration_seconds": duration_seconds} if duration_seconds is not None else
                   {"target_volume_liters": target_volume_liters} if target_volume_liters is not None else {})
        message = envelope("ACTIVATION_REQUEST", payload,
                           ws_id=ws_id, operator_id=operator_id, request_id=request_id)
        feed().record("LOCAL", "CENTRAL controls", "ACTIVATION_REQUEST", ws_id=ws_id,
                      request_id=request_id, detail=describe(payload))
        self.handle_activation(message)
        return request_id

    def sync_weather_holds(self) -> list[tuple[str, str]]:
        sent: list[tuple[str, str]] = []
        connected = self.state.connected_ws_ids()
        alerts = self.db.weather_alerts()
        with self._weather_lock:
            for ws_id in list(self._weather_sent):
                if ws_id not in connected:
                    del self._weather_sent[ws_id]
            for station in self.db.list_stations(registered_only=True):
                if station.ws_id not in connected:
                    continue
                alert = self.state.weather_alert_for(station.location, alerts)
                desired = alert.location_key if alert else None
                if station.ws_id in self._weather_sent and self._weather_sent[station.ws_id] == desired:
                    continue
                event_type = "WEATHER_HOLD" if alert else "WEATHER_RELEASE"
                payload: dict[str, Any] = ({"location": alert.location, "reason": alert.reason} if alert
                                           else {"location": station.location})
                self._weather_sent[station.ws_id] = desired
                self.db.add_outgoing(*self._outgoing(WS_COMMANDS, event_type, payload,
                                                     f"weather:{station.ws_id}:{uuid4()}", ws_id=station.ws_id))
                sent.append((station.ws_id, event_type))
                if alert is not None:
                    LOGGER.warning("WEATHER_HOLD sent to %s (%s: %s)", station.ws_id, alert.location, alert.reason)
                else:
                    LOGGER.info("WEATHER_RELEASE sent to %s", station.ws_id)
        if sent:
            self.flush_outbox()
        return sent

    def issue_station_command(self, event_type: str, ws_id: str, *, request_id: str | None = None,
                              command_id: str | None = None) -> bool:
        if event_type not in {"START_IRRIGATION", "BLOCK_WS", "ACTIVATE_WS", "STOP_IRRIGATION"}: raise ValueError("unsupported command")
        if self.db.get_station(ws_id) is None: return False
        message = envelope(event_type, {}, ws_id=ws_id, request_id=request_id)
        message_id = str(uuid5(NAMESPACE_URL, f"wm-admin-command:{command_id}")) if command_id else str(uuid4())
        message["message_id"] = message_id
        outgoing = (message_id, WS_COMMANDS, ws_id, message)
        if event_type == "BLOCK_WS":
            if not self.state.block_station(ws_id, [outgoing]).ok: return False
        elif event_type == "ACTIVATE_WS":
            if not self.state.activate_station(ws_id, [outgoing]).ok: return False
        else:
            self.db.add_outgoing(*outgoing)
        self.flush_outbox()
        return True

    def _notify(self, operator_id: str | None, request_id: str, ws_id: str, event_type: str, payload: dict[str, Any]) -> None:
        LOGGER.info("%s ws=%s request=%s payload=%s", event_type, ws_id, request_id, payload)
        if operator_id:
            detail = payload.get("sequence", "")
            row = self._outgoing(OPERATOR_EVENTS, event_type, payload, f"{event_type}:{request_id}:{detail}", operator_id=operator_id, ws_id=ws_id, request_id=request_id, key=operator_id)
            self.db.add_outgoing(*row)
            self.flush_outbox()

    @staticmethod
    def _message_age_seconds(message: dict[str, Any]) -> float | None:
        try:
            sent = datetime.fromisoformat(str(message["timestamp"]).replace("Z", "+00:00"))
        except (KeyError, ValueError):
            return None
        if sent.tzinfo is None:
            sent = sent.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - sent).total_seconds()

    @staticmethod
    def _require(message: dict[str, Any], *fields: str) -> None:
        for field in fields:
            if not isinstance(message.get(field), str) or not message[field]: raise MessageValidationError(f"missing {field}")
    @staticmethod
    def _number(payload: dict[str, Any], name: str) -> float:
        value = payload.get(name)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0: raise MessageValidationError(f"invalid {name}")
        return float(value)
