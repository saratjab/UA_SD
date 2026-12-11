from __future__ import annotations

import logging
import math
import threading
import time
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from common.kafka_contract import (ACTIVATION_REQUESTS, CENTRAL_HEARTBEAT, IRRIGATION_STATUS_REQUEST,
                                   OPERATOR_EVENTS, MessageValidationError, decode, envelope)
from common.message_crypto import UndecryptableMessage, is_sealed, must_seal, parse_outer
from common.event_panel import describe, feed
from common.kafka_transport import KafkaPublisher, KafkaWorker

from .display import show_event

LOGGER = logging.getLogger(__name__)
TERMINAL_EVENTS = {"ACTIVATION_DENIED", "IRRIGATION_COMPLETED", "COMMAND_REJECTED"}
TRACKED_REQUESTS = 100
INTERRUPTED_END_REASONS = {"ENGINE_FAULT", "MONITOR_DISCONNECTED", "LEAK_DETECTED", "STATION_BLOCKED",
                           "CENTRAL_RESTART", "LEAK", "DISCONNECTED", "BLOCKED"}
STOPPED_END_REASONS = {"MANUAL_STOP", "CENTRAL_STOP", "MANUAL"}
UNRESOLVED_STATUSES = {"SUBMITTED", "AUTHORIZED", "WATERING", "NO_RESULT"}
CENTRAL_HEARTBEAT_TIMEOUT_SECONDS = 6.0
MAX_OUTAGE_HISTORY = 10
UNABLE_TO_CONNECT = "Unable to connect to WM_Central"


class CentralUnavailable(RuntimeError):
    pass


class _KeyNotYetAvailable(Exception):
    pass

def _age_seconds(timestamp: Any) -> float | None:
    try:
        sent = datetime.fromisoformat(str(timestamp).replace("Z", "+00:00"))
    except ValueError:
        return None
    if sent.tzinfo is None:
        sent = sent.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - sent).total_seconds()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class FieldOperator:
    def __init__(
        self,
        operator_id: str,
        publisher: KafkaPublisher,
        *,
        consumer_group_id: str | None = None,
        station_id: str | None = None,
        source_ip: str | None = None,
    ) -> None:
        self.operator_id = operator_id
        self.source_ip = source_ip
        self.publisher = publisher
        self._consumer_group_id = consumer_group_id or f"wm-field-operator-{operator_id}-v1"
        self.station_id = station_id
        self._lock = threading.RLock()
        self._pending: dict[str, threading.Event] = {}
        self._decisions: dict[str, threading.Event] = {}
        self._results: dict[str, dict[str, Any]] = {}
        self._station_discoveries: dict[str, tuple[threading.Event, dict[str, Any] | None]] = {}
        self._shown_terminal_request_ids: set[str] = set()
        self._tracked: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self.central_link: dict[str, Any] = {"ok": None, "checked_at": None, "error": None,
                                             "down_since": None, "outages": []}
        self.heartbeat_timeout = CENTRAL_HEARTBEAT_TIMEOUT_SECONDS
        self._created_monotonic = time.monotonic()
        self._central_up: bool | None = None
        self._central_last_beat: float | None = None
        self._central_started_at: str | None = None
        self._central_down_monotonic: float | None = None
        self._outages: list[dict[str, Any]] = []
        self._catch_up_logged = False

    def worker(self, bootstrap: str, consumer: Any | None = None) -> KafkaWorker:
        return KafkaWorker(bootstrap, self._consumer_group_id,
                           [OPERATOR_EVENTS], self.handle_bytes, consumer,
                           auto_offset_reset="latest",
                           group_instance_id=f"{self._consumer_group_id}-instance",
                           commit_asynchronously=True)


    @property
    def central_available(self) -> bool:
        with self._lock:
            return self._central_up is not False

    def start_central_watchdog(self, stop: threading.Event, interval: float = 1.0) -> threading.Thread:
        def run() -> None:
            while not stop.wait(interval):
                try:
                    self.check_central_liveness()
                except Exception:
                    LOGGER.exception("WM_Central liveness check failed")
        thread = threading.Thread(target=run, name="wm-fo-central-watchdog", daemon=True)
        thread.start()
        return thread

    def check_central_liveness(self, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        with self._lock:
            reference = self._central_last_beat if self._central_last_beat is not None else self._created_monotonic
            if self._central_up is False or now - reference <= self.heartbeat_timeout:
                return self._central_up is not False
            first_check = self._central_up is None
            self._central_up = False
            self._central_down_monotonic = reference if not first_check else now
            down_since = _now()
            in_flight = sum(1 for item in self._tracked.values() if item["status"] in UNRESOLVED_STATUSES)
            self.central_link = {**self.central_link, "ok": False, "checked_at": down_since,
                                 "error": UNABLE_TO_CONNECT, "down_since": down_since}
        detail = (f"{UNABLE_TO_CONNECT}: no heartbeat for {self.heartbeat_timeout:g} s. "
                  + (f"{in_flight} irrigation(s) in progress; their results will be shown when it is back. "
                     if in_flight else "")
                  + "New irrigation requests are refused until then")
        LOGGER.warning(detail)
        feed().record("LOCAL", "WM_Central", "CENTRAL_UNREACHABLE", detail=detail)
        print(detail + ".", flush=True)
        return False

    def _on_central_heartbeat(self, message: dict[str, Any]) -> None:
        age = _age_seconds(message.get("timestamp"))
        if age is None or age > self.heartbeat_timeout:
            if age is not None and not self._catch_up_logged:
                self._catch_up_logged = True
                LOGGER.info("Catching up on messages WM_Central sent while %s was offline (oldest heartbeat %.0f s "
                            "old); Central is shown as reachable once a live heartbeat arrives",
                            self.operator_id, age)
            return
        started_at = (message.get("payload") or {}).get("central_started_at")
        now = time.monotonic()
        with self._lock:
            was_down = self._central_up is False
            restarted = (isinstance(started_at, str) and self._central_started_at is not None
                         and started_at != self._central_started_at)
            if isinstance(started_at, str):
                self._central_started_at = started_at
            self._central_last_beat = now
            self._central_up = True
            outage = None
            if was_down:
                duration = now - (self._central_down_monotonic or now)
                outage = {"started_at": self.central_link.get("down_since"), "ended_at": _now(),
                          "duration_seconds": round(duration, 1)}
                self._outages = (self._outages + [outage])[-MAX_OUTAGE_HISTORY:]
            self.central_link = {"ok": True, "checked_at": _now(), "error": None, "down_since": None,
                                 "outages": list(reversed(self._outages))}
        if not (was_down or restarted):
            return
        if was_down:
            detail = f"WM_Central is back after {outage['duration_seconds']:.0f} s; checking requests that were in progress"
            event = "CENTRAL_REACHABLE"
        else:
            detail = "WM_Central was restarted; checking requests that were in progress"
            event = "CENTRAL_RESTARTED"
        LOGGER.info(detail)
        feed().record("LOCAL", "WM_Central", event, detail=detail)
        print(detail + ".", flush=True)
        self.resync_unresolved_requests()

    def resync_unresolved_requests(self) -> list[str]:
        with self._lock:
            pending = [(item["request_id"], item["ws_id"]) for item in self._tracked.values()
                       if item["status"] in UNRESOLVED_STATUSES]
        asked = []
        for request_id, ws_id in pending:
            message = envelope(IRRIGATION_STATUS_REQUEST, {"target_request_id": request_id},
                               ws_id=ws_id, operator_id=self.operator_id, request_id=str(uuid4()),
                               source_ip=self.source_ip)
            try:
                self.publisher.publish(ACTIVATION_REQUESTS, message, key=ws_id)
            except Exception as exc:
                LOGGER.warning("Could not ask WM_Central about request %s: %s", request_id, exc)
                continue
            feed().record("OUT", "WM_Central", IRRIGATION_STATUS_REQUEST, ws_id=ws_id, request_id=request_id,
                          detail="what happened while WM_Central was down?")
            asked.append(request_id)
        return asked

    def request_irrigation(self, ws_id: str, duration_seconds: int | None = None,
                           target_volume_liters: float | None = None,
                           origin: dict[str, Any] | None = None) -> str:
        if duration_seconds is not None and target_volume_liters is not None:
            raise ValueError("choose duration_seconds or target_volume_liters, not both")
        if duration_seconds is not None and (isinstance(duration_seconds, bool) or not isinstance(duration_seconds, int) or duration_seconds <= 0):
            raise ValueError("duration_seconds must be a positive whole number")
        if target_volume_liters is not None and (isinstance(target_volume_liters, bool) or not isinstance(target_volume_liters, (int, float)) or not math.isfinite(target_volume_liters) or target_volume_liters <= 0):
            raise ValueError("target_volume_liters must be positive")
        if not self.central_available:
            raise CentralUnavailable(f"{UNABLE_TO_CONNECT}; no new irrigation can be requested until it is back")
        request_id = str(uuid4())
        with self._lock:
            self._pending[request_id] = threading.Event()
            self._decisions[request_id] = threading.Event()
        payload = ({"duration_seconds": duration_seconds} if duration_seconds is not None else
                   {"target_volume_liters": float(target_volume_liters)} if target_volume_liters is not None else {})
        message = envelope("ACTIVATION_REQUEST", payload,
                           ws_id=ws_id, operator_id=self.operator_id, request_id=request_id,
                           source_ip=self.source_ip)
        try:
            self.publisher.publish(ACTIVATION_REQUESTS, message, key=ws_id)
        except Exception:
            with self._lock:
                self._pending.pop(request_id, None)
                self._decisions.pop(request_id, None)
            raise
        where = f" (file line {origin['line']})" if origin and origin.get("line") else ""
        feed().record("OUT", "WM_Central", "ACTIVATION_REQUEST", ws_id=ws_id, request_id=request_id,
                      detail=(describe(payload) or "manual mode") + where)
        self._track_submitted(request_id, ws_id, duration_seconds, target_volume_liters, origin)
        mode = (f"{duration_seconds} seconds" if duration_seconds is not None else
                f"{target_volume_liters:g} litres" if target_volume_liters is not None else "manual mode")
        print(f"[{ws_id}] Request {request_id} submitted ({mode}){where}.", flush=True)
        return request_id

    def request_available_stations(self, timeout: float = 10.0) -> list[dict[str, str]]:
        request_id = str(uuid4())
        completed = threading.Event()
        with self._lock:
            self._station_discoveries[request_id] = (completed, None)
        message = envelope("AVAILABLE_STATIONS_REQUEST", {},
                           operator_id=self.operator_id, request_id=request_id, source_ip=self.source_ip)
        try:
            self.publisher.publish(ACTIVATION_REQUESTS, message, key=self.operator_id)
            feed().record("OUT", "WM_Central", "AVAILABLE_STATIONS_REQUEST", request_id=request_id)
            if not completed.wait(timeout):
                self._central_seen(False, "Central did not answer in time")
                raise TimeoutError("Central did not return the available station list in time")
            with self._lock:
                response = self._station_discoveries[request_id][1]
            self._central_seen(True)
            if response is None:
                raise RuntimeError("Central returned an invalid station discovery response")
            error = response["payload"].get("error")
            if error:
                raise RuntimeError(f"Central could not list stations: {error}")
            stations = response["payload"].get("stations")
            if not isinstance(stations, list) or any(
                not isinstance(station, dict)
                or not isinstance(station.get("station_id"), str)
                or not isinstance(station.get("location"), str)
                for station in stations
            ):
                raise RuntimeError("Central returned an invalid station list")
            return stations
        finally:
            with self._lock:
                self._station_discoveries.pop(request_id, None)

    def wait_for_decision(self, request_id: str, timeout: float) -> bool:
        with self._lock:
            decided = self._decisions.get(request_id)
            completed = self._pending.get(request_id)
        if decided is None:
            return completed is None or completed.is_set()
        return decided.wait(timeout)

    def wait_for_result(self, request_id: str, timeout: float | None) -> bool:
        with self._lock:
            completed = self._pending.get(request_id)
        if completed is None:
            return False
        finished = completed.wait(timeout)
        with self._lock:
            self._pending.pop(request_id, None)
            self._decisions.pop(request_id, None)
            self._results.pop(request_id, None)
        if not finished:
            if timeout is None:
                print(f"Request {request_id} is still waiting for its final result.", flush=True)
            else:
                print(f"Request {request_id} is still in progress; no final result arrived within {timeout:g} seconds.", flush=True)
        return finished

    def handle_bytes(self, raw: bytes) -> bool:
        try:
            message = self._open(raw)
        except _KeyNotYetAvailable:
            return False 
        except MessageValidationError as exc:
            LOGGER.warning("Discarding malformed operator event: %s", exc)
            return True
        if message is None:
            return True
        event_type = message["event_type"]
        if event_type == CENTRAL_HEARTBEAT:
            self._on_central_heartbeat(message)
            return True
        if message.get("operator_id") != self.operator_id:
            return True
        request_id = message.get("request_id")
        if event_type == "AVAILABLE_STATIONS_RESPONSE":
            if not isinstance(request_id, str):
                return True
            with self._lock:
                discovery = self._station_discoveries.get(request_id)
                if discovery is not None:
                    self._station_discoveries[request_id] = (discovery[0], message)
                    discovery[0].set()
            if discovery is not None:
                feed().record("IN", "WM_Central", event_type, request_id=request_id,
                              detail=describe(message["payload"]))
            return True
        if self.station_id is not None and message.get("ws_id") != self.station_id:
            return True
        with self._lock:
            waiter = self._pending.get(request_id) if isinstance(request_id, str) else None
            is_terminal = isinstance(request_id, str) and event_type in TERMINAL_EVENTS
            if is_terminal and request_id in self._shown_terminal_request_ids:
                return True
            recoverable = is_terminal or bool((message.get("payload") or {}).get("resync"))
            if waiter is None and not recoverable:
                return True
            if is_terminal:
                self._shown_terminal_request_ids.add(request_id)
        if waiter is None and not recoverable:
            return True
        feed().record("IN", "WM_Central", event_type, ws_id=message.get("ws_id"), request_id=request_id,
                      detail=describe(message["payload"]))
        self._track_event(message)
        self._central_seen(True)
        if waiter is not None:
            with self._lock:
                decided = self._decisions.get(request_id)
            if decided is not None:
                decided.set()
        if waiter is not None and is_terminal:
            with self._lock:
                waiter = self._pending.get(request_id)
                if waiter is not None:
                    self._results[request_id] = message
                    waiter.set()
        try:
            show_event(message)
        except Exception:
            LOGGER.exception("Could not display %s for request %s", event_type, request_id)
        return True


    def _open(self, raw: bytes) -> dict[str, Any] | None:
        outer = parse_outer(raw)
        if not is_sealed(outer):
            cipher = getattr(self.publisher, "cipher", None)
            message = decode(outer)
            if cipher is not None and cipher.require and must_seal(OPERATOR_EVENTS, message):
                LOGGER.warning("SECURITY: rejected plaintext reply addressed to the station menu")
                return None
            return message
        cipher = getattr(self.publisher, "cipher", None)
        if cipher is None or self.station_id is None or outer.get("ws_id") != self.station_id:
            return None
        try:
            return cipher.open_bytes(OPERATOR_EVENTS, outer)
        except UndecryptableMessage as exc:
            have = getattr(getattr(cipher, "keyring", None), "version", None)
            if exc.reason == "unknown_key" and (have is None or (exc.key_version or 0) > have):
                LOGGER.info("Reply for the station menu sealed with key v%s but this station has %s; "
                            "waiting for the Monitor's key", exc.key_version, f"v{have}" if have else "no key")
                raise _KeyNotYetAvailable() from exc
            LOGGER.warning("SECURITY: rejected reply for the station menu: %s", exc)
            return None

    def _central_seen(self, ok: bool, error: str | None = None) -> None:
        with self._lock:
            if ok and self._central_up is False:
                return 
            self.central_link = {**self.central_link, "ok": ok, "checked_at": _now(), "error": error}

    def _track_submitted(self, request_id: str, ws_id: str, duration_seconds: int | None,
                         target_volume_liters: float | None,
                         origin: dict[str, Any] | None = None) -> None:
        with self._lock:
            now = _now()
            self._tracked[request_id] = {
                "request_id": request_id, "ws_id": ws_id, "status": "SUBMITTED",
                "duration_seconds": duration_seconds,
                "target_volume_liters": float(target_volume_liters) if target_volume_liters is not None else None,
                "submitted_at": now, "authorized_at": None, "started_at": None, "finished_at": None,
                "updated_at": now, "reason": None, "end_reason": None,
                "elapsed_seconds": None, "volume_liters": None, "flow_rate_lpm": None,
                "history": [{"event": "SUBMITTED", "time": now}],
                "origin": dict(origin) if origin else None,
            }
            while len(self._tracked) > TRACKED_REQUESTS:
                self._tracked.popitem(last=False)

    def _track_event(self, message: dict[str, Any]) -> None:
        request_id = message.get("request_id")
        if not isinstance(request_id, str):
            return
        event_type, payload = message["event_type"], message.get("payload") or {}
        with self._lock:
            item = self._tracked.get(request_id)
            if item is None:

                self._track_submitted(request_id, str(message.get("ws_id") or "?"), None, None)
                item = self._tracked[request_id]
                item["submitted_at"] = None
            now = _now()
            item["updated_at"] = now
            if event_type != "IRRIGATION_PROGRESS":
                item["history"].append({"event": event_type, "time": now})
            for source, target in (("duration_seconds", "elapsed_seconds"),
                                   ("accumulated_volume_liters", "volume_liters"),
                                   ("flow_rate_lpm", "flow_rate_lpm")):
                if isinstance(payload.get(source), (int, float)) and event_type in {"IRRIGATION_PROGRESS", "IRRIGATION_COMPLETED"}:
                    item[target] = payload[source]
            if event_type == "ACTIVATION_AUTHORIZED":
                item["status"], item["authorized_at"] = "AUTHORIZED", now
                if "duration_seconds" in payload:
                    item["duration_seconds"] = payload["duration_seconds"]
                if "target_volume_liters" in payload:
                    item["target_volume_liters"] = payload["target_volume_liters"]
            elif event_type == "ACTIVATION_DENIED":
                item["status"], item["reason"], item["finished_at"] = "DENIED", payload.get("reason"), now
            elif event_type == "ACTIVATION_STATUS":
                status = payload.get("status")
                if status == "DENIED":
                    item["status"], item["reason"] = "DENIED", payload.get("reason")
                elif status in {"AUTHORIZED", "WATERING"} and item["status"] in {"SUBMITTED", "AUTHORIZED", "NO_RESULT"}:
                    item["status"] = status
                    if status == "WATERING":
                        item["started_at"] = item["started_at"] or now
                elif status == "UNKNOWN":
                    item["status"], item["reason"] = "NO_RESULT", payload.get("reason") or "NO_RECORD"
                if isinstance(payload.get("accumulated_volume_liters"), (int, float)):
                    item["volume_liters"] = payload["accumulated_volume_liters"]
                if isinstance(payload.get("duration_seconds"), (int, float)):
                    item["elapsed_seconds"] = payload["duration_seconds"]
            elif event_type in {"IRRIGATION_STARTED", "IRRIGATION_PROGRESS"}:
                if item["status"] in {"SUBMITTED", "AUTHORIZED"}:
                    item["status"] = "WATERING"
                    item["started_at"] = item["started_at"] or now
            elif event_type == "IRRIGATION_COMPLETED":
                end_reason = payload.get("end_reason")
                item["status"] = ("INTERRUPTED" if end_reason in INTERRUPTED_END_REASONS else
                                  "STOPPED" if end_reason in STOPPED_END_REASONS else "COMPLETED")
                item["end_reason"], item["finished_at"] = end_reason, now
                if payload.get("resync"):
                    item["recovered"] = True
                if "target_volume_liters" in payload:
                    item["target_volume_liters"] = payload["target_volume_liters"]
            elif event_type == "COMMAND_REJECTED":
                item["status"], item["reason"], item["finished_at"] = "REJECTED", payload.get("reason"), now

    def mark_no_result(self, request_id: str) -> None:
        with self._lock:
            item = self._tracked.get(request_id)
            if item is not None and item["status"] in {"SUBMITTED", "AUTHORIZED", "WATERING"}:
                item["status"], item["updated_at"] = "NO_RESULT", _now()

    def tracked_request(self, request_id: str) -> dict[str, Any] | None:
        with self._lock:
            item = self._tracked.get(request_id)
            return {**item, "history": list(item["history"])} if item is not None else None

    def requests_snapshot(self) -> list[dict[str, Any]]:
        with self._lock:
            return [{**item, "history": list(item["history"])} for item in reversed(self._tracked.values())]
