from __future__ import annotations

from common import messages

import logging
import threading
import time
from dataclasses import asdict
from datetime import datetime, timezone
from http import HTTPStatus
from typing import Any

from common.web_console import ApiError, ApiRequest

LOGGER = logging.getLogger(__name__)

LOCAL_REQUEST_TIMEOUT_SECONDS = 100.0
WATCH_INTERVAL_SECONDS = 0.5
FINISHED_ENGINE_OUTCOMES = frozenset({"FINAL_PENDING", "COMPLETED", "REJECTED"})
TERMINAL_OPERATOR_STATUSES = frozenset({"DENIED", "REJECTED", "COMPLETED", "STOPPED", "INTERRUPTED"})


class ControlRefused(Exception):
    pass

class StationControls:
    def __init__(self, engine: Any, local_operator: Any | None = None, kafka_service: Any | None = None) -> None:
        self.engine = engine
        self.local_operator = local_operator
        self.kafka_service = kafka_service
        self._lock = threading.Lock()
        self._local_request: str | None = None
        self._local_sent_at: float | None = None
        self._local_sent_wall: str | None = None

    @property
    def local_enabled(self) -> bool:
        return self.local_operator is not None and self.kafka_service is not None and bool(self.engine.config.ws_id)

    @property
    def local_request(self) -> str | None:
        self._resolve_local()
        with self._lock:
            return self._local_request

    def _active_request_id(self) -> str | None:
        return self.kafka_service.active_request_id if self.kafka_service is not None else None

    def _local_request_finished(self, request_id: str, sent_at: float) -> str | None:
        if self._active_request_id() == request_id:
            return None
        outcome_of = getattr(self.kafka_service, "request_outcome", None)
        outcome = outcome_of(request_id) if callable(outcome_of) else None
        if outcome in FINISHED_ENGINE_OUTCOMES:
            return f"Engine reports {outcome}"
        tracked_of = getattr(self.local_operator, "tracked_request", None)
        tracked = tracked_of(request_id) if callable(tracked_of) else None
        if tracked is not None and tracked.get("status") in TERMINAL_OPERATOR_STATUSES:
            return f"WM_Central answered {tracked['status']}"
        if outcome is None and time.monotonic() - sent_at > LOCAL_REQUEST_TIMEOUT_SECONDS:
            mark = getattr(self.local_operator, "mark_no_result", None)
            if callable(mark):
                mark(request_id)
            return f"no START from WM_Central within {LOCAL_REQUEST_TIMEOUT_SECONDS:g} s"
        return None

    def _resolve_local(self) -> None:
        with self._lock:
            request_id, sent_at = self._local_request, self._local_sent_at
        if request_id is None or sent_at is None:
            return
        reason = self._local_request_finished(request_id, sent_at)
        if reason is None:
            return
        with self._lock:
            if self._local_request != request_id:
                return
            self._local_request = self._local_sent_at = self._local_sent_wall = None
        LOGGER.info("Local request %s closed (%s); manual starts accepted again", request_id, reason)
        if self.kafka_service is not None:
            self.kafka_service.clear_local_stop(request_id)
        release = getattr(self.local_operator, "wait_for_result", None)
        if callable(release):
            release(request_id, 0) 

    def _pending_local_request(self) -> str | None:
        request_id = self.local_request
        return request_id if request_id is not None and request_id != self._active_request_id() else None

    def start_manual(self) -> str:
        if not self.local_enabled:
            raise ControlRefused("Local menu is not configured.")
        self._resolve_local()
        if not self.engine.monitor_available:
            raise ControlRefused("Faulty: WM_WS_M (Monitor) disconnected. No watering is accepted, not even manually.")
        if not self.engine.central_reachable:
            raise ControlRefused(f"{messages.CENTRAL_UNREACHABLE} New irrigations are refused until it is back.")
        with self._lock:
            if self._local_request is not None:
                raise ControlRefused("A manual request is already waiting for WM_Central.")
        if self._active_request_id() is not None or self.engine.irrigation.state.value != "IDLE":
            raise ControlRefused("An irrigation is already running on this station.")
        request_id = self.local_operator.request_irrigation(self.engine.config.ws_id)
        with self._lock:
            self._local_request = request_id
            self._local_sent_at = time.monotonic()
            self._local_sent_wall = _utc_now()
        threading.Thread(target=self._watch, args=(request_id,),
                         name=f"wm-local-request-{self.engine.config.ws_id}", daemon=True).start()
        return request_id

    def _watch(self, request_id: str) -> None:
        while True:
            try:
                self._resolve_local()
            except Exception:
                LOGGER.exception("Could not check local request %s", request_id)
            with self._lock:
                if self._local_request != request_id:
                    return
            time.sleep(WATCH_INTERVAL_SECONDS)

    def stop(self) -> str:
        active = self._active_request_id()
        if active is not None and self.kafka_service.stop_local_irrigation(active):
            return "Irrigation stop requested."
        pending = self._pending_local_request() if self.local_operator is not None else None
        if pending is not None and self.kafka_service is not None and self.kafka_service.stop_local_irrigation(pending):
            return f"Stop queued: request {pending[:8]} is stopped as soon as WM_Central starts it."
        if self.engine.stop_irrigation():
            return "Irrigation stop requested."
        raise ControlRefused("There is no active irrigation to stop.")

    def simulate_failure(self) -> str:
        self.engine.simulate_failure()
        return "Simulated failure enabled: the Monitor will report KO to Central."

    def clear_failure(self) -> str:
        self.engine.clear_failure()
        return "Simulated failure cleared."


    def status(self) -> dict[str, Any]:
        engine, irrigation = self.engine, self.engine.irrigation
        telemetry = irrigation.telemetry[-1] if irrigation.telemetry else None
        active = self.kafka_service.active_request() if self.kafka_service is not None else None
        pending = self._pending_local_request()
        last = getattr(self.kafka_service, "last_completed", None) if self.kafka_service is not None else None
        return {
            "ws_id": engine.config.ws_id,
            "state": engine.state.value,
            "valve_open": bool(getattr(irrigation.valve, "is_open", False)),
            "failed": engine.failed,
            "blocked": engine.blocked,
            "weather_hold": getattr(engine, "weather_hold", None),
            "monitor": {"connected": engine.monitor_available,
                        "host": engine.config.monitor_host, "port": engine.config.monitor_port},
            "central": {"reachable": engine.central_reachable, "via": "WM_WS_M",
                        "down_since": getattr(engine, "central_down_since", None),
                        "outages": engine.outages_snapshot() if hasattr(engine, "outages_snapshot") else []},
            "kafka": {"connected": self.kafka_service is not None},
            "key": {"version": engine.keyring.version,
                    "changed_here": bool(getattr(engine.key_store, "tampered", False)),
                    "file": str(engine.key_store.path) if getattr(engine, "key_store", None) is not None else None},
            "unintelligible": (messages.UNINTELLIGIBLE_WITH_CENTRAL
                               if getattr(engine, "crypto_error", None) or getattr(engine, "central_crypto_error", None)
                               else None),
            "local_menu": {"enabled": self.local_enabled,
                           "pending_request": pending,
                           "pending_since": self._local_sent_wall if pending else None},
            "flow_rate_lpm": engine.config.flow_rate_lpm,
            "irrigation": active,
            "telemetry": asdict(telemetry) if telemetry is not None and irrigation.state.value == "WATERING" else None,
            "last_completed": last,
        }

    def routes(self) -> dict[tuple[str, str], Any]:
        def guarded(action):
            def route(_request: ApiRequest) -> dict[str, Any]:
                try:
                    return {"message": action()}
                except ControlRefused as exc:
                    raise ApiError(HTTPStatus.CONFLICT, str(exc)) from None
            return route

        def failure(request: ApiRequest) -> dict[str, Any]:
            active = (request.body or {}).get("active")
            if not isinstance(active, bool):
                raise ApiError(HTTPStatus.BAD_REQUEST, "active must be true or false")
            return {"message": self.simulate_failure() if active else self.clear_failure()}

        def start(_request: ApiRequest) -> dict[str, Any]:
            try:
                request_id = self.start_manual()
            except ControlRefused as exc:
                raise ApiError(HTTPStatus.CONFLICT, str(exc)) from None
            return {"message": "Manual irrigation requested from Central.", "request_id": request_id}

        return {
            ("GET", "/api/status"): lambda _request: self.status(),
            ("POST", "/api/failure"): failure,
            ("POST", "/api/irrigation/start"): start,
            ("POST", "/api/irrigation/stop"): guarded(self.stop),
            ("POST", "/api/key/toggle"): guarded(self.toggle_key),
        }

    def toggle_key(self) -> str:
        from .WM_WS_E import toggle_key
        return toggle_key(self.engine)


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
