from __future__ import annotations

import queue
from datetime import datetime, timezone
import logging
import socket
import threading
import time

from common import protocol
from common.event_panel import feed
from .central_client import CentralClient
from .config import MonitorConfig
from .ws_e_server import EngineServer


LOGGER = logging.getLogger(__name__)

CENTRAL_STILL_DOWN_LOG_INTERVAL = 15.0
MAX_OUTAGE_HISTORY = 10
UNABLE_TO_CONNECT = "Unable to connect to WM_Central"


class WateringStationMonitor:
    def __init__(
        self,
        config: MonitorConfig,
        central_client: CentralClient,
        engine_server: EngineServer,
    ) -> None:
        self.config = config
        self.central_client = central_client
        self.engine_server = engine_server
        self.sequence = 0
        self._fault_active = False
        self._fault_sync_needed = True
        self._last_health_connection_usable = False
        self._status_lock = threading.Lock()
        self._last_fault: tuple[str, str] | None = None
        # Central link bookkeeping, so every outage leaves a trace in the logs
        # and on the Monitor page even after Central is back.
        self._central_up: bool | None = None
        self._central_session = 0
        self._central_down_since: str | None = None
        self._central_down_monotonic: float | None = None
        self._central_down_reason = ""
        self._reconnect_attempts = 0
        self._last_still_down_log = 0.0
        self._outages: list[dict] = []
        self._status: dict = {
            "engine": {"connected": False, "since": None},
            "central": {"connected": None, "checked_at": None},
            "health": [],
        }

    def run(self) -> int:
        LOGGER.info("Starting WM_WS_M for WS ID %s", self.config.ws_id)
        try:
            if not self._ensure_central_registration():
                return 1

            self.engine_server.on_idle = self._ensure_central_registration
            self.engine_server.start()
            while True:
                try:
                    engine_socket = self.wait_for_engine_connection()
                except OSError as exc:
                    if self.engine_server.server_sock is None:
                        return 0
                    LOGGER.warning("Could not accept WM_WS_E connection: %s", exc)
                    continue
                try:
                    self.monitor_engine(engine_socket)
                finally:
                    try:
                        engine_socket.close()
                    except OSError:
                        pass
        except OSError as exc:
            LOGGER.error("WM_WS_M socket error: %s", exc)
            return 1
        finally:
            self.engine_server.close()
            self.central_client.close()

    def wait_for_engine_connection(self) -> socket.socket:
        result_queue: queue.Queue[socket.socket | BaseException] = queue.Queue(maxsize=1)

        def accept_engine() -> None:
            try:
                result_queue.put(self.engine_server.accept_engine())
            except BaseException as exc:
                result_queue.put(exc)

        thread = threading.Thread(target=accept_engine, name="wm-ws-e-accept")
        thread.start()
        LOGGER.info("Waiting for WM_WS_E connection")
        result = result_queue.get()
        thread.join()
        if isinstance(result, BaseException):
            raise result
        return result

    def monitor_engine(self, engine_socket: socket.socket) -> None:
        self._set_engine_connected(True)
        try:
            while True:
                self.sequence += 1
                self._last_fault = None
                ok = self.perform_health_check(engine_socket, self.sequence)
                self._record_health(self.sequence, ok)
                if not ok:
                    if not self._last_health_connection_usable:
                        return
                time.sleep(self.config.health_interval)
        finally:
            self._set_engine_connected(False)


    def _set_engine_connected(self, connected: bool) -> None:
        with self._status_lock:
            self._status["engine"] = {"connected": connected, "since": utc_timestamp()}

    def _record_central(self, connected: bool) -> None:
        with self._status_lock:
            self._status["central"] = {"connected": connected, "checked_at": utc_timestamp()}

    def _record_health(self, sequence: int, ok: bool) -> None:
        fault = self._last_fault
        entry = {"sequence": sequence, "ok": ok, "time": utc_timestamp(),
                 "fault": fault[0] if fault and not ok else None,
                 "detail": fault[1] if fault and not ok else None}
        with self._status_lock:
            self._status["health"] = (self._status["health"] + [entry])[-30:]

    def status(self) -> dict:
        with self._status_lock:
            snapshot = {key: (list(value) if isinstance(value, list) else dict(value))
                        for key, value in self._status.items()}
            snapshot["central"].update({
                "session": self._central_session,
                "down_since": self._central_down_since,
                "down_reason": self._central_down_reason or None,
                "reconnect_attempts": self._reconnect_attempts,
                "outages": [dict(item) for item in reversed(self._outages)],
            })
        last = snapshot["health"][-1] if snapshot["health"] else None
        return {
            "ws_id": self.config.ws_id,
            "location": self.config.location,
            "central_address": f"{self.config.central_host}:{self.config.central_port}",
            "engine_port": self.config.engine_port,
            "health_interval": self.config.health_interval,
            "health_timeout": self.config.health_timeout,
            "engine": snapshot["engine"],
            "central": snapshot["central"],
            "fault_active": self._fault_active,
            "last_health": last,
            "health": snapshot["health"],
        }

    def perform_health_check(self, engine_socket: socket.socket, sequence: int) -> bool:
        central_connected = self._ensure_central_registration()
        self._last_health_connection_usable = False
        message = protocol.health_check_message(self.config.ws_id, sequence, central_connected,
                                                central_session=self._central_session,
                                                central_down_since=self._central_down_since)
        try:
            protocol.send_message(engine_socket, message)
            engine_socket.settimeout(self.config.health_timeout)
            response = protocol.receive_message(engine_socket)
        except socket.timeout:
            LOGGER.error("WM_WS_E health-check timeout")
            self.activate_fault("timeout", "No health-check response received")
            return False
        except (protocol.ConnectionClosedError, ConnectionResetError, BrokenPipeError, OSError):
            LOGGER.error("WM_WS_E connection lost")
            self.activate_fault("connection_lost", "TCP connection to WM_WS_E was closed")
            return False
        except protocol.ProtocolError as exc:
            LOGGER.error("Malformed health response from WM_WS_E: %s", exc)
            self.activate_fault("malformed_response", str(exc))
            return False

        response_type = response.get("type")
        response_sequence = response.get("sequence")
        if response_sequence != sequence:
            LOGGER.error("WM_WS_E returned unexpected health sequence: %s", response)
            self.activate_fault("malformed_response", "Unexpected health-check sequence")
            return False

        if response_type == protocol.HEALTH_OK:
            self._last_health_connection_usable = True
            self.resolve_fault_if_needed()
            return True

        if response_type == protocol.HEALTH_KO:
            self._last_health_connection_usable = True
            reason = str(response.get("reason", "WM_WS_E returned KO"))
            LOGGER.error("WM_WS_E reported KO: %s", reason)
            self.activate_fault("health_ko", reason)
            return False

        LOGGER.error("WM_WS_E returned unexpected health response: %s", response)
        self.activate_fault("malformed_response", "Unexpected health-check response")
        return False

    def activate_fault(self, fault: str, details: str) -> bool:
        self._last_fault = (fault, details)
        if self._fault_active:
            return True
        feed().record("LOCAL", "WM_WS_E", f"ENGINE_{fault.upper()}", ws_id=self.config.ws_id, detail=details)
        reported = self.report_fault(fault, details)
        if reported:
            self._fault_active = True
        return reported

    def resolve_fault_if_needed(self) -> bool:
        if not self._fault_active and not self._fault_sync_needed:
            return True

        try:
            resolved = self.central_client.report_fault_resolved(utc_timestamp())
        except (OSError, protocol.ProtocolError) as exc:
            LOGGER.error(
                "Failed to notify WM_Central that WM_WS_E recovered: %s",
                exc,
            )
            return False

        if resolved:
            self._fault_active = False
            self._fault_sync_needed = False
            feed().record("LOCAL", "WM_WS_E", "ENGINE_HEALTHY", ws_id=self.config.ws_id)

        return resolved

    def report_fault(self, fault: str, details: str) -> bool:
        try:
            return self.central_client.report_fault(fault, details, utc_timestamp())
        except (OSError, protocol.ProtocolError) as exc:
            LOGGER.error("Failed to notify WM_Central about fault %s: %s", fault, exc)
            return False

    def _ensure_central_registration(self) -> bool:
        """Keep one registration per live Central session and reconnect if lost.

        Called every health-check interval. Each call sends a heartbeat (life
        message) on the live session; if it fails the Monitor reconnects and
        registers again. Every change of the link is written to the event log.
        """
        connected, lost_reason = self._check_central_registration()
        self._note_central_link(connected, lost_reason)
        self._record_central(connected)
        return connected

    def _check_central_registration(self) -> tuple[bool, str | None]:
        """Return (connected now, why the previous session died - if it did)."""
        lost_reason: str | None = None
        try:
            if self.central_client.heartbeat():
                return True, None
        except RuntimeError:
            pass  # no session yet (first start, or the last reconnect failed)
        except (OSError, protocol.ProtocolError) as exc:
            lost_reason = str(exc) or exc.__class__.__name__
            LOGGER.warning("%s: session lost (%s); reconnecting", UNABLE_TO_CONNECT, lost_reason)

        self.central_client.close()
        try:
            self.central_client.connect()
            if self.central_client.register():
                self._central_session += 1
                return True, lost_reason
            reason = "registration rejected by WM_Central"
        except (OSError, protocol.ProtocolError, RuntimeError) as exc:
            reason = str(exc) or exc.__class__.__name__
            self.central_client.close()
        LOGGER.debug("Could not reconnect to WM_Central: %s", reason)
        return False, lost_reason or reason

    def _note_central_link(self, connected: bool, lost_reason: str | None) -> None:
        """Log transitions of the Central link: lost, still down, reconnected."""
        now_monotonic = time.monotonic()
        was_up = self._central_up
        if lost_reason is not None and self._central_down_since is None and (was_up or not connected):
            # Up -> down (or Central unreachable from the very first attempt).
            self._central_down_since = utc_timestamp()
            self._central_down_monotonic = now_monotonic
            self._central_down_reason = lost_reason
            self._reconnect_attempts = 0
            self._last_still_down_log = now_monotonic
            event = "CENTRAL_CONNECTION_LOST" if was_up else "CENTRAL_UNREACHABLE"
            detail = (f"{UNABLE_TO_CONNECT}: {lost_reason}. A running irrigation continues until it ends; "
                      "new waterings are refused until Central is back")
            LOGGER.error("%s (%s)", UNABLE_TO_CONNECT, lost_reason)
            feed().record("LOCAL", "WM_Central", event, ws_id=self.config.ws_id, detail=detail)

        if connected:
            if self._central_down_since is not None:
                self._finish_outage(now_monotonic)
            self._central_up = True
            return

        self._central_up = False
        self._reconnect_attempts += 1
        if (self._central_down_monotonic is not None
                and now_monotonic - self._last_still_down_log >= CENTRAL_STILL_DOWN_LOG_INTERVAL):
            self._last_still_down_log = now_monotonic
            down_for = now_monotonic - self._central_down_monotonic
            LOGGER.warning("%s for %.0f s (%d reconnect attempts)", UNABLE_TO_CONNECT, down_for,
                           self._reconnect_attempts)
            feed().record("LOCAL", "WM_Central", "CENTRAL_STILL_UNREACHABLE", ws_id=self.config.ws_id,
                          detail=f"{UNABLE_TO_CONNECT} for {down_for:.0f} s, "
                                 f"{self._reconnect_attempts} reconnect attempts")

    def _finish_outage(self, now_monotonic: float) -> None:
        started = self._central_down_since
        duration = now_monotonic - (self._central_down_monotonic or now_monotonic)
        ended = utc_timestamp()
        outage = {"started_at": started, "ended_at": ended, "duration_seconds": round(duration, 1),
                  "reason": self._central_down_reason, "reconnect_attempts": self._reconnect_attempts}
        with self._status_lock:
            self._outages = (self._outages + [outage])[-MAX_OUTAGE_HISTORY:]
        LOGGER.info("WM_Central reachable again after %.1f s outage (%s - %s); WS %s registered again",
                    duration, started, ended, self.config.ws_id)
        feed().record("LOCAL", "WM_Central", "CENTRAL_RECONNECTED", ws_id=self.config.ws_id,
                      detail=f"WM_Central back after {duration:.0f} s outage "
                             f"(lost {_clock(started)}, back {_clock(ended)}); station registered again")
        self._central_down_since = None
        self._central_down_monotonic = None
        self._central_down_reason = ""
        self._reconnect_attempts = 0


def _clock(timestamp: str | None) -> str:
    """HH:MM:SS UTC part of an ISO timestamp, for one-line log details."""
    if not timestamp or "T" not in timestamp:
        return timestamp or "?"
    return timestamp.split("T", 1)[1].rstrip("Z") + " UTC"


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
