from __future__ import annotations

from common import messages

import logging
import socket
import threading
import time
from datetime import datetime, timezone
from typing import Any

from common import protocol
from common.event_panel import feed
from common.message_crypto import SingleStationKeyring
from common.security import b64d

from .config import EngineConfig
from .flow_meter import FlowMeter
from .irrigation import IrrigationController, IrrigationRequest, IrrigationState
from .valve import SolenoidValve


LOGGER = logging.getLogger(__name__)

UNABLE_TO_CONNECT = "Unable to connect to WM_Central"
MAX_OUTAGE_HISTORY = 10


class WateringStationEngine:
    def __init__(
        self,
        config: EngineConfig,
        irrigation_controller: IrrigationController | None = None,
    ) -> None:
        self.config = config
        self.irrigation = irrigation_controller or IrrigationController(
            ws_id=config.ws_id or "",
            valve=SolenoidValve(),
            flow_meter=FlowMeter(config.flow_rate_lpm),
            telemetry_interval=config.telemetry_interval,
        )
        self.failed = False
        self.blocked = False
        self.weather_hold: str | None = None
        self.central_reachable = True
        self.central_session: int | None = None
        self.central_down_since: str | None = None
        self._central_down_monotonic: float | None = None
        self.central_outages: list[dict[str, object]] = []
        self._outage_lock = threading.Lock()
        self.keyring = SingleStationKeyring(lambda: self.config.ws_id)
        self.key_store: Any = None          
        self.crypto_error: str | None = None 
        self.central_crypto_error: str | None = None 
        self.monitor_socket: socket.socket | None = None
        self._monitor_ready = threading.Event()
        self._stop_event = threading.Event()

    @property
    def state(self) -> IrrigationState:
        if self.failed:
            return IrrigationState.FAILED
        return self.irrigation.state

    @property
    def monitor_available(self) -> bool:
        return self._monitor_ready.is_set()

    def wait_until_monitor_ready(self, timeout: float | None = None) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        while not self._stop_event.is_set():
            remaining = 0.2 if deadline is None else min(0.2, deadline - time.monotonic())
            if remaining <= 0:
                return self._monitor_ready.is_set()
            if self._monitor_ready.wait(remaining):
                return True
        return False

    def connect_to_monitor(self) -> None:
        LOGGER.info("Connecting to WM_WS_M at %s:%s", self.config.monitor_host, self.config.monitor_port)
        self.monitor_socket = socket.create_connection(
            (self.config.monitor_host, self.config.monitor_port),
            timeout=self.config.socket_timeout,
        )
        self.monitor_socket.settimeout(self.config.socket_timeout)
        LOGGER.info("Connected to WM_WS_M")

    def close(self) -> None:
        self._stop_event.set()
        self._monitor_ready.clear()
        self.irrigation.emergency_stop(reason="engine_error")
        if self.monitor_socket is not None:
            self.monitor_socket.close()
            self.monitor_socket = None

    def send_hello(self, sock: socket.socket | None = None) -> bool:
        conn = sock or self._require_monitor_socket()
        LOGGER.info("HELLO_WS_E sent")
        hello: dict[str, object] = {"type": protocol.HELLO_WS_E, "component": "WM_WS_E"}
        if self.config.ws_id is not None:
            hello["ws_id"] = self.config.ws_id
        protocol.send_message(conn, hello)
        response = protocol.receive_message(conn)
        assigned_ws_id = response.get("ws_id")
        if response.get("type") == protocol.HELLO_ACK and isinstance(assigned_ws_id, str):
            if self.config.ws_id is not None and assigned_ws_id != self.config.ws_id:
                LOGGER.error("WM_WS_M assigned a different WS ID: %s", response)
                return False
            self.config = EngineConfig(**{**self.config.__dict__, "ws_id": assigned_ws_id})
            self.irrigation.ws_id = assigned_ws_id
            self.central_reachable = True
            self._monitor_ready.set()
            LOGGER.info("HELLO_ACK received")
            feed().record("IN", "WM_WS_M", "HELLO_ACK", ws_id=assigned_ws_id, detail="Engine accepted by Monitor")
            return True
        LOGGER.error("WM_WS_M rejected Engine connection: %s", response)
        return False

    def run(self) -> int:
        LOGGER.info("WM_WS_E started")
        retry_delay = min(self.config.reconnect_initial_delay, self.config.reconnect_max_delay)
        while not self._stop_event.is_set():
            try:
                self.connect_to_monitor()
                if self.send_hello():
                    retry_delay = min(self.config.reconnect_initial_delay, self.config.reconnect_max_delay)
                    self.handle_monitor_messages()
                self._disconnect_monitor()
            except (OSError, protocol.ProtocolError) as exc:
                LOGGER.error("WM_WS_E communication error: %s", exc)
                self._disconnect_monitor()
            if not self._stop_event.is_set():
                self._stop_event.wait(retry_delay)
                retry_delay = min(retry_delay * 2, self.config.reconnect_max_delay)
        return 0

    def handle_monitor_messages(self) -> None:
        conn = self._require_monitor_socket()
        while not self._stop_event.is_set():
            try:
                message = protocol.receive_message(conn)
                response = self.handle_monitor_message(message)
                if response is not None:
                    protocol.send_message(conn, response)
            except socket.timeout:
                continue
            except protocol.ConnectionClosedError:
                LOGGER.error("Monitor disconnected")
                self._monitor_lost("Monitor closed the connection")
                return
            except protocol.ProtocolError as exc:
                LOGGER.error("Invalid protocol message from Monitor: %s", exc)
                self._monitor_lost(f"invalid frame: {exc}")
                return
            except OSError as exc:
                LOGGER.error("Monitor connection error: %s", exc)
                self._monitor_lost(f"connection error: {exc}")
                return

    def _monitor_lost(self, detail: str) -> None:
        if self._monitor_ready.is_set():
            LOGGER.error("WS FAULTY - Monitor unavailable (%s): irrigation stopped, no watering accepted "
                         "(not even manually) until the Monitor is back", detail)
            feed().record("LOCAL", "WM_WS_M", "MONITOR_LOST", ws_id=self.config.ws_id,
                          detail=f"WS FAULTY - Monitor unavailable: {detail}; irrigation stopped, "
                                 "no watering accepted until the Monitor is back")
        self._monitor_ready.clear()
        self.irrigation.emergency_stop(reason="monitor_disconnected")

    def handle_monitor_message(self, message: dict[str, object]) -> dict[str, object] | None:
        if message.get("type") != "HEALTH_CHECK":
            LOGGER.error("Unexpected message from Monitor: %s", message)
            return protocol.nack_message("unexpected_message")
        if message.get("ws_id") != self.config.ws_id:
            LOGGER.error("Invalid WS ID in Monitor message: %s", message)
            return protocol.nack_message("wrong_ws_id")
        sequence = message.get("sequence")
        if not isinstance(sequence, int):
            return protocol.nack_message("invalid_sequence")

        LOGGER.info("HEALTH_CHECK received")
        self._apply_station_key(message)
        self._note_central_crypto(message.get("crypto_error"))
        session = message.get("central_session")
        down_since = message.get("central_down_since")
        self._apply_central_link(message.get("central_connected", True) is not False,
                                 session=session if isinstance(session, int) and not isinstance(session, bool) else None,
                                 down_since=down_since if isinstance(down_since, str) else None)
        if self.failed:
            LOGGER.info("HEALTH_KO sent")
            return {
                "type": "HEALTH_KO",
                "ws_id": self.config.ws_id,
                "sequence": sequence,
                "status": "KO",
                "reason": "simulated_failure",
                "key_version": self.keyring.version,
                **({"crypto_error": self.crypto_error} if self.crypto_error else {}),
            }

        LOGGER.info("HEALTH_OK sent")
        return {
            "type": "HEALTH_OK",
            "ws_id": self.config.ws_id,
            "sequence": sequence,
            "status": "OK",
            "key_version": self.keyring.version,
            **({"crypto_error": self.crypto_error} if self.crypto_error else {}),
        }

    def _apply_station_key(self, message: dict[str, object]) -> None:
        key, version = message.get("key"), message.get("key_version")
        if isinstance(key, str) and isinstance(version, int) and not isinstance(version, bool):
            try:
                self.keyring.set(version, b64d(key))
            except ValueError as exc:
                LOGGER.error("Invalid encryption key from the Monitor: %s", exc)
                return
            if self.key_store is not None:
                self.key_store.agreed(version, b64d(key))
            LOGGER.info("Encryption key v%d received from the Monitor; Kafka messages with WM_Central "
                        "are now sealed with AES-256-GCM", version)
            feed().record("IN", "WM_WS_M", "STATION_KEY", ws_id=self.config.ws_id,
                          detail=f"AES-256-GCM key v{version} for the Kafka channel with WM_Central")
        elif message.get("key_revoked") is True and self.keyring.version is not None:
            LOGGER.warning("Encryption key v%s revoked by WM_Central; messages to Central wait until "
                           "the Monitor authenticates again", self.keyring.version)
            feed().record("IN", "WM_WS_M", "STATION_KEY_REVOKED", ws_id=self.config.ws_id,
                          detail=f"key v{self.keyring.version} dropped; events wait for a new key")
            self.keyring.clear()
            if self.key_store is not None:
                self.key_store.cleared()

    def set_crypto_error(self, reason: str | None) -> None:
        if reason == self.crypto_error:
            return
        self.crypto_error = reason
        if reason:
            LOGGER.error("%s (command from WM_Central rejected: %s)", messages.UNINTELLIGIBLE_WITH_CENTRAL, reason)
            feed().record("IN", "WM_Central", "UNINTELLIGIBLE_MESSAGES", ws_id=self.config.ws_id,
                          detail=f"{messages.UNINTELLIGIBLE_WITH_CENTRAL} ({reason})")
        else:
            LOGGER.warning("%s", messages.INTELLIGIBLE_WITH_CENTRAL)
            feed().record("IN", "WM_Central", "MESSAGES_READABLE_AGAIN", ws_id=self.config.ws_id,
                          detail=messages.INTELLIGIBLE_WITH_CENTRAL)

    def _note_central_crypto(self, reason: object) -> None:
        reason = reason if isinstance(reason, str) and reason else None
        if reason == self.central_crypto_error:
            return
        self.central_crypto_error = reason
        if reason:
            LOGGER.error("%s (WM_Central cannot decrypt this station's events: %s)",
                         messages.UNINTELLIGIBLE_WITH_CENTRAL, reason)
            feed().record("IN", "WM_WS_M", "UNINTELLIGIBLE_MESSAGES", ws_id=self.config.ws_id,
                          detail=f"{messages.UNINTELLIGIBLE_WITH_CENTRAL} (WM_Central: {reason})")
        else:
            LOGGER.warning("WM_Central reads this station's events again (keys match)")

    def _apply_central_link(self, connected: bool, *, session: int | None = None,
                            down_since: str | None = None) -> None:
        previous_session = self.central_session
        if session is not None:
            self.central_session = session
        if connected:
            if not self.central_reachable:
                self._finish_outage()
            elif previous_session is not None and session is not None and session != previous_session:
                LOGGER.warning("WM_WS_M re-registered with WM_Central (session %s -> %s): "
                               "WM_Central was restarted or the link dropped", previous_session, session)
                feed().record("IN", "WM_WS_M", "CENTRAL_SESSION_RESTORED", ws_id=self.config.ws_id,
                              detail="WM_Central connection was lost and restored; station registered again")
                self._remember_outage(down_since or _utc_now(), _utc_now(), 0.0)
            self.central_reachable = True
            return
        if self.central_reachable:
            watering = self.irrigation.state is IrrigationState.WATERING
            self.central_down_since = down_since or _utc_now()
            self._central_down_monotonic = time.monotonic()
            LOGGER.warning("%s (reported by WM_WS_M); %s", UNABLE_TO_CONNECT,
                           "current irrigation continues until it ends, new starts refused"
                           if watering else "new starts refused")
            feed().record("IN", "WM_WS_M", "CENTRAL_UNREACHABLE", ws_id=self.config.ws_id,
                          detail=f"{UNABLE_TO_CONNECT}: "
                                 + ("current irrigation continues until it ends; " if watering else "")
                                 + "new starts refused")
        self.central_reachable = False

    def _finish_outage(self) -> None:
        started = self.central_down_since or _utc_now()
        duration = time.monotonic() - (self._central_down_monotonic or time.monotonic())
        ended = _utc_now()
        LOGGER.info("WM_WS_M reports WM_Central reachable again after %.1f s", duration)
        feed().record("IN", "WM_WS_M", "CENTRAL_REACHABLE", ws_id=self.config.ws_id,
                      detail=f"WM_Central back after {duration:.0f} s outage; new irrigations accepted again")
        self._remember_outage(started, ended, duration)
        self.central_down_since = None
        self._central_down_monotonic = None

    def _remember_outage(self, started: str, ended: str, duration: float) -> None:
        with self._outage_lock:
            self.central_outages = (self.central_outages + [
                {"started_at": started, "ended_at": ended, "duration_seconds": round(duration, 1)}
            ])[-MAX_OUTAGE_HISTORY:]

    def outages_snapshot(self) -> list[dict[str, object]]:
        with self._outage_lock:
            return [dict(item) for item in reversed(self.central_outages)]

    def simulate_failure(self) -> None:
        feed().record("LOCAL", "station menu", "SIMULATED_KO", ws_id=self.config.ws_id)
        self.failed = True
        self.irrigation.emergency_stop()
        LOGGER.warning("Simulated KO enabled")

    def clear_failure(self) -> None:
        feed().record("LOCAL", "station menu", "SIMULATED_KO_CLEARED", ws_id=self.config.ws_id)
        self.failed = False
        LOGGER.info("Simulated KO cleared")

    def request_irrigation(self, operator_id: str, duration_seconds: float | None = None,
                           target_volume_liters: float | None = None) -> bool:
        if not self._monitor_ready.is_set() or not self.central_reachable:
            LOGGER.warning("Irrigation rejected while WM_WS_M or WM_Central is unavailable")
            return False
        if self.failed or self.blocked:
            LOGGER.warning("Irrigation rejected while Engine is failed")
            return False
        if self.weather_hold:
            LOGGER.warning("Irrigation rejected: out of service by WM_W weather alert (%s)", self.weather_hold)
            return False
        request = IrrigationRequest(operator_id=operator_id, duration_seconds=duration_seconds,
                                    target_volume_liters=target_volume_liters)
        return self.irrigation.start(request)

    def stop_irrigation(self) -> bool:
        stopped = self.irrigation.stop()
        if not stopped:
            LOGGER.warning("Stop requested while Engine is not watering")
        return stopped

    def _require_monitor_socket(self) -> socket.socket:
        if self.monitor_socket is None:
            raise RuntimeError("Engine is not connected to WM_WS_M")
        return self.monitor_socket

    def _disconnect_monitor(self) -> None:
        self._monitor_lost("session ended")
        if self.monitor_socket is not None:
            try:
                self.monitor_socket.close()
            finally:
                self.monitor_socket = None


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
