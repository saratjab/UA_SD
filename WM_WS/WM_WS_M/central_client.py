from __future__ import annotations

import logging
import select
import socket
from types import TracebackType
from typing import Any

from common import protocol
from common.event_panel import feed


LOGGER = logging.getLogger(__name__)


HEARTBEAT_REPLY_TIMEOUT = 2.0


class CentralClient:
    def __init__(self, host: str, port: int, ws_id: str, location: str = "", timeout: float = 3.0,
                 heartbeat_timeout: float = HEARTBEAT_REPLY_TIMEOUT) -> None:
        self.host = host
        self.port = port
        self.ws_id = ws_id
        self.location = location
        self.timeout = timeout
        self.heartbeat_timeout = heartbeat_timeout
        self.sock: socket.socket | None = None
        self._heartbeat_sequence = 0
        # None = not tried yet on this session; False = this Central predates
        # WS_HEARTBEAT, so fall back to the passive socket check.
        self.heartbeat_supported: bool | None = None

    def connect(self) -> None:
        LOGGER.info("Connecting to WM_Central at %s:%s", self.host, self.port)
        self.sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        LOGGER.info("Connected to WM_Central")

    def close(self) -> None:
        self.heartbeat_supported = None
        if self.sock is not None:
            self.sock.close()
            self.sock = None

    def __enter__(self) -> "CentralClient":
        self.connect()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def register(self) -> bool:
        sock = self._require_socket()
        protocol.send_message(sock, protocol.register_ws_message(self.ws_id, self.location))
        feed().record("OUT", "WM_Central", "REGISTER_WS", ws_id=self.ws_id, detail=self.location)
        response = protocol.receive_message(sock)
        response_type = response.get("type")
        feed().record("IN", "WM_Central", str(response_type), ws_id=self.ws_id,
                      detail=response.get("reason", ""))

        if response_type == "REGISTER_ACK" and response.get("ws_id") == self.ws_id:
            LOGGER.info("WM_WS_M registered with WM_Central as %s", self.ws_id)
            return True

        if response_type == "REGISTER_NACK":
            LOGGER.error("WM_Central rejected registration: %s", response.get("reason", "unknown"))
            return False

        LOGGER.error("Unexpected registration response from WM_Central: %s", response)
        return False

    def check_connection(self) -> bool:
        """Check the persistent Central session without sending a protocol frame.

        Central is request/response only, so a zero-time readiness check followed
        by MSG_PEEK detects a closed peer without consuming any application data.
        """
        sock = self._require_socket()
        try:
            readable, _, exceptional = select.select([sock], [], [sock], 0)
            if exceptional:
                raise protocol.ConnectionClosedError("WM_Central socket failed")
            if readable and sock.recv(1, socket.MSG_PEEK) == b"":
                raise protocol.ConnectionClosedError("WM_Central closed the Monitor session")
        except (OSError, ValueError) as exc:
            raise protocol.ConnectionClosedError(f"WM_Central socket is unavailable: {exc}") from exc
        return True

    def heartbeat(self) -> bool:
        """Send one life message and wait for Central's HEARTBEAT_ACK.

        This is what tells both sides the link is alive: Central marks the WS
        Disconnected when heartbeats stop, and a missing ACK (Central crashed,
        or a proxy kept a dead connection open) raises ConnectionClosedError so
        the Monitor reconnects and logs the outage.
        """
        self.check_connection()
        if self.heartbeat_supported is False:
            return True  # older Central: the passive check above is all we can do
        sock = self._require_socket()
        self._heartbeat_sequence += 1
        sequence = self._heartbeat_sequence
        previous_timeout = sock.gettimeout()
        try:
            sock.settimeout(self.heartbeat_timeout)
            protocol.send_message(sock, protocol.heartbeat_message(self.ws_id, sequence))
            response = protocol.receive_message(sock)
        except socket.timeout as exc:
            raise protocol.ConnectionClosedError(
                f"no HEARTBEAT_ACK from WM_Central within {self.heartbeat_timeout:g} s") from exc
        except OSError as exc:
            raise protocol.ConnectionClosedError(f"heartbeat to WM_Central failed: {exc}") from exc
        finally:
            try:
                sock.settimeout(previous_timeout)
            except OSError:
                pass
        if response.get("type") == protocol.NACK and response.get("reason") == "unknown_type":
            # Central answered, so it is alive; it just does not know WS_HEARTBEAT
            # yet (not redeployed). Never drop a working session for that.
            self.heartbeat_supported = False
            LOGGER.warning("WM_Central does not support WS_HEARTBEAT (older version); "
                           "using the passive connection check instead")
            return True
        if response.get("type") != protocol.HEARTBEAT_ACK or response.get("sequence") != sequence:
            raise protocol.ConnectionClosedError(f"unexpected heartbeat reply from WM_Central: {response}")
        self.heartbeat_supported = True
        return True

    def report_fault(self, fault: str, details: str, timestamp: str) -> bool:
        sock = self._require_socket()
        message = protocol.fault_message(
            ws_id=self.ws_id,
            fault=fault,
            details=details,
            timestamp=timestamp,
        )
        LOGGER.info("Reporting WM_WS_E fault to WM_Central: %s", fault)
        protocol.send_message(sock, message)
        feed().record("OUT", "WM_Central", "WS_E_FAULT", ws_id=self.ws_id, detail=f"{fault}: {details}")
        response = protocol.receive_message(sock)
        return self._handle_fault_response(response)

    def report_fault_resolved(self, timestamp: str) -> bool:
        sock = self._require_socket()
        LOGGER.info("Reporting WM_WS_E fault resolution to WM_Central")
        protocol.send_message(sock, protocol.fault_resolved_message(self.ws_id, timestamp))
        feed().record("OUT", "WM_Central", "WS_E_FAULT_RESOLVED", ws_id=self.ws_id)
        return self._handle_fault_response(protocol.receive_message(sock))

    def _handle_fault_response(self, response: dict[str, Any]) -> bool:
        response_type = response.get("type")
        feed().record("IN", "WM_Central", str(response_type), ws_id=self.ws_id, detail=response.get("reason", ""))
        if response_type == "FAULT_ACK":
            LOGGER.info("WM_Central acknowledged fault notification")
            return True
        if response_type == "FAULT_NACK":
            LOGGER.error("WM_Central rejected fault notification: %s", response.get("reason", "unknown"))
            return False
        LOGGER.error("Unexpected fault response from WM_Central: %s", response)
        return False

    def _require_socket(self) -> socket.socket:
        if self.sock is None:
            raise RuntimeError("Central client is not connected")
        return self.sock
