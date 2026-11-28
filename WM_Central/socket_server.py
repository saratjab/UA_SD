from __future__ import annotations

import logging
import socket
import threading
from typing import Any

from common import protocol
from common.event_panel import feed

from .state_manager import StateManager


LOGGER = logging.getLogger(__name__)

DEFAULT_REGISTER_TIMEOUT = 10.0
DEFAULT_SOCKET_WRITE_TIMEOUT = 5.0
DEFAULT_HEARTBEAT_TIMEOUT = 5.0


class MonitorConnection:
    """One accepted Monitor socket."""

    def __init__(self, sock: socket.socket, address: tuple[str, int]) -> None:
        self.sock = sock
        self.address = address
        self.ws_id: str | None = None
        self._send_lock = threading.Lock()
        self._close_lock = threading.Lock()
        self._closed = False

    def send(self, message: dict[str, Any]) -> None:
        with self._send_lock:
            previous_timeout = self.sock.gettimeout()
            self.sock.settimeout(DEFAULT_SOCKET_WRITE_TIMEOUT)
            try:
                protocol.send_message(self.sock, message)
            finally:
                try:
                    self.sock.settimeout(previous_timeout)
                except OSError:
                    pass

    def close(self) -> None:
        """Idempotent. shutdown() first so a thread blocked in recv() wakes up."""
        with self._close_lock:
            if self._closed:
                return
            self._closed = True
        for action in (lambda: self.sock.shutdown(socket.SHUT_RDWR), self.sock.close):
            try:
                action()
            except OSError:
                pass

    def __repr__(self) -> str:
        return f"<MonitorConnection {self.address[0]}:{self.address[1]} ws_id={self.ws_id}>"


class CentralSocketServer:
    def __init__(
        self,
        host: str,
        port: int,
        state: StateManager,
        *,
        register_timeout: float = DEFAULT_REGISTER_TIMEOUT,
        heartbeat_timeout: float = DEFAULT_HEARTBEAT_TIMEOUT,
    ) -> None:
        self._host = host
        self._port = port
        self._state = state
        self._register_timeout = register_timeout
        self._heartbeat_timeout = heartbeat_timeout
        self._server_sock: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._connections: set[MonitorConnection] = set()
        self._handler_threads: set[threading.Thread] = set()
        self._connections_lock = threading.Lock()

    @property
    def port(self) -> int:
        """The bound port (useful when started with port 0 in tests)."""
        if self._server_sock is None:
            raise RuntimeError("server is not started")
        return self._server_sock.getsockname()[1]

    def start(self) -> None:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind((self._host, self._port))
            server.listen()
            server.settimeout(1.0)
        except OSError:
            LOGGER.exception("Could not bind WM_Central station socket on %s:%s", self._host, self._port)
            server.close()
            raise
        self._server_sock = server
        self._accept_thread = threading.Thread(
            target=self._accept_loop, name="wm-central-accept", daemon=True
        )
        self._accept_thread.start()
        LOGGER.info("Listening for WM_WS_M connections on %s:%s", self._host, self.port)

    def stop(self) -> None:
        self._stop.set()
        if self._server_sock is not None:
            for action in (lambda: self._server_sock.shutdown(socket.SHUT_RDWR), self._server_sock.close):
                try:
                    action()
                except OSError:
                    pass
        if self._accept_thread is not None:
            self._accept_thread.join(timeout=3.0)
        with self._connections_lock:
            connections = list(self._connections)
            handlers = list(self._handler_threads)
        for connection in connections:
            connection.close()
        for handler in handlers:
            handler.join(timeout=3.0)


    def _accept_loop(self) -> None:
        assert self._server_sock is not None
        while not self._stop.is_set():
            try:
                sock, address = self._server_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            _enable_keepalive(sock)
            connection = MonitorConnection(sock, address)
            with self._connections_lock:
                self._connections.add(connection)
            handler = threading.Thread(
                target=self._serve,
                args=(connection,),
                name=f"wm-central-monitor-{address[0]}:{address[1]}",
                daemon=True,
            )
            with self._connections_lock:
                self._handler_threads.add(handler)
            handler.start()

    def _serve(self, connection: MonitorConnection) -> None:
        LOGGER.info("Monitor connection from %s:%s", *connection.address)
        try:
            connection.sock.settimeout(self._register_timeout)
            keep_open = True
            while keep_open and not self._stop.is_set():
                try:
                    message = protocol.receive_message(connection.sock)
                except socket.timeout:
                    if connection.ws_id is None:
                        LOGGER.warning("%s sent nothing within %.1fs; closing", connection, self._register_timeout)
                    else:
                        # The correction guide: "Disconnected" means Central stopped
                        # receiving life messages from the Monitor.
                        LOGGER.warning("No life message from WS %s for %.1fs; marking it Disconnected",
                                       connection.ws_id, self._heartbeat_timeout)
                        feed().record("LOCAL", f"WM_WS_M {connection.ws_id}", "MONITOR_SILENT",
                                      ws_id=connection.ws_id,
                                      detail=f"no life message for {self._heartbeat_timeout:g} s")
                    break
                except protocol.ConnectionClosedError:
                    break
                except protocol.ProtocolError as exc:
                    LOGGER.warning("Bad frame from %s: %s", connection, exc)
                    if not self._send(connection, protocol.nack_message(_protocol_reason(exc))):
                        break
                    if connection.ws_id is None:
                        break
                    continue
                except OSError as exc:
                    if not self._stop.is_set():
                        LOGGER.warning("Socket I/O failed for Monitor %s: %s", connection, exc)
                    break
                try:
                    keep_open = self._dispatch(connection, message)
                except Exception:
                    LOGGER.exception("Failed processing Monitor frame from %s", connection)
                    break
        finally:
            self._cleanup(connection)

    def _cleanup(self, connection: MonitorConnection) -> None:
        if connection.ws_id is not None:
            if self._state.disconnect(connection.ws_id, connection).was_current:
                feed().record("LOCAL", f"WM_WS_M {connection.ws_id}", "MONITOR_DISCONNECTED",
                              ws_id=connection.ws_id, detail="socket closed")
        connection.close()
        with self._connections_lock:
            self._connections.discard(connection)
            self._handler_threads.discard(threading.current_thread())


    def _dispatch(self, connection: MonitorConnection, message: dict[str, Any]) -> bool:
        message_type = message.get("type")
        if message_type == protocol.WS_HEARTBEAT:
            return self._handle_heartbeat(connection, message)
        if message_type == protocol.REGISTER_WS:
            return self._handle_register(connection, message)
        if message_type == protocol.WS_E_FAULT:
            return self._handle_fault(connection, message)
        if message_type == protocol.WS_E_FAULT_RESOLVED:
            return self._handle_fault_resolved(connection, message)

        LOGGER.warning("Unknown message type from %s: %r", connection, message_type)
        sent = self._send(connection, protocol.nack_message("unknown_type"))
        return sent and connection.ws_id is not None

    def _handle_register(self, connection: MonitorConnection, message: dict[str, Any]) -> bool:
        ws_id = message.get("ws_id")
        location = message.get("location")
        if not isinstance(ws_id, str):
            self._send(connection, protocol.register_nack_message("invalid_ws_id"))
            return False
        if location is not None and not isinstance(location, str):
            self._send(connection, protocol.register_nack_message("invalid_location"))
            return False

        if connection.ws_id is not None:
            if connection.ws_id == ws_id.strip():
                return self._send(connection, protocol.register_ack_message(connection.ws_id))
            self._send(connection, protocol.register_nack_message("already_registered"))
            return True

        outcome = self._state.register(ws_id, location, connection)
        peer = f"WM_WS_M {ws_id.strip()}"
        if not outcome.ok:
            feed().record("IN", peer, "REGISTER_REJECTED", ws_id=ws_id.strip(), detail=outcome.reason or "rejected")
            LOGGER.warning("Registration rejected for %r: %s", ws_id, outcome.reason)
            self._send(connection, protocol.register_nack_message(outcome.reason or "rejected"))
            return False

        assert outcome.ws_id is not None
        feed().record("IN", peer, "REGISTER_WS", ws_id=outcome.ws_id,
                      detail=("enrolled" if outcome.enrolled else "authenticated") + (f" at {location}" if location else ""))
        connection.ws_id = outcome.ws_id
        # No read timeout until this Monitor sends its first WS_HEARTBEAT, so an
        # older Monitor without heartbeats is not dropped every few seconds.
        connection.sock.settimeout(None)
        sent = self._send(connection, protocol.register_ack_message(outcome.ws_id))
        if outcome.replaced is not None:
            outcome.replaced.close()
        return sent

    def _handle_heartbeat(self, connection: MonitorConnection, message: dict[str, Any]) -> bool:
        """Life message from a registered Monitor: answer so it knows Central is alive."""
        if connection.ws_id is None:
            self._send(connection, protocol.nack_message("not_registered"))
            return False
        if message.get("ws_id") != connection.ws_id:
            return self._send(connection, protocol.nack_message("ws_id_mismatch"))
        if connection.sock.gettimeout() is None:
            connection.sock.settimeout(self._heartbeat_timeout)  # from now on, silence = Disconnected
        return self._send(connection, protocol.heartbeat_ack_message(connection.ws_id, message.get("sequence")))

    def _handle_fault(self, connection: MonitorConnection, message: dict[str, Any]) -> bool:
        if connection.ws_id is None:
            self._send(connection, protocol.fault_nack_message("not_registered"))
            return False
        if message.get("ws_id") != connection.ws_id:
            return self._send(connection, protocol.fault_nack_message("ws_id_mismatch"))

        fault = message.get("fault")
        if not isinstance(fault, str) or not fault.strip():
            return self._send(connection, protocol.fault_nack_message("invalid_fault"))
        details = message.get("details")
        timestamp = message.get("timestamp")

        outcome = self._state.report_fault(
            connection.ws_id,
            connection,
            fault.strip(),
            details if isinstance(details, str) else "",
            timestamp if isinstance(timestamp, str) else None,
        )
        if not outcome.ok:
            return self._send(connection, protocol.fault_nack_message(outcome.reason or "rejected"))
        feed().record("IN", f"WM_WS_M {connection.ws_id}", "WS_E_FAULT", ws_id=connection.ws_id,
                      request_id=outcome.ended_request_id,
                      detail=f"{fault.strip()}: {details}" if isinstance(details, str) and details else fault.strip())
        return self._send(connection, protocol.fault_ack_message(connection.ws_id))

    def _handle_fault_resolved(self, connection: MonitorConnection, message: dict[str, Any]) -> bool:
        if connection.ws_id is None:
            self._send(connection, protocol.fault_nack_message("not_registered"))
            return False
        if message.get("ws_id") != connection.ws_id:
            return self._send(connection, protocol.fault_nack_message("ws_id_mismatch"))
        if self._state.resolve_fault(connection.ws_id, connection):
            feed().record("IN", f"WM_WS_M {connection.ws_id}", "WS_E_FAULT_RESOLVED", ws_id=connection.ws_id)
        return self._send(connection, protocol.fault_ack_message(connection.ws_id))

    @staticmethod
    def _send(connection: MonitorConnection, message: dict[str, Any]) -> bool:
        try:
            connection.send(message)
            return True
        except OSError as exc:
            LOGGER.warning("Could not answer Monitor %s: %s", connection, exc)
            return False


def _protocol_reason(exc: protocol.ProtocolError) -> str:
    return "invalid_lrc" if isinstance(exc, protocol.InvalidLRCError) else "malformed_frame"


def _enable_keepalive(sock: socket.socket) -> None:
    """Detect peers that vanish without closing the socket (~25 s)."""
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if hasattr(socket, "TCP_KEEPIDLE"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 10)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 5)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3)
        elif hasattr(socket, "TCP_KEEPALIVE"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPALIVE, 10)
        elif hasattr(socket, "SIO_KEEPALIVE_VALS"):
            sock.ioctl(socket.SIO_KEEPALIVE_VALS, (1, 10_000, 5_000))
    except (OSError, AttributeError):
        LOGGER.debug("TCP keepalive tuning not available on this platform")
