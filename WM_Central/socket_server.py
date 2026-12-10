from __future__ import annotations

import logging
import socket
import ssl
import threading
import time
from typing import Any

from common import protocol, security
from common.event_panel import feed

from . import audit
from .audit import Actor
from .state_manager import StateManager


LOGGER = logging.getLogger(__name__)

DEFAULT_REGISTER_TIMEOUT = 10.0
DEFAULT_SOCKET_WRITE_TIMEOUT = 5.0
DEFAULT_HEARTBEAT_TIMEOUT = 5.0
AUTH_CHALLENGE_TTL = 10.0


class MonitorConnection:
    def __init__(self, sock: socket.socket, address: tuple[str, int]) -> None:
        self.sock = sock
        self.address = address
        self.ws_id: str | None = None
        self.pending_auth: tuple[str, str, float, bool] | None = None
        self.close_reason: str | None = None 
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
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        self._host = host
        self._ssl_context = ssl_context
        self._auth_limiter = security.FailureLimiter()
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
        LOGGER.info("Listening for WM_WS_M connections on %s:%s (%s)", self._host, self.port,
                    "TLS" if self._ssl_context is not None else "PLAINTEXT - development only")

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
            if self._ssl_context is not None:
                try:
                    sock = self._ssl_context.wrap_socket(sock, server_side=True, do_handshake_on_connect=False)
                except (OSError, ValueError) as exc:
                    LOGGER.warning("Could not start TLS with %s:%s: %s", address[0], address[1], exc)
                    sock.close()
                    continue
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
            if isinstance(connection.sock, ssl.SSLSocket) and not self._tls_handshake(connection):
                return
            keep_open = True
            while keep_open and not self._stop.is_set():
                try:
                    message = protocol.receive_message(connection.sock)
                except socket.timeout:
                    if connection.ws_id is None:
                        LOGGER.warning("%s sent nothing within %.1fs; closing", connection, self._register_timeout)
                    else:
                        LOGGER.warning("No life message from WS %s for %.1fs; marking it Disconnected",
                                       connection.ws_id, self._heartbeat_timeout)
                        feed().record("LOCAL", f"WM_WS_M {connection.ws_id}", "MONITOR_SILENT",
                                      ws_id=connection.ws_id,
                                      detail=f"no life message for {self._heartbeat_timeout:g} s")
                        connection.close_reason = "no life message (heartbeat)"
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

    def _tls_handshake(self, connection: MonitorConnection) -> bool:
        try:
            connection.sock.do_handshake()
        except (ssl.SSLError, OSError) as exc:
            LOGGER.warning("TLS handshake with %s:%s failed: %s", connection.address[0], connection.address[1], exc)
            feed().record("IN", f"{connection.address[0]}", "TLS_REJECTED", detail=str(exc)[:160])
            self._state.audit(audit.SECURITY, "TLS_HANDSHAKE_FAILED", "FAILURE",
                              actor=Actor("UNKNOWN", None, connection.address[0]),
                              channel="station socket", error=str(exc)[:200])
            return False
        assert isinstance(connection.sock, ssl.SSLSocket)
        LOGGER.info("TLS established with %s:%s (%s, %s)", connection.address[0], connection.address[1],
                    connection.sock.version(), (connection.sock.cipher() or ("?",))[0])
        return True

    def _cleanup(self, connection: MonitorConnection) -> None:
        if connection.ws_id is not None:
            outcome = self._state.disconnect(connection.ws_id, connection)
            if outcome.was_current:
                feed().record("LOCAL", f"WM_WS_M {connection.ws_id}", "MONITOR_DISCONNECTED",
                              ws_id=connection.ws_id, detail="socket closed")
                self._state.audit(audit.STATION, "WS_DISCONNECTED", "INFO",
                                  actor=Actor("WS", connection.ws_id, connection.address[0]), ws_id=connection.ws_id,
                                  reason=getattr(connection, "close_reason", None) or "connection closed",
                                  ended_request_id=outcome.ended_request_id)
        connection.close()
        with self._connections_lock:
            self._connections.discard(connection)
            self._handler_threads.discard(threading.current_thread())


    def _dispatch(self, connection: MonitorConnection, message: dict[str, Any]) -> bool:
        message_type = message.get("type")
        if message_type == protocol.WS_HEARTBEAT:
            return self._handle_heartbeat(connection, message)
        if message_type == protocol.AUTH_HELLO:
            return self._handle_auth_hello(connection, message)
        if message_type == protocol.AUTH_RESPONSE:
            return self._handle_auth_response(connection, message)
        if message_type == protocol.REGISTER_WS:
            LOGGER.warning("Rejected Release 1 REGISTER_WS from %s: WM_Registry registration is required",
                           connection.address[0])
            feed().record("IN", f"WM_WS_M {message.get('ws_id', '?')}", "REGISTER_REJECTED",
                          detail="registry_required")
            self._send(connection, protocol.register_nack_message("registry_required"))
            legacy_id = message.get("ws_id") if isinstance(message.get("ws_id"), str) else None
            self._state.audit(audit.AUTH, "AUTH_FAILED", "FAILURE", actor=Actor("WS", legacy_id, connection.address[0]),
                              ws_id=legacy_id, reason="registry_required", protocol="REGISTER_WS (Release 1)")
            return connection.ws_id is not None
        if message_type == protocol.WS_E_FAULT:
            return self._handle_fault(connection, message)
        if message_type == protocol.WS_E_FAULT_RESOLVED:
            return self._handle_fault_resolved(connection, message)

        LOGGER.warning("Unknown message type from %s: %r", connection, message_type)
        sent = self._send(connection, protocol.nack_message("unknown_type"))
        return sent and connection.ws_id is not None

    def _handle_auth_hello(self, connection: MonitorConnection, message: dict[str, Any]) -> bool:
        ws_id = message.get("ws_id")
        peer_ip = connection.address[0]
        if connection.ws_id is not None:
            self._send(connection, protocol.auth_fail_message("already_authenticated"))
            return True
        if not security.valid_ws_id(ws_id):
            self._auth_failed(connection, None, "invalid_ws_id")
            self._send(connection, protocol.auth_fail_message("invalid_ws_id"))
            return False
        if self._auth_limiter.locked(ws_id):
            LOGGER.warning("Authentication of %s from %s refused: locked after repeated failures", ws_id, peer_ip)
            self._state.audit(audit.AUTH, "AUTH_FAILED", "FAILURE", actor=Actor("WS", ws_id, peer_ip), ws_id=ws_id,
                              reason="too_many_attempts")
            self._send(connection, protocol.auth_fail_message("too_many_attempts"))
            return False
        credential = self._state.credential(ws_id)
        if credential is None:
            self._auth_failed(connection, ws_id, "not_registered")
            LOGGER.warning("Authentication refused for %s from %s: not registered in WM_Registry", ws_id, peer_ip)
            feed().record("IN", f"WM_WS_M {ws_id}", "AUTH_REJECTED", ws_id=ws_id,
                          detail=f"not_registered (from {peer_ip})")
            self._send(connection, protocol.auth_fail_message("not_registered"))
            return False
        token = self._state.auth_token(ws_id)
        token_problem = self._token_problem(token)
        if token_problem is not None:
            self._token_refused(connection, ws_id, token, token_problem)
            return False
        nonce = security.new_nonce()
        connection.pending_auth = (ws_id, nonce, time.monotonic() + AUTH_CHALLENGE_TTL,
                                   message.get("renew_key") is True)
        feed().record("OUT", f"WM_WS_M {ws_id}", "AUTH_CHALLENGE", ws_id=ws_id)
        return self._send(connection, protocol.auth_challenge_message(
            ws_id, nonce, security.b64e(token.salt), token.iterations))

    @staticmethod
    def _token_problem(token: Any) -> str | None:
        if token is None:
            return "no_token"
        if token.expired(time.time()):
            return "token_expired"
        return None

    def _token_refused(self, connection: MonitorConnection, ws_id: str, token: Any, reason: str) -> None:
        peer_ip = connection.address[0]
        if reason == "token_expired":
            detail = (f"token expired at {token.expires_at} (issued {token.issued_at}, "
                      f"valid {token.ttl_seconds:g} s)")
            LOGGER.warning("Authentication refused for %s from %s: WM_Registry token expired at %s "
                           "(issued %s, TTL %g s); the station must request a new token",
                           ws_id, peer_ip, token.expires_at, token.issued_at, token.ttl_seconds)
        else:
            detail = "no WM_Registry token issued"
            LOGGER.warning("Authentication refused for %s from %s: no WM_Registry token", ws_id, peer_ip)
        feed().record("IN", f"WM_WS_M {ws_id}", "AUTH_REJECTED", ws_id=ws_id, detail=f"{reason}: {detail} (from {peer_ip})")
        self._state.audit(audit.AUTH, "AUTH_FAILED", "FAILURE", actor=Actor("WS", ws_id, peer_ip), ws_id=ws_id,
                          reason=reason, token_issued_at=getattr(token, "issued_at", None),
                          token_expires_at=getattr(token, "expires_at", None),
                          token_ttl_seconds=getattr(token, "ttl_seconds", None))
        self._send(connection, protocol.auth_fail_message(reason))

    def _handle_auth_response(self, connection: MonitorConnection, message: dict[str, Any]) -> bool:
        pending, connection.pending_auth = connection.pending_auth, None
        ws_id = message.get("ws_id")
        peer_ip = connection.address[0]
        if pending is None or connection.ws_id is not None:
            self._send(connection, protocol.auth_fail_message("no_challenge"))
            return connection.ws_id is not None
        expected_ws_id, nonce, deadline, renew_key = pending
        reason: str | None = None
        credential = self._state.credential(expected_ws_id)
        token = self._state.auth_token(expected_ws_id)
        if ws_id != expected_ws_id:
            reason = "ws_id_mismatch"
        elif time.monotonic() > deadline:
            reason = "expired_challenge"
        elif credential is None:
            reason = "not_registered"
        elif self._token_problem(token) is not None:
            self._token_refused(connection, expected_ws_id, token, self._token_problem(token) or "no_token")
            return False
        elif not security.verify_proof(token.verifier, expected_ws_id, nonce, message.get("proof")):
            reason = "bad_proof"
        if reason is not None:
            LOGGER.warning("Authentication failed for %s from %s: %s", expected_ws_id, peer_ip, reason)
            self._auth_failed(connection, expected_ws_id, reason)
            feed().record("IN", f"WM_WS_M {expected_ws_id}", "AUTH_REJECTED", ws_id=expected_ws_id,
                          detail=f"{reason} (from {peer_ip})")
            self._send(connection, protocol.auth_fail_message(reason))
            return False

        key_outcome, key_version, key = self._state.issue_station_key(expected_ws_id, renew=renew_key)
        if key_outcome == "revoked":
            LOGGER.warning("Authentication of %s from %s refused: its keys were restored (revoked); "
                           "the Monitor must authenticate explicitly to get new keys", expected_ws_id, peer_ip)
            feed().record("IN", f"WM_WS_M {expected_ws_id}", "AUTH_REJECTED", ws_id=expected_ws_id,
                          detail=f"keys_revoked (from {peer_ip})")
            self._state.audit(audit.AUTH, "AUTH_FAILED", "FAILURE", actor=Actor("WS", expected_ws_id, peer_ip),
                              ws_id=expected_ws_id, reason="keys_revoked")
            self._send(connection, protocol.auth_fail_message("keys_revoked"))
            return False

        outcome = self._state.register(expected_ws_id, connection)
        if not outcome.ok:
            feed().record("IN", f"WM_WS_M {expected_ws_id}", "AUTH_REJECTED", ws_id=expected_ws_id,
                          detail=outcome.reason or "rejected")
            LOGGER.warning("Authenticated station %s refused: %s", expected_ws_id, outcome.reason)
            self._state.audit(audit.AUTH, "AUTH_FAILED", "FAILURE", actor=Actor("WS", expected_ws_id, peer_ip),
                              ws_id=expected_ws_id, reason=outcome.reason or "rejected")
            self._send(connection, protocol.auth_fail_message(outcome.reason or "rejected"))
            return False
        location = self._state.location(expected_ws_id)
        feed().record("IN", f"WM_WS_M {expected_ws_id}", "AUTH_OK", ws_id=expected_ws_id,
                      detail=f"authenticated from {peer_ip}" + (f" at {location}" if location else "")
                      + f"; encryption key v{key_version} ({key_outcome})")
        connection.ws_id = expected_ws_id
        self._auth_limiter.success(expected_ws_id)
        actor = Actor("WS", expected_ws_id, peer_ip)
        self._state.audit(audit.AUTH, "AUTH_SUCCEEDED", "SUCCESS", actor=actor, ws_id=expected_ws_id,
                          method="HMAC-SHA256 challenge-response over TLS (WM_Registry token)", location=location,
                          key_version=key_version, token_expires_at=token.expires_at)
        if key_outcome in {"issued", "renewed"}:
            self._state.audit(audit.KEYS, "KEY_ISSUED" if key_outcome == "issued" else "KEY_RENEWED", "SUCCESS",
                              actor=actor, ws_id=expected_ws_id, key_version=key_version, cipher="AES-256-GCM")
        connection.sock.settimeout(None)
        assert key is not None and key_version is not None
        return self._send(connection, protocol.auth_ok_message(
            expected_ws_id, location, security.b64e(key), key_version))

    def _handle_heartbeat(self, connection: MonitorConnection, message: dict[str, Any]) -> bool:
        if connection.ws_id is None:
            self._send(connection, protocol.nack_message("not_registered"))
            return False
        if message.get("ws_id") != connection.ws_id:
            return self._send(connection, protocol.nack_message("ws_id_mismatch"))
        if not self._state.is_registered(connection.ws_id):
            LOGGER.warning("WS %s is no longer registered; closing its session", connection.ws_id)
            feed().record("OUT", f"WM_WS_M {connection.ws_id}", "SESSION_CLOSED", ws_id=connection.ws_id,
                          detail="unregistered")
            self._send(connection, protocol.nack_message("unregistered"))
            connection.close_reason = "unregistered in WM_Registry"
            return False
        if connection.sock.gettimeout() is None:
            connection.sock.settimeout(self._heartbeat_timeout)
        ack = protocol.heartbeat_ack_message(connection.ws_id, message.get("sequence"))
        crypto = self._state.crypto_error(connection.ws_id)
        if crypto:
            ack["crypto_error"] = crypto 
        return self._send(connection, ack)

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
        self._state.audit(audit.STATION, "WS_FAULT", "ALERT",
                          actor=Actor("WS", connection.ws_id, connection.address[0]), ws_id=connection.ws_id,
                          fault=fault.strip(), details=details if isinstance(details, str) else None,
                          new_incident=outcome.is_new, ended_request_id=outcome.ended_request_id)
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
            self._state.audit(audit.STATION, "WS_FAULT_RESOLVED", "INFO",
                              actor=Actor("WS", connection.ws_id, connection.address[0]), ws_id=connection.ws_id)
        return self._send(connection, protocol.fault_ack_message(connection.ws_id))

    def _auth_failed(self, connection: MonitorConnection, ws_id: str | None, reason: str) -> None:
        ip = connection.address[0]
        self._state.audit(audit.AUTH, "AUTH_FAILED", "FAILURE", actor=Actor("WS", ws_id, ip), ws_id=ws_id,
                          reason=reason)
        if ws_id and self._auth_limiter.failure(ws_id):
            LOGGER.error("SECURITY: station %s locked for %.0f s after %d failed authentications (last from %s)",
                         ws_id, self._auth_limiter.lockout, self._auth_limiter.max_failures, ip)
            feed().record("IN", f"WM_WS_M {ws_id}", "AUTH_LOCKOUT", ws_id=ws_id,
                          detail=f"locked {self._auth_limiter.lockout:.0f} s after repeated failures")
            self._state.audit(audit.SECURITY, "AUTH_LOCKOUT", "ALERT", actor=Actor("WS", ws_id, ip), ws_id=ws_id,
                              failures=self._auth_limiter.max_failures, lockout_seconds=self._auth_limiter.lockout)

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
