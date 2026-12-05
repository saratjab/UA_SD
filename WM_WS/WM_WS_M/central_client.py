from __future__ import annotations

import logging
import select
import socket
import ssl
from types import TracebackType
from typing import Any, Callable

from common import protocol, security
from common.event_panel import feed


LOGGER = logging.getLogger(__name__)


HEARTBEAT_REPLY_TIMEOUT = 2.0

PERMANENT_AUTH_FAILURES = frozenset({"not_registered", "bad_proof", "invalid_ws_id", "no_credential",
                                     "keys_revoked"})


class CentralClient:
    def __init__(self, host: str, port: int, ws_id: str, location: str = "", timeout: float = 3.0,
                 heartbeat_timeout: float = HEARTBEAT_REPLY_TIMEOUT, *,
                 ssl_context: ssl.SSLContext | None = None,
                 credential_provider: Callable[[], str | None] | None = None) -> None:
        self.host = host
        self.ssl_context = ssl_context
        self.credential_provider = credential_provider or (lambda: None)
        self.last_auth_failure: str | None = None
        self.station_key: tuple[int, str] | None = None
        self.renew_key = False
        self.port = port
        self.ws_id = ws_id
        self.location = location
        self.timeout = timeout
        self.heartbeat_timeout = heartbeat_timeout
        self.sock: socket.socket | None = None
        self._heartbeat_sequence = 0
        self.heartbeat_supported: bool | None = None

    def connect(self) -> None:
        LOGGER.info("Connecting to WM_Central at %s:%s", self.host, self.port)
        raw = socket.create_connection((self.host, self.port), timeout=self.timeout)
        if self.ssl_context is None:
            self.sock = raw
            LOGGER.info("Connected to WM_Central (PLAINTEXT - development only)")
            return
        try:
            self.sock = self.ssl_context.wrap_socket(raw, server_hostname=self.host)
        except BaseException:
            raw.close()
            raise
        LOGGER.info("Connected to WM_Central over %s", self.sock.version())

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
        credential = self.credential_provider()
        if not credential:
            self.last_auth_failure = "no_credential"
            LOGGER.error("WS %s has no WM_Registry credential: register it first (menu option 1)", self.ws_id)
            return False
        protocol.send_message(sock, protocol.auth_hello_message(self.ws_id, renew_key=self.renew_key))
        feed().record("OUT", "WM_Central", "AUTH_HELLO", ws_id=self.ws_id,
                      detail="asking for new keys" if self.renew_key else "")
        challenge = protocol.receive_message(sock)
        if challenge.get("type") != protocol.AUTH_CHALLENGE:
            return self._auth_failed(challenge)
        nonce, salt, iterations = challenge.get("nonce"), challenge.get("salt"), challenge.get("iterations")
        if (not isinstance(nonce, str) or not isinstance(salt, str) or not isinstance(iterations, int)
                or challenge.get("ws_id") != self.ws_id):
            LOGGER.error("Malformed AUTH_CHALLENGE from WM_Central: %s", challenge)
            self.last_auth_failure = "malformed_challenge"
            return False
        try:
            proof = security.proof_from_credential(credential, salt, iterations, self.ws_id, nonce)
        except ValueError as exc:
            LOGGER.error("Cannot answer the AUTH_CHALLENGE: %s", exc)
            self.last_auth_failure = "malformed_challenge"
            return False
        protocol.send_message(sock, protocol.auth_response_message(self.ws_id, proof))
        feed().record("OUT", "WM_Central", "AUTH_RESPONSE", ws_id=self.ws_id, detail="HMAC proof (no secret sent)")
        response = protocol.receive_message(sock)
        if response.get("type") == protocol.AUTH_OK and response.get("ws_id") == self.ws_id:
            key, key_version = response.get("key"), response.get("key_version")
            if not isinstance(key, str) or not isinstance(key_version, int) or isinstance(key_version, bool):
                LOGGER.error("AUTH_OK from WM_Central carries no encryption key")
                self.last_auth_failure = "missing_key"
                return False
            self.last_auth_failure = None
            self.renew_key = False
            if self.station_key is None or self.station_key[0] != key_version:
                LOGGER.info("Received encryption key v%d (%s) for WS %s", key_version,
                            response.get("cipher", "AES-256-GCM"), self.ws_id)
            self.station_key = (key_version, key)
            location = response.get("location") or ""
            if location:
                self.location = str(location)
            feed().record("IN", "WM_Central", "AUTH_OK", ws_id=self.ws_id,
                          detail=f"{location}; encryption key v{key_version}")
            LOGGER.info("WM_WS_M authenticated with WM_Central as %s", self.ws_id)
            return True
        return self._auth_failed(response)

    def _auth_failed(self, response: dict[str, Any]) -> bool:
        reason = str(response.get("reason") or response.get("type") or "unknown")
        self.last_auth_failure = reason
        if reason in PERMANENT_AUTH_FAILURES:
            if self.station_key is not None:
                LOGGER.warning("Encryption key v%d of WS %s is no longer valid (%s)",
                               self.station_key[0], self.ws_id, reason)
            self.station_key = None
        feed().record("IN", "WM_Central", str(response.get("type")), ws_id=self.ws_id, detail=reason)
        LOGGER.error("WM_Central rejected authentication of %s: %s", self.ws_id, reason)
        return False

    @property
    def auth_blocked(self) -> bool:
        return self.last_auth_failure in PERMANENT_AUTH_FAILURES

    def check_connection(self) -> bool:
        sock = self._require_socket()
        try:
            readable, _, exceptional = select.select([sock], [], [sock], 0)
            if exceptional:
                raise protocol.ConnectionClosedError("WM_Central socket failed")
            if readable and isinstance(sock, ssl.SSLSocket):
                self._check_tls_readable(sock)
            elif readable and sock.recv(1, socket.MSG_PEEK) == b"":
                raise protocol.ConnectionClosedError("WM_Central closed the Monitor session")
        except (OSError, ValueError) as exc:
            raise protocol.ConnectionClosedError(f"WM_Central socket is unavailable: {exc}") from exc
        return True

    @staticmethod
    def _check_tls_readable(sock: ssl.SSLSocket) -> None:
        previous_timeout = sock.gettimeout()
        sock.setblocking(False)
        try:
            data = sock.recv(1)
        except (ssl.SSLWantReadError, ssl.SSLWantWriteError, BlockingIOError):
            return
        finally:
            sock.settimeout(previous_timeout)
        if data == b"":
            raise protocol.ConnectionClosedError("WM_Central closed the Monitor session")
        raise protocol.ConnectionClosedError("unexpected unsolicited data from WM_Central")

    def heartbeat(self) -> bool:
        self.check_connection()
        if self.heartbeat_supported is False:
            return True  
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
