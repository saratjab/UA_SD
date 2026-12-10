from __future__ import annotations

import hmac
import json
import logging
import socket
import ssl
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import unquote, urlsplit

from common import security
from common.security_settings import SecuritySettings
from common.event_panel import feed
from WM_Central.audit import REGISTRY, SECURITY, Actor
from common.web_console import security_headers


LOGGER = logging.getLogger("wm_registry")
MAX_REQUEST_BYTES = 4 * 1024
MAX_CONCURRENT_REQUESTS = 32
TLS_HANDSHAKE_TIMEOUT = 10.0
STATIONS_PREFIX = "/v1/stations/"
TOKEN_SUFFIX = "/token"


class _RegistryHTTPServer(ThreadingHTTPServer):
    request_queue_size = 64
    daemon_threads = True

    def __init__(self, address: tuple[str, int], handler: type[BaseHTTPRequestHandler],
                 ssl_context: ssl.SSLContext | None) -> None:
        super().__init__(address, handler)
        self._ssl_context = ssl_context
        self._slots = threading.BoundedSemaphore(MAX_CONCURRENT_REQUESTS)
        self.audit_db: Any = None

    def process_request(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        if not self._slots.acquire(blocking=False):
            LOGGER.warning("Rejecting WM_Registry connection from %s: capacity reached", client_address[0])
            request.close()
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._slots.release()
            raise

    def process_request_thread(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._slots.release()

    def finish_request(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        if self._ssl_context is None:
            super().finish_request(request, client_address)
            return
        request.settimeout(TLS_HANDSHAKE_TIMEOUT)
        try:
            tls_request = self._ssl_context.wrap_socket(request, server_side=True)
        except (ssl.SSLError, OSError) as exc:
            LOGGER.warning("WM_Registry TLS handshake with %s failed: %s", client_address[0], exc)
            feed().record("IN", client_address[0], "TLS_REJECTED", detail=f"WM_Registry: {str(exc)[:120]}")
            if self.audit_db is not None:
                self.audit_db.audit.record(SECURITY, "TLS_HANDSHAKE_FAILED", "FAILURE",
                                           actor=Actor("UNKNOWN", None, client_address[0]),
                                           channel="WM_Registry HTTPS", error=str(exc)[:200])
            return
        try:
            super().finish_request(tls_request, client_address)
        finally:
            try:
                tls_request.close()
            except OSError:
                pass


class RegistryServer:
    def __init__(
        self,
        host: str,
        port: int,
        db: Any,
        *,
        enrollment_token: str,
        ssl_context: ssl.SSLContext | None,
        require_forwarded_https: bool = False,
        iterations: int = security.DEFAULT_PBKDF2_ITERATIONS,
        settings: SecuritySettings | None = None,
    ) -> None:
        if not enrollment_token:
            raise ValueError("REGISTRY_ENROLLMENT_TOKEN is required to run WM_Registry")
        if not 0 <= port <= 65535:
            raise ValueError("WM_Registry port must be between 0 and 65535")
        self.host, self.port = host, port
        self._db = db
        self._token = enrollment_token
        self._ssl_context = ssl_context
        self._require_forwarded_https = require_forwarded_https
        self._iterations = iterations
        self.settings = settings or SecuritySettings()
        self._server: _RegistryHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._server is not None:
            return
        try:
            server = _RegistryHTTPServer((self.host, self.port), _handler_type(self), self._ssl_context)
        except OSError:
            LOGGER.exception("Could not bind WM_Registry on %s:%s", self.host, self.port)
            raise
        server.audit_db = self._db
        self._server = server
        self.port = server.server_address[1]
        self._thread = threading.Thread(target=server.serve_forever, name="wm-registry-http", daemon=True)
        self._thread.start()
        mode = ("HTTPS" if self._ssl_context is not None
                else "HTTP behind an HTTPS proxy" if self._require_forwarded_https
                else "PLAINTEXT HTTP - development only")
        LOGGER.info("WM_Registry listening on %s:%s (%s)", self.host, self.port, mode)

    def stop(self) -> None:
        server, thread = self._server, self._thread
        self._server = None
        self._thread = None
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=3.0)


    def status(self, ws_id: str) -> tuple[HTTPStatus, dict[str, Any]]:
        station = self._db.get_station(ws_id)
        registered = self._db.is_registered(ws_id)
        if station is None and not registered:
            return HTTPStatus.NOT_FOUND, {"error": "not_found", "ws_id": ws_id, "registered": False}
        credential = self._db.get_credential(ws_id) if registered else None
        return HTTPStatus.OK, {
            "ws_id": ws_id,
            "registered": registered,
            "location": station.location if station else None,
            "registered_at": station.registered_at if station else None,
            "credential_issued_at": credential.issued_at if credential else None,
            "token": self._db.auth_token_info(ws_id) if registered else None,
        }

    def token_ttl(self) -> float:
        return self.settings.token_ttl_seconds()

    @staticmethod
    def _token_body(token: Any) -> dict[str, Any]:
        return {"token": token.token, "token_issued_at": token.issued_at, "token_expires_at": token.expires_at,
                "token_expires_epoch": token.expires_epoch, "token_ttl_seconds": token.ttl_seconds}

    def new_token(self, ws_id: str, bearer: str | None, peer: str) -> tuple[HTTPStatus, dict[str, Any]]:
        if not self._db.is_registered(ws_id):
            self._audit("TOKEN_REJECTED", "FAILURE", ws_id, peer, reason="not_registered")
            return HTTPStatus.NOT_FOUND, {"error": "not_registered"}
        if bearer is None or not self._credential_ok(ws_id, bearer):
            self._record(ws_id, "TOKEN_REJECTED", f"bad credential (from {peer})")
            self._audit("TOKEN_REJECTED", "FAILURE", ws_id, peer, reason="bad_credential")
            return HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"}
        token = self._db.issue_auth_token(ws_id, self.token_ttl(), iterations=self._iterations)
        if token is None:
            return HTTPStatus.NOT_FOUND, {"error": "not_registered"}
        self._record(ws_id, "TOKEN_ISSUED", f"valid {token.ttl_seconds:g} s until {token.expires_at} (from {peer})")
        self._audit("TOKEN_ISSUED", "SUCCESS", ws_id, peer, ttl_seconds=token.ttl_seconds,
                    expires_at=token.expires_at)
        LOGGER.info("New token for WS %s (valid %g s, until %s) from %s", ws_id, token.ttl_seconds,
                    token.expires_at, peer)
        return HTTPStatus.CREATED, {"ws_id": ws_id, **self._token_body(token)}

    def put(self, ws_id: str, body: dict[str, Any], bearer: str | None, enrollment: str | None,
            peer: str) -> tuple[HTTPStatus, dict[str, Any]]:
        location = security.clean_location(body.get("location"))
        if location is None:
            return HTTPStatus.BAD_REQUEST, {"error": "invalid_location"}
        if self._db.is_registered(ws_id):
            if bearer is None:
                self._record(ws_id, "REGISTRY_REJECTED", f"already registered, no credential (from {peer})")
                self._audit("REGISTRATION_REJECTED", "FAILURE", ws_id, peer, reason="already_registered")
                return HTTPStatus.CONFLICT, {"error": "already_registered"}
            if not self._credential_ok(ws_id, bearer):
                self._record(ws_id, "REGISTRY_REJECTED", f"bad credential on update (from {peer})")
                self._audit("REGISTRATION_REJECTED", "FAILURE", ws_id, peer, reason="bad_credential", operation="update")
                return HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"}
            result = self._db.registry_update_location(ws_id, location)
            if not result.ok:
                return HTTPStatus.CONFLICT, {"error": result.reason}
            token = self._db.issue_auth_token(ws_id, self.token_ttl(), iterations=self._iterations)
            self._record(ws_id, "REGISTRY_UPDATED", f"location {location}; new token valid "
                                                    f"{token.ttl_seconds:g} s (from {peer})" if token else
                         f"location {location} (from {peer})")
            self._audit("WS_LOCATION_UPDATED", "SUCCESS", ws_id, peer, location=location,
                        token_expires_at=token.expires_at if token else None)
            body: dict[str, Any] = {"ws_id": ws_id, "location": location, "registered": True}
            if token is not None:
                body.update(self._token_body(token))
            return HTTPStatus.OK, body
        if enrollment is None or not hmac.compare_digest(enrollment.encode("utf-8"), self._token.encode("utf-8")):
            self._record(ws_id, "REGISTRY_REJECTED", f"missing/invalid enrollment token (from {peer})")
            self._audit("REGISTRATION_REJECTED", "FAILURE", ws_id, peer,
                        reason="missing_enrollment_token" if enrollment is None else "bad_enrollment_token")
            return HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"}
        result = self._db.registry_register(ws_id, location, iterations=self._iterations,
                                            token_ttl=self.token_ttl())
        if not result.ok:
            status = HTTPStatus.CONFLICT if result.reason == "already_registered" else HTTPStatus.BAD_REQUEST
            return status, {"error": result.reason}
        token = result.token
        self._record(ws_id, "REGISTERED", f"at {location}; token valid {token.ttl_seconds:g} s (from {peer})"
                     if token else f"at {location} (from {peer})")
        self._audit("WS_REGISTERED", "SUCCESS", ws_id, peer, location=location, credential="issued (shown once)",
                    token_ttl_seconds=token.ttl_seconds if token else None,
                    token_expires_at=token.expires_at if token else None)
        LOGGER.info("WS %s registered at %s from %s", ws_id, location, peer)
        body = {
            "ws_id": ws_id,
            "location": location,
            "registered": True,
            "registered_at": result.station.registered_at if result.station else None,
            "credential": result.credential,
        }
        if token is not None:
            body.update(self._token_body(token))
        return HTTPStatus.CREATED, body

    def delete(self, ws_id: str, bearer: str | None, peer: str) -> tuple[HTTPStatus, dict[str, Any] | None]:
        if not self._db.is_registered(ws_id):
            return HTTPStatus.NOT_FOUND, {"error": "not_registered"}
        if bearer is None or not self._credential_ok(ws_id, bearer):
            self._record(ws_id, "REGISTRY_REJECTED", f"bad credential on unregister (from {peer})")
            self._audit("REGISTRATION_REJECTED", "FAILURE", ws_id, peer, reason="bad_credential", operation="unregister")
            return HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"}
        self._db.registry_unregister(ws_id)
        self._record(ws_id, "UNREGISTERED", f"from {peer}")
        self._audit("WS_UNREGISTERED", "SUCCESS", ws_id, peer, effect="credential and encryption key deleted")
        LOGGER.info("WS %s unregistered from %s", ws_id, peer)
        return HTTPStatus.NO_CONTENT, None

    def _credential_ok(self, ws_id: str, bearer: str) -> bool:
        stored = self._db.get_credential(ws_id)
        return stored is not None and security.credential_matches(bearer, stored.salt, stored.verifier, stored.iterations)

    def _audit(self, action: str, outcome: str, ws_id: str, peer: str, **details: Any) -> None:
        self._db.audit.record(REGISTRY, action, outcome, actor=Actor("WS", ws_id, peer), ws_id=ws_id, **details)

    @staticmethod
    def _record(ws_id: str, kind: str, detail: str) -> None:
        feed().record("IN", f"WM_Registry {ws_id}", kind, ws_id=ws_id, detail=detail)


def _handler_type(owner: RegistryServer) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "WM_Registry"
        sys_version = ""
        protocol_version = "HTTP/1.1"

        def setup(self) -> None:
            self.request.settimeout(10.0)
            super().setup()

        def do_GET(self) -> None:
            path = self._checked_path()
            if path is None:
                return
            if path == "/v1/health":
                self._reply(HTTPStatus.OK, {"status": "ok", "service": "WM_Registry"})
                return
            ws_id = self._ws_id(path)
            if ws_id is not None:
                self._reply(*owner.status(ws_id))

        def do_PUT(self) -> None:
            path = self._checked_path()
            if path is None:
                return
            ws_id = self._ws_id(path)
            if ws_id is None:
                return
            try:
                body = self._read_json()
            except ValueError as exc:
                self._reply(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            self._reply(*owner.put(ws_id, body, self._bearer(), self.headers.get("X-Enrollment-Token"),
                                   self.client_address[0]))

        def do_DELETE(self) -> None:
            path = self._checked_path()
            if path is None:
                return
            ws_id = self._ws_id(path)
            if ws_id is not None:
                self._reply(*owner.delete(ws_id, self._bearer(), self.client_address[0]))

        def do_POST(self) -> None:
            path = self._checked_path()
            if path is None:
                return
            if not (path.startswith(STATIONS_PREFIX) and path.endswith(TOKEN_SUFFIX)):
                self._reply(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "method_not_allowed"})
                return
            ws_id = self._ws_id(path[:-len(TOKEN_SUFFIX)])
            if ws_id is not None:
                self._reply(*owner.new_token(ws_id, self._bearer(), self.client_address[0]))


        def _checked_path(self) -> str | None:
            if owner._require_forwarded_https and self.headers.get("X-Forwarded-Proto", "").lower() != "https":
                self._reply(HTTPStatus.FORBIDDEN, {"error": "https_required"})
                return None
            return urlsplit(self.path).path

        def _ws_id(self, path: str) -> str | None:
            if not path.startswith(STATIONS_PREFIX):
                self._reply(HTTPStatus.NOT_FOUND, {"error": "not_found"})
                return None
            ws_id = unquote(path[len(STATIONS_PREFIX):])
            if not security.valid_ws_id(ws_id):
                self._reply(HTTPStatus.BAD_REQUEST, {"error": "invalid_ws_id"})
                return None
            return ws_id

        def _bearer(self) -> str | None:
            authorization = self.headers.get("Authorization", "")
            return authorization[7:].strip() or None if authorization.startswith("Bearer ") else None

        def _read_json(self) -> dict[str, Any]:
            if self.headers.get("Transfer-Encoding"):
                raise ValueError("Transfer-Encoding is not supported")
            if self.headers.get_content_type() != "application/json":
                raise ValueError("Content-Type must be application/json")
            try:
                length = int(self.headers.get("Content-Length") or "")
            except ValueError as exc:
                raise ValueError("Content-Length is required") from exc
            if length <= 0 or length > MAX_REQUEST_BYTES:
                raise ValueError("Request body is empty or too large")
            try:
                body = json.loads(self.rfile.read(length).decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValueError("Request body must be valid UTF-8 JSON") from exc
            if not isinstance(body, dict):
                raise ValueError("Request body must be a JSON object")
            return body

        def _reply(self, status: HTTPStatus, value: dict[str, Any] | None) -> None:
            self._last_status = int(status)
            data = b"" if value is None else json.dumps(value, separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            if value is not None:
                self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            for name, header in security_headers().items():
                self.send_header(name, header)
            if owner._ssl_context is not None or owner._require_forwarded_https:
                self.send_header("Strict-Transport-Security", "max-age=31536000")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                if data:
                    self.wfile.write(data)
            except OSError:
                LOGGER.warning("WM_Registry response write failed for %s", self.client_address[0])
            self.close_connection = True

        def log_message(self, _format: str, *_args: Any) -> None:
            if urlsplit(self.path).path == "/v1/health":
                return  
            LOGGER.info("WM_Registry %s %s status=%s client=%s", self.command, urlsplit(self.path).path,
                        getattr(self, "_last_status", "handled"), self.client_address[0])

    return Handler
