from __future__ import annotations

import hmac
import json
import logging
import math
import os
import socket
import sys
import threading
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit
from uuid import NAMESPACE_URL, UUID, uuid5

from common.event_panel import events_payload
from common.event_panel import feed

from .audit import ADMIN, SECURITY, Actor, parse_query_time
from .database import CENTRAL_OPERATOR_ID
from .models import IrrigationStatus, StationStatus


LOGGER = logging.getLogger("wm_central.admin_api")
MAX_REQUEST_BYTES = 16 * 1024
MAX_CONCURRENT_ADMIN_REQUESTS = 32
RECENT_IRRIGATIONS_LIMIT = 50


class AdminConflict(Exception):
    pass

class _BoundedHTTPServer(ThreadingHTTPServer):
    request_queue_size = 64

    def __init__(self, address: tuple[str, int], handler: type[BaseHTTPRequestHandler]) -> None:
        super().__init__(address, handler)
        self._request_slots = threading.BoundedSemaphore(MAX_CONCURRENT_ADMIN_REQUESTS)

    def process_request(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        if not self._request_slots.acquire(blocking=False):
            LOGGER.warning("Rejecting Central admin connection: request capacity reached")
            request.close()
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._request_slots.release()
            raise

    def process_request_thread(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._request_slots.release()


class CentralAdminServer:
    def __init__(
        self,
        host: str,
        port: int,
        token: str,
        state: Any,
        service: Any,
        *,
        require_forwarded_https: bool = False,
        read_token: str | None = None,
        weather_token: str | None = None,
        services: Any = None,
    ) -> None:
        if not token:
            raise ValueError("CENTRAL_ADMIN_TOKEN is required to enable Central admin HTTP")
        if not 0 <= port <= 65535:
            raise ValueError("Central admin port must be between 0 and 65535")
        self.host, self.port = host, port
        self._token = token
        self._read_token = read_token or None
        self._weather_token = weather_token or None
        self._services = services
        self._state, self._service = state, service
        self._require_forwarded_https = require_forwarded_https
        self._stopping = threading.Event()
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._server is not None:
            return
        try:
            server = _BoundedHTTPServer((self.host, self.port), _handler_type(self))
        except OSError:
            LOGGER.exception("Could not bind Central admin HTTP on %s:%s", self.host, self.port)
            raise
        server.daemon_threads = False
        server.block_on_close = True
        self._server = server
        self.port = server.server_address[1]
        self._thread = threading.Thread(target=server.serve_forever, name="central-admin-http", daemon=True)
        self._thread.start()
        LOGGER.info("Central admin HTTP listening on %s:%s", self.host, self.port)

    def stop(self) -> None:
        self._stopping.set() 
        server, thread = self._server, self._thread
        self._server = None
        self._thread = None
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=3.0)


def _handler_type(owner: CentralAdminServer) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "WM_CentralAdmin"
        sys_version = ""
        protocol_version = "HTTP/1.1"

        def setup(self) -> None:
            self.request.settimeout(10.0)
            super().setup()

        def _api(self, method: str) -> bool:
            if not urlsplit(self.path).path.startswith("/api/"):
                return False
            from . import api_central
            api_central.handle(owner, self, method)
            return True

        def do_PUT(self) -> None:
            if not self._api("PUT"):
                self._reply(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "method_not_allowed"})

        def do_DELETE(self) -> None:
            if not self._api("DELETE"):
                self._reply(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "method_not_allowed"})

        def do_GET(self) -> None:
            if self._api("GET"):
                return
            parts = urlsplit(self.path)
            if not self._authorize():
                return
            query = {key: values[0] for key, values in parse_qs(parts.query).items()}
            routes = {
                "/v1/events": lambda: events_payload(query.get("after", "0")),
                "/v1/stations": lambda: {"stations": _station_rows(owner)},
                "/v1/irrigations": lambda: _irrigation_rows(owner, query),
                "/v1/overview": lambda: _overview(owner),
                "/v1/audit": lambda: _audit_rows(owner, query),
                "/v1/audit/verify": lambda: owner._service.db.audit.verify(),
                "/v1/services": lambda: owner._services.status() if owner._services is not None else {},
            }
            route = routes.get(parts.path)
            if route is None:
                self._reply(HTTPStatus.NOT_FOUND, {"error": "not_found"})
                return
            try:
                self._reply(HTTPStatus.OK, route())
            except ValueError as exc:
                self._reply(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except Exception:
                LOGGER.exception("Central admin could not read %s", parts.path)
                self._reply(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "internal_error"})

        def do_POST(self) -> None:
            if self._api("POST"):
                return
            if not self._authorize():
                return
            if self.path != "/v1/control":
                self._reply(HTTPStatus.NOT_FOUND, {"error": "not_found"})
                return
            command: dict[str, Any] = {}
            try:
                command = self._read_command()
                idempotency_key = self._idempotency_key()
                response, status = _execute_command(owner, command, idempotency_key, self._actor())
                self._reply(status, response)
                self._audit_command(command, status, results=response.get("results"))
            except ValueError as exc:
                self._reply(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                self._audit_command(command, HTTPStatus.BAD_REQUEST, error=str(exc))
            except LookupError as exc:
                self._reply(HTTPStatus.NOT_FOUND, {"error": str(exc)})
                self._audit_command(command, HTTPStatus.NOT_FOUND, error=str(exc))
            except AdminConflict as exc:
                self._reply(HTTPStatus.CONFLICT, {"error": str(exc)})
                self._audit_command(command, HTTPStatus.CONFLICT, error=str(exc))
            except TimeoutError:
                self._reply(HTTPStatus.REQUEST_TIMEOUT, {"error": "request_timeout"})
            except Exception:
                LOGGER.exception("Central admin control request failed")
                self._reply(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "internal_error"})

        def _authorize(self) -> bool:
            if owner._require_forwarded_https and self.headers.get("X-Forwarded-Proto", "").lower() != "https":
                self._reply(HTTPStatus.FORBIDDEN, {"error": "https_required"})
                return False
            authorization = self.headers.get("Authorization", "")
            supplied = authorization[7:] if authorization.startswith("Bearer ") else ""
            valid = bool(supplied) and hmac.compare_digest(
                supplied.encode("utf-8"), owner._token.encode("utf-8")
            )
            if not valid:
                self._reply(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
                path = urlsplit(self.path).path
                if path.startswith("/v1/"): 
                    owner._state.audit(SECURITY, "ADMIN_UNAUTHORIZED", "FAILURE", actor=self._actor(None),
                                       method=self.command, path=path,
                                       reason="missing token" if not supplied else "wrong token")
                return False
            return True

        def _client_ip(self) -> str:
            forwarded = self.headers.get("X-Forwarded-For", "")
            if owner._require_forwarded_https and forwarded:
                return forwarded.split(",")[0].strip()
            return self.client_address[0]

        def _actor(self, who: str | None = "admin-panel") -> Actor:
            return Actor("ADMIN", who, self._client_ip())

        def _audit_command(self, command: dict[str, Any], status: HTTPStatus, **details: Any) -> None:
            station = command.get("station_id") if isinstance(command.get("station_id"), str) else None
            owner._state.audit(ADMIN, "ADMIN_COMMAND", "SUCCESS" if status == HTTPStatus.OK else "FAILURE",
                               actor=self._actor(), ws_id=station if station and station.lower() != "all" else None,
                               command=command.get("action"), station_id=station, http_status=int(status),
                               duration_seconds=command.get("duration_seconds"),
                               target_volume_liters=command.get("target_volume_liters"), **details)

        def _read_command(self) -> dict[str, Any]:
            if self.headers.get("Transfer-Encoding"):
                raise ValueError("Transfer-Encoding is not supported")
            if self.headers.get_content_type() != "application/json":
                raise ValueError("Content-Type must be application/json")
            raw_length = self.headers.get("Content-Length")
            try:
                length = int(raw_length or "")
            except ValueError as exc:
                raise ValueError("Content-Length is required") from exc
            if length <= 0 or length > MAX_REQUEST_BYTES:
                raise ValueError("Request body must be between 1 and 16384 bytes")
            raw = self.rfile.read(length)
            try:
                body = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValueError("Request body must be valid UTF-8 JSON") from exc
            if not isinstance(body, dict):
                raise ValueError("Request body must be a JSON object")
            return body

        def _idempotency_key(self) -> str:
            value = self.headers.get("Idempotency-Key", "")
            try:
                normalized = str(UUID(value))
            except (ValueError, AttributeError):
                raise ValueError("Idempotency-Key must be a UUID")
            return normalized

        def _reply(self, status: HTTPStatus, value: dict[str, Any]) -> None:
            self._last_status = int(status)
            data = json.dumps(value, separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                self.wfile.write(data)
            except OSError:
                LOGGER.warning("Admin response write failed for client %s", self.client_address[0])
            self.close_connection = True

        def _reply_raw(self, status: HTTPStatus, data: bytes, content_type: str,
                       headers: dict[str, str] | None = None) -> None:
            self._last_status = int(status)
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                self.wfile.write(data)
            except OSError:
                LOGGER.warning("Admin response write failed for client %s", self.client_address[0])
            self.close_connection = True

        def log_message(self, _format: str, *_args: Any) -> None:
            LOGGER.info(
                "Central admin HTTP method=%s status=%s client=%s",
                self.command, getattr(self, "_last_status", "handled"), self.client_address[0],
            )

    return Handler


def _parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _irrigation_row(owner: CentralAdminServer, record: Any, views: dict[str, Any]) -> dict[str, Any]:
    live = record.status in (IrrigationStatus.AUTHORIZED, IrrigationStatus.WATERING)
    elapsed, volume, flow = record.duration_s, record.total_volume_l, None
    if live:
        telemetry = getattr(owner._service, "latest_telemetry", {}).get(record.ws_id)
        if telemetry is not None and telemetry.request_id == record.request_id:
            elapsed, volume, flow = telemetry.duration_seconds, telemetry.accumulated_volume_liters, telemetry.flow_rate_lpm
        elif record.status is IrrigationStatus.WATERING:
            started = _parse_time(record.started_at)
            if started is not None:
                elapsed = max(0.0, (datetime.now(timezone.utc) - started).total_seconds())
    view = views.get(record.ws_id)
    return {
        "request_id": record.request_id,
        "station_id": record.ws_id,
        "location": view.location if view else None,
        "operator_id": record.operator_id,
        "status": record.status.value,
        "live": live,
        "deny_reason": record.deny_reason.value if record.deny_reason else None,
        "end_reason": record.end_reason.value if record.end_reason else None,
        "duration_seconds": record.requested_duration_s,
        "target_volume_liters": record.requested_volume_l,
        "requested_at": record.requested_at,
        "started_at": record.started_at,
        "ended_at": record.ended_at,
        "elapsed_seconds": elapsed,
        "volume_liters": volume,
        "flow_rate_lpm": flow,
    }


def _station_rows(owner: CentralAdminServer) -> list[dict[str, Any]]:
    live = owner._service.db.live_irrigations()
    views = owner._state.snapshot(registered_only=True)
    by_id = {view.ws_id: view for view in views}
    rows = []
    for view in views:
        irrigation = live.get(view.ws_id)
        rows.append({
            "station_id": view.ws_id,
            "location": view.location,
            "status": view.status.value,
            "admin_state": view.admin_state.value,
            "operator_id": view.operator_id,
            "flow_rate_lpm": view.flow_rate_lpm,
            "total_volume_liters": view.accumulated_volume_liters,
            "fault": view.fault,
            "request_id": irrigation.request_id if irrigation else None,
            "irrigation": _irrigation_row(owner, irrigation, by_id) if irrigation else None,
            "key": owner._state.key_info(view.ws_id),
        })
    return rows


def _irrigation_rows(owner: CentralAdminServer, query: dict[str, str]) -> dict[str, Any]:
    raw_limit = query.get("limit", str(RECENT_IRRIGATIONS_LIMIT))
    try:
        limit = int(raw_limit)
    except ValueError:
        raise ValueError("limit must be a whole number") from None
    limit = max(1, min(limit, 500))
    views = {view.ws_id: view for view in owner._state.snapshot(registered_only=True)}
    db = owner._service.db
    live = [_irrigation_row(owner, record, views)
            for record in sorted(db.live_irrigations().values(), key=lambda r: r.requested_at)]
    scope = query.get("scope", "all")
    if scope not in {"all", "live", "recent"}:
        raise ValueError("scope must be all, live, or recent")
    recent: list[dict[str, Any]] = []
    if scope != "live":
        finished = [record for record in db.list_irrigations()
                    if record.status not in (IrrigationStatus.AUTHORIZED, IrrigationStatus.WATERING)]
        recent = [_irrigation_row(owner, record, views) for record in reversed(finished[-limit:])]
    result: dict[str, Any] = {}
    if scope != "recent":
        result["live"] = live
    if scope != "live":
        result["recent"] = recent
    return result


def _overview(owner: CentralAdminServer) -> dict[str, Any]:
    views = owner._state.snapshot(registered_only=True)
    counts = {status.value: 0 for status in StationStatus}
    for view in views:
        counts[view.status.value] += 1
    return {
        "stations": len(views),
        "by_status": counts,
        "blocked": sum(1 for view in views if view.admin_state.value == "BLOCKED"),
        "monitors_connected": len(owner._state.connected_ws_ids()),
        "live_irrigations": len(owner._service.db.live_irrigations()),
    }


def _audit_rows(owner: CentralAdminServer, query: dict[str, str]) -> dict[str, Any]:
    try:
        limit = int(query.get("limit", "100"))
        after = int(query["after"]) if "after" in query else None
    except ValueError as exc:
        raise ValueError("limit and after must be whole numbers") from exc
    since = parse_query_time(query.get("from"))
    until = parse_query_time(query.get("to"), end_of_day=True)
    log = owner._service.db.audit
    return {"entries": log.query(limit=limit, after=after, ws_id=query.get("ws_id"), category=query.get("category"),
                                 outcome=query.get("outcome"), action=query.get("action"),
                                 since=since, until=until),
            "counts": log.counts()}


SYSTEM_ACTIONS = {"set_token_ttl", "service"}


def _execute_system_command(owner: CentralAdminServer, body: dict[str, Any],
                            actor: Actor | None) -> tuple[dict[str, Any], HTTPStatus]:
    services = getattr(owner, "_services", None)
    if services is None:
        raise AdminConflict("runtime controls are not available in this Central")
    action = body["action"]
    if action == "set_token_ttl":
        if set(body) != {"action", "seconds"}:
            raise ValueError('body must be {"action": "set_token_ttl", "seconds": N}')
        return {"token_ttl_seconds": services.set_token_ttl(body["seconds"], actor)}, HTTPStatus.OK
    if set(body) != {"action", "name", "state"} or body.get("state") not in {"on", "off"}:
        raise ValueError('body must be {"action": "service", "name": "api_central"|"registry", "state": "on"|"off"}')
    return services.set_service(str(body.get("name")), body["state"] == "on", actor), HTTPStatus.OK


def _execute_tamper(owner: CentralAdminServer, body: dict[str, Any], action: str,
                    actor: Actor | None) -> tuple[dict[str, Any], HTTPStatus]:
    unknown = set(body) - {"action", "station_id"}
    if unknown:
        raise ValueError(f"unknown field(s): {', '.join(sorted(unknown))}")
    ws_id = body.get("station_id")
    if not isinstance(ws_id, str) or not owner._state.is_registered(ws_id.strip()):
        raise LookupError("unknown station_id")
    ws_id = ws_id.strip()
    if action == "tamper_key":
        version = owner._service.tamper_key(ws_id, actor)
        if version is None:
            raise AdminConflict("this station has no active encryption key")
    else:
        version = owner._service.untamper_key(ws_id, actor)
        if version is None:
            raise AdminConflict("this station's key is not changed at WM_Central")
    return {"results": [{"station_id": ws_id, "accepted": True, "key_version": version,
                         "tampered": action == "tamper_key"}]}, HTTPStatus.OK


def _execute_command(owner: CentralAdminServer, body: dict[str, Any], idempotency_key: str,
                     actor: Actor | None = None) -> tuple[dict[str, Any], HTTPStatus]:
    action = body.get("action")
    if isinstance(action, str) and action in SYSTEM_ACTIONS:
        return _execute_system_command(owner, body, actor)
    station_selector = body.get("station_id")
    if action in {"tamper_key", "untamper_key"}:
        return _execute_tamper(owner, body, action, actor)
    if not isinstance(action, str) or action not in {"start", "block", "activate", "stop", "restore_keys"}:
        raise ValueError("action must be start, block, activate, stop, restore_keys, tamper_key, untamper_key, "
                         + ", ".join(sorted(SYSTEM_ACTIONS)))
    if not isinstance(station_selector, str) or not station_selector.strip():
        raise ValueError("station_id must be a registered ID or 'all'")
    station_selector = station_selector.strip()
    station_views = owner._state.snapshot(registered_only=True)
    stations = {view.ws_id: view for view in station_views}
    all_stations = station_selector.lower() == "all"
    if all_stations:
        targets = [view.ws_id for view in station_views]
    elif station_selector in stations:
        targets = [station_selector]
    else:
        raise LookupError("unknown station_id")

    allowed = {"action", "station_id"}
    if action == "start":
        allowed |= {"duration_seconds", "target_volume_liters"}
    unknown = set(body) - allowed
    if unknown:
        raise ValueError(f"unknown field(s): {', '.join(sorted(unknown))}")

    results: list[dict[str, Any]] = []
    if action == "restore_keys":
        if all_stations:
            for ws_id, revoked in owner._state.restore_all_keys(actor=actor):
                if revoked is None:
                    results.append({"station_id": ws_id, "accepted": False, "reason": "NO_ACTIVE_KEY"})
                    continue
                feed().record("LOCAL", f"WM_WS_M {ws_id}", "KEYS_RESTORED", ws_id=ws_id,
                              detail=f"key v{revoked} revoked for all stations by the admin; "
                                     "station offline until it authenticates again")
                results.append({"station_id": ws_id, "accepted": True, "revoked_key_version": revoked})
            if not any(row["accepted"] for row in results):
                raise AdminConflict("no station has an active encryption key")
            return {"results": results}, HTTPStatus.OK
        ws_id = targets[0]
        revoked = owner._state.restore_keys(ws_id, actor=actor)
        if revoked is None:
            raise AdminConflict("this station has no active encryption key")
        feed().record("LOCAL", f"WM_WS_M {ws_id}", "KEYS_RESTORED", ws_id=ws_id,
                      detail=f"key v{revoked} revoked by the admin panel; station offline until it authenticates again")
        return {"results": [{"station_id": ws_id, "accepted": True, "revoked_key_version": revoked}]}, HTTPStatus.OK

    if action == "start":
        duration, target = body.get("duration_seconds"), body.get("target_volume_liters")
        if duration is not None and target is not None:
            raise ValueError("choose duration_seconds or target_volume_liters, not both")
        if "duration_seconds" in body:
            if isinstance(duration, bool) or not isinstance(duration, int) or duration <= 0:
                raise ValueError("duration_seconds must be a positive whole number")
        if "target_volume_liters" in body:
            if isinstance(target, bool) or not isinstance(target, (int, float)) or not math.isfinite(target) or target <= 0:
                raise ValueError("target_volume_liters must be a positive finite number")
        operator_id = CENTRAL_OPERATOR_ID
        skipped: list[dict[str, Any]] = []
        if all_stations:
            skipped = [{"station_id": ws_id, "status": "SKIPPED", "reason": stations[ws_id].status.value}
                       for ws_id in targets if stations[ws_id].status is not StationStatus.AVAILABLE]
            targets = [ws_id for ws_id in targets if stations[ws_id].status is StationStatus.AVAILABLE]
        if not targets:
            raise AdminConflict("no eligible stations are available")
        for ws_id in targets:
            request_id = str(uuid5(NAMESPACE_URL, f"wm-admin-request:{idempotency_key}:{ws_id}"))
            request = owner._service.start_irrigation(
                ws_id,
                duration if "duration_seconds" in body else None,
                operator_id,
                target if "target_volume_liters" in body else None,
                request_id=request_id,
            )
            record = owner._service.db.get_irrigation(request)
            results.append({
                "station_id": ws_id,
                "request_id": request,
                "status": record.status.value if record else "UNKNOWN",
                "reason": record.deny_reason.value if record and record.deny_reason else None,
            })
        accepted = any(result["status"] == IrrigationStatus.AUTHORIZED.value for result in results)
        return {"results": results + skipped}, HTTPStatus.OK if accepted else HTTPStatus.CONFLICT

    if action == "stop":
        live = owner._service.db.live_irrigations()
        targets = [ws_id for ws_id in targets if ws_id in live]
        if not targets:
            raise AdminConflict("no active irrigation matches station_id")
        for ws_id in targets:
            record = live[ws_id]
            command_id = str(uuid5(NAMESPACE_URL, f"wm-admin-command:{idempotency_key}:stop:{ws_id}:{record.request_id}"))
            accepted = owner._service.issue_station_command(
                "STOP_IRRIGATION", ws_id, request_id=record.request_id, command_id=command_id
            )
            results.append({"station_id": ws_id, "request_id": record.request_id, "accepted": accepted})
    else:
        event_type = "BLOCK_WS" if action == "block" else "ACTIVATE_WS"
        for ws_id in targets:
            command_id = str(uuid5(NAMESPACE_URL, f"wm-admin-command:{idempotency_key}:{action}:{ws_id}"))
            accepted = owner._service.issue_station_command(event_type, ws_id, command_id=command_id)
            results.append({"station_id": ws_id, "accepted": accepted})

    accepted_any = any(row["accepted"] for row in results)
    return {"results": results}, HTTPStatus.OK if accepted_any else HTTPStatus.CONFLICT


STATUS_ANSI = {
    "AVAILABLE": "32",
    "WATERING": "1;32",
    "LEAK": "31",
    "OUT_OF_SERVICE": "38;5;208",
    "DISCONNECTED": "90",
}


def format_status_response(value: dict[str, Any], *, color: bool | None = None) -> str:
    if color is None:
        color = sys.stdout.isatty() and "NO_COLOR" not in os.environ
    color = bool(color) and "NO_COLOR" not in os.environ
    stations = value.get("stations", [])
    lines = ["STATION     LOCATION                 STATUS             FLOW L/M    TOTAL L  OPERATOR   REQUEST ID"]
    for row in stations:
        status = "Out of Service" if row["status"] == "OUT_OF_SERVICE" else row["status"]
        if row["status"] == "WATERING":
            status = "● " + status
        visible_status = status
        if color and row["status"] in STATUS_ANSI:
            status = f"\033[{STATUS_ANSI[row['status']]}m{status}\033[0m"
            status_column = status + " " * max(0, 18 - len(visible_status))
        else:
            status_column = f"{status:<18}"
        operator_id = row.get("operator_id") if row["status"] == "WATERING" else None
        lines.append(
            f"{row['station_id']:<11} {row['location']:<24} {status_column} "
            f"{row['flow_rate_lpm'] if row['flow_rate_lpm'] is not None else '-':>8} "
            f"{row['total_volume_liters'] if row['total_volume_liters'] is not None else '-':>9}  "
            f"{operator_id or '-':<10} "
            f"{row['request_id'] or '-'}"
        )
        if row["fault"]:
            lines.append(f"    fault: {row['fault']}")
    if not stations:
        lines.append("(no stations registered)")
    return "\n".join(lines)
