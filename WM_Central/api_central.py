from __future__ import annotations

import hmac
import logging
from datetime import datetime, timezone
from http import HTTPStatus
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit
from uuid import UUID, uuid4

from common.security import valid_ws_id

from . import admin_api
from .audit import API, Actor
from .database import CENTRAL_OPERATOR_ID
from .models import StationStatus
from common.kafka_contract import LOCAL_OPERATOR_ID


LOGGER = logging.getLogger("wm_central.api_central")
PREFIX = "/api/v1"
EVENTS_DEFAULT_LIMIT = 50
PROBLEM_OUTCOMES = ("FAILURE", "ALERT")
SYSTEM_OPERATORS = {CENTRAL_OPERATOR_ID, LOCAL_OPERATOR_ID}

READ, ADMIN = "read", "admin"


def handle(owner: Any, handler: Any, method: str) -> None:
    parts = urlsplit(handler.path)
    path = parts.path.rstrip("/") or "/"
    query = {key: values[0] for key, values in parse_qs(parts.query).items()}

    if owner._require_forwarded_https and handler.headers.get("X-Forwarded-Proto", "").lower() != "https":
        handler._reply(HTTPStatus.FORBIDDEN, {"error": "https_required"})
        return
    if method == "GET" and path == f"{PREFIX}/health":
        handler._reply(HTTPStatus.OK, {"status": "ok", "service": "API_Central", "time": _now()})
        return
    if not path.startswith(PREFIX + "/"):
        handler._reply(HTTPStatus.NOT_FOUND, {"error": "not_found"})
        return

    segments = [unquote(piece) for piece in path[len(PREFIX) + 1:].split("/")]
    needed = READ if method == "GET" else ADMIN
    scope = _scope(owner, handler)
    if scope is None:
        handler._reply(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
        _audit_denied(owner, handler, method, path, "missing token" if not _bearer(handler) else "wrong token")
        return
    if needed == ADMIN and scope != ADMIN:
        handler._reply(HTTPStatus.FORBIDDEN, {"error": "forbidden", "detail": "this token is read-only"})
        _audit_denied(owner, handler, method, path, f"{scope} token cannot {method}")
        return

    try:
        if method == "GET":
            _get(owner, handler, segments, query)
        elif method in {"PUT", "DELETE"}:
            _write(owner, handler, method, segments)
        else:
            handler._reply(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "method_not_allowed"})
    except ValueError as exc:
        handler._reply(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
    except Exception:
        LOGGER.exception("API_Central could not serve %s %s", method, path)
        handler._reply(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "internal_error"})



def _bearer(handler: Any) -> str:
    authorization = handler.headers.get("Authorization", "")
    return authorization[7:] if authorization.startswith("Bearer ") else ""


def _matches(supplied: str, expected: str | None) -> bool:
    return bool(supplied) and bool(expected) and hmac.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8"))


def _scope(owner: Any, handler: Any) -> str | None:
    supplied = _bearer(handler)
    if _matches(supplied, owner._token):
        return ADMIN
    if _matches(supplied, getattr(owner, "_read_token", None)):
        return READ
    return None


def _actor(handler: Any, scope: str | None) -> Actor:
    who = {ADMIN: "api-admin", READ: "api-reader"}.get(scope or "", None)
    return Actor("API_CLIENT", who, handler._client_ip())


def _audit_denied(owner: Any, handler: Any, method: str, path: str, reason: str) -> None:
    owner._state.audit(API, "API_UNAUTHORIZED", "FAILURE", actor=_actor(handler, None),
                       method=method, path=path, reason=reason)



def _get(owner: Any, handler: Any, segments: list[str], query: dict[str, str]) -> None:
    if segments == ["summary"]:
        handler._reply(HTTPStatus.OK, _summary(owner))
    elif segments == ["stations"]:
        handler._reply(HTTPStatus.OK, {"stations": station_rows(owner)})
    elif len(segments) == 2 and segments[0] == "stations":
        ws_id = segments[1]
        row = next((r for r in station_rows(owner) if r["station_id"] == ws_id), None) if valid_ws_id(ws_id) else None
        if row is None:
            handler._reply(HTTPStatus.NOT_FOUND, {"error": "unknown station"})
        else:
            handler._reply(HTTPStatus.OK, row)
    elif segments == ["operators"]:
        handler._reply(HTTPStatus.OK, {"operators": operator_rows(owner)})
    elif segments == ["irrigations"]:
        handler._reply(HTTPStatus.OK, admin_api._irrigation_rows(owner, query))
    elif segments == ["events"]:
        handler._reply(HTTPStatus.OK, _events(owner, query))
    else:
        handler._reply(HTTPStatus.NOT_FOUND, {"error": "not_found"})


def station_rows(owner: Any) -> list[dict[str, Any]]:
    db = owner._service.db
    rows = []
    for row in admin_api._station_rows(owner):
        credential = db.get_credential(row["station_id"])
        rows.append({
            "station_id": row["station_id"],
            "location": row["location"],
            "status": row["status"],
            "connected": row["status"] != StationStatus.DISCONNECTED.value,
            "activation": row["admin_state"],
            "registration": {
                "registered": credential is not None,
                "registered_at": credential.issued_at if credential else None,
            },
            "key": row["key"],
            "fault": row["fault"],
            "operator_id": row["operator_id"],
            "flow_rate_lpm": row["flow_rate_lpm"],
            "total_volume_liters": row["total_volume_liters"],
            "irrigation": row["irrigation"],
        })
    return rows


def operator_rows(owner: Any) -> list[dict[str, Any]]:
    db = owner._service.db
    live = db.live_irrigations()
    last_request: dict[str, Any] = {}
    for record in db.list_irrigations():
        if record.operator_id and (record.operator_id not in last_request
                                   or record.requested_at >= last_request[record.operator_id].requested_at):
            last_request[record.operator_id] = record
    rows = []
    for operator in owner._state.operators():
        last = last_request.get(operator.operator_id)
        rows.append({
            "operator_id": operator.operator_id,
            "name": operator.name,
            "kind": "system" if operator.operator_id in SYSTEM_OPERATORS else "field",
            "active": operator.active,
            "last_seen_at": operator.last_seen_at,
            "live_irrigations": sorted(r.ws_id for r in live.values() if r.operator_id == operator.operator_id),
            "last_request": None if last is None else {
                "request_id": last.request_id, "station_id": last.ws_id, "status": last.status.value,
                "requested_at": last.requested_at,
                "deny_reason": last.deny_reason.value if last.deny_reason else None,
            },
        })
    return rows


def _summary(owner: Any) -> dict[str, Any]:
    operators = owner._state.operators()
    return {
        "time": _now(),
        "overview": admin_api._overview(owner),
        "operators": {
            "field": sum(1 for o in operators if o.operator_id not in SYSTEM_OPERATORS),
            "active": sum(1 for o in operators if o.operator_id not in SYSTEM_OPERATORS and o.active),
        },
        "audit": owner._service.db.audit.counts(),
    }


def _events(owner: Any, query: dict[str, str]) -> dict[str, Any]:
    try:
        limit = int(query.get("limit", str(EVENTS_DEFAULT_LIMIT)))
        after = int(query["after"]) if "after" in query else None
    except ValueError as exc:
        raise ValueError("limit and after must be whole numbers") from exc
    everything = query.get("all") in {"1", "true", "yes"}
    log = owner._service.db.audit
    entries = log.query(limit=limit, after=after, ws_id=query.get("ws_id") or None,
                        outcomes=None if everything else PROBLEM_OUTCOMES)
    return {"entries": [public_entry(entry) for entry in entries], "counts": log.counts()}


def public_entry(entry: dict[str, Any]) -> dict[str, Any]:
    details = {key: value for key, value in (entry.get("details") or {}).items()
               if not (key == "ip" or key.endswith("_ip"))}
    return {
        "audit_id": entry["audit_id"], "ts": entry["ts"], "category": entry["category"],
        "action": entry["action"], "outcome": entry["outcome"], "actor_type": entry["actor_type"],
        "actor_id": entry["actor_id"], "ws_id": entry["ws_id"], "details": details,
    }

def _write(owner: Any, handler: Any, method: str, segments: list[str]) -> None:
    if len(segments) == 3 and segments[0] == "stations" and segments[2] == "activation" and method == "PUT":
        body = handler._read_command()
        state = body.get("state")
        if set(body) != {"state"} or state not in {"ACTIVE", "BLOCKED"}:
            raise ValueError('body must be {"state": "ACTIVE"} or {"state": "BLOCKED"}')
        command = {"action": "activate" if state == "ACTIVE" else "block", "station_id": segments[1]}
    elif len(segments) == 3 and segments[0] == "stations" and segments[2] == "key" and method == "DELETE":
        command = {"action": "restore_keys", "station_id": segments[1]}
    else:
        handler._reply(HTTPStatus.NOT_FOUND, {"error": "not_found"})
        return

    actor = _actor(handler, ADMIN)
    status: HTTPStatus
    try:
        if command["station_id"].lower() == "all":
            raise ValueError("API_Central acts on one station at a time")
        response, status = admin_api._execute_command(owner, command, _idempotency_key(handler), actor)
    except LookupError as exc:
        response, status = {"error": str(exc)}, HTTPStatus.NOT_FOUND
    except admin_api.AdminConflict as exc:
        response, status = {"error": str(exc)}, HTTPStatus.CONFLICT
    except ValueError as exc:
        response, status = {"error": str(exc)}, HTTPStatus.BAD_REQUEST
    handler._reply(status, response)
    owner._state.audit(API, "API_COMMAND", "SUCCESS" if status == HTTPStatus.OK else "FAILURE", actor=actor,
                       ws_id=command["station_id"] if valid_ws_id(command["station_id"]) else None,
                       method=method, command=command["action"], http_status=int(status),
                       error=response.get("error"))


def _idempotency_key(handler: Any) -> str:
    value = handler.headers.get("Idempotency-Key")
    if not value:
        return str(uuid4())
    try:
        return str(UUID(value))
    except ValueError:
        raise ValueError("Idempotency-Key must be a UUID") from None


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
