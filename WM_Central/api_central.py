from __future__ import annotations

from common import messages

import csv
import hmac
import io
import json
import logging
import re
from datetime import datetime, timezone
from http import HTTPStatus
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit
from uuid import UUID, uuid4

from common.event_panel import feed
from common.security import valid_ws_id

from . import admin_api
from .audit import API, OUTCOMES, WEATHER, Actor, parse_query_time
from .audit_text import describe
from .database import CENTRAL_OPERATOR_ID, location_key
from .models import StationStatus
from common.kafka_contract import LOCAL_OPERATOR_ID


LOGGER = logging.getLogger("wm_central.api_central")
PREFIX = "/api/v1"
EVENTS_DEFAULT_LIMIT = 50
EVENTS_MAX_LIMIT = 500
TEXT_SEARCH_SCAN = 5000
PROBLEM_OUTCOMES = ("FAILURE", "ALERT")
SYSTEM_OPERATORS = {CENTRAL_OPERATOR_ID, LOCAL_OPERATOR_ID}
OPERATOR_ONLINE_SECONDS = 300
CATEGORIES = ("AUTH", "REGISTRY", "KEYS", "SECURITY", "STATION", "IRRIGATION", "ADMIN", "API", "WEATHER", "SYSTEM")

READ, ADMIN, WEATHER_SCOPE = "read", "admin", "weather"
LOCATION_MAX = 64
REASON_MAX = 120
CONDITIONS_MAX = 64


def handle(owner: Any, handler: Any, method: str) -> None:
    parts = urlsplit(handler.path)
    path = parts.path.rstrip("/") or "/"
    query = {key: values[0] for key, values in parse_qs(parts.query).items()}

    if owner._require_forwarded_https and handler.headers.get("X-Forwarded-Proto", "").lower() != "https":
        handler._reply(HTTPStatus.FORBIDDEN, {"error": "https_required"})
        return
    services = getattr(owner, "_services", None)
    if services is not None and not services.api_enabled:
        handler._reply(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "api_central_stopped",
                                                        "detail": "API_Central was stopped by the admin"})
        return
    if method == "GET" and path == f"{PREFIX}/health":
        handler._reply(HTTPStatus.OK, {"status": "ok", "service": "API_Central", "time": _now()})
        return
    if not path.startswith(PREFIX + "/"):
        handler._reply(HTTPStatus.NOT_FOUND, {"error": "not_found"})
        return

    segments = [unquote(piece) for piece in path[len(PREFIX) + 1:].split("/")]
    scope = _scope(owner, handler)
    if scope is None:
        _audit_denied(owner, handler, method, path, "missing token" if not _bearer(handler) else "wrong token")
        handler._reply(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
        return
    denied = _forbidden(scope, method, segments)
    if denied:
        _audit_denied(owner, handler, method, path, f"{scope} token cannot {method} {'/'.join(segments)}",
                      scope=scope)
        handler._reply(HTTPStatus.FORBIDDEN, {"error": "forbidden", "detail": denied})
        return

    try:
        if segments and segments[0] == "weather":
            _weather(owner, handler, method, segments, scope)
        elif method == "GET":
            _get(owner, handler, segments, query, scope)
        elif method in {"POST", "PUT", "DELETE"}:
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
    if _matches(supplied, getattr(owner, "_weather_token", None)):
        return WEATHER_SCOPE
    return None


def _is_weather_write(method: str, segments: list[str]) -> bool:
    if method == "PUT" and segments == ["weather", "status"]:
        return True
    return (len(segments) == 3 and segments[0] == "weather"
            and ((segments[1] == "alerts" and method in {"PUT", "DELETE"})
                 or (segments[1] == "readings" and method in {"PUT", "DELETE"})))


def _forbidden(scope: str, method: str, segments: list[str]) -> str | None:
    if scope == ADMIN:
        return None
    if scope == WEATHER_SCOPE:
        if (method == "GET" and segments == ["weather"]) or _is_weather_write(method, segments):
            return None
        return "the weather token may only report weather alerts and readings"
    if method != "GET":
        return "this token is read-only"
    return None


def _actor(handler: Any, scope: str | None) -> Actor:
    who = {ADMIN: "api-admin", READ: "api-reader", WEATHER_SCOPE: "wm-weather"}.get(scope or "", None)
    return Actor("API_CLIENT", who, handler._client_ip())


def _audit_denied(owner: Any, handler: Any, method: str, path: str, reason: str, scope: str | None = None) -> None:
    owner._state.audit(API, "API_UNAUTHORIZED", "FAILURE", actor=_actor(handler, scope),
                       method=method, path=path, reason=reason)



def _get(owner: Any, handler: Any, segments: list[str], query: dict[str, str], scope: str) -> None:
    if segments == ["whoami"]:
        handler._reply(HTTPStatus.OK, {"scope": scope})
    elif segments == ["meta"]:
        handler._reply(HTTPStatus.OK, {"categories": list(CATEGORIES), "outcomes": sorted(OUTCOMES),
                                       "stations": [row["station_id"] for row in admin_api._station_rows(owner)],
                                       "operators": [o["operator_id"] for o in operator_rows(owner) if o["seen"]],
                                       "actions": owner._service.db.audit.actions()})
    elif segments == ["events", "export"]:
        _export(owner, handler, query, scope)
    elif segments == ["events", "verify"]:
        handler._reply(HTTPStatus.OK, owner._service.db.audit.verify())
    elif segments == ["summary"]:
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
        handler._reply(HTTPStatus.OK, _events(owner, query, with_ip=scope == ADMIN))
    elif segments == ["security"]:
        services = getattr(owner, "_services", None)
        handler._reply(HTTPStatus.OK, services.status() if services is not None else {})
    else:
        handler._reply(HTTPStatus.NOT_FOUND, {"error": "not_found"})


def station_rows(owner: Any) -> list[dict[str, Any]]:
    db = owner._service.db
    alerts = db.weather_alerts()
    rows = []
    for row in admin_api._station_rows(owner):
        alert = alerts.get(location_key(row["location"]))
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
            "token": db.auth_token_info(row["station_id"]),
            "key": row["key"],
            "crypto_error": (messages.ws_unintelligible(row["station_id"])
                             if owner._state.crypto_error(row["station_id"]) else None),
            "parked_messages": db.parked_count(row["station_id"]),
            "fault": row["fault"],
            "operator_id": row["operator_id"],
            "flow_rate_lpm": row["flow_rate_lpm"],
            "total_volume_liters": row["total_volume_liters"],
            "irrigation": row["irrigation"],
            "weather": {
                "held": alert is not None,
                "location": alert.location if alert else None,
                "reason": alert.reason if alert else None,
                "raised_at": alert.raised_at if alert else None,
            },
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
    now = datetime.now(timezone.utc)
    for operator in owner._state.operators():
        last = last_request.get(operator.operator_id)
        watering = sorted(r.ws_id for r in live.values() if r.operator_id == operator.operator_id)
        seen_at = _parse(operator.last_seen_at)
        online = seen_at is not None and (now - seen_at).total_seconds() <= OPERATOR_ONLINE_SECONDS
        rows.append({
            "operator_id": operator.operator_id,
            "name": operator.name,
            "kind": "system" if operator.operator_id in SYSTEM_OPERATORS else "field",
            "active": operator.active,
            "seen": bool(operator.last_seen_at or watering or last),
            "online": online or bool(watering),
            "last_seen_at": operator.last_seen_at,
            "live_irrigations": watering,
            "last_request": None if last is None else {
                "request_id": last.request_id, "station_id": last.ws_id, "status": last.status.value,
                "requested_at": last.requested_at,
                "deny_reason": last.deny_reason.value if last.deny_reason else None,
            },
        })
    return rows


def _summary(owner: Any) -> dict[str, Any]:
    field = [o for o in operator_rows(owner) if o["kind"] == "field"]
    return {
        "time": _now(),
        "overview": admin_api._overview(owner),
        "operators": {
            "authorised": sum(1 for o in field if o["active"]),
            "seen": sum(1 for o in field if o["seen"]),
            "online": sum(1 for o in field if o["online"]),
        },
        "audit": owner._service.db.audit.counts(),
    }


ACTION_PATTERN = re.compile(r"^[A-Z0-9_]{1,64}$")
EXPORT_MAX_ROWS = 5000
EXPORT_SCAN_MAX = 100_000
EXPORT_FORMATS = ("csv", "json")
EXPORT_COLUMNS = ("audit_id", "ts", "category", "action", "outcome", "actor_type", "actor_id", "ws_id")


def _event_filters(query: dict[str, str]) -> dict[str, Any]:
    """Validate the audit-log filters shared by ``/events`` and ``/events/export``."""
    category = query.get("category") or None
    if category is not None and category not in CATEGORIES:
        raise ValueError("unknown category")
    outcome = query.get("outcome") or None
    if outcome is not None and outcome not in OUTCOMES:
        raise ValueError("unknown outcome")
    action = query.get("action") or None
    if action is not None and not ACTION_PATTERN.match(action):
        raise ValueError("action must be an event name such as AUTH_FAILED")
    since = parse_query_time(query.get("from"))
    until = parse_query_time(query.get("to"), end_of_day=True)
    if since and until and since > until:
        raise ValueError("'from' must not be later than 'to'")
    everything = query.get("all") in {"1", "true", "yes"} or outcome is not None or action is not None
    return {"ws_id": query.get("ws_id") or None, "category": category, "outcome": outcome, "action": action,
            "actor": query.get("actor") or None, "since": since, "until": until,
            "outcomes": None if everything else PROBLEM_OUTCOMES}


def _whole_number(query: dict[str, str], name: str) -> int | None:
    value = query.get(name)
    if not value:
        return None
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError("limit, after and before must be whole numbers") from exc


def _text_match(entry: dict[str, Any], text: str) -> bool:
    haystack = " ".join(str(entry.get(k) or "") for k in ("message", "action", "ws_id", "actor_id")).lower()
    return text in haystack


def _events(owner: Any, query: dict[str, str], with_ip: bool = False) -> dict[str, Any]:
    limit = max(1, min(_whole_number(query, "limit") or EVENTS_DEFAULT_LIMIT, EVENTS_MAX_LIMIT))
    after, before = _whole_number(query, "after"), _whole_number(query, "before")
    filters = _event_filters(query)
    log = owner._service.db.audit
    text = (query.get("q") or "").strip().lower()
    if not text:
        entries = [public_entry(e, with_ip) for e in log.query(limit=limit, after=after, before=before, **filters)]
    else:
        entries, scanned, cursor = [], 0, before
        while len(entries) < limit and scanned < TEXT_SEARCH_SCAN:
            batch = log.query(limit=EVENTS_MAX_LIMIT, after=after, before=cursor, **filters)
            if not batch:
                break
            scanned += len(batch)
            for raw in batch:
                entry = public_entry(raw, with_ip)
                if _text_match(entry, text):
                    entries.append(entry)
                    if len(entries) >= limit:
                        break
            if after is not None:
                after = batch[-1]["audit_id"]
            else:
                cursor = batch[-1]["audit_id"]
    return {"entries": entries, "counts": log.counts(),
            "oldest": min((e["audit_id"] for e in entries), default=None)}


def _export_rows(owner: Any, query: dict[str, str], with_ip: bool) -> tuple[list[dict[str, Any]], bool]:
    """Matching entries, oldest first, at most ``EXPORT_MAX_ROWS``; the flag says whether more matched."""
    filters = _event_filters(query)
    cursor = _whole_number(query, "after") or 0
    before = _whole_number(query, "before")
    text = (query.get("q") or "").strip().lower()
    log = owner._service.db.audit
    rows: list[dict[str, Any]] = []
    scanned = 0
    while scanned < EXPORT_SCAN_MAX:
        batch = log.query(limit=EVENTS_MAX_LIMIT, after=cursor, before=before, **filters)
        if not batch:
            return rows, False
        scanned += len(batch)
        for raw in batch:
            entry = public_entry(raw, with_ip)
            if text and not _text_match(entry, text):
                continue
            if len(rows) >= EXPORT_MAX_ROWS:
                return rows, True
            if with_ip:
                entry["hash"] = raw["hash"]
            rows.append(entry)
        cursor = batch[-1]["audit_id"]
    return rows, True


def _export(owner: Any, handler: Any, query: dict[str, str], scope: str) -> None:
    fmt = (query.get("format") or "csv").lower()
    if fmt not in EXPORT_FORMATS:
        raise ValueError("format must be csv or json")
    with_ip = scope == ADMIN
    rows, truncated = _export_rows(owner, query, with_ip)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    applied = {key: value for key, value in query.items()
               if key in {"ws_id", "category", "outcome", "action", "actor", "from", "to", "q", "all",
                          "after", "before"} and value}
    if fmt == "json":
        body = json.dumps({"exported_at": _now(), "filters": applied, "count": len(rows), "truncated": truncated,
                           "continue_after": rows[-1]["audit_id"] if truncated and rows else None,
                           "entries": rows}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        content_type = "application/json; charset=utf-8"
    else:
        out = io.StringIO()
        columns = EXPORT_COLUMNS + (("source_ip",) if with_ip else ()) + ("message", "details")
        columns += ("hash",) if with_ip else ()
        writer = csv.writer(out)
        writer.writerow(columns)
        for row in rows:
            writer.writerow([_csv_cell(json.dumps(row["details"], ensure_ascii=False, sort_keys=True)
                                       if name == "details" else row.get(name)) for name in columns])
        body = out.getvalue().encode("utf-8")
        content_type = "text/csv; charset=utf-8"
    owner._state.audit(API, "AUDIT_EXPORT", "INFO", actor=_actor(handler, scope), format=fmt, rows=len(rows),
                       truncated=truncated or None, filters=applied or None)
    headers = {"Content-Disposition": f'attachment; filename="audit_{stamp}.{fmt}"'}
    if truncated:
        headers["X-WM-Truncated"] = "1"
    handler._reply_raw(HTTPStatus.OK, body, content_type, headers)


def _csv_cell(value: Any) -> Any:
    """Neutralise spreadsheet formulas (CSV injection) in text cells."""
    if isinstance(value, str) and value[:1] in {"=", "+", "-", "@", "\t", "\r"}:
        return "'" + value
    return "" if value is None else value


def public_entry(entry: dict[str, Any], with_ip: bool = False) -> dict[str, Any]:

    details = {key: value for key, value in (entry.get("details") or {}).items()
               if with_ip or not (key == "ip" or key.endswith("_ip"))}
    public = {
        "audit_id": entry["audit_id"], "ts": entry["ts"], "category": entry["category"],
        "action": entry["action"], "outcome": entry["outcome"], "actor_type": entry["actor_type"],
        "actor_id": entry["actor_id"], "ws_id": entry["ws_id"], "details": details,
    }
    if with_ip:
        public["source_ip"] = entry.get("source_ip")
    public["message"] = describe(public)
    return public

def _system_write(owner: Any, handler: Any, method: str, command: dict[str, Any]) -> None:
    actor = _actor(handler, ADMIN)
    try:
        response, status = admin_api._execute_command(owner, command, _idempotency_key(handler), actor)
    except admin_api.AdminConflict as exc:
        response, status = {"error": str(exc)}, HTTPStatus.CONFLICT
    except ValueError as exc:
        response, status = {"error": str(exc)}, HTTPStatus.BAD_REQUEST
    except LookupError as exc:
        response, status = {"error": str(exc).strip("'\"")}, HTTPStatus.NOT_FOUND
    owner._state.audit(API, "API_COMMAND", "SUCCESS" if status == HTTPStatus.OK else "FAILURE", actor=actor,
                       method=method, command=command["action"], http_status=int(status),
                       error=response.get("error"))
    handler._reply(status, response)


def _write(owner: Any, handler: Any, method: str, segments: list[str]) -> None:
    is_station = len(segments) == 3 and segments[0] == "stations"
    if is_station and segments[2] == "irrigation" and method == "POST":
        body = handler._read_command() if int(handler.headers.get("Content-Length") or 0) else {}
        unknown = set(body) - {"duration_seconds", "target_volume_liters"}
        if unknown:
            raise ValueError(f"unknown field(s): {', '.join(sorted(unknown))}")
        command = {"action": "start", "station_id": segments[1], **body}
    elif is_station and segments[2] == "irrigation" and method == "DELETE":
        command = {"action": "stop", "station_id": segments[1]}
    elif is_station and segments[2] == "activation" and method == "PUT":
        body = handler._read_command()
        state = body.get("state")
        if set(body) != {"state"} or state not in {"ACTIVE", "BLOCKED"}:
            raise ValueError('body must be {"state": "ACTIVE"} or {"state": "BLOCKED"}')
        command = {"action": "activate" if state == "ACTIVE" else "block", "station_id": segments[1]}
    elif is_station and segments[2] == "key" and method == "DELETE":
        command = {"action": "restore_keys", "station_id": segments[1]}
    elif is_station and segments[2] == "key-tamper" and method in {"PUT", "DELETE"}:
        _system_write(owner, handler, method, {"action": "tamper_key" if method == "PUT" else "untamper_key",
                                               "station_id": segments[1]})
        return
    elif segments == ["security", "token-ttl"] and method == "PUT":
        body = handler._read_command()
        if set(body) != {"seconds"}:
            raise ValueError('body must be {"seconds": N}')
        _system_write(owner, handler, method, {"action": "set_token_ttl", "seconds": body["seconds"]})
        return
    else:
        handler._reply(HTTPStatus.NOT_FOUND, {"error": "not_found"})
        return

    actor = _actor(handler, ADMIN)
    all_stations = command["station_id"].lower() == "all"
    if all_stations:
        command["station_id"] = "all"
    status: HTTPStatus
    try:
        response, status = admin_api._execute_command(owner, command, _idempotency_key(handler), actor)
    except LookupError as exc:
        response, status = {"error": str(exc)}, HTTPStatus.NOT_FOUND
    except admin_api.AdminConflict as exc:
        response, status = {"error": str(exc)}, HTTPStatus.CONFLICT
    except ValueError as exc:
        response, status = {"error": str(exc)}, HTTPStatus.BAD_REQUEST
    results = response.get("results") or []
    reasons = [r.get("reason") for r in results if r.get("reason")]
    owner._state.audit(API, "API_COMMAND", "SUCCESS" if status == HTTPStatus.OK else "FAILURE", actor=actor,
                       ws_id=command["station_id"] if not all_stations and valid_ws_id(command["station_id"]) else None,
                       method=method, command=command["action"], http_status=int(status),
                       duration_seconds=command.get("duration_seconds"),
                       target_volume_liters=command.get("target_volume_liters"),
                       scope="all" if all_stations else "station",
                       stations=[r["station_id"] for r in results
                                 if r.get("accepted") or r.get("status") == "AUTHORIZED"] if all_stations else None,
                       error=response.get("error") or (reasons[0] if reasons else None))
    handler._reply(status, response)


def _weather(owner: Any, handler: Any, method: str, segments: list[str], scope: str) -> None:
    if method == "GET" and segments == ["weather"]:
        handler._reply(HTTPStatus.OK, weather_view(owner))
        return
    if not _is_weather_write(method, segments):
        handler._reply(HTTPStatus.NOT_FOUND, {"error": "not_found"})
        return
    if segments == ["weather", "status"]:
        _weather_status(owner, handler, _actor(handler, scope))
        return
    location = _location(segments[2])
    actor = _actor(handler, scope)
    state, db = owner._state, owner._service.db
    if segments[1] == "readings":
        if method == "DELETE":
            state.forget_weather_reading(location)
            handler._reply(HTTPStatus.OK, {"status": "forgotten", "location": location})
            return
        body = _body(handler, required={"bad"}, allowed={"temperature_c", "conditions", "bad", "reason", "observed_at"})
        if not isinstance(body["bad"], bool):
            raise ValueError("bad must be true or false")
        observed = body.get("observed_at")
        if observed is not None and (not isinstance(observed, str) or len(observed) > 40):
            raise ValueError("observed_at must be an ISO-8601 time")
        state.set_weather_reading(location, {
            "temperature_c": _optional_number(body, "temperature_c"),
            "conditions": _optional_text(body, "conditions", CONDITIONS_MAX),
            "bad": body["bad"],
            "reason": _optional_text(body, "reason", REASON_MAX),
            "updated_at": _now(),
            "observed_at": observed or _now(),
        })
        handler._reply(HTTPStatus.OK, {"status": "ok", "location": location})
        return

    if method == "PUT":
        body = _body(handler, required={"reason"}, allowed={"reason", "temperature_c", "conditions"})
        reason = _optional_text(body, "reason", REASON_MAX)
        if not reason:
            raise ValueError("reason is required")
        temperature = _optional_number(body, "temperature_c")
        conditions = _optional_text(body, "conditions", CONDITIONS_MAX)
        changed = db.raise_weather_alert(location, reason, temperature, conditions, handler._client_ip())
        stations = state.stations_at(location)
        if changed:
            LOGGER.warning("WM_W weather alert for %s: %s -> stations %s out of service after any irrigation ends",
                           location, reason, stations or "none")
            state.audit(WEATHER, "WEATHER_ALERT_RAISED", "ALERT", actor=actor, location=location, reason=reason,
                        temperature_c=temperature, conditions=conditions, stations=stations)
        _sync_holds(owner)
        handler._reply(HTTPStatus.OK, {"status": "raised" if changed else "unchanged",
                                       "location": location, "stations": stations})
        return

    cancelled = db.cancel_weather_alert(location)
    if cancelled is None:
        handler._reply(HTTPStatus.NOT_FOUND, {"error": "no active alert for this location"})
        return
    stations = state.stations_at(location)
    LOGGER.info("WM_W weather alert for %s cancelled -> stations %s back in service", location, stations or "none")
    state.audit(WEATHER, "WEATHER_ALERT_CANCELLED", "INFO", actor=actor, location=cancelled.location,
                reason=cancelled.reason, raised_at=cancelled.raised_at, stations=stations)
    _sync_holds(owner)
    handler._reply(HTTPStatus.OK, {"status": "cancelled", "location": cancelled.location, "stations": stations})


READING_STALE_SECONDS = 120


def _weather_status(owner: Any, handler: Any, actor: Any) -> None:
    body = _body(handler, required={"openweather"}, allowed={"openweather", "error", "cities", "interval_seconds"})
    openweather = body["openweather"]
    if openweather not in {"ok", "down", "unknown"}:
        raise ValueError("openweather must be ok, down or unknown")
    error = _optional_text(body, "error", REASON_MAX)
    interval = body.get("interval_seconds")
    interval = float(interval) if isinstance(interval, (int, float)) and not isinstance(interval, bool) else None
    before = owner._state.set_weather_office(openweather, error, interval)
    if openweather == "down" and before != "down":
        LOGGER.error("%s (WM_W reports: %s)", messages.WEATHER_UNAVAILABLE, error or "no answer")
        feed().record("IN", "WM_W", "OPENWEATHER_UNAVAILABLE", detail=messages.WEATHER_UNAVAILABLE)
        owner._state.audit(WEATHER, "OPENWEATHER_UNAVAILABLE", "FAILURE", actor=actor, error=error,
                           message=messages.WEATHER_UNAVAILABLE)
    elif openweather == "ok" and before == "down":
        LOGGER.warning("%s", messages.WEATHER_RESTORED)
        feed().record("IN", "WM_W", "OPENWEATHER_RESTORED", detail=messages.WEATHER_RESTORED)
        owner._state.audit(WEATHER, "OPENWEATHER_RESTORED", "SUCCESS", actor=actor)
    handler._reply(HTTPStatus.OK, {"status": "ok"})


def _is_stale(reading: dict[str, Any]) -> bool:
    observed = reading.get("observed_at")
    try:
        when = datetime.fromisoformat(str(observed).replace("Z", "+00:00"))
    except ValueError:
        return False
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - when).total_seconds() > READING_STALE_SECONDS


def weather_view(owner: Any) -> dict[str, Any]:
    state = owner._state
    views = state.snapshot(registered_only=True)
    alerts = []
    for alert in owner._service.db.weather_alerts().values():
        alerts.append({"location": alert.location, "reason": alert.reason, "temperature_c": alert.temperature_c,
                       "conditions": alert.conditions, "raised_at": alert.raised_at,
                       "stations": [v.ws_id for v in views if location_key(v.location) == alert.location_key]})
    readings = [{**r, "stale": _is_stale(r)} for r in state.weather_readings()]
    office = state.weather_office()
    if office is not None:
        office["message"] = (messages.WEATHER_UNAVAILABLE if office["connected"] and office["openweather"] == "down"
                             else None if office["connected"] else "WM_W (the weather office) is not reporting")
    return {"time": _now(), "alerts": alerts, "readings": readings, "office": office,
            "held_stations": [v.ws_id for v in views if v.weather_hold]}


def _sync_holds(owner: Any) -> None:
    sync = getattr(owner._service, "sync_weather_holds", None)
    if callable(sync):
        try:
            sync()
        except Exception:
            LOGGER.exception("Could not send the weather hold to the stations; the periodic sync will retry")


def _location(raw: str) -> str:
    location = " ".join(raw.split())
    if not 1 <= len(location) <= LOCATION_MAX or not location_key(location) \
            or not all(ch.isalnum() or ch in " ,.'-" for ch in location):
        raise ValueError(f"location must be 1-{LOCATION_MAX} letters, digits, spaces or ,.'-")
    return location


def _body(handler: Any, *, required: set[str], allowed: set[str]) -> dict[str, Any]:
    body = handler._read_command()
    unknown = set(body) - allowed
    if unknown:
        raise ValueError(f"unknown field(s): {', '.join(sorted(unknown))}")
    missing = required - set(body)
    if missing:
        raise ValueError(f"missing field(s): {', '.join(sorted(missing))}")
    return body


def _optional_number(body: dict[str, Any], name: str) -> float | None:
    value = body.get(name)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not -100 <= value <= 100:
        raise ValueError(f"{name} must be a number between -100 and 100")
    return float(value)


def _optional_text(body: dict[str, Any], name: str, limit: int) -> str | None:
    value = body.get(name)
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > limit or any(ord(ch) < 32 for ch in value):
        raise ValueError(f"{name} must be text of at most {limit} characters")
    return value.strip() or None


def _idempotency_key(handler: Any) -> str:
    value = handler.headers.get("Idempotency-Key")
    if not value:
        return str(uuid4())
    try:
        return str(UUID(value))
    except ValueError:
        raise ValueError("Idempotency-Key must be a UUID") from None


def _parse(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
