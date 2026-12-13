from __future__ import annotations

from typing import Any, Callable


def _mode(d: dict[str, Any]) -> str:
    if d.get("duration_seconds"):
        return f" for {d['duration_seconds']} s"
    if d.get("target_volume_liters"):
        return f" until {d['target_volume_liters']} L"
    return " until stopped"


def _who(e: dict[str, Any]) -> str:
    actor_type, actor_id = e.get("actor_type"), e.get("actor_id")
    if actor_type == "ADMIN":
        return {"central-menu": "Admin (Central menu)", "admin-panel": "Admin (admin API)"}.get(actor_id or "", "Admin")
    if actor_type == "API_CLIENT":
        if actor_id == "wm-weather":
            return "WM_W (weather office)"
        return "Admin (Front)" if actor_id == "api-admin" else "API client"
    if actor_type == "FO":
        return f"Operator {actor_id}" if actor_id else "An operator"
    if actor_type == "CENTRAL":
        return "Central"
    return actor_id or actor_type or "Someone"


def _station(e: dict[str, Any]) -> str:
    return e.get("ws_id") or (e.get("details") or {}).get("station_id") or "a station"


_COMMAND_TEXT = {
    "start": "started irrigation on {ws}{mode}",
    "stop": "stopped the irrigation on {ws}",
    "block": "blocked {ws}",
    "activate": "activated {ws}",
    "restore_keys": "restored (revoked) the keys of {ws}",
}

_END_REASONS = {
    "TIME_LIMIT": "time limit reached", "DURATION": "time limit reached",
    "TARGET_VOLUME": "target volume reached", "MANUAL_STOP": "stopped manually", "MANUAL": "stopped manually",
    "LEAK_DETECTED": "leak detected", "LEAK": "leak detected",
    "STATION_BLOCKED": "station blocked", "BLOCKED": "station blocked",
    "MONITOR_DISCONNECTED": "station disconnected", "DISCONNECTED": "station disconnected",
}


def _stations(d: dict[str, Any]) -> str:
    stations = d.get("stations") or []
    return ", ".join(stations) if stations else "no station there yet"


def _weather_raised(e: dict[str, Any], d: dict[str, Any]) -> str:
    temp = f", {d['temperature_c']:.1f} °C" if isinstance(d.get("temperature_c"), (int, float)) else ""
    return (f"{_who(e)} raised a weather alert for {d.get('location', '?')} ({d.get('reason', 'bad weather')}{temp}): "
            f"out of service after any irrigation ends: {_stations(d)}")


def _weather_cancelled(e: dict[str, Any], d: dict[str, Any]) -> str:
    return f"{_who(e)} cancelled the weather alert for {d.get('location', '?')}: back in service: {_stations(d)}"


def _command(e: dict[str, Any], d: dict[str, Any]) -> str:
    template = _COMMAND_TEXT.get(str(d.get("command")), "ran '{cmd}' on {ws}")
    text = f"{_who(e)} " + template.format(ws=_station(e), mode=_mode(d), cmd=d.get("command"))
    if e.get("outcome") == "FAILURE":
        reason = d.get("error") or d.get("reason") or (f"HTTP {d['http_status']}" if d.get("http_status") else "refused")
        text += f": failed ({reason})"
    return text


def _requested(e: dict[str, Any], d: dict[str, Any]) -> str:
    text = f"{_who(e)} requested irrigation on {_station(e)}{_mode(d)}"
    if d.get("decision") == "AUTHORIZED":
        return text + ": authorised"
    return text + f": denied ({d.get('reason') or d.get('decision') or 'refused'})"


def _completed(e: dict[str, Any], d: dict[str, Any]) -> str:
    parts = []
    if isinstance(d.get("volume_liters"), (int, float)):
        parts.append(f"{d['volume_liters']:.2f} L")
    if isinstance(d.get("duration_seconds"), (int, float)):
        parts.append(f"{round(d['duration_seconds'])} s")
    reason = _END_REASONS.get(str(d.get("end_reason")), str(d.get("end_reason") or "finished").lower())
    return f"Irrigation on {_station(e)} ended: {reason}" + (f" ({', '.join(parts)})" if parts else "")


_TEXT: dict[str, Callable[[dict[str, Any], dict[str, Any]], str]] = {
    "CENTRAL_STARTED": lambda e, d: f"Central started (TLS {d.get('tls', '?')}, station encryption "
                                    f"{d.get('station_message_encryption', '?')})",
    "CENTRAL_STOPPED": lambda e, d: "Central stopped",
    "KAFKA_UNAVAILABLE": lambda e, d: f"Kafka is unavailable: {d.get('error', 'unknown error')}",
    "WS_REGISTERED": lambda e, d: f"{_station(e)} registered in WM_Registry (location {d.get('location', '?')})",
    "WS_LOCATION_UPDATED": lambda e, d: f"{_station(e)} changed its location to {d.get('location', '?')}",
    "WS_UNREGISTERED": lambda e, d: f"{_station(e)} unregistered (credential and key deleted)",
    "REGISTRATION_REJECTED": lambda e, d: f"WM_Registry refused {d.get('operation', 'registration')} of "
                                          f"{_station(e)}: {d.get('reason', 'rejected')}",
    "REGISTRY_REJECTED": lambda e, d: f"WM_Registry refused a request for {_station(e)}: {d.get('reason', 'rejected')}",
    "AUTH_SUCCEEDED": lambda e, d: f"{_station(e)} authenticated with Central"
                                   + (f" (key v{d['key_version']})" if d.get("key_version") else ""),
    "AUTH_FAILED": lambda e, d: f"Authentication of {_station(e)} failed: {d.get('reason', 'rejected')}",
    "AUTH_LOCKOUT": lambda e, d: f"{_station(e)} locked for {round(d.get('lockout_seconds') or 0)} s after "
                                 f"{d.get('failures', 'repeated')} failed authentications",
    "KEY_ISSUED": lambda e, d: f"Encryption key v{d.get('key_version', '?')} issued to {_station(e)}",
    "KEY_RENEWED": lambda e, d: f"Encryption key of {_station(e)} renewed (v{d.get('key_version', '?')})",
    "KEYS_RESTORED": lambda e, d: f"Keys of {_station(e)} restored: key v{d.get('revoked_key_version', '?')} "
                                  "revoked, station offline until it authenticates again",
    "MESSAGE_REJECTED": lambda e, d: f"Rejected an undecryptable message from {_station(e)} ({d.get('reason', '?')})",
    "TLS_HANDSHAKE_FAILED": lambda e, d: f"TLS handshake failed on the {d.get('channel', 'connection')}",
    "WS_FAULT": lambda e, d: f"Fault on {_station(e)}: {d.get('fault', 'unknown')}"
                             + (f" ({d['details']})" if d.get("details") else "")
                             + (": irrigation ended" if d.get("ended_request_id") else ""),
    "WS_FAULT_RESOLVED": lambda e, d: f"Fault on {_station(e)} resolved",
    "WS_DISCONNECTED": lambda e, d: f"{_station(e)} disconnected ({d.get('reason', 'connection closed')})"
                                    + (": its irrigation ended" if d.get("ended_request_id") else ""),
    "IRRIGATION_REQUESTED": _requested,
    "IRRIGATION_STARTED": lambda e, d: f"Irrigation started on {_station(e)}"
                                       + (f" (requested by {d['operator_id']})" if d.get("operator_id") else ""),
    "IRRIGATION_COMPLETED": _completed,
    "COMMAND_REJECTED": lambda e, d: f"{_station(e)} rejected the irrigation command: {d.get('reason', 'rejected')}",
    "ADMIN_COMMAND": _command,
    "API_COMMAND": _command,
    "ADMIN_UNAUTHORIZED": lambda e, d: f"Refused an admin request to {d.get('path', '?')}: {d.get('reason', 'unauthorised')}",
    "WEATHER_ALERT_RAISED": _weather_raised,
    "WEATHER_ALERT_CANCELLED": _weather_cancelled,
    "AUDIT_EXPORT": lambda e, d: f"Audit log exported as {str(d.get('format', '?')).upper()} "
                                 f"({d.get('rows', 0)} entries{', truncated' if d.get('truncated') else ''})",
    "API_UNAUTHORIZED": lambda e, d: f"Refused an API request to {d.get('path', '?')}: {d.get('reason', 'unauthorised')}",
}


def describe(entry: dict[str, Any]) -> str:
    details = entry.get("details") or {}
    builder = _TEXT.get(str(entry.get("action")))
    if builder is not None:
        try:
            return builder(entry, details)
        except Exception:  
            pass
    extra = " · ".join(f"{key}={value}" for key, value in details.items()
                       if value is not None and not isinstance(value, (dict, list)))
    return f"{entry.get('action')}" + (f" · {extra}" if extra else "")
