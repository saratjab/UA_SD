from __future__ import annotations

from typing import Any


def _print(message: str) -> None:
    print(message, flush=True)


def _n(value: Any) -> str:
    """Numbers for the operator: at most two decimals, no float noise."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return "?" if value is None else str(value)
    return str(value) if isinstance(value, int) else str(round(value, 2))


def show_event(message: dict[str, Any]) -> None:
    event_type = message["event_type"]
    payload = message["payload"]
    ws_id = message.get("ws_id", "unknown station")
    request_id = message.get("request_id", "")
    prefix = f"[{ws_id}]"
    if event_type == "ACTIVATION_AUTHORIZED":
        mode = (f"duration {payload['duration_seconds']} s" if "duration_seconds" in payload else
                f"target {_n(payload['target_volume_liters'])} L" if "target_volume_liters" in payload else
                "until manually stopped")
        _print(f"{prefix} Request {request_id} authorized ({mode}).")
    elif event_type == "ACTIVATION_DENIED":
        _print(f"{prefix} Irrigation denied: {payload.get('reason', 'unknown reason')}.")
    elif event_type == "ACTIVATION_STATUS":
        if payload.get("resync"):
            status = payload.get("status")
            if status == "UNKNOWN":
                _print(f"{prefix} After the WM_Central outage, Central has no record of request {request_id}.")
            else:
                progress = (f": elapsed {payload['duration_seconds']} s, total volume "
                            f"{_n(payload.get('accumulated_volume_liters'))} L so far"
                            if "duration_seconds" in payload else "")
                _print(f"{prefix} After the WM_Central outage, request {request_id} is still {status}{progress}.")
        else:
            _print(f"{prefix} Request status: {payload.get('status')} ({payload.get('reason') or 'no reason'}).")
    elif event_type == "IRRIGATION_STARTED":
        _print(f"{prefix} Request {request_id} started.")
    elif event_type == "IRRIGATION_PROGRESS":
        target = (f" of {_n(payload['target_volume_liters'])} L target"
                  if "target_volume_liters" in payload else "")
        _print(f"{prefix} Request {request_id} progress: elapsed {_n(payload.get('duration_seconds'))} s, "
              f"total volume {_n(payload.get('accumulated_volume_liters'))} L{target}, "
              f"{_n(payload.get('flow_rate_lpm'))} L/min.")
    elif event_type == "IRRIGATION_COMPLETED":
        target = (f", target {_n(payload['target_volume_liters'])} L"
                  if "target_volume_liters" in payload else "")
        recovered = " (result recovered after the WM_Central outage)" if payload.get("resync") else ""
        _print(f"{prefix} Request {request_id} completed{recovered}: elapsed {_n(payload.get('duration_seconds'))} s, "
              f"total volume {_n(payload.get('accumulated_volume_liters'))} L{target}, "
              f"reason {payload.get('end_reason', 'unknown')}.")
    elif event_type == "COMMAND_REJECTED":
        _print(f"{prefix} Station could not start irrigation: {payload.get('reason', 'unknown reason')}.")
    else:
        _print(f"{prefix} {event_type}: {payload}")
