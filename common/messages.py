from __future__ import annotations

CENTRAL_UNREACHABLE = "Unable to connect to WM_Central."
CENTRAL_RESTORED = "Connection to WM_Central restored."
REGISTRY_NOT_RESPONDING = "WM_Registry is not responding."
REGISTRY_RESTORED = "WM_Registry is responding again."
UNINTELLIGIBLE_WITH_CENTRAL = "Unintelligible messages with WM_Central."
INTELLIGIBLE_WITH_CENTRAL = "Messages with WM_Central are intelligible again (keys match)."

WEATHER_UNAVAILABLE = "Unable to access the weather. Connection to OpenWeather not available."
WEATHER_RESTORED = "Connection to OpenWeather restored."


def ws_unintelligible(ws_id: str) -> str:
    return f"Unable to connect to WS {ws_id}. Unintelligible messages."


def ws_intelligible_again(ws_id: str) -> str:
    return f"WS {ws_id}: messages are intelligible again (keys match)."


def ws_out_of_service(ws_id: str) -> str:
    return f"WS {ws_id} not available. WS out of service."
