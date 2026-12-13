from __future__ import annotations

import logging
import sys
import threading
from typing import Any, Callable


LOGGER = logging.getLogger("wm_ws_m.menu")

MENU = (
    "WM_WS_M registration menu:\n"
    "  1. Register with WM_Registry (or update location) - returns a short-lived token\n"
    "  2. Unregister from WM_Registry\n"
    "  3. Log in to WM_Central (authenticate over the TLS socket with the current token)\n"
    "  4. Show registration and token status\n"
    "  5. Get a new token from WM_Registry\n"
    "  6. Log out from WM_Central\n"
    "  0. Close menu"
)


def _register_from_terminal(monitor: Any, input_fn: Callable[[str], str] | None) -> dict[str, Any]:
    if input_fn is None:
        return monitor.registry_register()
    current = monitor.location
    location = input_fn(f"Location [{current or 'required'}]: ").strip() or current
    token = None
    status = monitor.registration_status()
    if not status.get("registered") and not status.get("enrollment_token_configured"):
        token = input_fn("Enrollment token: ").strip()
    return monitor.registry_register(location=location, enrollment_token=token)


def execute_choice(choice: str, monitor: Any, input_fn: Callable[[str], str] | None = None) -> bool:
    actions: dict[str, Callable[[], dict[str, Any]]] = {
        "1": lambda: _register_from_terminal(monitor, input_fn),
        "2": monitor.registry_unregister,
        "3": monitor.authenticate_now,
        "4": lambda: _status_summary(monitor),
        "5": monitor.get_new_token,
        "6": monitor.logout,
    }
    choice = choice.strip()
    if choice == "0":
        LOGGER.info("Registration menu closed")
        return False
    action = actions.get(choice)
    if action is None:
        LOGGER.info("Unknown option %r", choice)
        LOGGER.info(MENU)
        return True
    result = action()
    LOGGER.info("Result: %s", {k: v for k, v in result.items() if k not in {"credential", "token_value"}})
    return True


def _status_summary(monitor: Any) -> dict[str, Any]:
    status = monitor.registration_status()
    token = status.get("token") or {}
    if token.get("state") == "VALID":
        LOGGER.info("Token: VALID, %s s left (expires %s, TTL %s s)", token.get("seconds_left"),
                    token.get("expires_at"), token.get("ttl_seconds"))
    elif token.get("state") == "EXPIRED":
        LOGGER.info("Token: EXPIRED at %s (TTL %s s) - option 5 gets a new one", token.get("expires_at"),
                    token.get("ttl_seconds"))
    else:
        LOGGER.info("Token: none - register first (option 1)")
    if status.get("waiting_for"):
        LOGGER.info("Next step: %s", status["waiting_for"])
    if status.get("unintelligible"):
        LOGGER.error("%s", status["unintelligible"])
    registry = status.get("registry") or {}
    if registry.get("reachable") is False:
        LOGGER.error("WM_Registry is not responding.")
    return status


def menu_loop(monitor: Any, input_fn: Callable[[str], str] = input) -> None:
    LOGGER.info(MENU)
    while True:
        try:
            choice = input_fn("")
        except (EOFError, KeyboardInterrupt):
            return
        try:
            if not execute_choice(choice, monitor, input_fn):
                return
        except Exception:
            LOGGER.exception("Menu option %r failed", choice)


def start_menu(monitor: Any) -> threading.Thread | None:
    if not bool(getattr(sys.stdin, "isatty", lambda: False)()):
        LOGGER.info("Interactive registration menu disabled (stdin is not a terminal); "
                    "use the web console buttons instead")
        return None
    thread = threading.Thread(target=menu_loop, args=(monitor,), name="wm-ws-m-menu", daemon=True)
    thread.start()
    return thread
