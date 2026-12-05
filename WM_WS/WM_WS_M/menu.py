from __future__ import annotations

import logging
import sys
import threading
from typing import Any, Callable


LOGGER = logging.getLogger("wm_ws_m.menu")

MENU = (
    "WM_WS_M registration menu:\n"
    "  1. Register with WM_Registry (or update location)\n"
    "  2. Unregister from WM_Registry\n"
    "  3. Authenticate with WM_Central now\n"
    "  4. Show registration status\n"
    "  0. Close menu"
)


def execute_choice(choice: str, monitor: Any) -> bool:
    actions: dict[str, Callable[[], dict[str, Any]]] = {
        "1": monitor.registry_register,
        "2": monitor.registry_unregister,
        "3": monitor.authenticate_now,
        "4": monitor.registration_status,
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
    LOGGER.info("Result: %s", {k: v for k, v in result.items() if k != "credential"})
    return True


def menu_loop(monitor: Any, input_fn: Callable[[str], str] = input) -> None:
    LOGGER.info(MENU)
    while True:
        try:
            choice = input_fn("")
        except (EOFError, KeyboardInterrupt):
            return
        try:
            if not execute_choice(choice, monitor):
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
