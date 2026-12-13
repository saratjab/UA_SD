from __future__ import annotations

import logging
import sys
import threading
from collections.abc import Callable

from common import messages
from common.event_panel import feed

from .audit import ADMIN, Actor
from .database import CENTRAL_OPERATOR_ID

MENU_ACTOR = Actor("ADMIN", "central-menu", "local console")
from .models import StationStatus, StationView
from .state_manager import StateManager


STATUS_COLOR: dict[StationStatus, str] = {
    StationStatus.AVAILABLE: "GREEN",
    StationStatus.WATERING: "GREEN BLINKING",
    StationStatus.LEAK: "RED",
    StationStatus.OUT_OF_SERVICE: "ORANGE",
    StationStatus.DISCONNECTED: "GRAY",
}


ANSI = {
    "GREEN": "\033[32m",
    "GREEN BLINKING": "\033[5;1;32m",
    "RED": "\033[1;31m",
    "ORANGE": "\033[38;5;208m",
    "GRAY": "\033[90m",
}
ANSI_RESET = "\033[0m"


def use_colour(stream=None) -> bool:
    import os
    if os.environ.get("NO_COLOR"):
        return False
    if os.environ.get("WM_COLOR", "").lower() in {"1", "true", "yes", "on"}:
        return True
    stream = stream or sys.stderr
    return bool(getattr(stream, "isatty", lambda: False)())


def _number(value: float | None) -> str:
    return "-" if value is None else f"{value:.2f}"


def format_station_table(views: list[StationView], crypto_errors: dict[str, str] | None = None,
                         colour: bool | None = None) -> str:
    if not views:
        return "  (no stations registered yet)"
    colour = use_colour() if colour is None else colour
    lines = [f"  {'WS ID':<12}{'LOCATION':<24}{'STATUS':<26}{'FLOW L/M':>10}{'VOLUME L':>12}  {'OPERATOR':<12} FAULT"]
    notes: list[str] = []
    for view in views:
        caption = "Out of Service" if view.status is StationStatus.OUT_OF_SERVICE else view.status.value
        if view.status is StationStatus.OUT_OF_SERVICE and view.weather_hold and view.admin_state.value == "ACTIVE":
            caption = "Out of Service (weather)"
        if view.status is StationStatus.WATERING:
            caption = "● " + caption
        name = STATUS_COLOR[view.status]
        shown = f"{caption:<26}"
        if colour:
            shown = f"{ANSI[name]}{shown}{ANSI_RESET}"
        lines.append(
            f"  {view.ws_id:<12}{view.location:<24}{shown}"
            f"{_number(view.flow_rate_lpm):>10}"
            f"{_number(view.accumulated_volume_liters):>12}  "
            f"{(view.operator_id if view.status is StationStatus.WATERING else '-'):<12} "
            f"{view.fault or '-'} ({name})"
        )
        if view.status is StationStatus.DISCONNECTED:
            notes.append(messages.ws_out_of_service(view.ws_id))
        if crypto_errors and view.ws_id in crypto_errors:
            notes.append(messages.ws_unintelligible(view.ws_id))
    if notes:
        lines.extend(f"  ! {note}" for note in notes)
    return "\n".join(lines)


def log_station_table(logger: logging.Logger, state: StateManager) -> None:
    logger.info("Registered stations:\n%s", format_station_table(state.snapshot(registered_only=True),
                                                                  state.crypto_errors()))


def monitor_loop(state: StateManager, stop: threading.Event, interval: float = 1.0) -> None:
    logger = logging.getLogger("wm_central.monitor")
    previous: str | None = None
    previous_status: dict[str, StationStatus] = {}
    previous_office: bool | None = None
    while not stop.wait(interval):
        views = state.snapshot(registered_only=True)
        for view in views:
            before = previous_status.get(view.ws_id)
            if before is not None and before is not view.status:
                if view.status is StationStatus.DISCONNECTED:
                    logger.error("%s", messages.ws_out_of_service(view.ws_id))
                elif before is StationStatus.DISCONNECTED:
                    logger.warning("WS %s available again (%s)", view.ws_id, view.status.value)
            previous_status[view.ws_id] = view.status
        office = state.weather_office() if hasattr(state, "weather_office") else None
        office_up = None if office is None else office["connected"]
        if office_up is False and previous_office is True:
            logger.error("WM_W (the weather office) stopped reporting to API_Central (last seen %s); "
                         "active weather alerts stay in force", office.get("last_seen"))
        elif office_up is True and previous_office is False:
            logger.warning("WM_W (the weather office) is reporting again")
        previous_office = office_up
        current = format_station_table(views, state.crypto_errors())
        if current != previous:
            logger.info("Live station panel:\n%s", current)
            previous = current


def select_station_ids(selection: str, state: StateManager) -> list[str]:
    stations = state.snapshot(registered_only=True)
    if selection.strip().lower() == "all":
        return [station.ws_id for station in stations]
    wanted = selection.strip()
    return [station.ws_id for station in stations if station.ws_id == wanted]


def execute_control_line(line: str, state: StateManager, service: object, logger: logging.Logger | None = None) -> bool:
    logger = logger or logging.getLogger("wm_central.control")
    args = line.split()
    if not args:
        return True
    command = args[0].upper()
    if command in {"QUIT", "EXIT"}:
        return False
    if command in {"HELP", "?"}:
        logger.info("Commands: START <ws_id|all> <seconds>, BLOCK <ws_id|all>, ACTIVATE <ws_id|all>, HELP, QUIT")
        return True
    if command not in {"START", "BLOCK", "ACTIVATE"}:
        logger.warning("Unknown CENTRAL command: %s", args[0])
        return True
    if len(args) < 2:
        logger.warning("Usage: %s <ws_id|all>%s", command, " <seconds>" if command == "START" else "")
        return True
    targets = select_station_ids(args[1], state)
    if not targets:
        logger.warning("No registered station matches %s", args[1])
        return True
    if command == "START":
        if len(args) != 3:
            logger.warning("Usage: START <ws_id|all> <seconds>")
            return True
        try:
            duration = int(args[2])
            if duration <= 0:
                raise ValueError
        except ValueError:
            logger.warning("Duration must be a positive whole number of seconds")
            return True
        operator_id = CENTRAL_OPERATOR_ID
        for ws_id in targets:
            request_id = service.start_irrigation(ws_id, duration, operator_id)
            record = state.irrigation(request_id)
            outcome = record.status.value if record else "UNKNOWN"
            reason = f" reason={record.deny_reason.value}" if record and record.deny_reason else ""
            logger.info("CENTRAL START %s ws=%s request=%s%s", outcome, ws_id, request_id, reason)
    else:
        event = "BLOCK_WS" if command == "BLOCK" else "ACTIVATE_WS"
        for ws_id in targets:
            ok = service.issue_station_command(event, ws_id)
            logger.info("CENTRAL %s ws=%s %s", command, ws_id, "accepted" if ok else "refused (disconnected or faulted)" if command == "ACTIVATE" else "failed")
    return True


def control_loop(state: StateManager, service: object, stop: threading.Event, services: object = None) -> None:
    logger = logging.getLogger("wm_central.control")
    if not _stdin_is_interactive():
        logger.info("Interactive menu disabled: stdin is not an interactive terminal")
        return
    while not stop.is_set():
        try:
            show_control_menu(logger)
            choice = input("Central choice: ").strip()
        except (EOFError, OSError):
            logger.info("Interactive menu input closed; Central service continues")
            return
        try:
            if not execute_menu_choice(choice, state, service, logger, services=services):
                logger.info("Interactive menu closed; Central service continues")
                return
        except Exception:
            logger.exception("Central menu action %r failed", choice)


def start_control_menu(state: StateManager, service: object, stop: threading.Event,
                       services: object = None) -> threading.Thread | None:
    if not _stdin_is_interactive():
        logging.getLogger("wm_central.control").info(
            "Interactive Central menu disabled: stdin is not a terminal; the service continues headlessly"
        )
        return None
    thread = threading.Thread(target=control_loop, args=(state, service, stop, services), name="central-control",
                              daemon=True)
    thread.start()
    return thread


def _stdin_is_interactive() -> bool:
    return bool(getattr(sys.stdin, "isatty", lambda: False)())


def show_control_menu(logger: logging.Logger | None = None) -> None:
    logger = logger or logging.getLogger("wm_central.control")
    logger.info(
        "Central controls\n"
        "  Stations\n"
        "     1. Display station status\n"
        "  Irrigation\n"
        "     2. Start irrigation on one station\n"
        "     3. Start irrigation on all available stations\n"
        "     8. Stop irrigation on one station\n"
        "     9. Stop all active irrigations\n"
        "  Activation\n"
        "     4. Block one station\n"
        "     5. Block all stations (asks for confirmation)\n"
        "     6. Activate one station\n"
        "     7. Activate all stations\n"
        "  Security\n"
        "    10. Restore keys of one station (revoke its encryption key)\n"
        "    12. Restore keys of all stations (asks for confirmation)\n"
        "    11. Show the audit log (last 20 entries) and verify its integrity\n"
        "    13. Set the WM_Registry token lifetime (seconds)\n"
        "    16. Change one station's key at WM_Central only / put it back (key-mismatch test)\n"
        "  Services (Central keeps running)\n"
        "    14. Stop / start API_Central\n"
        "    15. Stop / start WM_Registry\n"
        "  0. Close menu"
    )


def _confirmed(read: Callable[[str], str], logger: logging.Logger, what: str) -> bool:
    answer = read(f"{what} Type 'yes' to confirm: ").strip().lower()
    if answer != "yes":
        logger.info("Cancelled: nothing was changed")
        return False
    return True


def execute_menu_choice(
    choice: str,
    state: StateManager,
    service: object,
    logger: logging.Logger | None = None,
    *,
    input_fn: Callable[[str], str] | None = None,
    services: object = None,
) -> bool:
    logger = logger or logging.getLogger("wm_central.control")
    read = input_fn or input
    choice = choice.strip()
    if choice == "0":
        return False
    if choice == "1":
        logger.info("Station status:\n%s", format_station_table(state.snapshot(registered_only=True)))
        return True
    if choice in {"8", "9"}:
        return _stop_from_menu(choice == "9", state, service, logger, read)
    if choice == "10":
        return _restore_keys_from_menu(state, logger, read)
    if choice == "12":
        return _restore_all_keys_from_menu(state, logger, read)
    if choice == "11":
        return _show_audit(state, logger)
    if choice in {"13", "14", "15"}:
        return _services_from_menu(choice, services, logger, read)
    if choice == "16":
        return _tamper_from_menu(state, service, logger, read)
    if choice not in {"2", "3", "4", "5", "6", "7"}:
        logger.error("Invalid menu choice %r. Enter a number from 0 to 16.", choice)
        return True

    action = {"2": "START", "3": "START", "4": "BLOCK", "5": "BLOCK", "6": "ACTIVATE", "7": "ACTIVATE"}[choice]
    all_stations = choice in {"3", "5", "7"}
    if choice == "5" and not _confirmed(read, logger, "Every station goes out of service and running irrigations end."):
        return True
    if all_stations:
        targets = [station.ws_id for station in state.snapshot(registered_only=True)]
        if choice == "3":
            targets = [station.ws_id for station in state.snapshot(registered_only=True) if station.status is StationStatus.AVAILABLE]
            if not targets:
                logger.warning("No eligible AVAILABLE stations to start")
                return True
    else:
        ws_id = read("Station ID: ").strip()
        targets = select_station_ids(ws_id, state)
        if not targets:
            logger.error("Invalid station ID %r; no registered station matches it", ws_id)
            return True

    if action == "START":
        raw_duration = read("Duration in whole seconds: ").strip()
        try:
            duration = int(raw_duration)
            if duration <= 0:
                raise ValueError
        except ValueError:
            logger.error("Duration must be a positive whole number of seconds")
            return True
        operator_id = CENTRAL_OPERATOR_ID
        for target in targets:
            request_id = service.start_irrigation(target, duration, operator_id)
            record = state.irrigation(request_id)
            if record is None or record.status.value != "AUTHORIZED":
                reason = getattr(getattr(record, "deny_reason", None), "value", "unknown")
                logger.warning("Irrigation denied for station %s (request %s): %s", target, request_id, reason)
                _audit_menu(state, "start", target, False, request_id=request_id, duration_seconds=duration, reason=reason)
            else:
                logger.info("Irrigation authorized for station %s (request %s)", target, request_id)
                _audit_menu(state, "start", target, True, request_id=request_id, duration_seconds=duration)
        return True

    event = "BLOCK_WS" if action == "BLOCK" else "ACTIVATE_WS"
    for target in targets:
        ok = service.issue_station_command(event, target)
        _audit_menu(state, action.lower(), target, ok)
        if ok:
            logger.info("%s accepted for station %s", action, target)
        else:
            logger.warning("%s refused for station %s (disconnected, faulted, or invalid state)", action, target)
    return True


def _services_from_menu(choice: str, services: object, logger: logging.Logger,
                        read: Callable[[str], str]) -> bool:
    if services is None:
        logger.error("Runtime controls are not available")
        return True
    if choice == "13":
        raw = read(f"Token lifetime in seconds [now {services.token_ttl():g}]: ").strip()
        try:
            ttl = services.set_token_ttl(float(raw), MENU_ACTOR)
        except ValueError as exc:
            logger.error("Token lifetime not changed: %s", exc)
            return True
        logger.info("New WM_Registry tokens are valid for %g s", ttl)
        return True
    name = "api_central" if choice == "14" else "registry"
    status = services.status()[name]
    running = not status["running"]
    try:
        services.set_service(name, running, MENU_ACTOR)
    except (LookupError, ValueError, OSError) as exc:
        logger.error("Could not change %s: %s", name, exc)
        return True
    logger.info("%s is now %s", "API_Central" if name == "api_central" else "WM_Registry",
                "RUNNING" if running else "STOPPED (choose the option again to start it)")
    return True


def _tamper_from_menu(state: StateManager, service: object, logger: logging.Logger,
                     read: Callable[[str], str]) -> bool:
    ws_id = read("Station ID: ").strip()
    if not select_station_ids(ws_id, state) or ws_id.lower() == "all":
        logger.error("Invalid station ID %r; enter one registered station", ws_id)
        return True
    if state._db.station_key_tampered(ws_id):
        version = service.untamper_key(ws_id, MENU_ACTOR)
        logger.info("Key v%s of WS %s put back at WM_Central: messages are intelligible again", version, ws_id)
        return True
    version = service.tamper_key(ws_id, MENU_ACTOR)
    if version is None:
        logger.error("WS %s has no active encryption key (it must authenticate first)", ws_id)
    else:
        logger.warning("Key v%s of WS %s changed at WM_Central only. Choose 16 again with the same "
                       "station to put it back.", version, ws_id)
    return True


def _show_audit(state: StateManager, logger: logging.Logger) -> bool:
    log = state._db.audit
    lines = ["TIME                      CATEGORY    ACTION                 RESULT   WHO                    FROM             STATION"]
    for e in reversed(log.query(limit=20)):
        who = e["actor_type"] + (f":{e['actor_id']}" if e["actor_id"] else "")
        lines.append(f"{e['ts']:<25} {e['category']:<11} {e['action']:<22} {e['outcome']:<8} {who[:22]:<22} "
                     f"{(e['source_ip'] or '-'):<16} {e['ws_id'] or '-'}")
    check = log.verify()
    lines.append("Integrity: " + (f"hash chain intact ({check['entries']} entries)" if check["ok"]
                                  else f"TAMPERED at entry #{check['first_bad_id']}"))
    logger.info("Audit log:\n%s", "\n".join(lines))
    return True


def _audit_menu(state: StateManager, command: str, ws_id: str, ok: bool, **details: object) -> None:
    audit = getattr(state, "audit", None)
    if callable(audit):
        audit(ADMIN, "ADMIN_COMMAND", "SUCCESS" if ok else "FAILURE", actor=MENU_ACTOR, ws_id=ws_id,
              command=command, station_id=ws_id, **details)


def _restore_keys_from_menu(state: StateManager, logger: logging.Logger, read: Callable[[str], str]) -> bool:
    ws_id = read("Station ID: ").strip()
    if not select_station_ids(ws_id, state) or ws_id.lower() == "all":
        logger.error("Invalid station ID %r; no registered station matches it", ws_id)
        return True
    revoked = state.restore_keys(ws_id, actor=MENU_ACTOR)
    if revoked is None:
        logger.warning("Station %s has no active encryption key", ws_id)
        return True
    feed().record("LOCAL", f"WM_WS_M {ws_id}", "KEYS_RESTORED", ws_id=ws_id,
                  detail=f"key v{revoked} revoked from the Central menu; station offline until it authenticates again")
    logger.warning("Keys of station %s restored: key v%d revoked, station offline until its Monitor "
                   "authenticates again (\"Log in to WM_Central\" / \"Re-authenticate with Central\" in its console)", ws_id, revoked)
    return True


def _restore_all_keys_from_menu(state: StateManager, logger: logging.Logger, read: Callable[[str], str]) -> bool:
    if not _confirmed(read, logger, "Every station is disconnected and its encryption key revoked."):
        return True
    restored = 0
    for ws_id, revoked in state.restore_all_keys(actor=MENU_ACTOR):
        if revoked is None:
            logger.warning("Station %s has no active encryption key; skipped", ws_id)
            continue
        restored += 1
        feed().record("LOCAL", f"WM_WS_M {ws_id}", "KEYS_RESTORED", ws_id=ws_id,
                      detail=f"key v{revoked} revoked for all stations from the Central menu; "
                             "station offline until it authenticates again")
        logger.warning("Keys of station %s restored: key v%d revoked", ws_id, revoked)
    if restored:
        logger.warning("Keys of %d station(s) restored; each Monitor must authenticate again "
                       "(\"Log in to WM_Central\" / \"Re-authenticate with Central\" in each Monitor console)", restored)
    else:
        logger.warning("No station has an active encryption key")
    return True


def _stop_from_menu(
    all_stations: bool,
    state: StateManager,
    service: object,
    logger: logging.Logger,
    read: Callable[[str], str],
) -> bool:
    live = service.db.live_irrigations()
    if all_stations:
        targets = sorted(live)
        if not targets:
            logger.warning("No active irrigations to stop")
            return True
    else:
        ws_id = read("Station ID: ").strip()
        if not select_station_ids(ws_id, state):
            logger.error("Invalid station ID %r; no registered station matches it", ws_id)
            return True
        if ws_id not in live:
            logger.warning("Station %s has no active irrigation", ws_id)
            return True
        targets = [ws_id]
    for target in targets:
        request_id = live[target].request_id
        stopped = service.issue_station_command("STOP_IRRIGATION", target, request_id=request_id)
        _audit_menu(state, "stop", target, stopped, request_id=request_id)
        if stopped:
            logger.info("STOP accepted for station %s (request %s)", target, request_id)
        else:
            logger.warning("STOP refused for station %s (request %s)", target, request_id)
    return True
