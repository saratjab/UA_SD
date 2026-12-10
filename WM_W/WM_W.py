from __future__ import annotations

import logging
import sys
import threading
from http import HTTPStatus

from common.event_panel import feed
from common.web_console import ApiError, ApiRequest, ConsoleServer, require_str, start_console

from .api_client import ApiCentralClient
from .cities import CityList
from .config import parse_args
from .office import WeatherOffice
from .openweather import ApiKeySource, OpenWeatherClient

LOGGER = logging.getLogger("wm_w")

MENU = """
WM_W weather office
  1. List cities (weather and alert state)
  2. Add a city
  3. Change a city
  4. Remove a city
  5. Reload the cities file now
  6. Status
  7. Set the OpenWeather API key (saved to the key file, used from the next check)
  0. Quit"""


def _fmt(value) -> str:
    return "-" if value is None else f"{value:.1f}"


def format_cities(office: WeatherOffice) -> str:
    snap = office.snapshot()
    if not snap["cities"]:
        return f"  (no cities; add one, or edit {snap['cities_file']})"
    lines = [f"  {'CITY':<24}{'TEMP °C':>8}  {'CONDITIONS':<26}{'STATE':<22}CENTRAL"]
    for c in snap["cities"]:
        if c["error"] and c["bad"] is None:
            state = f"? {c['error']}"
        elif c["bad"] is None:
            state = "checking…"
        else:
            state = f"ALERT ({c['reason']})" if c["bad"] else "OK"
        central = "alert active" if c["alert_in_central"] else "-"
        stations = snap["central"]["alerts"].get(c["city"])
        if stations:
            central += f" -> {', '.join(stations)}"
        lines.append(f"  {c['city']:<24}{_fmt(c['temperature_c']):>8}  {(c['conditions'] or '-')[:25]:<26}"
                     f"{state[:21]:<22}{central}")
    return "\n".join(lines)


def format_status(office: WeatherOffice) -> str:
    snap = office.snapshot()
    central = snap["central"]
    link = {True: "reachable", False: "UNREACHABLE", None: "not contacted yet"}[central["reachable"]]
    text = [f"  API_Central: {link} ({central['message']})",
            f"  Cycles: {snap['cycles']} every {snap['interval_seconds']:g} s, last {snap['last_cycle'] or '-'}",
            f"  Cities file: {snap['cities_file']}"]
    text += [f"  File problem: {p}" for p in snap["file_problems"]]
    return "\n".join(text)


def run_menu(office: WeatherOffice, stop: threading.Event, read=input, write=print) -> None:
    while not stop.is_set():
        write(MENU)
        try:
            choice = read("Option: ").strip()
        except EOFError:
            return
        try:
            if choice == "1":
                write(format_cities(office))
            elif choice == "2":
                write(f"  Added {office.cities.add(read('City to add (e.g. Alicante or Alicante,ES): '))}")
                office.wake()
            elif choice == "3":
                old = read("City to change: ")
                write(f"  Now watching {office.cities.change(old, read('New city: '))} instead")
                office.wake()
            elif choice == "4":
                write(f"  Removed {office.cities.remove(read('City to remove: '))} (its alert is cancelled)")
                office.wake()
            elif choice == "5":
                office.cities.reload_if_changed(force=True)
                write(f"  Watching: {', '.join(office.cities.names()) or 'no city'}")
                office.wake()
            elif choice == "6":
                write(format_status(office))
            elif choice == "7":
                source = getattr(office, "key_source", None)
                if source is None:
                    write("  The API key cannot be changed here")
                else:
                    source.set(read("New OpenWeather API key: "))
                    write(f"  API key saved to {source.path}; used from the next check (no restart)")
                    office.wake()
            elif choice in {"0", "q", "quit", "exit"}:
                return
            else:
                write("  Unknown option")
        except (ValueError, KeyError) as exc:
            write(f"  {exc.args[0] if exc.args else exc}")


def console_routes(office: WeatherOffice):
    def state(_: ApiRequest):
        return office.snapshot()

    def edit(action):
        def route(request: ApiRequest):
            body = request.body or {}
            try:
                if action == "add":
                    city = office.cities.add(require_str(body, "city"))
                elif action == "change":
                    city = office.cities.change(require_str(body, "old"), require_str(body, "city"))
                else:
                    city = office.cities.remove(require_str(body, "city"))
            except ValueError as exc:
                raise ApiError(HTTPStatus.BAD_REQUEST, str(exc)) from None
            except KeyError as exc:
                raise ApiError(HTTPStatus.NOT_FOUND, str(exc.args[0])) from None
            feed().record("LOCAL", "WM_W console", f"CITY_{action.upper()}", detail=city)
            LOGGER.info("City %s from the console: %s", {"add": "added", "change": "changed", "remove": "removed"}[action], city)
            office.wake()
            return {"city": city, "cities": office.cities.names()}
        return route

    return {
        ("GET", "/api/state"): state,
        ("POST", "/api/cities/add"): edit("add"),
        ("POST", "/api/cities/change"): edit("change"),
        ("POST", "/api/cities/remove"): edit("remove"),
    }


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    config = parse_args(argv)
    cities = CityList(config.cities_file)
    key_source = ApiKeySource(config.api_key_file)
    if not key_source.get():
        LOGGER.error("No OpenWeather API key yet: set OPENWEATHER_API_KEY or write it to %s "
                     "(menu option 7); the file is re-read automatically", config.api_key_file)
    else:
        LOGGER.info("OpenWeather API key from %s (edit the file at any time; no restart needed)", key_source.source)
    office = WeatherOffice(cities, OpenWeatherClient(key_source, config.openweather_url),
                           ApiCentralClient(config.api_central_url, config.weather_token, ca_file=config.ca_cert),
                           interval=config.interval)
    office.key_source = key_source
    LOGGER.info("WM_W started: API_Central %s, cities file %s (%s), checking every %g s",
                config.api_central_url, config.cities_file, ", ".join(cities.names()) or "no city yet", config.interval)
    stop = threading.Event()
    worker = threading.Thread(target=office.run, args=(stop,), name="wm-w-office", daemon=True)
    worker.start()
    panel: ConsoleServer | None = start_console(config.panel_host, config.panel_port, "weather",
                                                {"title": "WM_W weather office", "component": "weather"},
                                                console_routes(office), office.snapshot)
    if panel is not None:
        LOGGER.info("WM_W console on http://%s:%s/", config.panel_host, panel.port)
    try:
        if sys.stdin is not None and sys.stdin.isatty():
            run_menu(office, stop)
        else:
            print("No interactive terminal: edit the cities file or use the web console. Ctrl+C to stop.", flush=True)
            while not stop.wait(3600):
                pass
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        office.wake()
        worker.join(timeout=10)
        if panel is not None:
            panel.stop()
        LOGGER.info("WM_W stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
