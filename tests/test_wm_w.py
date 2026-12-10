from __future__ import annotations

import json
import os
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock
from urllib.request import Request, urlopen

from WM_W.api_client import ApiCentralClient, CentralRejected, CentralUnavailable
from WM_W.cities import CityList
from WM_W.config import parse_args
from WM_W.office import WeatherOffice
from WM_W.openweather import OpenWeatherClient, Reading, WeatherError, evaluate
from WM_W.WM_W import console_routes, format_cities, run_menu
from common.web_console import ConsoleServer


def owm(temp, *groups, rain=None, name="X"):
    data = {"main": {"temp": temp}, "weather": [{"main": g, "description": g.lower()} for g in groups], "name": name}
    if rain is not None:
        data["rain"] = rain
    return data


class EvaluateTests(unittest.TestCase):
    def test_rule(self) -> None:
        self.assertFalse(evaluate("A", owm(18.0, "Clear")).bad)
        self.assertEqual(evaluate("A", owm(-0.5, "Clear")).reason, "frost")
        self.assertEqual(evaluate("A", owm(5.0, "Rain")).reason, "rain")
        self.assertEqual(evaluate("A", owm(5.0, "Drizzle")).reason, "drizzle")
        self.assertEqual(evaluate("A", owm(5.0, "Thunderstorm")).reason, "storm")
        self.assertEqual(evaluate("A", owm(-2.0, "Snow")).reason, "frost + snow")
        self.assertEqual(evaluate("A", owm(5.0, "Clouds", rain={"1h": 0.3})).reason, "rain")
        self.assertFalse(evaluate("A", owm(0.0, "Clouds")).bad)  
        self.assertFalse(evaluate("A", owm(5.0, "Mist")).bad)

    def test_metric_units_are_requested(self) -> None:
        client = OpenWeatherClient("k", "http://example.invalid/weather")
        with mock.patch("urllib.request.urlopen") as urlopen_:
            urlopen_.return_value.__enter__.return_value.read.return_value = json.dumps(owm(3.0, "Clear")).encode()
            reading = client.fetch("Alicante,ES")
        url = urlopen_.call_args.args[0]
        self.assertIn("units=metric", url)
        self.assertIn("q=Alicante%2CES", url)
        self.assertEqual(reading.temperature_c, 3.0)

    def test_http_errors_become_weather_errors(self) -> None:
        import urllib.error
        client = OpenWeatherClient("k", "http://example.invalid/weather")
        for code, text in ((401, "API key"), (404, "city not found")):
            with mock.patch("urllib.request.urlopen",
                            side_effect=urllib.error.HTTPError("u", code, "x", None, None)), \
                    self.assertRaisesRegex(WeatherError, text):
                client.fetch("Nowhere")


class CityListTests(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.path = Path(self.dir.name) / "cities.txt"
        self.path.write_text("# comment\nAlicante\n\nmadrid\nMADRID,ES\nBad<city>\n", encoding="utf-8")

    def test_load_dedupes_and_reports_bad_lines(self) -> None:
        cities = CityList(self.path)
        self.assertEqual(cities.names(), ["Alicante", "madrid"])
        self.assertEqual(len(cities.problems), 1)

    def test_file_edits_are_picked_up_without_restart(self) -> None:
        cities = CityList(self.path)
        self.assertFalse(cities.reload_if_changed())
        self.path.write_text("Oslo\n", encoding="utf-8")
        os.utime(self.path, ns=(time.time_ns() + 10**9, time.time_ns() + 10**9))
        self.assertTrue(cities.reload_if_changed())
        self.assertEqual(cities.names(), ["Oslo"])

    def test_menu_changes_are_written_back(self) -> None:
        cities = CityList(self.path)
        cities.add("Oslo,NO")
        cities.change("madrid", "Valencia")
        cities.remove("alicante")
        with self.assertRaises(ValueError):
            cities.add("oslo")
        with self.assertRaises(KeyError):
            cities.remove("Paris")
        self.assertEqual(CityList(self.path).names(), ["Valencia", "Oslo,NO"])
        self.assertFalse(cities.reload_if_changed())

    def test_missing_file_starts_empty_and_is_created_on_add(self) -> None:
        cities = CityList(Path(self.dir.name) / "new" / "c.txt")
        self.assertEqual(cities.names(), [])
        cities.add("Alicante")
        self.assertTrue((Path(self.dir.name) / "new" / "c.txt").exists())


class FakeWeather:
    def __init__(self) -> None:
        self.data: dict[str, dict | Exception] = {}

    def fetch(self, city: str) -> Reading:
        value = self.data.get(city.lower(), owm(20.0, "Clear"))
        if isinstance(value, Exception):
            raise value
        return evaluate(city, value)


class FakeCentral:
    def __init__(self) -> None:
        self.alerts: dict[str, dict] = {}
        self.readings: dict[str, dict] = {}
        self.calls: list[tuple[str, str]] = []
        self.down = False

    def _check(self):
        if self.down:
            raise CentralUnavailable("connection refused")

    def weather(self):
        self._check()
        return {"alerts": list(self.alerts.values())}

    def raise_alert(self, location, reason, temperature_c, conditions):
        self._check()
        self.calls.append(("raise", location))
        self.alerts[location.lower()] = {"location": location, "reason": reason, "stations": ["WS_001"]}
        return {"status": "raised", "stations": ["WS_001"]}

    def cancel_alert(self, location):
        self._check()
        self.calls.append(("cancel", location))
        return self.alerts.pop(location.lower(), None) and {"status": "cancelled", "stations": ["WS_001"]}

    def put_reading(self, location, reading):
        self._check()
        self.readings[location.lower()] = reading

    def put_status(self, status):
        self._check()
        self.status = status

    def forget_reading(self, location):
        self._check()
        self.readings.pop(location.lower(), None)


class OfficeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.path = Path(self.dir.name) / "cities.txt"
        self.path.write_text("Alicante\nOslo\n", encoding="utf-8")
        self.weather, self.central = FakeWeather(), FakeCentral()
        self.office = WeatherOffice(CityList(self.path), self.weather, self.central, interval=0.01,
                                    max_calls_per_minute=10**6)   

    def test_alert_only_on_change_and_cancel_when_good_again(self) -> None:
        self.weather.data["oslo"] = owm(-3.0, "Snow")
        self.office.tick()
        self.office.tick()
        self.assertEqual(self.central.calls, [("raise", "Oslo")])
        self.assertEqual(set(self.central.readings), {"alicante", "oslo"})
        self.weather.data["oslo"] = owm(2.0, "Clear")
        self.office.tick()
        self.assertEqual(self.central.calls, [("raise", "Oslo"), ("cancel", "Oslo")])
        self.office.tick()
        self.assertEqual(len(self.central.calls), 2)

    def test_reason_change_updates_the_alert(self) -> None:
        self.weather.data["oslo"] = owm(3.0, "Rain")
        self.office.tick()
        self.weather.data["oslo"] = owm(-1.0, "Snow")
        self.office.tick()
        self.assertEqual(self.central.alerts["oslo"]["reason"], "frost + snow")

    def test_retries_while_api_central_is_unreachable(self) -> None:
        self.weather.data["oslo"] = owm(3.0, "Rain")
        self.central.down = True
        with self.assertLogs("wm_w", "WARNING") as logs:
            self.office.tick()
        self.assertIn("API_Central unreachable", "\n".join(logs.output))
        self.assertFalse(self.office.snapshot()["central"]["reachable"])
        self.central.down = False
        self.office.tick()
        self.assertIn("oslo", self.central.alerts)
        self.assertTrue(self.office.snapshot()["central"]["reachable"])

    def test_removed_city_cancels_its_alert_and_reading(self) -> None:
        self.weather.data["oslo"] = owm(3.0, "Rain")
        self.office.tick()
        self.office.cities.remove("Oslo")
        self.office.tick()
        self.assertNotIn("oslo", self.central.alerts)
        self.assertNotIn("oslo", self.central.readings)

    def test_stale_alert_from_a_previous_run_is_cancelled(self) -> None:
        self.central.alerts["paris"] = {"location": "Paris", "reason": "rain"}
        self.office.tick()
        self.assertEqual(self.central.calls, [("cancel", "Paris")])

    def test_existing_alert_is_adopted_not_raised_again(self) -> None:
        self.central.alerts["oslo"] = {"location": "Oslo", "reason": "rain"}
        self.weather.data["oslo"] = owm(3.0, "Rain")
        self.office.tick()
        self.assertEqual(self.central.calls, [])

    def test_lookup_failure_keeps_the_last_known_state(self) -> None:
        self.weather.data["oslo"] = owm(3.0, "Rain")
        self.office.tick()
        self.weather.data["oslo"] = WeatherError("OpenWeather unreachable")
        self.office.tick()
        self.assertIn("oslo", self.central.alerts)
        row = [c for c in self.office.snapshot()["cities"] if c["city"] == "Oslo"][0]
        self.assertEqual((row["bad"], row["error"]), (True, "OpenWeather unreachable"))

    def test_openweather_down_and_restored_messages_reach_central(self) -> None:
        self.office.tick()
        self.assertEqual(self.central.status["openweather"], "ok")
        observed = self.central.readings["oslo"]["observed_at"]
        down = WeatherError("OpenWeather unreachable (timed out)")
        self.weather.data.update({"alicante": down, "oslo": down})
        with self.assertLogs("wm_w", level="ERROR") as logs:
            self.office.tick()
        self.assertIn("Unable to access the weather. Connection to OpenWeather not available.", "\n".join(logs.output))
        self.assertEqual(self.central.status["openweather"], "down")
        self.assertIn("OpenWeather unreachable", self.central.status["error"])
        self.assertEqual(self.central.readings["oslo"]["observed_at"], observed)
        row = [c for c in self.office.snapshot()["cities"] if c["city"] == "Oslo"][0]
        self.assertTrue(row["stale"])
        self.weather.data.clear()
        with self.assertLogs("wm_w", level="WARNING") as logs:
            self.office.tick()
        self.assertIn("Connection to OpenWeather restored.", "\n".join(logs.output))
        self.assertEqual(self.central.status["openweather"], "ok")

    def test_many_cities_stretch_the_cycle_to_respect_the_call_limit(self) -> None:
        self.path.write_text("\n".join(f"City{i}" for i in range(9)) + "\n", encoding="utf-8")
        office = WeatherOffice(CityList(self.path), self.weather, self.central, interval=4.0)
        with self.assertLogs("wm_w", level="WARNING") as logs:
            self.assertAlmostEqual(office.cycle_seconds(), 9.0)
        self.assertIn("135 OpenWeather calls/min", logs.output[0])
        self.path.write_text("Alicante\n", encoding="utf-8")
        office.cities.reload_if_changed()
        self.assertEqual(office.cycle_seconds(), 4.0)

    def test_rejected_token_is_reported_not_raised(self) -> None:
        self.central.weather = mock.Mock(side_effect=CentralRejected(403, "forbidden"))
        self.office.tick()
        self.assertIn("WEATHER_API_TOKEN", self.office.snapshot()["central"]["message"])

    def test_loop_runs_until_stopped(self) -> None:
        stop = threading.Event()
        thread = threading.Thread(target=self.office.run, args=(stop,))
        thread.start()
        time.sleep(0.1)
        stop.set()
        self.office.wake()
        thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertGreater(self.office.cycles, 1)

    def test_menu_edits_cities(self) -> None:
        answers = iter(["2", "Valencia", "4", "Oslo", "3", "alicante", "Murcia", "1", "9", "0"])
        output: list[str] = []
        self.office.tick()
        run_menu(self.office, threading.Event(), read=lambda _: next(answers), write=output.append)
        self.assertEqual(self.office.cities.names(), ["Murcia", "Valencia"])
        self.assertTrue(any("Unknown option" in line for line in output))
        self.assertIn("CITY", format_cities(self.office))

    def test_console_routes(self) -> None:
        console = ConsoleServer("127.0.0.1", 0, "weather", {"title": "t"}, console_routes(self.office), snapshot=self.office.snapshot)
        console.start()
        self.addCleanup(console.stop)
        base = f"http://127.0.0.1:{console.port}"

        def post(path, body):
            request = Request(base + path, data=json.dumps(body).encode(), method="POST",
                              headers={"Content-Type": "application/json"})
            try:
                with urlopen(request, timeout=3) as response:
                    return response.status, json.loads(response.read())
            except Exception as exc: 
                return exc.code, json.loads(exc.read())

        self.assertEqual(post("/api/cities/add", {"city": "Valencia"})[0], 200)
        self.assertEqual(post("/api/cities/add", {"city": "valencia"})[0], 400)
        self.assertEqual(post("/api/cities/remove", {"city": "Paris"})[0], 404)
        self.assertEqual(post("/api/cities/change", {"old": "Oslo", "city": "Bergen"})[0], 200)
        with urlopen(base + "/api/state", timeout=3) as response:
            state = json.loads(response.read())
        self.assertEqual([c["city"] for c in state["cities"]], ["Alicante", "Bergen", "Valencia"])
        with urlopen(base + "/", timeout=3) as response:
            self.assertIn(b"Weather office", response.read())


class _FakeApi(BaseHTTPRequestHandler):
    seen: list = []

    def _answer(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length)) if length else None
        _FakeApi.seen.append((self.command, self.path, self.headers.get("Authorization"), body))
        status = 404 if self.command == "DELETE" and "missing" in self.path else 200
        data = json.dumps({"status": "ok", "stations": []} if status == 200 else {"error": "no alert"}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_PUT = do_DELETE = _answer

    def log_message(self, *args):
        pass


class ApiClientTests(unittest.TestCase):
    def test_requests_carry_the_token_and_encode_the_location(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _FakeApi)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        client = ApiCentralClient(f"http://127.0.0.1:{server.server_address[1]}", "tok")
        client.raise_alert("Alicante,ES", "rain", 4.0, "light rain")
        self.assertIsNone(client.cancel_alert("missing"))
        method, path, auth, body = _FakeApi.seen[0]
        self.assertEqual((method, path, auth), ("PUT", "/api/v1/weather/alerts/Alicante%2CES", "Bearer tok"))
        self.assertEqual(body["reason"], "rain")

    def test_unreachable_central(self) -> None:
        client = ApiCentralClient("http://127.0.0.1:9", "tok", timeout=0.5)
        with self.assertRaises(CentralUnavailable):
            client.weather()


class ConfigTests(unittest.TestCase):
    def test_requires_token_key_and_https_for_remote_central(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            key = Path(tmp) / "key"
            key.write_text("k\n")
            env = {"WEATHER_API_TOKEN": "w"}
            with mock.patch.dict(os.environ, env, clear=True):
                config = parse_args(["--api-central-url", "https://central.example.com", "--api-key-file", str(key)])
                self.assertEqual((config.openweather_key, config.interval), ("k", 4.0))
                for bad in (["--api-central-url", "http://central.example.com"],
                            ["--api-central-url", "https://central.example.com/api"]):
                    with mock.patch("sys.stderr"), self.assertRaises(SystemExit):
                        parse_args(bad + ["--api-key-file", str(key)])
            with mock.patch.dict(os.environ, {}, clear=True), mock.patch("sys.stderr"), self.assertRaises(SystemExit):
                parse_args(["--api-central-url", "http://localhost:8001", "--api-key-file", str(key)])


if __name__ == "__main__":
    unittest.main()
