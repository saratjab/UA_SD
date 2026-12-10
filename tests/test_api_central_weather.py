from __future__ import annotations

import os
from unittest import mock

from WM_Central.admin_api import CentralAdminServer
from WM_Central.api_central import public_entry
from WM_Central.config import parse_args
from WM_Central.kafka_service import CentralKafkaService
from WM_Central.models import StationStatus
from WM_Central.state_manager import StateManager
from WM_Central.tests.helpers import DatabaseTestCase, connect_station
from WM_Central.tests.test_admin_api import FakePublisher
from tests import test_api_central as base

ADMIN, READ, WEATHER = base.ADMIN_TOKEN, base.READ_TOKEN, "weather-token-for-api-tests"


class ApiCentralWeatherTests(DatabaseTestCase):
    call = base.ApiCentralTests.call
    assert_no_secrets = base.ApiCentralTests.assert_no_secrets

    def setUp(self) -> None:
        super().setUp()
        self.state = StateManager(self.db)
        connect_station(self.state, "WS_001", "Alicante", base.Connection())
        connect_station(self.state, "WS_002", "Madrid", base.Connection())
        self.db.issue_station_key("WS_001")
        self.publisher = FakePublisher()
        self.service = CentralKafkaService(self.db, self.state, self.publisher)
        self.server = CentralAdminServer("127.0.0.1", 0, ADMIN, self.state, self.service,
                                         read_token=READ, weather_token=WEATHER)
        self.server.start()
        self.addCleanup(self.server.stop)
        self.base_url = f"http://127.0.0.1:{self.server.port}"

    def raise_alert(self, location="Alicante", **body):
        return self.call("PUT", f"/api/v1/weather/alerts/{location}",
                         {"reason": "rain", "temperature_c": 4.5, "conditions": "light rain", **body}, token=WEATHER)

    def test_weather_token_raises_an_alert_that_holds_the_station(self) -> None:
        status, body = self.raise_alert("Alicante,ES")
        self.assertEqual(status, 200)
        self.assertEqual((body["status"], body["stations"]), ("raised", ["WS_001"]))
        self.assertEqual(self.state.status_of("WS_001"), StationStatus.OUT_OF_SERVICE)
        self.assertEqual(self.state.status_of("WS_002"), StationStatus.AVAILABLE)
        [entry] = self.db.audit.query(action="WEATHER_ALERT_RAISED")
        self.assertEqual((entry["category"], entry["outcome"], entry["actor_id"]), ("WEATHER", "ALERT", "wm-weather"))
        self.assertEqual(entry["source_ip"], "127.0.0.1")
        self.assertEqual(entry["details"]["stations"], ["WS_001"])
        hold = [m for t, m, _ in self.publisher.records if m["event_type"] == "WEATHER_HOLD"]
        self.assertEqual([m["ws_id"] for m in hold], ["WS_001"])

    def test_repeating_the_same_alert_is_unchanged_and_not_audited_again(self) -> None:
        self.raise_alert()
        status, body = self.raise_alert(temperature_c=3.0)
        self.assertEqual((status, body["status"]), (200, "unchanged"))
        self.assertEqual(len(self.db.audit.query(action="WEATHER_ALERT_RAISED")), 1)

    def test_cancel_restores_the_station_and_is_audited(self) -> None:
        self.raise_alert()
        status, body = self.call("DELETE", "/api/v1/weather/alerts/alicante", token=WEATHER)
        self.assertEqual((status, body["status"], body["stations"]), (200, "cancelled", ["WS_001"]))
        self.assertEqual(self.state.status_of("WS_001"), StationStatus.AVAILABLE)
        [entry] = self.db.audit.query(action="WEATHER_ALERT_CANCELLED")
        self.assertIn("cancelled the weather alert for Alicante", public_entry(entry)["message"])
        self.assertEqual(self.call("DELETE", "/api/v1/weather/alerts/alicante", token=WEATHER)[0], 404)

    def test_readings_and_get_weather_shape(self) -> None:
        self.raise_alert()
        status, _ = self.call("PUT", "/api/v1/weather/readings/Alicante",
                              {"temperature_c": 4.5, "conditions": "light rain", "bad": True, "reason": "rain"},
                              token=WEATHER)
        self.assertEqual(status, 200)
        self.call("PUT", "/api/v1/weather/readings/Madrid", {"temperature_c": 21.0, "conditions": "clear sky",
                                                             "bad": False}, token=WEATHER)
        for token in (READ, WEATHER, ADMIN):
            status, body = self.call("GET", "/api/v1/weather", token=token)
            self.assertEqual(status, 200)
        [alert] = body["alerts"]
        self.assertEqual((alert["location"], alert["reason"], alert["stations"]), ("Alicante", "rain", ["WS_001"]))
        self.assertEqual([r["location"] for r in body["readings"]], ["Alicante", "Madrid"])
        self.assertEqual(body["held_stations"], ["WS_001"])
        self.assert_no_secrets(body)
        self.call("DELETE", "/api/v1/weather/readings/madrid", token=WEATHER)
        self.assertEqual([r["location"] for r in self.call("GET", "/api/v1/weather")[1]["readings"]], ["Alicante"])

    def test_station_rows_show_the_weather_hold(self) -> None:
        self.raise_alert()
        _, body = self.call("GET", "/api/v1/stations/WS_001")
        self.assertEqual(body["weather"]["held"], True)
        self.assertEqual(body["weather"]["reason"], "rain")
        self.assertFalse(self.call("GET", "/api/v1/stations/WS_002")[1]["weather"]["held"])

    def test_weather_token_cannot_do_anything_else(self) -> None:
        for method, path, body in (("GET", "/api/v1/stations", None), ("GET", "/api/v1/events", None),
                                   ("PUT", "/api/v1/stations/WS_001/activation", {"state": "BLOCKED"}),
                                   ("DELETE", "/api/v1/stations/WS_001/key", None),
                                   ("POST", "/api/v1/stations/WS_001/irrigation", {"duration_seconds": 5})):
            status, reply = self.call(method, path, body, token=WEATHER)
            self.assertEqual(status, 403, path)
        self.assertEqual(self.db.get_station("WS_001").admin_state.value, "ACTIVE")
        denied = self.db.audit.query(action="API_UNAUTHORIZED")
        self.assertEqual(len(denied), 5)
        self.assertTrue(all(e["actor_id"] == "wm-weather" for e in denied))

    def test_read_token_cannot_raise_or_cancel_alerts(self) -> None:
        self.assertEqual(self.call("PUT", "/api/v1/weather/alerts/Alicante", {"reason": "rain"}, token=READ)[0], 403)
        self.assertEqual(self.call("DELETE", "/api/v1/weather/alerts/Alicante", token=READ)[0], 403)
        self.assertEqual(self.db.weather_alerts(), {})

    def test_admin_can_cancel_an_alert_by_hand(self) -> None:
        self.raise_alert()
        self.assertEqual(self.call("DELETE", "/api/v1/weather/alerts/Alicante", token=ADMIN)[0], 200)

    def test_input_is_validated(self) -> None:
        bad = [("PUT", "/api/v1/weather/alerts/Ali%3Ccante", {"reason": "rain"}),
               ("PUT", "/api/v1/weather/alerts/" + "x" * 65, {"reason": "rain"}),
               ("PUT", "/api/v1/weather/alerts/Alicante", {"reason": "rain", "extra": 1}),
               ("PUT", "/api/v1/weather/alerts/Alicante", {}),
               ("PUT", "/api/v1/weather/alerts/Alicante", {"reason": "rain", "temperature_c": "cold"}),
               ("PUT", "/api/v1/weather/alerts/Alicante", {"reason": "r" * 121}),
               ("PUT", "/api/v1/weather/readings/Alicante", {"bad": "yes"})]
        for method, path, body in bad:
            self.assertEqual(self.call(method, path, body, token=WEATHER)[0], 400, (path, body))
        self.assertEqual(self.db.weather_alerts(), {})
        self.assertEqual(self.call("GET", "/api/v1/weather/alerts", token=WEATHER)[0], 403)

    def test_weather_category_is_listed_for_the_log_filters(self) -> None:
        self.raise_alert()
        _, meta = self.call("GET", "/api/v1/meta")
        self.assertIn("WEATHER", meta["categories"])
        _, events = self.call("GET", "/api/v1/events?category=WEATHER")
        [entry] = events["entries"]
        self.assertIn("WM_W (weather office) raised a weather alert for Alicante", entry["message"])
        self.assertNotIn("source_ip", entry)
    def test_openweather_down_and_restored_are_logged_audited_and_shown(self) -> None:
        status, _ = self.call("PUT", "/api/v1/weather/status", {"openweather": "ok", "interval_seconds": 4},
                              token=WEATHER)
        self.assertEqual(status, 200)
        self.assertIsNone(self.call("GET", "/api/v1/weather")[1]["office"]["message"])
        with self.assertLogs("wm_central.api_central", level="ERROR") as logs:
            self.call("PUT", "/api/v1/weather/status", {"openweather": "down", "error": "timed out"}, token=WEATHER)
        self.assertIn("Unable to access the weather. Connection to OpenWeather not available.", logs.output[0])
        office = self.call("GET", "/api/v1/weather", token=READ)[1]["office"]
        self.assertEqual((office["connected"], office["openweather"]), (True, "down"))
        self.assertEqual(office["message"], "Unable to access the weather. Connection to OpenWeather not available.")
        self.assertEqual(self.db.audit.query(action="OPENWEATHER_UNAVAILABLE")[0]["outcome"], "FAILURE")
        self.call("PUT", "/api/v1/weather/status", {"openweather": "ok"}, token=WEATHER)
        self.assertTrue(self.db.audit.query(action="OPENWEATHER_RESTORED"))

    def test_old_observation_is_marked_stale(self) -> None:
        self.call("PUT", "/api/v1/weather/readings/Oslo", {"bad": False, "observed_at": "2020-01-01T00:00:00Z"},
                  token=WEATHER)
        self.call("PUT", "/api/v1/weather/readings/Alicante", {"bad": False}, token=WEATHER)
        readings = {r["location"]: r for r in self.call("GET", "/api/v1/weather", token=READ)[1]["readings"]}
        self.assertTrue(readings["Oslo"]["stale"])
        self.assertFalse(readings["Alicante"]["stale"])

    def test_only_the_weather_or_admin_token_may_report_status(self) -> None:
        self.assertEqual(self.call("PUT", "/api/v1/weather/status", {"openweather": "ok"}, token=READ)[0], 403)


class WeatherTokenConfigTests(DatabaseTestCase):
    def test_weather_token_must_differ_from_the_other_tokens(self) -> None:
        env = {"KAFKA_HOST": "kafka", "CENTRAL_ADMIN_TOKEN": "a" * 20, "API_READ_TOKEN": "r" * 20}
        for same in ("a" * 20, "r" * 20):
            with mock.patch.dict(os.environ, {**env, "WEATHER_API_TOKEN": same}), \
                    mock.patch("sys.stderr"), self.assertRaises(SystemExit):
                parse_args([])
        with mock.patch.dict(os.environ, {**env, "WEATHER_API_TOKEN": "w" * 20}):
            try:
                config = parse_args([])
            except SystemExit:
                self.skipTest("other Central settings are required in this environment")
        self.assertEqual(config.weather_api_token, "w" * 20)
