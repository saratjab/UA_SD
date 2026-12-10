from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from common.kafka_contract import envelope
from WM_Central.database import Database, location_key
from WM_Central.kafka_service import CentralKafkaService
from WM_Central.models import AdminState, DenyReason, IrrigationStatus, StationStatus
from WM_Central.state_manager import StateManager, effective_status
from WM_Central.tests.helpers import DatabaseTestCase, connect_station
from WM_Central.tests.test_admin_api import FakePublisher
from WM_WS.WM_WS_E.flow_meter import FlowMeter
from WM_WS.WM_WS_E.irrigation import IrrigationController
from WM_WS.WM_WS_E.kafka_service import EngineKafkaService
from WM_WS.WM_WS_E.valve import SolenoidValve
from tests import test_engine_kafka_service as engine_tests

EnginePublisher = engine_tests.FakePublisher


class EffectiveStatusWeatherTests(unittest.TestCase):
    def status(self, **kw):
        base = dict(connected=True, admin_state=AdminState.ACTIVE, has_open_fault=False, irrigation_status=None)
        base.update(kw)
        return effective_status(**base)

    def test_hold_keeps_a_running_irrigation_then_puts_the_station_out_of_service(self) -> None:
        self.assertIs(self.status(irrigation_status=IrrigationStatus.WATERING, weather_hold=True), StationStatus.WATERING)
        self.assertIs(self.status(weather_hold=True), StationStatus.OUT_OF_SERVICE)
        self.assertIs(self.status(weather_hold=False), StationStatus.AVAILABLE)

    def test_leak_and_disconnection_still_win(self) -> None:
        self.assertIs(self.status(has_open_fault=True, weather_hold=True), StationStatus.LEAK)
        self.assertIs(self.status(connected=False, weather_hold=True), StationStatus.DISCONNECTED)


class WeatherHoldTests(DatabaseTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.state = StateManager(self.db)
        connect_station(self.state, "WS_001", "Alicante", object())
        connect_station(self.state, "WS_002", "Madrid", object())
        self.db.issue_station_key("WS_001")
        self.db.issue_station_key("WS_002")
        self.publisher = FakePublisher()
        self.service = CentralKafkaService(self.db, self.state, self.publisher)

    def weather_commands(self):
        return [(m["ws_id"], m["event_type"]) for topic, m, _ in self.publisher.records
                if topic == "wm.ws.commands" and m["event_type"].startswith("WEATHER_")]

    def test_location_matching_ignores_case_spaces_and_country(self) -> None:
        self.assertEqual(location_key(" Alicante,ES "), "alicante")
        self.db.raise_weather_alert("ALICANTE,es", "rain")
        self.assertIsNotNone(self.state.weather_hold_of("WS_001"))
        self.assertIsNone(self.state.weather_hold_of("WS_002"))
        self.assertEqual(self.state.status_of("WS_001"), StationStatus.OUT_OF_SERVICE)
        self.assertEqual(self.state.status_of("WS_002"), StationStatus.AVAILABLE)

    def test_raise_is_idempotent_and_reports_reason_changes(self) -> None:
        self.assertTrue(self.db.raise_weather_alert("Alicante", "rain", 3.0, "light rain"))
        self.assertFalse(self.db.raise_weather_alert("Alicante", "rain", 2.5, "moderate rain"))
        self.assertTrue(self.db.raise_weather_alert("Alicante", "frost + snow", -1.0, "snow"))
        self.assertEqual(self.db.weather_alerts()["alicante"].temperature_c, -1.0)

    def test_new_activation_is_denied_with_weather_alert(self) -> None:
        self.db.raise_weather_alert("Alicante", "frost")
        request_id = self.service.start_irrigation("WS_001", 30, "OP_001")
        record = self.db.get_irrigation(request_id)
        self.assertEqual(record.status, IrrigationStatus.DENIED)
        self.assertEqual(record.deny_reason, DenyReason.WEATHER_ALERT)

    def test_admin_block_keeps_its_own_reason_and_survives_the_cancel(self) -> None:
        self.service.issue_station_command("BLOCK_WS", "WS_001")
        self.db.raise_weather_alert("Alicante", "rain")
        denied = self.db.get_irrigation(self.service.start_irrigation("WS_001", 30, "OP_001"))
        self.assertEqual(denied.deny_reason, DenyReason.WS_OUT_OF_SERVICE)
        self.db.cancel_weather_alert("Alicante")
        self.assertEqual(self.state.status_of("WS_001"), StationStatus.OUT_OF_SERVICE)
        self.assertEqual(self.db.get_station("WS_001").admin_state, AdminState.BLOCKED)

    def test_running_irrigation_ends_normally_then_station_is_out_of_service(self) -> None:
        request_id = self.service.start_irrigation("WS_001", 30, "OP_001")
        self.service.handle_engine_event(envelope("IRRIGATION_STARTED", {}, ws_id="WS_001", request_id=request_id))
        self.db.raise_weather_alert("Alicante", "rain")
        self.service.sync_weather_holds()
        self.assertEqual(self.state.status_of("WS_001"), StationStatus.WATERING)
        self.assertEqual(self.db.get_irrigation(request_id).status, IrrigationStatus.WATERING)
        self.assertFalse(any(m["event_type"] in {"STOP_IRRIGATION", "BLOCK_WS"}
                             for _, m, _ in self.publisher.records))
        self.service.handle_engine_event(envelope(
            "IRRIGATION_COMPLETED", {"end_reason": "TIME_LIMIT", "duration_seconds": 30.0,
                                     "accumulated_volume_liters": 3.0}, ws_id="WS_001", request_id=request_id))
        self.assertEqual(self.db.get_irrigation(request_id).end_reason.value, "DURATION")
        self.assertEqual(self.state.status_of("WS_001"), StationStatus.OUT_OF_SERVICE)

    def test_cancel_restores_the_station(self) -> None:
        self.db.raise_weather_alert("Alicante", "rain")
        self.assertIsNotNone(self.db.cancel_weather_alert("alicante"))
        self.assertIsNone(self.db.cancel_weather_alert("alicante"))
        self.assertEqual(self.state.status_of("WS_001"), StationStatus.AVAILABLE)
        record = self.db.get_irrigation(self.service.start_irrigation("WS_001", 30, "OP_001"))
        self.assertEqual(record.status, IrrigationStatus.AUTHORIZED)

    def test_station_moving_into_or_out_of_an_alert_location_follows_it(self) -> None:
        self.db.raise_weather_alert("Oslo", "snow")
        self.db.registry_update_location("WS_002", "Oslo")
        self.assertEqual(self.state.status_of("WS_002"), StationStatus.OUT_OF_SERVICE)
        self.db.registry_update_location("WS_002", "Madrid")
        self.assertEqual(self.state.status_of("WS_002"), StationStatus.AVAILABLE)

    def test_sync_sends_hold_and_release_once_per_change(self) -> None:
        self.service.sync_weather_holds()
        self.assertEqual(sorted(self.weather_commands()), [("WS_001", "WEATHER_RELEASE"), ("WS_002", "WEATHER_RELEASE")])
        self.publisher.records.clear()
        self.service.sync_weather_holds()
        self.assertEqual(self.weather_commands(), [])
        self.db.raise_weather_alert("Alicante", "rain")
        self.service.sync_weather_holds()
        self.service.sync_weather_holds()
        self.assertEqual(self.weather_commands(), [("WS_001", "WEATHER_HOLD")])
        hold = [m for _, m, _ in self.publisher.records if m["event_type"] == "WEATHER_HOLD"][0]
        self.assertEqual(hold["payload"], {"location": "Alicante", "reason": "rain"})
        self.publisher.records.clear()
        self.db.cancel_weather_alert("Alicante")
        self.service.sync_weather_holds()
        self.assertEqual(self.weather_commands(), [("WS_001", "WEATHER_RELEASE")])

    def test_reconnected_station_gets_its_hold_again(self) -> None:
        self.db.raise_weather_alert("Alicante", "rain")
        self.service.sync_weather_holds()
        connection = self.state._connections["WS_001"]
        self.state.disconnect("WS_001", connection)
        self.service.sync_weather_holds()
        self.publisher.records.clear()
        connect_station(self.state, "WS_001", "Alicante", object())
        self.service.sync_weather_holds()
        self.assertEqual(self.weather_commands(), [("WS_001", "WEATHER_HOLD")])

    def test_station_table_marks_weather_hold(self) -> None:
        from WM_Central.monitoring import format_station_table
        self.db.raise_weather_alert("Alicante", "rain")
        self.assertIn("Out of Service (weather)", format_station_table(self.state.snapshot(registered_only=True)))


class DenyReasonMigrationTests(unittest.TestCase):
    def test_old_irrigations_table_gains_weather_alert_and_keeps_volumes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "old.db"
            db = Database(path)
            db.initialize()
            db.close()
            conn = sqlite3.connect(path)
            sql = conn.execute("SELECT sql FROM sqlite_master WHERE name='irrigations'").fetchone()[0]
            old_sql = sql.replace(",\n                                                'WEATHER_ALERT'", "")
            self.assertNotIn("WEATHER_ALERT", old_sql)
            conn.executescript(f"""
                PRAGMA foreign_keys=OFF;
                INSERT INTO watering_stations (ws_id, location, admin_state, registered_at) VALUES ('WS_9', 'X', 'ACTIVE', '2026-01-01T00:00:00Z');
                ALTER TABLE irrigations RENAME TO irrigations_tmp;
                {old_sql};
                INSERT INTO irrigations SELECT * FROM irrigations_tmp;
                DROP TABLE irrigations_tmp;
                INSERT INTO irrigations (request_id, ws_id, status, requested_volume_l, requested_at)
                    VALUES ('r-old', 'WS_9', 'AUTHORIZED', 5.0, '2026-01-01T00:00:00Z');
            """)
            conn.commit()
            conn.close()
            db = Database(path)
            db.initialize()
            try:
                sql = db._conn().execute("SELECT sql FROM sqlite_master WHERE name='irrigations'").fetchone()[0]
                self.assertIn("WEATHER_ALERT", sql)
                self.assertEqual(db.get_irrigation("r-old").requested_volume_l, 5.0)
            finally:
                db.close()


class EngineWeatherTests(unittest.TestCase):
    def engine(self, controller):
        return engine_tests.EngineKafkaTests.engine(engine_tests.EngineKafkaTests(), controller)

    def test_hold_does_not_stop_the_running_irrigation_but_refuses_new_starts(self) -> None:
        valve = SolenoidValve()
        engine = self.engine(IrrigationController("WS_001", valve, FlowMeter(6), .01))
        publisher = EnginePublisher()
        service = EngineKafkaService(engine, publisher)
        service.handle_command(envelope("START_IRRIGATION", {"duration_seconds": .3}, ws_id="WS_001",
                                        operator_id="OP", request_id="r1"))
        service.handle_command(envelope("WEATHER_HOLD", {"location": "Alicante", "reason": "rain"}, ws_id="WS_001"))
        self.assertEqual(engine.irrigation.state.value, "WATERING")
        self.assertTrue(valve.is_open)
        self.assertTrue(engine.irrigation.wait_until_finished(2))
        completed = [m for _, m in publisher.records if m["event_type"] == "IRRIGATION_COMPLETED"]
        self.assertEqual(completed[0]["payload"]["end_reason"], "TIME_LIMIT")
        self.assertEqual(engine.weather_hold, "Alicante: rain")

        service.handle_command(envelope("START_IRRIGATION", {"duration_seconds": 1}, ws_id="WS_001",
                                        operator_id="OP", request_id="r2"))
        rejected = [m for _, m in publisher.records if m["event_type"] == "COMMAND_REJECTED"]
        self.assertEqual(rejected[-1]["payload"]["reason"], "WEATHER_ALERT")

        service.handle_command(envelope("WEATHER_RELEASE", {"location": "Alicante"}, ws_id="WS_001"))
        self.assertIsNone(engine.weather_hold)

    def test_hold_survives_an_engine_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "engine.sqlite3"
            engine = self.engine(IrrigationController("WS_001", SolenoidValve(), FlowMeter(6), .01))
            service = EngineKafkaService(engine, EnginePublisher(), path)
            service.handle_command(envelope("WEATHER_HOLD", {"location": "Oslo", "reason": "snow"}, ws_id="WS_001"))
            service.close()
            again = self.engine(IrrigationController("WS_001", SolenoidValve(), FlowMeter(6), .01))
            restored = EngineKafkaService(again, EnginePublisher(), path)
            self.assertEqual(again.weather_hold, "Oslo: snow")
            restored.close()


if __name__ == "__main__":
    unittest.main()
