from __future__ import annotations

import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

from common import security
from WM_Central.models import (
    AdminState,
    DenyReason,
    EndReason,
    IrrigationStatus,
)
from WM_Central.database import Database, SCHEMA_PATH

from .helpers import DatabaseTestCase


class SchemaTests(DatabaseTestCase):
    def test_initialize_is_idempotent(self) -> None:
        self.db.initialize()
        self.db.initialize()

    def test_foreign_keys_are_enforced(self) -> None:
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.open_fault("NO_SUCH_WS", "health_ko")

    def test_seed_file_loads_operators(self) -> None:
        self.db.load_seed_file()
        ids = [op.operator_id for op in self.db.list_operators()]
        self.assertIn("OP_003", ids)

    def test_recover_with_nothing_open_returns_zero(self) -> None:
        self.assertEqual(self.db.recover_open_irrigations(), 0)

    def test_use_after_close_fails_loudly(self) -> None:
        self.db.close()
        with self.assertRaises(RuntimeError):
            self.db.list_stations()

    def test_initialize_migrates_engine_denial_reasons_and_preserves_rows(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "legacy.db"
            legacy_schema = SCHEMA_PATH.read_text(encoding="utf-8").replace(
                "'ENGINE_FAILED', 'MONITOR_UNAVAILABLE'",
                "'ENGINE_FAILED'",
            )
            conn = sqlite3.connect(path)
            conn.execute("PRAGMA foreign_keys = ON")
            conn.executescript(legacy_schema)
            conn.execute("INSERT INTO operators(operator_id, name, active) VALUES ('OP_001', 'One', 1)")
            conn.execute("INSERT INTO watering_stations(ws_id, location, registered_at) VALUES ('WS_001', 'North', '2026-10-15T10:00:00Z')")
            conn.execute("INSERT INTO irrigations(request_id, ws_id, operator_id, status, requested_duration_s, requested_at) VALUES ('legacy', 'WS_001', 'OP_001', 'AUTHORIZED', 3, '2026-10-15T10:00:00Z')")
            conn.execute("INSERT INTO irrigations(request_id, ws_id, operator_id, status, deny_reason, requested_duration_s, requested_at) VALUES ('legacy-denied', 'WS_001', 'OP_001', 'DENIED', 'ENGINE_BLOCKED', 3, '2026-10-15T10:00:01Z')")
            conn.commit()
            conn.close()

            migrated = Database(path)
            try:
                migrated.initialize()
                self.assertEqual(migrated.get_irrigation("legacy").status, IrrigationStatus.AUTHORIZED)
                preserved_denial = migrated.get_irrigation("legacy-denied")
                self.assertEqual(preserved_denial.status, IrrigationStatus.DENIED)
                self.assertEqual(preserved_denial.deny_reason, DenyReason.ENGINE_BLOCKED)
                self.assertTrue(migrated.reject_authorized_irrigation("legacy", DenyReason.ENGINE_FAILED))
                migrated.add_operator("OP_002")
                migrated.registry_register("WS_002", "South", iterations=1000)
                migrated.record_irrigation_request("monitor-down", "WS_002", "OP_002", 3)
                self.assertTrue(migrated.reject_authorized_irrigation("monitor-down", DenyReason.MONITOR_UNAVAILABLE))
            finally:
                migrated.close()


class OperatorTests(DatabaseTestCase):
    def test_add_get_and_upsert(self) -> None:
        self.db.add_operator("OP_900", "Ana", active=True)
        self.assertEqual(self.db.get_operator("OP_900").name, "Ana")
        self.db.add_operator("OP_900", "Ana B", active=False)
        operator = self.db.get_operator("OP_900")
        self.assertEqual((operator.name, operator.active), ("Ana B", False))

    def test_unknown_operator_is_none(self) -> None:
        self.assertIsNone(self.db.get_operator("NOPE"))


class StationTests(DatabaseTestCase):
    def test_registry_registers_a_new_station_and_issues_a_credential(self) -> None:
        result = self.db.registry_register("WS_001", "North Garden", iterations=1000)
        self.assertTrue(result.ok and result.created)
        self.assertEqual(result.station.admin_state, AdminState.ACTIVE)
        self.assertEqual(result.station.location, "North Garden")
        self.assertTrue(result.credential and len(result.credential) >= 40)
        self.assertTrue(self.db.is_registered("WS_001"))

    def test_only_a_verifier_is_stored_never_the_credential(self) -> None:
        self.enroll()
        credential = self.enrolled_credential
        stored = self.db.get_credential("WS_001")
        self.assertNotIn(credential.encode(), stored.verifier)
        self.assertEqual(len(stored.verifier), 32)
        self.assertTrue(security.credential_matches(credential, stored.salt, stored.verifier, stored.iterations))
        with self.db.transaction() as conn:
            dump = "\n".join(conn.iterdump())
        self.assertNotIn(credential, dump)

    def test_registering_twice_is_refused(self) -> None:
        self.enroll()
        self.assertEqual(self.db.registry_register("WS_001", "Other", iterations=1000).reason, "already_registered")

    def test_new_station_without_location_is_rejected(self) -> None:
        for location in (None, "", "   ", "x" * 200, "bad\nline"):
            with self.subTest(location=location):
                result = self.db.registry_register("WS_001", location, iterations=1000)
                self.assertFalse(result.ok)
                self.assertEqual(result.reason, "invalid_location")
        self.assertIsNone(self.db.get_station("WS_001"))

    def test_invalid_ids_are_rejected(self) -> None:
        for ws_id in ("", "   ", "X" * 65, " WS_001", "WS 1", "WS_1;DROP"):
            with self.subTest(ws_id=ws_id):
                self.assertEqual(self.db.registry_register(ws_id, "Park", iterations=1000).reason, "invalid_ws_id")

    def test_unregistered_station_cannot_authenticate(self) -> None:
        self.assertEqual(self.db.authenticated_station("WS_001").reason, "not_registered")
        self.assertIsNone(self.db.get_station("WS_001"))

    def test_registered_station_authenticates(self) -> None:
        self.enroll()
        result = self.db.authenticated_station("WS_001")
        self.assertTrue(result.ok)
        self.assertEqual(result.station.location, "North Garden")
        self.assertIsNotNone(result.station.last_seen_at)

    def test_location_update_and_unregister(self) -> None:
        self.enroll()
        self.assertEqual(self.db.registry_update_location("WS_001", "South Park").station.location, "South Park")
        self.assertTrue(self.db.registry_unregister("WS_001"))
        self.assertFalse(self.db.is_registered("WS_001"))
        self.assertIsNotNone(self.db.get_station("WS_001"))
        self.assertEqual(self.db.authenticated_station("WS_001").reason, "not_registered")
        self.assertFalse(self.db.registry_unregister("WS_001"))
        self.assertTrue(self.db.registry_register("WS_001", "Again", iterations=1000).ok)

    def test_block_and_activate(self) -> None:
        self.enroll()
        self.assertTrue(self.db.set_admin_state("WS_001", AdminState.BLOCKED))
        self.assertEqual(self.db.get_station("WS_001").admin_state, AdminState.BLOCKED)
        self.assertTrue(self.db.set_admin_state("WS_001", AdminState.ACTIVE))

    def test_admin_state_of_unknown_station(self) -> None:
        self.assertFalse(self.db.set_admin_state("NOPE", AdminState.BLOCKED))

    def test_block_survives_reconnect(self) -> None:
        self.enroll()
        self.db.set_admin_state("WS_001", AdminState.BLOCKED)
        self.db.authenticated_station("WS_001")
        self.assertEqual(self.db.get_station("WS_001").admin_state, AdminState.BLOCKED)


class FaultTests(DatabaseTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.enroll()

    def test_only_one_open_fault_per_station(self) -> None:
        self.assertTrue(self.db.open_fault("WS_001", "health_ko", "KO"))
        self.assertFalse(self.db.open_fault("WS_001", "timeout"))
        self.assertEqual(self.db.get_open_fault("WS_001").fault_type, "health_ko")

    def test_resolve_then_new_fault_is_allowed(self) -> None:
        self.db.open_fault("WS_001", "health_ko")
        self.assertTrue(self.db.resolve_fault("WS_001"))
        self.assertFalse(self.db.resolve_fault("WS_001"))
        self.assertIsNone(self.db.get_open_fault("WS_001"))
        self.assertTrue(self.db.open_fault("WS_001", "timeout"))

    def test_open_faults_map(self) -> None:
        self.enroll("WS_002", "East")
        self.db.open_fault("WS_002", "timeout")
        self.assertEqual(set(self.db.open_faults()), {"WS_002"})


class IrrigationTests(DatabaseTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.enroll()

    def request(self, request_id: str, operator: str | None = "OP_001", **kwargs):
        return self.db.record_irrigation_request(request_id, "WS_001", operator, 60, **kwargs)

    def test_request_is_authorized(self) -> None:
        record = self.request("r1")
        self.assertEqual(record.status, IrrigationStatus.AUTHORIZED)
        self.assertIsNone(record.deny_reason)

    def test_second_request_on_busy_station_is_denied(self) -> None:
        self.request("r1")
        second = self.request("r2", "OP_002")
        self.assertEqual(second.status, IrrigationStatus.DENIED)
        self.assertEqual(second.deny_reason, DenyReason.WS_BUSY)

    def test_replayed_request_id_is_idempotent(self) -> None:
        first = self.request("r1")
        again = self.request("r1")
        self.assertEqual(first, again)
        self.assertEqual(self.db.get_live_irrigation("WS_001").request_id, "r1")

    def test_explicit_denial_is_recorded(self) -> None:
        record = self.request("r1", deny_reason=DenyReason.WS_LEAK)
        self.assertEqual(record.status, IrrigationStatus.DENIED)
        self.assertIsNone(self.db.get_live_irrigation("WS_001"))

    def test_started_by_central_has_no_operator(self) -> None:
        self.assertIsNone(self.request("r1", operator=None).operator_id)

    def test_full_lifecycle(self) -> None:
        self.request("r1")
        self.assertTrue(self.db.mark_irrigation_started("r1"))
        self.assertFalse(self.db.mark_irrigation_started("r1"))
        self.assertEqual(self.db.get_live_irrigation("WS_001").status, IrrigationStatus.WATERING)

        self.assertTrue(
            self.db.end_irrigation("r1", EndReason.DURATION, duration_s=60.0, total_volume_l=6.0)
        )
        record = self.db.get_irrigation("r1")
        self.assertEqual(record.status, IrrigationStatus.ENDED)
        self.assertEqual((record.end_reason, record.total_volume_l), (EndReason.DURATION, 6.0))
        self.assertIsNone(self.db.get_live_irrigation("WS_001"))
        self.assertFalse(self.db.end_irrigation("r1", EndReason.MANUAL))
        self.assertEqual(self.db.get_irrigation("r1").end_reason, EndReason.DURATION)

    def test_station_is_free_again_after_the_end(self) -> None:
        self.request("r1")
        self.db.end_irrigation("r1", EndReason.MANUAL)
        self.assertEqual(self.request("r2").status, IrrigationStatus.AUTHORIZED)

    def test_end_live_irrigation_for_station(self) -> None:
        self.request("r1")
        ended = self.db.end_live_irrigation("WS_001", EndReason.BLOCKED)
        self.assertEqual((ended.request_id, ended.end_reason), ("r1", EndReason.BLOCKED))
        self.assertIsNone(self.db.end_live_irrigation("WS_001", EndReason.BLOCKED))

    def test_startup_recovery_preserves_authorization_for_durable_start_replay(self) -> None:
        self.request("r1")
        self.assertEqual(self.db.recover_open_irrigations(), 0)
        record = self.db.get_irrigation("r1")
        self.assertEqual(record.status, IrrigationStatus.AUTHORIZED)

    def test_startup_recovery_preserves_watering_for_replayed_engine_events(self) -> None:
        self.request("r1")
        self.db.mark_irrigation_started("r1", "2026-10-05T10:00:01Z")
        self.assertEqual(self.db.recover_open_irrigations(), 0)
        record = self.db.get_irrigation("r1")
        self.assertEqual(record.status, IrrigationStatus.WATERING)
        self.assertEqual(self.db.get_live_irrigation("WS_001").request_id, "r1")

    def test_unknown_operator_violates_foreign_key(self) -> None:
        with self.assertRaises(sqlite3.IntegrityError):
            self.request("r1", operator="OP_999")

    def test_concurrent_requests_authorize_exactly_one(self) -> None:
        results: list[IrrigationStatus] = []
        lock = threading.Lock()
        barrier = threading.Barrier(8)

        def worker(n: int) -> None:
            barrier.wait()
            record = self.request(f"race-{n}", "OP_001" if n % 2 else "OP_002")
            with lock:
                results.append(record.status)

        threads = [threading.Thread(target=worker, args=(n,)) for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(results.count(IrrigationStatus.AUTHORIZED), 1)
        self.assertEqual(results.count(IrrigationStatus.DENIED), 7)


class OutboxTests(DatabaseTestCase):
    def test_prune_removes_only_old_delivered_messages(self) -> None:
        for message_id in ("old-delivered", "new-delivered", "pending"):
            self.db.add_outgoing(message_id, "wm.ws.commands", "WS_001", {"message_id": message_id})
        with self.db.transaction() as conn:
            conn.execute("UPDATE kafka_outbox SET delivered_at = '2026-10-01T00:00:00Z' WHERE message_id = 'old-delivered'")
            conn.execute("UPDATE kafka_outbox SET delivered_at = '2026-10-05T09:00:00Z' WHERE message_id = 'new-delivered'")
            conn.execute("UPDATE kafka_outbox SET created_at = '2026-09-01T00:00:00Z' WHERE message_id = 'pending'")
        self.assertEqual(self.db.prune_delivered("2026-10-04T00:00:00Z"), 1)
        remaining = {row[0] for row in self.db._all("SELECT message_id FROM kafka_outbox")}
        self.assertEqual(remaining, {"new-delivered", "pending"})

    def test_pending_lookup_uses_partial_index(self) -> None:
        plan = " ".join(row[3] for row in self.db._all(
            "EXPLAIN QUERY PLAN SELECT message_id FROM kafka_outbox WHERE delivered_at IS NULL ORDER BY rowid"))
        self.assertIn("ix_outbox_pending", plan)

    def test_pending_messages_keep_insertion_order_within_the_same_second(self) -> None:
        import uuid

        expected = []
        for index in range(20):
            event_type = "BLOCK_WS" if index % 2 == 0 else "ACTIVATE_WS"
            message_id = str(uuid.uuid4())
            message = {"event_type": event_type, "message_id": message_id, "ws_id": "WS_001"}
            self.db.add_outgoing(message_id, "wm.ws.commands", "WS_001", message)
            expected.append(message_id)
        self.assertEqual([row[0] for row in self.db.pending_outgoing()], expected)


if __name__ == "__main__":
    unittest.main()
