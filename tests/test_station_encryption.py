from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path

from common import message_crypto as mc
from common.event_panel import reset_feed
from common.kafka_contract import (ACTIVATION_REQUESTS, LOCAL_OPERATOR_ID, OPERATOR_EVENTS, WS_COMMANDS, WS_EVENTS,
                                   encode, envelope)
from common.kafka_transport import KafkaPublisher
from WM_Central.database import Database
from WM_Central.kafka_service import CentralKafkaService
from WM_Central.models import IrrigationStatus
from WM_Central.state_manager import StateManager
from WM_Central.tests.helpers import connect_station
from WM_WS.WM_WS_E.config import EngineConfig
from WM_WS.WM_WS_E.engine import WateringStationEngine
from WM_WS.WM_WS_E.flow_meter import FlowMeter
from WM_WS.WM_WS_E.irrigation import IrrigationController
from WM_WS.WM_WS_E.kafka_service import EngineKafkaService
from WM_WS.WM_WS_E.valve import SolenoidValve


class FakeProducer:
    def __init__(self) -> None:
        self.records: list[tuple[str, bytes, str | None]] = []

    def produce(self, topic, value, key=None, on_delivery=None):
        self.records.append((topic, value, key))
        if on_delivery:
            on_delivery(None, None)

    def poll(self, _timeout):
        return 0

    def flush(self, _timeout=None):
        return 0

    def on(self, topic: str) -> list[bytes]:
        return [value for t, value, _ in self.records if t == topic]


class DictKeyring:
    def __init__(self) -> None:
        self.keys: dict[str, tuple[int, bytes]] = {}

    def current(self, ws_id):
        return self.keys.get(ws_id)

    def get(self, ws_id, version):
        current = self.keys.get(ws_id)
        return current[1] if current and current[0] == version else None


class SealingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.keyring = DictKeyring()
        self.keyring.keys["WS_001"] = (1, mc.new_station_key())
        self.cipher = mc.MessageCipher(self.keyring)
        self.command = envelope("START_IRRIGATION", {"duration_seconds": 30}, ws_id="WS_001",
                                operator_id="OP_007", request_id="secret-request")

    def test_round_trip_and_nothing_readable_on_the_wire(self) -> None:
        raw = self.cipher.seal_bytes(WS_COMMANDS, self.command)
        outer = json.loads(raw)
        self.assertEqual((outer["sealed"], outer["ws_id"], outer["key_version"]), ("AES-256-GCM", "WS_001", 1))
        for secret in (b"START_IRRIGATION", b"OP_007", b"secret-request", b"duration"):
            self.assertNotIn(secret, raw)
        self.assertEqual(self.cipher.open_bytes(WS_COMMANDS, raw), self.command)

    def test_every_message_uses_a_fresh_nonce(self) -> None:
        first = json.loads(self.cipher.seal_bytes(WS_COMMANDS, self.command))
        second = json.loads(self.cipher.seal_bytes(WS_COMMANDS, self.command))
        self.assertNotEqual(first["nonce"], second["nonce"])
        self.assertNotEqual(first["ciphertext"], second["ciphertext"])

    def test_tampering_is_detected(self) -> None:
        outer = json.loads(self.cipher.seal_bytes(WS_COMMANDS, self.command))
        data = bytearray(mc.b64d(outer["ciphertext"]))
        data[5] ^= 0x01
        outer["ciphertext"] = mc.b64e(bytes(data))
        with self.assertRaises(mc.UndecryptableMessage) as raised:
            self.cipher.open_bytes(WS_COMMANDS, json.dumps(outer).encode())
        self.assertEqual(raised.exception.reason, "bad_ciphertext")

    def test_a_command_cannot_be_replayed_as_an_event_or_moved_to_another_station(self) -> None:
        raw = self.cipher.seal_bytes(WS_COMMANDS, self.command)
        with self.assertRaises(mc.UndecryptableMessage):
            self.cipher.open_bytes(WS_EVENTS, raw)
        self.keyring.keys["WS_002"] = self.keyring.keys["WS_001"]
        outer = json.loads(raw)
        outer["ws_id"] = "WS_002"
        with self.assertRaises(mc.UndecryptableMessage):
            self.cipher.open_bytes(WS_COMMANDS, json.dumps(outer).encode())

    def test_old_or_unknown_key_version_is_rejected(self) -> None:
        raw = self.cipher.seal_bytes(WS_COMMANDS, self.command)
        self.keyring.keys["WS_001"] = (2, mc.new_station_key())
        with self.assertRaises(mc.UndecryptableMessage) as raised:
            self.cipher.open_bytes(WS_COMMANDS, raw)
        self.assertEqual((raised.exception.reason, raised.exception.key_version), ("unknown_key", 1))

    def test_plaintext_station_messages_are_rejected(self) -> None:
        with self.assertRaises(mc.UndecryptableMessage) as raised:
            self.cipher.open_bytes(WS_EVENTS, encode(self.command))
        self.assertEqual(raised.exception.reason, "plaintext_rejected")

    def test_field_operator_traffic_stays_plain_but_station_menu_traffic_is_sealed(self) -> None:
        fo = envelope("ACTIVATION_REQUEST", {"duration_seconds": 3}, ws_id="WS_001", operator_id="OP_001",
                      request_id="r")
        self.assertEqual(json.loads(self.cipher.seal_bytes(ACTIVATION_REQUESTS, fo)), json.loads(encode(fo)))
        local = dict(fo, operator_id=LOCAL_OPERATOR_ID)
        sealed = json.loads(self.cipher.seal_bytes(ACTIVATION_REQUESTS, local))
        self.assertTrue(mc.is_sealed(sealed))
        self.assertEqual(self.cipher.open_bytes(ACTIVATION_REQUESTS, json.dumps(sealed).encode()), local)
        heartbeat = envelope("CENTRAL_HEARTBEAT", {}, operator_id="CENTRAL")
        self.assertFalse(mc.is_sealed(json.loads(self.cipher.seal_bytes(OPERATOR_EVENTS, heartbeat))))

    def test_no_key_means_the_message_is_not_sent(self) -> None:
        with self.assertRaises(mc.NoStationKey):
            self.cipher.seal_bytes(WS_COMMANDS, dict(self.command, ws_id="WS_404"))


class StationKeyDatabaseTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Database(Path(tmp.name) / "c.db")
        self.addCleanup(self.db.close)
        self.db.initialize()
        self.db.registry_register("WS_001", "Alicante", iterations=1000)

    def test_all_is_reserved_and_cannot_be_registered(self) -> None:
        for ws_id in ("all", "ALL", "All"):
            result = self.db.registry_register(ws_id, "Alicante", iterations=1000)
            self.assertEqual((result.ok, result.reason), (False, "reserved_ws_id"), ws_id)
        self.assertFalse(self.db.is_registered("all"))

    def test_issue_reuse_revoke_and_renew(self) -> None:
        outcome, version, key = self.db.issue_station_key("WS_001")
        self.assertEqual((outcome, version, len(key)), ("issued", 1, 32))
        self.assertEqual(self.db.issue_station_key("WS_001"), ("existing", 1, key))
        self.assertEqual(self.db.revoke_station_key("WS_001"), 1)
        self.assertIsNone(self.db.revoke_station_key("WS_001"))
        self.assertEqual(self.db.issue_station_key("WS_001"), ("revoked", None, None))
        self.assertEqual(self.db.station_key_info("WS_001")["state"], "REVOKED")
        outcome, version, new_key = self.db.issue_station_key("WS_001", renew=True)
        self.assertEqual((outcome, version), ("renewed", 2))
        self.assertNotEqual(new_key, key)
        self.assertEqual(self.db.keyring().get("WS_001", 1), None)
        self.assertEqual(self.db.keyring().get("WS_001", 2), new_key)

    def test_keys_are_unique_per_station(self) -> None:
        self.db.registry_register("WS_002", "Elche", iterations=1000)
        self.assertNotEqual(self.db.issue_station_key("WS_001")[2], self.db.issue_station_key("WS_002")[2])

    def test_unregister_deletes_the_key(self) -> None:
        self.db.issue_station_key("WS_001")
        self.db.registry_unregister("WS_001")
        self.assertEqual(self.db.station_key_info("WS_001")["state"], "NONE")


class EndToEndKafkaEncryptionTests(unittest.TestCase):

    def setUp(self) -> None:
        reset_feed()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Database(Path(tmp.name) / "c.db")
        self.addCleanup(self.db.close)
        self.db.initialize()
        self.db.add_operator("OP_001")
        self.state = StateManager(self.db)
        self.connection = _Closable()
        connect_station(self.state, "WS_001", "Alicante", self.connection)
        _, self.version, self.key = self.db.issue_station_key("WS_001")

        self.central_producer = FakeProducer()
        self.central = CentralKafkaService(self.db, self.state, KafkaPublisher(
            "unused", self.central_producer, cipher=mc.MessageCipher(self.db.keyring())))

        self.valve = SolenoidValve()
        self.engine = WateringStationEngine(EngineConfig("WS_001", "localhost", 9092, "localhost", 1, 6, 1, .1, .01),
                                            IrrigationController("WS_001", self.valve, FlowMeter(6), .01))
        self.engine._monitor_ready.set()
        self.engine_producer = FakeProducer()
        self.engine_service = EngineKafkaService(self.engine, KafkaPublisher(
            "unused", self.engine_producer, cipher=mc.MessageCipher(self.engine.keyring)))
        self.addCleanup(self.engine_service.close)

    def give_engine_the_key(self) -> None:
        self.engine.handle_monitor_message({"type": "HEALTH_CHECK", "ws_id": "WS_001", "sequence": 1,
                                            "key_version": self.version, "key": mc.b64e(self.key)})

    def authorize(self, request_id: str = "r1") -> bytes:
        self.central.handle_activation(envelope("ACTIVATION_REQUEST", {"duration_seconds": 1}, ws_id="WS_001",
                                                operator_id="OP_001", request_id=request_id))
        return self.central_producer.on(WS_COMMANDS)[-1]

    def test_sealed_command_and_events_flow_end_to_end(self) -> None:
        self.give_engine_the_key()
        command = self.authorize()
        self.assertTrue(mc.is_sealed(json.loads(command)))
        self.assertNotIn(b"START_IRRIGATION", command)
        self.assertTrue(self.engine_service.handle_bytes(command))
        self.assertTrue(self.engine.irrigation.wait_until_finished(3))
        self.engine_service.flush_outbox()
        events = self.engine_producer.on(WS_EVENTS)
        self.assertTrue(events)
        self.assertTrue(all(mc.is_sealed(json.loads(raw)) and b"IRRIGATION" not in raw for raw in events))
        for raw in events:
            self.assertTrue(self.central.handle_engine_bytes(raw))
        self.assertEqual(self.db.get_irrigation("r1").status, IrrigationStatus.ENDED)

    def test_engine_without_key_retries_the_command_instead_of_losing_it(self) -> None:
        command = self.authorize()
        self.assertFalse(self.engine_service.handle_bytes(command))  
        self.assertFalse(self.valve.is_open)
        self.give_engine_the_key()
        self.assertTrue(self.engine_service.handle_bytes(command))
        self.assertTrue(self.valve.is_open or self.engine.irrigation.wait_until_finished(3))

    def test_engine_skips_other_stations_commands_without_decrypting(self) -> None:
        self.give_engine_the_key()
        other_key = DictKeyring()
        other_key.keys["WS_002"] = (1, mc.new_station_key())
        other = mc.MessageCipher(other_key).seal_bytes(WS_COMMANDS, envelope(
            "START_IRRIGATION", {"duration_seconds": 1}, ws_id="WS_002", operator_id="OP_001", request_id="x"))
        self.assertTrue(self.engine_service.handle_bytes(other))
        self.assertFalse(self.valve.is_open)

    def test_events_wait_in_the_engine_outbox_until_a_key_arrives(self) -> None:
        self.engine_service._publish("IRRIGATION_COMPLETED", "r-out", "OP_001",
                                     {"end_reason": "MANUAL_STOP", "duration_seconds": 1, "accumulated_volume_liters": 1})
        self.assertEqual(self.engine_producer.on(WS_EVENTS), [])
        self.give_engine_the_key()
        self.engine_service.flush_outbox()
        self.assertEqual(len(self.engine_producer.on(WS_EVENTS)), 1)

    def test_central_rejects_forged_plaintext_and_old_key_events(self) -> None:
        forged = encode(envelope("IRRIGATION_COMPLETED", {"end_reason": "MANUAL_STOP"}, ws_id="WS_001",
                                 operator_id="OP_001", request_id="r1"))
        self.authorize()
        self.assertTrue(self.central.handle_engine_bytes(forged))
        self.assertEqual(self.db.get_irrigation("r1").status, IrrigationStatus.AUTHORIZED)

        self.give_engine_the_key()
        old_key_event = mc.MessageCipher(self.engine.keyring).seal_bytes(WS_EVENTS, envelope(
            "IRRIGATION_STARTED", {}, ws_id="WS_001", operator_id="OP_001", request_id="r1"))
        self.state.restore_keys("WS_001")
        self.assertTrue(self.connection.closed)
        record = self.db.get_irrigation("r1")
        self.assertEqual((record.status, record.end_reason.value), (IrrigationStatus.ENDED, "DISCONNECTED"))
        self.assertTrue(self.central.handle_engine_bytes(old_key_event))
        self.assertIsNone(self.db.get_irrigation("r1").started_at)
        rejected = self.db.audit.query(action="MESSAGE_REJECTED")[0]
        self.assertEqual((rejected["outcome"], rejected["details"]["reason"]), ("ALERT", "unknown_key"))

    def test_outbox_holds_commands_of_a_keyless_station_without_blocking_others(self) -> None:
        self.db.registry_register("WS_002", "Elche", iterations=1000)
        connect_station(self.state, "WS_002", "Elche", _Closable())
        self.db.issue_station_key("WS_002")
        self.state.restore_keys("WS_001")
        self.central.handle_activation(envelope("ACTIVATION_REQUEST", {"duration_seconds": 1}, ws_id="WS_002",
                                                operator_id="OP_001", request_id="r2"))
        self.central.issue_station_command("BLOCK_WS", "WS_001")
        self.central.flush_outbox()
        sent_to = {json.loads(raw)["ws_id"] for raw in self.central_producer.on(WS_COMMANDS)}
        self.assertIn("WS_002", sent_to)
        self.assertNotIn("WS_001", sent_to)


class _Closable:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


if __name__ == "__main__":
    unittest.main()
