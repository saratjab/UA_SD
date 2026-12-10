from __future__ import annotations

import json
import uuid
import tempfile
import urllib.error
import urllib.request
from pathlib import Path

from common.security_settings import SecuritySettings
from WM_Central.admin_api import CentralAdminServer
from WM_Central.kafka_service import CentralKafkaService
from WM_Central.services import CentralServices
from WM_Central.state_manager import StateManager
from WM_Central.tests.helpers import DatabaseTestCase, connect_station
from WM_Central.tests.test_admin_api import FakePublisher
from WM_Registry.registry_api import RegistryServer
from tests import test_api_central as base

ADMIN, READ = base.ADMIN_TOKEN, base.READ_TOKEN


class RuntimeServicesTests(DatabaseTestCase):
    call = base.ApiCentralTests.call

    def setUp(self) -> None:
        super().setUp()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.settings = SecuritySettings(Path(tmp.name) / "security.json", environ={})
        self.state = StateManager(self.db)
        connect_station(self.state, "WS_001", "Alicante", base.Connection())
        self.service = CentralKafkaService(self.db, self.state, FakePublisher())
        self.registry = RegistryServer("127.0.0.1", 0, self.db, enrollment_token="enrol", ssl_context=None,
                                       settings=self.settings)
        self.registry.start()
        self.addCleanup(self.registry.stop)
        self.services = CentralServices(self.state, settings=self.settings, registry_server=self.registry)
        self.server = CentralAdminServer("127.0.0.1", 0, ADMIN, self.state, self.service, read_token=READ,
                                         services=self.services)
        self.server.start()
        self.addCleanup(self.server.stop)
        self.base_url = f"http://127.0.0.1:{self.server.port}"

    def control(self, body: dict) -> tuple[int, dict]:
        return self.call("POST", "/v1/control", body, token=ADMIN, headers={"Idempotency-Key": str(uuid.uuid4())})

    def registry_health(self) -> int | None:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.registry.port}/v1/health", timeout=2) as response:
                return response.status
        except (urllib.error.URLError, ConnectionError, OSError):
            return None

    def test_api_central_stops_and_starts_while_central_keeps_running(self) -> None:
        self.assertEqual(self.call("GET", "/api/v1/stations")[0], 200)
        status, body = self.control({"action": "service", "name": "api_central", "state": "off"})
        self.assertEqual((status, body["running"]), (200, False))
        status, body = self.call("GET", "/api/v1/stations")
        self.assertEqual((status, body["error"]), (503, "api_central_stopped"))
        self.assertIn("WS_001", self.state.connected_ws_ids())
        self.assertFalse(self.call("GET", "/v1/services", token=ADMIN)[1]["api_central"]["running"])
        self.control({"action": "service", "name": "api_central", "state": "on"})
        self.assertEqual(self.call("GET", "/api/v1/stations")[0], 200)
        actions = [e["action"] for e in self.db.audit.query(category="SYSTEM")]
        self.assertIn("SERVICE_STOPPED", actions)
        self.assertIn("SERVICE_STARTED", actions)

    def test_registry_stops_and_starts_on_the_same_port(self) -> None:
        port = self.registry.port
        self.assertEqual(self.registry_health(), 200)
        self.services.set_service("registry", False)
        self.assertIsNone(self.registry_health())
        self.assertIn("WS_001", self.state.connected_ws_ids())
        self.services.set_service("registry", True)
        self.assertEqual(self.registry.port, port)
        self.assertEqual(self.registry_health(), 200)

    def test_token_lifetime_changes_without_restart(self) -> None:
        status, body = self.call("PUT", "/api/v1/security/token-ttl", {"seconds": 5}, token=ADMIN)
        self.assertEqual((status, body["token_ttl_seconds"]), (200, 5))
        self.assertEqual(json.loads(self.settings.path.read_text())["registry_token_ttl_seconds"], 5)
        self.assertEqual(self.registry.token_ttl(), 5)
        self.assertEqual(self.call("PUT", "/api/v1/security/token-ttl", {"seconds": 5}, token=READ)[0], 403)
        self.assertEqual(self.call("PUT", "/api/v1/security/token-ttl", {"seconds": 0}, token=ADMIN)[0], 400)
        self.assertEqual(self.db.audit.query(action="TOKEN_TTL_CHANGED")[0]["details"]["ttl_seconds"], 5)

    def test_editing_the_settings_file_is_picked_up(self) -> None:
        self.settings.path.write_text(json.dumps({"registry_token_ttl_seconds": 7}))
        import os, time
        stamp = time.time() + 5
        os.utime(self.settings.path, (stamp, stamp))
        self.assertEqual(self.registry.token_ttl(), 7)
