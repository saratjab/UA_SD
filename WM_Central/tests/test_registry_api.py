from __future__ import annotations

import json
import os
import socket
import ssl
import stat
import tempfile
import unittest
from pathlib import Path

from common import protocol
from common.security import TLSSettings, server_tls_context
from tests.pki import client_context, openssl_available, server_context
from WM_Central.socket_server import CentralSocketServer
from WM_Central.state_manager import StateManager
from WM_Registry.registry_api import RegistryServer
from WM_WS.WM_WS_M.registry_client import CredentialStore, RegistryClient, RegistryError

from .helpers import TEST_PBKDF2_ITERATIONS, DatabaseTestCase, authenticate_socket

TOKEN = "enroll-test-token"


@unittest.skipUnless(openssl_available(), "openssl is needed to build the test PKI")
class RegistryApiTests(DatabaseTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.server = RegistryServer("127.0.0.1", 0, self.db, enrollment_token=TOKEN,
                                     ssl_context=server_context(), iterations=TEST_PBKDF2_ITERATIONS)
        self.server.start()
        self.addCleanup(self.server.stop)
        self.client = RegistryClient(f"https://127.0.0.1:{self.server.port}", client_context(), timeout=5)

    def register(self, ws_id: str = "WS_001", location: str = "Alicante") -> str:
        status, body = self.client.register(ws_id, location, enrollment_token=TOKEN)
        self.assertEqual(status, 201)
        return body["credential"]

    def test_register_with_enrollment_token_returns_credential_once(self) -> None:
        status, body = self.client.register("WS_001", "Alicante", enrollment_token=TOKEN)
        self.assertEqual(status, 201)
        self.assertEqual((body["ws_id"], body["location"], body["registered"]), ("WS_001", "Alicante", True))
        self.assertTrue(self.db.is_registered("WS_001"))
        stored = self.db.get_credential("WS_001")
        self.assertNotIn(body["credential"].encode(), stored.verifier)

    def test_register_without_or_with_wrong_token_is_refused(self) -> None:
        for token in (None, "wrong"):
            with self.subTest(token=token), self.assertRaises(RegistryError) as raised:
                self.client.register("WS_001", "Alicante", enrollment_token=token)
            self.assertEqual(raised.exception.status, 401)
        self.assertFalse(self.db.is_registered("WS_001"))

    def test_second_registration_needs_the_credential(self) -> None:
        credential = self.register()
        with self.assertRaises(RegistryError) as raised:
            self.client.register("WS_001", "Elche", enrollment_token=TOKEN)
        self.assertEqual(raised.exception.status, 409)
        with self.assertRaises(RegistryError) as raised:
            self.client.register("WS_001", "Elche", credential="not-it")
        self.assertEqual(raised.exception.status, 401)
        status, body = self.client.register("WS_001", "Elche", credential=credential)
        self.assertEqual((status, body["location"]), (200, "Elche"))
        self.assertNotIn("credential", body)
        self.assertEqual(self.db.get_station("WS_001").location, "Elche")

    def test_get_never_returns_secrets(self) -> None:
        credential = self.register()
        status, body = self.client.status("WS_001")
        self.assertEqual(status, 200)
        self.assertTrue(body["registered"])
        self.assertNotIn(credential, json.dumps(body))
        self.assertNotIn("verifier", body)
        self.assertEqual(self.client.status("WS_404")[0], 404)

    def test_unregister_needs_the_credential(self) -> None:
        credential = self.register()
        with self.assertRaises(RegistryError) as raised:
            self.client.unregister("WS_001", "not-it")
        self.assertEqual(raised.exception.status, 401)
        self.assertEqual(self.client.unregister("WS_001", credential)[0], 204)
        self.assertFalse(self.db.is_registered("WS_001"))
        self.assertFalse(self.client.status("WS_001")[1]["registered"])

    def test_invalid_input_is_rejected(self) -> None:
        for ws_id, location in (("WS 1", "x"), ("WS_001", ""), ("WS_001", "x" * 300)):
            with self.subTest(ws_id=ws_id, location=location[:10]), self.assertRaises(RegistryError) as raised:
                self.client.register(ws_id, location, enrollment_token=TOKEN)
            self.assertEqual(raised.exception.status, 400)

    def test_plain_http_client_cannot_talk_to_the_registry(self) -> None:
        sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=3)
        self.addCleanup(sock.close)
        sock.sendall(b"GET /v1/health HTTP/1.1\r\nHost: x\r\n\r\n")
        data = b""
        try:
            data = sock.recv(100)
        except OSError:
            pass
        self.assertNotIn(b"200", data)

    def test_client_refuses_a_server_not_signed_by_our_ca(self) -> None:
        with tempfile.TemporaryDirectory() as other:
            env = {**os.environ, "OUT_DIR": other}
            import subprocess
            from tests.pki import SCRIPT
            subprocess.run(["bash", str(SCRIPT)], check=True, env=env,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            rogue = RegistryServer("127.0.0.1", 0, self.db, enrollment_token=TOKEN, ssl_context=server_tls_context(
                TLSSettings(require=True, cert_location=f"{other}/server.crt", key_location=f"{other}/server.key")))
            rogue.start()
            self.addCleanup(rogue.stop)
            client = RegistryClient(f"https://127.0.0.1:{rogue.port}", client_context(), timeout=5)
            with self.assertRaisesRegex(RegistryError, "not responding"):
                client.register("WS_001", "Alicante", enrollment_token=TOKEN)
        self.assertFalse(self.db.is_registered("WS_001"))

    def test_registry_token_authenticates_on_the_tls_station_socket(self) -> None:
        status, body = self.client.register("WS_001", "Alicante", enrollment_token=TOKEN)
        credential = body["token"]
        central = CentralSocketServer("127.0.0.1", 0, StateManager(self.db), ssl_context=server_context())
        central.start()
        self.addCleanup(central.stop)
        raw = socket.create_connection(("127.0.0.1", central.port), timeout=3)
        sock = client_context().wrap_socket(raw, server_hostname="127.0.0.1")
        self.addCleanup(sock.close)
        self.assertEqual(authenticate_socket(sock, "WS_001", credential)["type"], protocol.AUTH_OK)

    def test_plaintext_client_cannot_use_the_tls_station_socket(self) -> None:
        central = CentralSocketServer("127.0.0.1", 0, StateManager(self.db), ssl_context=server_context())
        central.start()
        self.addCleanup(central.stop)
        sock = socket.create_connection(("127.0.0.1", central.port), timeout=3)
        self.addCleanup(sock.close)
        with self.assertRaises((protocol.ProtocolError, OSError)):
            protocol.send_message(sock, protocol.auth_hello_message("WS_001"))
            protocol.receive_message(sock)


class CredentialStoreTests(unittest.TestCase):
    def test_file_is_private_and_round_trips(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = CredentialStore(Path(directory) / "state" / "WS_001.cred.json")
            self.assertIsNone(store.credential("WS_001"))
            store.save({"ws_id": "WS_001", "credential": "secret"})
            self.assertEqual(stat.S_IMODE(store.path.stat().st_mode), 0o600)
            self.assertEqual(store.credential("WS_001"), "secret")
            self.assertIsNone(store.credential("WS_002"))
            self.assertTrue(store.delete())
            self.assertIsNone(store.load())


class RegistryClientTests(unittest.TestCase):
    def test_http_url_is_refused_when_tls_is_configured(self) -> None:
        with self.assertRaises(ValueError):
            RegistryClient("http://example:8443", ssl.create_default_context())


if __name__ == "__main__":
    unittest.main()
