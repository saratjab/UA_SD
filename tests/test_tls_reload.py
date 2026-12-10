from __future__ import annotations

import os
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

from common.security import TLSSettings, reloading_server_tls_context
from tests.pki import SCRIPT, build_test_pki, openssl_available


def _second_pki() -> Path:
    directory = Path(tempfile.mkdtemp(prefix="wm-test-pki2-"))
    env = {**os.environ, "OUT_DIR": str(directory), "DAYS_CA": "2", "DAYS_SERVER": "1"}
    subprocess.run(["bash", str(SCRIPT)], check=True, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return directory


def _served_certificate(context) -> bytes:
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]

    def serve():
        conn, _ = listener.accept()
        try:
            tls = context.wrap_socket(conn, server_side=True)
            tls.recv(1)
            tls.close()
        except (OSError, ssl.SSLError):
            conn.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    client.check_hostname = False
    client.verify_mode = ssl.CERT_NONE
    with socket.create_connection(("127.0.0.1", port), timeout=5) as raw:
        with client.wrap_socket(raw) as tls:
            der = tls.getpeercert(binary_form=True)
            tls.sendall(b"x")
    thread.join(5)
    listener.close()
    return der


@unittest.skipUnless(openssl_available(), "openssl is required")
class TLSHotReloadTests(unittest.TestCase):
    def setUp(self):
        self.first = build_test_pki()
        self.second = _second_pki()
        self.live = Path(tempfile.mkdtemp(prefix="wm-live-tls-"))
        self.addCleanup(shutil.rmtree, self.second, True)
        self.addCleanup(shutil.rmtree, self.live, True)
        self._install(self.first)
        self.reloads = []
        self.context = reloading_server_tls_context(
            TLSSettings(require=True, cert_location=str(self.live / "server.crt"),
                        key_location=str(self.live / "server.key")),
            on_reload=self.reloads.append)
        self.context.CHECK_INTERVAL = 0

    def _install(self, pki: Path, bump: float = 0.0) -> None:
        for name in ("server.crt", "server.key"):
            shutil.copyfile(pki / name, self.live / name)
            if bump:
                stamp = time.time() + bump
                os.utime(self.live / name, (stamp, stamp))

    def test_new_certificate_is_served_without_restart(self):
        before = _served_certificate(self.context)
        self.assertEqual(before, _served_certificate(self.context))
        self._install(self.second, bump=5)
        after = _served_certificate(self.context)
        self.assertNotEqual(before, after)
        self.assertEqual(self.context.reloads, 1)
        self.assertEqual(len(self.reloads), 1)

    def test_broken_new_pair_keeps_the_previous_certificate(self):
        before = _served_certificate(self.context)
        (self.live / "server.crt").write_text("not a certificate")
        stamp = time.time() + 5
        os.utime(self.live / "server.crt", (stamp, stamp))
        with self.assertLogs("wm.security", level="ERROR"):
            after = _served_certificate(self.context)
        self.assertEqual(before, after)
        self.assertEqual(self.context.reloads, 0)


if __name__ == "__main__":
    unittest.main()
