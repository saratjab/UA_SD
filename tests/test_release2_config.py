from __future__ import annotations

import contextlib
import io
import os
import unittest
from unittest.mock import patch

from WM_Central.config import parse_args as central_args
from WM_WS.WM_WS_M.config import parse_args as monitor_args

MONITOR = ["--ws-id", "WS_001", "--central-host", "c", "--central-port", "5000",
           "--engine-host", "0.0.0.0", "--engine-port", "6000"]


def _fails(fn, argv) -> str:
    stderr = io.StringIO()
    with contextlib.redirect_stderr(stderr), unittest.TestCase().assertRaises(SystemExit):
        fn(argv)
    return stderr.getvalue()


class Release2ConfigTests(unittest.TestCase):
    def test_monitor_needs_a_ca_when_tls_is_required(self) -> None:
        with patch.dict(os.environ, {"WM_REQUIRE_TLS": "true"}, clear=False):
            os.environ.pop("WM_CA_LOCATION", None)
            os.environ.pop("WM_CA_PEM", None)
            self.assertIn("--ca-cert", _fails(monitor_args, MONITOR))
            config = monitor_args(MONITOR + ["--ca-cert", "/pki/ca.crt", "--registry-url", "https://r:8443"])
            self.assertEqual(config.tls.ca_location, "/pki/ca.crt")
            self.assertIn("https://", _fails(monitor_args, MONITOR + ["--ca-cert", "x", "--registry-url", "http://r"]))

    def test_monitor_credential_file_default(self) -> None:
        self.assertEqual(monitor_args(MONITOR).credential_file, os.path.join("wm_ws_state", "WS_001.cred.json"))

    def test_central_registry_needs_an_enrollment_token(self) -> None:
        with patch.dict(os.environ, {"KAFKA_HOST": "k", "REGISTRY_PORT": "8443"}, clear=False):
            os.environ.pop("REGISTRY_ENROLLMENT_TOKEN", None)
            self.assertIn("REGISTRY_ENROLLMENT_TOKEN", _fails(central_args, []))
            os.environ["REGISTRY_ENROLLMENT_TOKEN"] = "t"
            config = central_args([])
            self.assertEqual((config.registry_port, config.registry_enrollment_token), (8443, "t"))

    def test_central_reads_tls_material_from_env(self) -> None:
        env = {"KAFKA_HOST": "k", "WM_REQUIRE_TLS": "true", "CENTRAL_TLS_CERT_PEM": "C", "CENTRAL_TLS_KEY_PEM": "K"}
        with patch.dict(os.environ, env, clear=False):
            tls = central_args([]).tls
        self.assertEqual((tls.require, tls.cert_pem, tls.key_pem), (True, "C", "K"))


if __name__ == "__main__":
    unittest.main()
