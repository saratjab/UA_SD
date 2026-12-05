from __future__ import annotations

import atexit
import os
import shutil
import subprocess
import tempfile
from functools import lru_cache
from pathlib import Path

from common.security import TLSSettings, client_tls_context, server_tls_context

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "gen_certs.sh"


def openssl_available() -> bool:
    return shutil.which("openssl") is not None and shutil.which("bash") is not None


@lru_cache(maxsize=1)
def build_test_pki() -> Path:
    directory = Path(tempfile.mkdtemp(prefix="wm-test-pki-"))
    atexit.register(shutil.rmtree, directory, True)
    env = {**os.environ, "OUT_DIR": str(directory), "DAYS_CA": "2", "DAYS_SERVER": "1"}
    subprocess.run(["bash", str(SCRIPT)], check=True, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return directory


def server_context():
    pki = build_test_pki()
    return server_tls_context(TLSSettings(require=True, cert_location=str(pki / "server.crt"),
                                          key_location=str(pki / "server.key")))


def client_context():
    return client_tls_context(TLSSettings(require=True, ca_location=str(build_test_pki() / "ca.crt")))
