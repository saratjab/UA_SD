from __future__ import annotations

import os
import socket


def reported_ip(target_host: str | None = None, target_port: int = 9092) -> str:
    override = os.environ.get("WM_REPORTED_IP", "").strip()
    if override:
        return override
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe.connect((target_host or "8.8.8.8", target_port))
        return probe.getsockname()[0]
    except OSError:
        try:
            return socket.gethostbyname(socket.gethostname())
        except OSError:
            return "127.0.0.1"
    finally:
        probe.close()
