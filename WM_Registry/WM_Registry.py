from __future__ import annotations

import argparse
import logging
import os
import sys
import threading

from common.security import SecurityConfigurationError, parse_bool, reloading_server_tls_context, tls_settings_from_env
from WM_Central.config import DEFAULT_DB_PATH
from WM_Central.database import Database

from .registry_api import RegistryServer


LOGGER = logging.getLogger("wm_registry")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="WaterManagement WM_Registry (station registration REST API)")
    parser.add_argument("--host", default=os.environ.get("REGISTRY_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("REGISTRY_PORT", "8443")))
    parser.add_argument("--db-path", default=os.environ.get("DB_PATH", DEFAULT_DB_PATH),
                        help="SQLite file shared with WM_Central (default: $DB_PATH)")
    parser.add_argument("--log-level", default=os.environ.get("LOG_LEVEL", "INFO"),
                        choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=getattr(logging, args.log_level),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    token = os.environ.get("REGISTRY_ENROLLMENT_TOKEN", "")
    if not token:
        LOGGER.error("REGISTRY_ENROLLMENT_TOKEN is required")
        return 2
    try:
        behind_proxy = parse_bool(os.environ.get("REGISTRY_BEHIND_HTTPS_PROXY"), "REGISTRY_BEHIND_HTTPS_PROXY", False)
        settings = tls_settings_from_env()
        if behind_proxy:
            settings = type(settings)(require=False)
        context = reloading_server_tls_context(settings)
    except (SecurityConfigurationError, OSError, ValueError) as exc:
        LOGGER.error("TLS configuration error: %s", exc)
        return 2

    db = Database(args.db_path)
    db.initialize()
    server = RegistryServer(args.host, args.port, db, enrollment_token=token, ssl_context=context,
                            require_forwarded_https=behind_proxy)
    server.start()
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        LOGGER.info("Shutting down WM_Registry")
    finally:
        server.stop()
        db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
