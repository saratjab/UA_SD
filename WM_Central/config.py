from __future__ import annotations

import argparse
import os
from dataclasses import dataclass, field

from common.security import SecurityConfigurationError, TLSSettings, parse_bool, tls_settings_from_env


DEFAULT_DB_PATH = "wm_central.db"
DEFAULT_SOCKET_PORT = 5000
DEFAULT_KAFKA_PORT = 9092
DEFAULT_MONITOR_HEARTBEAT_TIMEOUT = 5.0


@dataclass(frozen=True)
class CentralConfig:
    socket_host: str
    socket_port: int
    kafka_host: str
    kafka_port: int
    db_path: str
    seed_dev: bool
    log_level: str
    admin_host: str
    admin_port: int
    admin_token: str | None
    admin_require_forwarded_https: bool
    monitor_heartbeat_timeout: float = DEFAULT_MONITOR_HEARTBEAT_TIMEOUT
    tls: TLSSettings = field(default_factory=lambda: TLSSettings(require=False))
    registry_host: str = "0.0.0.0"
    registry_port: int = 0
    registry_enrollment_token: str | None = None
    registry_behind_https_proxy: bool = False
    api_read_token: str | None = None
    weather_api_token: str | None = None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="WaterManagement Central (WM_Central)")
    parser.add_argument(
        "--socket-port", type=int,
        default=os.environ.get("CENTRAL_SOCKET_PORT", str(DEFAULT_SOCKET_PORT)),
        help=f"Listening port for WM_WS_M (default: $CENTRAL_SOCKET_PORT or {DEFAULT_SOCKET_PORT})",
    )
    parser.add_argument("--kafka-host", default=os.environ.get("KAFKA_HOST"), help="Kafka Broker/Bootstrap host")
    parser.add_argument(
        "--kafka-port", type=int, default=os.environ.get("KAFKA_PORT", str(DEFAULT_KAFKA_PORT)),
        help=f"Kafka Broker/Bootstrap port (default: $KAFKA_PORT or {DEFAULT_KAFKA_PORT})",
    )
    parser.add_argument(
        "--socket-host", default=os.environ.get("CENTRAL_SOCKET_HOST", "0.0.0.0"),
        help="Interface to bind the socket server to (default: all interfaces)",
    )
    parser.add_argument(
        "--db-path", default=os.environ.get("DB_PATH", DEFAULT_DB_PATH),
        help=f"SQLite file (default: $DB_PATH or {DEFAULT_DB_PATH})",
    )
    parser.add_argument(
        "--seed-dev", action="store_true",
        help="Load demo operators (db/seed_dev.sql) - development only",
    )
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    parser.add_argument(
        "--admin-host", default=os.environ.get("CENTRAL_ADMIN_HOST", "0.0.0.0"),
        help="HTTP admin API bind host (default: all interfaces)",
    )
    parser.add_argument(
        "--admin-port", type=int,
        default=os.environ.get("CENTRAL_ADMIN_PORT", os.environ.get("PORT", "0")),
        help="HTTP admin API port (defaults to CENTRAL_ADMIN_PORT, then Railway PORT; zero disables it)",
    )
    parser.add_argument(
        "--admin-require-forwarded-https", action="store_true",
        default=os.environ.get("CENTRAL_ADMIN_REQUIRE_HTTPS", "true").lower() in {"1", "true", "yes"},
        help="Require X-Forwarded-Proto: https from a trusted TLS-terminating proxy",
    )
    parser.add_argument(
        "--monitor-heartbeat-timeout", type=float,
        default=os.environ.get("MONITOR_HEARTBEAT_TIMEOUT", str(DEFAULT_MONITOR_HEARTBEAT_TIMEOUT)),
        help="Seconds without a life message (heartbeat) before a WS is marked Disconnected "
             f"(default: $MONITOR_HEARTBEAT_TIMEOUT or {DEFAULT_MONITOR_HEARTBEAT_TIMEOUT:g})",
    )
    parser.add_argument(
        "--registry-host", default=os.environ.get("REGISTRY_HOST", "0.0.0.0"),
        help="Interface for the embedded WM_Registry HTTPS API (default: $REGISTRY_HOST or 0.0.0.0)",
    )
    parser.add_argument(
        "--registry-port", type=int, default=int(os.environ.get("REGISTRY_PORT", "0")),
        help="Port for the embedded WM_Registry HTTPS API; 0 disables it (default: $REGISTRY_PORT or 0)",
    )
    return parser


def parse_args(argv: list[str] | None = None) -> CentralConfig:
    parser = build_parser()
    args = parser.parse_args(argv)
    admin_token = os.environ.get("CENTRAL_ADMIN_TOKEN")
    if not args.kafka_host:
        parser.error("--kafka-host or KAFKA_HOST is required")
    if not 0 <= args.socket_port <= 65535:
        parser.error("--socket-port must be between 0 and 65535")
    if not 1 <= args.kafka_port <= 65535:
        parser.error("--kafka-port must be between 1 and 65535")
    if args.admin_port < 0 or args.admin_port > 65535:
        parser.error("--admin-port must be between 0 and 65535")
    if args.monitor_heartbeat_timeout <= 0:
        parser.error("--monitor-heartbeat-timeout must be positive")
    if args.admin_port and not admin_token:
        parser.error("CENTRAL_ADMIN_TOKEN is required when --admin-port is enabled")
    if not 0 <= args.registry_port <= 65535:
        parser.error("--registry-port must be between 0 and 65535")
    enrollment_token = os.environ.get("REGISTRY_ENROLLMENT_TOKEN") or None
    if args.registry_port and not enrollment_token:
        parser.error("REGISTRY_ENROLLMENT_TOKEN is required when --registry-port is enabled")
    api_read_token = os.environ.get("API_READ_TOKEN") or None
    if api_read_token and api_read_token == admin_token:
        parser.error("API_READ_TOKEN must differ from CENTRAL_ADMIN_TOKEN (read-only vs admin scope)")
    weather_api_token = os.environ.get("WEATHER_API_TOKEN") or None
    if weather_api_token and weather_api_token in {admin_token, api_read_token}:
        parser.error("WEATHER_API_TOKEN must differ from CENTRAL_ADMIN_TOKEN and API_READ_TOKEN (least privilege)")
    try:
        tls = tls_settings_from_env()
        behind_proxy = parse_bool(os.environ.get("REGISTRY_BEHIND_HTTPS_PROXY"), "REGISTRY_BEHIND_HTTPS_PROXY", False)
    except SecurityConfigurationError as exc:
        parser.error(str(exc))
    return CentralConfig(
        socket_host=args.socket_host,
        socket_port=args.socket_port,
        kafka_host=args.kafka_host,
        kafka_port=args.kafka_port,
        db_path=args.db_path,
        seed_dev=args.seed_dev,
        log_level=args.log_level,
        admin_host=args.admin_host,
        admin_port=args.admin_port,
        admin_token=admin_token,
        admin_require_forwarded_https=args.admin_require_forwarded_https,
        monitor_heartbeat_timeout=args.monitor_heartbeat_timeout,
        tls=tls,
        registry_host=args.registry_host,
        registry_port=args.registry_port,
        registry_enrollment_token=enrollment_token,
        registry_behind_https_proxy=behind_proxy,
        api_read_token=api_read_token,
        weather_api_token=weather_api_token,
    )
