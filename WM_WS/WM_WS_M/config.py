from __future__ import annotations

import argparse
import os
from dataclasses import dataclass, field

from common.security import SecurityConfigurationError, TLSSettings, tls_settings_from_env


@dataclass(frozen=True)
class MonitorConfig:
    ws_id: str
    central_host: str
    central_port: int
    engine_host: str
    engine_port: int
    engine_hello_timeout: float
    health_interval: float
    health_timeout: float
    location: str = ""
    panel_host: str = "127.0.0.1"
    panel_port: int = 0
    registry_url: str = ""
    credential_file: str = ""
    enrollment_token: str | None = None
    auto_renew_token: bool = True
    auto_register: bool = False
    auto_login: bool = False
    tls: TLSSettings = field(default_factory=lambda: TLSSettings(require=False))


def _env_bool(name: str, default: bool) -> bool:
    raw = (os.environ.get(name) or "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="WaterManagement Watering Station Monitor")
    parser.add_argument("--ws-id", required=True, help="Watering Station ID")
    parser.add_argument("--location", default="",
                        help="Optional: pre-fills the location on the Monitor's registration page "
                             "(the station registers from that page, or from the terminal menu)")
    parser.add_argument("--central-host", required=True, help="WM_Central TCP host")
    parser.add_argument("--central-port", required=True, type=int, help="WM_Central TCP port")
    parser.add_argument(
        "--engine-host",
        required=True,
        help="Host/interface where WM_WS_M listens for WM_WS_E",
    )
    parser.add_argument(
        "--engine-port",
        required=True,
        type=int,
        help="TCP port where WM_WS_M listens for WM_WS_E",
    )
    parser.add_argument(
        "--engine-hello-timeout",
        type=float,
        default=5.0,
        help="Seconds to wait for WM_WS_E HELLO_WS_E after accepting a connection",
    )
    parser.add_argument(
        "--health-interval",
        type=float,
        default=1.0,
        help="Seconds between health checks",
    )
    parser.add_argument(
        "--health-timeout",
        type=float,
        default=2.0,
        help="Seconds to wait for a health response",
    )
    parser.add_argument("--panel-host", default=os.environ.get("PANEL_HOST", "127.0.0.1"),
                        help="Interface for the live event panel (default: $PANEL_HOST or 127.0.0.1)")
    parser.add_argument("--panel-port", type=int, default=int(os.environ.get("PANEL_PORT", "0")),
                        help="Port for the live event panel web page; 0 disables it (default: $PANEL_PORT or 0)")
    parser.add_argument("--registry-url", default=os.environ.get("REGISTRY_URL", ""),
                        help="WM_Registry base URL, e.g. https://central.example:8443 (default: $REGISTRY_URL)")
    parser.add_argument("--credential-file", default=os.environ.get("WS_CREDENTIAL_FILE", ""),
                        help="Where the WM_Registry credential is kept (default: $WS_CREDENTIAL_FILE or "
                             "./wm_ws_state/<ws-id>.cred.json)")
    parser.add_argument("--auto-renew-token", action=argparse.BooleanOptionalAction,
                        default=_env_bool("WS_AUTO_RENEW_TOKEN", True),
                        help="On automatic reconnections (after a Central outage or a restart), ask WM_Registry "
                             "for a fresh token when the held one expired. A manual Authenticate never renews it. "
                             "(default: $WS_AUTO_RENEW_TOKEN or true)")
    parser.add_argument("--auto-register", action=argparse.BooleanOptionalAction,
                        default=_env_bool("WS_AUTO_REGISTER", False),
                        help="Register in WM_Registry at start-up without interaction when "
                             "REGISTRY_ENROLLMENT_TOKEN and --location are set (default: $WS_AUTO_REGISTER or false)")
    parser.add_argument("--auto-login", action=argparse.BooleanOptionalAction,
                        default=_env_bool("WS_AUTO_LOGIN", False),
                        help="Log in to WM_Central at start-up when a credential is already stored, without "
                             "waiting for the \"Log in to WM_Central\" button / menu option 3 (default: $WS_AUTO_LOGIN or false)")
    parser.add_argument("--ca-cert", default=None,
                        help="CA certificate that signed Central/Registry (overrides $WM_CA_LOCATION)")
    return parser


def parse_args(argv: list[str] | None = None) -> MonitorConfig:
    parser = build_parser()
    args = parser.parse_args(argv)
    environ = dict(os.environ)
    if args.ca_cert:
        environ.pop("WM_CA_PEM", None)
        environ["WM_CA_LOCATION"] = args.ca_cert
    try:
        tls = tls_settings_from_env(environ)
    except SecurityConfigurationError as exc:
        parser.error(str(exc))
    if tls.require and not tls.has_ca:
        parser.error("TLS is required (WM_REQUIRE_TLS=true): pass --ca-cert or set WM_CA_LOCATION/WM_CA_PEM")
    if tls.require and args.registry_url and not args.registry_url.startswith("https://"):
        parser.error("--registry-url must start with https:// when TLS is required")
    credential_file = args.credential_file or os.path.join("wm_ws_state", f"{args.ws_id}.cred.json")
    return MonitorConfig(
        ws_id=args.ws_id,
        central_host=args.central_host,
        central_port=args.central_port,
        engine_host=args.engine_host,
        engine_port=args.engine_port,
        engine_hello_timeout=args.engine_hello_timeout,
        health_interval=args.health_interval,
        health_timeout=args.health_timeout,
        location=args.location,
        panel_host=args.panel_host,
        panel_port=args.panel_port,
        registry_url=args.registry_url,
        credential_file=credential_file,
        enrollment_token=os.environ.get("REGISTRY_ENROLLMENT_TOKEN") or None,
        auto_renew_token=args.auto_renew_token,
        auto_register=args.auto_register,
        auto_login=args.auto_login,
        tls=tls,
    )
