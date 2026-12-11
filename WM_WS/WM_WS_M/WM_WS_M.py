from __future__ import annotations

import logging
import sys

from common.security import SecurityConfigurationError, client_tls_context
from common.web_console import ApiError, ApiRequest, start_console

from .central_client import CentralClient
from .config import parse_args
from .menu import start_menu
from .monitor import WateringStationMonitor
from .registry_client import CredentialStore, RegistryClient
from .ws_e_server import EngineServer

LOGGER = logging.getLogger("wm_ws_m")


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def _text(request: ApiRequest, name: str) -> str | None:
    value = (request.body or {}).get(name)
    if value is not None and not isinstance(value, str):
        raise ApiError(400, f"{name} must be text")
    return value


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    config = parse_args(argv)
    try:
        tls_context = client_tls_context(config.tls)
    except (SecurityConfigurationError, OSError, ValueError) as exc:
        LOGGER.error("TLS configuration error: %s", exc)
        return 2
    if tls_context is None:
        LOGGER.warning("WM_REQUIRE_TLS=false and no CA: talking to WM_Central in PLAINTEXT (development only)")
    credential_store = CredentialStore(config.credential_file)
    registry_client = RegistryClient(config.registry_url, tls_context) if config.registry_url else None
    central_client = CentralClient(
        host=config.central_host,
        port=config.central_port,
        ws_id=config.ws_id,
        location=config.location,
        ssl_context=tls_context,
        credential_provider=lambda: credential_store.token(config.ws_id),
    )
    engine_server = EngineServer(
        host=config.engine_host,
        port=config.engine_port,
        ws_id=config.ws_id,
        hello_timeout=config.engine_hello_timeout,
    )
    monitor = WateringStationMonitor(
        config=config,
        central_client=central_client,
        engine_server=engine_server,
        registry_client=registry_client,
        credential_store=credential_store,
        enrollment_token=config.enrollment_token,
    )
    console = start_console(config.panel_host, config.panel_port, "monitor",
                            {"title": f"WM_WS_M {config.ws_id}", "component": "monitor", "wsId": config.ws_id},
                            {("GET", "/api/status"): lambda _request: monitor.status(),
                             ("GET", "/api/registry"): lambda _request: monitor.registration_status(),
                             ("POST", "/api/registry/register"): lambda request: monitor.registry_register(
                                 _text(request, "location"), _text(request, "enrollment_token")),
                             ("POST", "/api/registry/location"): lambda request: monitor.update_location(
                                 _text(request, "location")),
                             ("POST", "/api/registry/unregister"): lambda _request: monitor.registry_unregister(),
                             ("POST", "/api/registry/token"): lambda _request: monitor.get_new_token(),
                             ("POST", "/api/central/authenticate"): lambda _request: monitor.authenticate_now(),
                             ("POST", "/api/central/logout"): lambda _request: monitor.logout()},
                            monitor.status)
    start_menu(monitor)
    try:
        return monitor.run()
    finally:
        if console is not None:
            console.stop()


if __name__ == "__main__":
    sys.exit(main())
