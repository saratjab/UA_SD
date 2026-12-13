from __future__ import annotations

import logging
import os
import sys
import threading

from .config import parse_args
from . import audit
from .database import Database
from .admin_api import CentralAdminServer
from .monitoring import log_station_table, monitor_loop, start_control_menu
from .socket_server import CentralSocketServer
from .state_manager import StateManager
from .kafka_service import CentralKafkaService
from common.kafka_transport import KafkaPublisher, KafkaUnavailable
from common.message_crypto import MessageCipher, encryption_required
from common.security import SecurityConfigurationError, TLSSettings, reloading_server_tls_context
from WM_Registry.registry_api import RegistryServer
from common.security_settings import SecuritySettings
from .services import CentralServices


LOGGER = logging.getLogger("wm_central")


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def main(argv: list[str] | None = None) -> int:
    config = parse_args(argv)
    configure_logging(config.log_level)

    try:
        tls_context = reloading_server_tls_context(getattr(config, "tls", TLSSettings(require=False)))
    except (SecurityConfigurationError, OSError, ValueError) as exc:
        LOGGER.error("TLS configuration error: %s", exc)
        return 2
    if tls_context is None:
        LOGGER.warning("WM_REQUIRE_TLS=false and no certificate: the station socket runs in PLAINTEXT (development only)")

    db = Database(config.db_path)
    db.initialize()
    db.recover_open_irrigations()
    if config.seed_dev:
        db.load_seed_file()
        LOGGER.info("Development operators loaded")

    db.audit.set_jsonl_path(getattr(config, "audit_log_path", None) or os.environ.get("AUDIT_LOG_PATH") or None)
    db.audit.record(audit.SYSTEM, "CENTRAL_STARTED", "INFO",
                    tls="on" if tls_context is not None else "OFF (development)",
                    station_message_encryption="on" if encryption_required() else "OFF (development)",
                    registry_port=getattr(config, "registry_port", 0) or None)
    if tls_context is not None:
        tls_context._on_reload = lambda path: db.audit.record(
            audit.SECURITY, "TLS_CERT_RELOADED", "INFO", certificate=path,
            message="TLS certificate/key replaced on disk and reloaded without restart")
    state = StateManager(db)
    log_station_table(LOGGER, state)

    kafka_threads: list[threading.Thread] = []
    workers = []
    kafka = None
    stop = threading.Event()
    try:
        cipher = MessageCipher(db.keyring()) if encryption_required() else None
        if cipher is None:
            LOGGER.warning("WM_ENCRYPT_STATION_MESSAGES=false: Central <-> station Kafka messages are NOT encrypted")
        else:
            LOGGER.info("Central <-> station Kafka messages are encrypted with per-station AES-256-GCM keys")
        publisher = KafkaPublisher(f"{config.kafka_host}:{config.kafka_port}", cipher=cipher)
        kafka = CentralKafkaService(db, state, publisher)
        workers = [kafka.activation_worker(f"{config.kafka_host}:{config.kafka_port}"), kafka.event_worker(f"{config.kafka_host}:{config.kafka_port}")]
        for worker in workers:
            worker.start()
            thread = threading.Thread(target=lambda w=worker: _poll_worker(w), daemon=True)
            thread.start(); kafka_threads.append(thread)
    except KafkaUnavailable as exc:
        LOGGER.error("Kafka integration disabled: %s", exc)
        db.audit.record(audit.SYSTEM, "KAFKA_UNAVAILABLE", "FAILURE", error=str(exc))
    server = CentralSocketServer(config.socket_host, config.socket_port, state,
                                 heartbeat_timeout=getattr(config, "monitor_heartbeat_timeout", 5.0),
                                 ssl_context=tls_context)
    security_settings = SecuritySettings()
    LOGGER.info("WM_Registry tokens are valid for %g s (%s; edit %s at any time, no restart needed)",
                security_settings.token_ttl_seconds(), security_settings.token_ttl_source(), security_settings.path)
    registry_server = (
        RegistryServer(
            config.registry_host,
            config.registry_port,
            db,
            enrollment_token=config.registry_enrollment_token or "",
            ssl_context=None if config.registry_behind_https_proxy else tls_context,
            require_forwarded_https=config.registry_behind_https_proxy,
            settings=security_settings,
        )
        if getattr(config, "registry_port", 0) > 0
        else None
    )
    services = CentralServices(state, settings=security_settings, registry_server=registry_server)
    outbox_thread: threading.Thread | None = None
    admin_server = (
        CentralAdminServer(
            config.admin_host,
            config.admin_port,
            config.admin_token or "",
            state,
            kafka,
            require_forwarded_https=config.admin_require_forwarded_https,
            read_token=getattr(config, "api_read_token", None),
            weather_token=getattr(config, "weather_api_token", None),
            services=services,
        )
        if kafka is not None and config.admin_port > 0
        else None
    )
    if kafka is not None:
        start_control_menu(state, kafka, stop, services=services)
        outbox_thread = threading.Thread(target=_outbox_loop, args=(kafka, stop), name="central-outbox", daemon=True)
        outbox_thread.start()
    else:
        LOGGER.warning("CENTRAL control interface unavailable because Kafka is not connected")
    try:
        server.start()
        if registry_server is not None:
            registry_server.start()
        if admin_server is not None:
            admin_server.start()
        threading.Thread(target=monitor_loop, args=(state, stop), name="central-monitor", daemon=True).start()
        while not stop.wait(1.0):
            pass
    except KeyboardInterrupt:
        LOGGER.info("Shutting down")
    except Exception:
        LOGGER.exception("WM_Central listener startup or service loop failed")
        raise
    finally:
        stop.set()
        if registry_server is not None:
            registry_server.stop()
        if admin_server is not None:
            admin_server.stop()
        for worker in workers:
            worker.close()
        for thread in kafka_threads:
            thread.join(timeout=2.0)
        if outbox_thread is not None:
            outbox_thread.join(timeout=12.0)
        server.stop()
        db.audit.record(audit.SYSTEM, "CENTRAL_STOPPED", "INFO")
        db.close()
    return 0

def _poll_worker(worker: object) -> None:
    while True:
        try:
            worker.poll_once(1.0)
        except Exception:
            LOGGER.exception("Kafka worker stopped")
            return


def _outbox_loop(service: CentralKafkaService, stop: threading.Event) -> None:
    ticks = 0
    while True:
        if ticks % 5 == 0:
            try:
                service.expire_stale_authorizations()
            except Exception:
                LOGGER.exception("Could not expire stale irrigation authorizations")
        if ticks % 3600 == 0:
            try:
                service.prune_outbox()
            except Exception:
                LOGGER.exception("Could not prune delivered outbox messages")
        if ticks % 5 == 2:
            try:
                service.replay_parked()
            except Exception:
                LOGGER.exception("Could not replay the messages kept during a key mismatch")
        if ticks % 2 == 0:
            try:
                service.sync_weather_holds()
            except Exception:
                LOGGER.exception("Could not sync weather holds with the stations")
        if ticks % int(service.HEARTBEAT_INTERVAL_SECONDS) == 0:
            try:
                service.publish_heartbeat()
            except Exception:
                LOGGER.exception("Could not publish the Central heartbeat")
        if stop.wait(1.0):
            return
        ticks += 1
        try:
            service.flush_outbox()
        except Exception:
            LOGGER.exception("Could not flush the Central outbox; retrying in 1 s")


if __name__ == "__main__":
    sys.exit(main())
