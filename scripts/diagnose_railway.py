from __future__ import annotations

import argparse
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from common.kafka_contract import CENTRAL_HEARTBEAT, OPERATOR_EVENTS 
from common.kafka_transport import kafka_security_config 
from common.security import TLSSettings, client_tls_context, token_fingerprint  

RESULTS: list[tuple[str, bool, str]] = []


def report(name: str, ok: bool, detail: str) -> bool:
    RESULTS.append((name, ok, detail))
    print(f"[{'OK  ' if ok else 'FAIL'}] {name}: {detail}", flush=True)
    return ok


def read_env_file(path: str | None) -> dict[str, str]:
    values = dict(os.environ)
    if not path:
        return values
    for raw in Path(path).read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        values[key.strip()] = value
    return values


def http_get(url: str, token: str | None, context: ssl.SSLContext | None, timeout: float = 10.0) -> tuple[int | None, str]:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    request = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(request, timeout=timeout, context=context) as response:
            return response.status, response.read(300).decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(300).decode("utf-8", "replace")
    except (urllib.error.URLError, OSError) as exc:
        return None, str(getattr(exc, "reason", exc))


def check_api(env: dict[str, str]) -> None:
    base = env.get("API_CENTRAL_URL", "").rstrip("/")
    if not base:
        report("API_Central", False, "API_CENTRAL_URL is not set")
        return
    status, body = http_get(f"{base}/api/v1/health", None, None)
    if not report("API_Central health", status == 200, f"{base} answered {status or body}"):
        return
    token = env.get("WEATHER_API_TOKEN", "")
    if not token:
        report("WEATHER_API_TOKEN", False, "not set (WM_W cannot report to Central)")
        return
    status, body = http_get(f"{base}/api/v1/weather", token, None)
    if status == 200:
        report("WEATHER_API_TOKEN", True, f"accepted by Central (token #{token_fingerprint(token)})")
    elif status == 401:
        report("WEATHER_API_TOKEN", False,
               f"Central refused token #{token_fingerprint(token)} (401): the WEATHER_API_TOKEN variable of the "
               "Railway Central service is different, or not set. Put the same value in both places")
    else:
        report("WEATHER_API_TOKEN", False, f"unexpected answer {status}: {body[:120]}")


def check_kafka(env: dict[str, str], seconds: float) -> None:
    host, port = env.get("KAFKA_HOST"), env.get("KAFKA_PORT")
    if not host or not port:
        report("Kafka", False, "KAFKA_HOST/KAFKA_PORT not set")
        return
    try:
        from confluent_kafka import Consumer
    except ImportError:
        report("Kafka", False, "confluent-kafka is not installed in this Python")
        return
    kafka_env = dict(env)
    if not kafka_env.get("KAFKA_SSL_CA_PEM") and kafka_env.get("KAFKA_CA_CERT_PATH"):
        kafka_env["KAFKA_SSL_CA_LOCATION"] = kafka_env["KAFKA_CA_CERT_PATH"]
    try:
        config = kafka_security_config(kafka_env)
    except ValueError as exc:
        report("Kafka", False, f"security configuration: {exc}")
        return
    config.update({"bootstrap.servers": f"{host}:{port}", "group.id": f"wm-diagnose-{uuid.uuid4().hex[:8]}",
                   "enable.auto.commit": False, "auto.offset.reset": "latest"})
    consumer = Consumer(config)
    heartbeats, other, assigned = 0, 0, False
    try:
        consumer.subscribe([OPERATOR_EVENTS])
        deadline = time.monotonic() + seconds + 15  
        listen_until = None
        while time.monotonic() < deadline:
            msg = consumer.poll(0.5)
            if not assigned and consumer.assignment():
                assigned = True
                listen_until = time.monotonic() + seconds
                deadline = listen_until
                print(f"       Kafka: joined {host}:{port}, listening {seconds:g} s on {OPERATOR_EVENTS} ...", flush=True)
            if msg is None:
                continue
            if msg.error():
                print(f"       Kafka error: {msg.error()}", flush=True)
                continue
            try:
                kind = json.loads(msg.value().decode("utf-8")).get("event_type")
            except (ValueError, UnicodeDecodeError, AttributeError):
                kind = None
            if kind == CENTRAL_HEARTBEAT:
                heartbeats += 1
            else:
                other += 1
    finally:
        consumer.close()
    if not assigned:
        report("Kafka", False, f"could not join a consumer group on {host}:{port} in 15 s (broker, SASL or CA problem)")
    elif heartbeats:
        report("Kafka", True, f"{heartbeats} Central heartbeat(s) in {seconds:g} s (expected about {seconds / 2:.0f})")
    else:
        report("Kafka", False,
               f"reached Kafka but saw no Central heartbeat in {seconds:g} s ({other} other message(s)): Central is "
               "not publishing to Kafka. Read the Railway Central logs for Kafka/outbox errors")


def check_auth(env: dict[str, str], ws_id: str) -> None:
    from WM_WS.WM_WS_M.central_client import CentralClient
    from WM_WS.WM_WS_M.registry_client import RegistryClient, RegistryError

    registry_url, enrollment = env.get("REGISTRY_URL", ""), env.get("REGISTRY_ENROLLMENT_TOKEN", "")
    host, port = env.get("CENTRAL_HOST", ""), env.get("CENTRAL_PORT", "")
    ca = env.get("WM_CA_CERT_PATH") or env.get("WM_CA_LOCATION", "")
    if not (registry_url and enrollment and host and port and ca):
        report("WS auth probe", False, "needs REGISTRY_URL, REGISTRY_ENROLLMENT_TOKEN, CENTRAL_HOST, CENTRAL_PORT, "
                                       "WM_CA_CERT_PATH")
        return
    tls = client_tls_context(TLSSettings(require=True, ca_location=ca))
    registry = RegistryClient(registry_url, tls)
    try:
        status, body = registry.register(ws_id, "Diagnostic probe", enrollment_token=enrollment)
    except RegistryError as exc:
        report("WS auth probe", False, f"registration of {ws_id} failed: {exc}"
               + (" (unregister it from its Monitor first, or pick another --probe-ws-id)"
                  if exc.error == "already_registered" else ""))
        return
    credential, token = body.get("credential"), body.get("token")
    try:
        report("Registry", True, f"{ws_id} registered (HTTP {status}), token #{token_fingerprint(token)} valid "
                                 f"{body.get('token_ttl_seconds')} s")
        client = CentralClient(host, int(port), ws_id, ssl_context=tls, timeout=10.0,
                               credential_provider=lambda: token)
        try:
            client.connect()
            ok = client.register()
        except Exception as exc:  
            ok = False
            client.last_auth_failure = f"{exc.__class__.__name__}: {exc}"
        finally:
            client.close()
        if ok:
            report("WS auth probe", True, f"Central accepted {ws_id} with the fresh token: Central and the Registry "
                                          "are fine. A Monitor that gets bad_proof is using another token")
        else:
            report("WS auth probe", False, f"Central refused {ws_id}: {client.last_auth_failure}")
    finally:
        try:
            registry.unregister(ws_id, credential)
            print(f"       {ws_id} unregistered again", flush=True)
        except RegistryError as exc:
            print(f"       WARNING: could not unregister {ws_id}: {exc}", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env-file", default=".env.railway")
    parser.add_argument("--kafka-seconds", type=float, default=10.0)
    parser.add_argument("--auth-probe", action="store_true",
                        help="register, authenticate and unregister a throwaway station (writes to the audit log)")
    parser.add_argument("--probe-ws-id", default="WS_099")
    args = parser.parse_args(argv)
    env = read_env_file(args.env_file)
    check_api(env)
    check_kafka(env, args.kafka_seconds)
    if args.auth_probe:
        check_auth(env, args.probe_ws_id)
    failed = [name for name, ok, _ in RESULTS if not ok]
    print("\nAll checks passed." if not failed else f"\nFailed: {', '.join(failed)}")
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
