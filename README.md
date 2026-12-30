# WaterManagement

WaterManagement is a distributed irrigation system for the Distributed Systems practical (course 2026/27). Field operators request irrigation on remote watering stations; a central server authorizes each request, the station waters and reports its progress, and the result returns to the operator. Stations must register and log in before they are accepted, their traffic is encrypted, every security event is audited, a public dashboard shows the system live, and a weather office stops irrigation in cities with frost or rain.

## Overview

| Component | Role |
|---|---|
| **WM_Central** | The central server. Authorizes irrigation against the station and operator state, controls the stations (start, stop, block, activate), keeps the state in SQLite, issues each station's encryption key, keeps the audit log and applies weather holds. |
| **WM_Registry** | Registers watering stations over HTTPS (REST) and issues their credential and short-lived authentication token. Runs inside Central's process. |
| **API_Central** | Central's REST API (`/api/v1`): stations, irrigations, operators, audit events and weather. Runs inside Central's process. |
| **WM_Front** | Node.js web dashboard, Central's only web interface. Anyone can view it; an administrator signs in to control the stations. |
| **WM_WS_M (Monitor)** | One per station. Registers the station, logs in to Central, checks its Engine's health every second and reports faults. Its web console opens on a **Register / Log in** screen. |
| **WM_WS_E (Engine)** | One per station. Simulates the valve and flow meter, runs the irrigation, and publishes progress and the final result. |
| **WM_FO (Field Operator)** | Lists the available stations, sends irrigation requests by duration or target volume (one at a time or from a request file) and shows their results. |
| **WM_W (weather office)** | Checks a list of cities on OpenWeather and raises or cancels weather alerts through API_Central. |

Station status, as shown everywhere: **Available** (green), **Watering** (blinking green), **Out of Service** (orange: blocked by an administrator or held by a weather alert), **Leak / fault** (red), **Disconnected** (grey).

## Architecture

```
Monitor ──HTTPS (own CA)───────────────────▶ WM_Registry ┐
Monitor ──TLS socket, challenge-response───▶ WM_Central  │  one process,
Monitor ◀─TCP, opened by the Engine────────── Engine      │  one SQLite file
Engine  ◀─Kafka, AES-256-GCM key per station──▶ WM_Central │
FO      ◀─Kafka──────────────────────────────▶ WM_Central │
WM_W    ──HTTPS + weather token────────────▶ API_Central ┘
Browser ──HTTPS──▶ WM_Front ──HTTPS + read token──▶ API_Central
```

**Communication**
- **Kafka** carries the asynchronous traffic on four topics: `wm.activation.requests` (FO → Central), `wm.ws.commands` (Central → Engine), `wm.ws.events` (Engine → Central) and `wm.operator.events` (Central → FO). Messages for one station are keyed by its ID, and those for one operator by the operator ID, so each keeps its order. Consumers acknowledge only after processing, and request IDs make a redelivered message harmless.
- **Sockets** use the frame `<STX><DATA><ETX><LRC>` (DATA is JSON, LRC is the XOR of its bytes) between the Monitor and Central and between the Monitor and its Engine. The Engine opens the connection to its Monitor, which then sends it a health check every second.
- **REST over HTTPS** connects the Monitors to WM_Registry, and WM_W and the Front to API_Central.

**Security**
- **Own PKI:** `scripts/gen_certs.sh` creates a CA and a server certificate. Clients trust only that CA and check the host name.
- **Registration and log in:** a station registers in WM_Registry with an enrollment token and receives a credential (Central stores only a PBKDF2 verifier). To log in, the Monitor answers Central's single-use nonce with an HMAC proof over its short-lived token, so the token never travels. Unregistered stations and expired tokens are refused. Five failures in five minutes lock the station ID for five minutes.
- **Encryption:** the Monitor–Central socket uses TLS. Central–Engine Kafka messages are sealed with AES-256-GCM using a key unique to each station, issued at log in and revocable from Central ("restore keys").
- **Least-privilege tokens:** `CENTRAL_ADMIN_TOKEN` (everything), `API_READ_TOKEN` (read only, held by the Front's server) and `WEATHER_API_TOKEN` (weather endpoints only, held by WM_W).
- **Audit log:** who, what, from where (IP) and when, for every security and operational event. It is append-only and hash-chained, and can be verified from the Front.
- **No restart needed** to change the TLS certificate and key, the OpenWeather key, or the token lifetime (`config/security.json`).

**Data**
- Central's SQLite database holds operators, stations, credentials, keys, irrigations with their final measurements, faults, weather alerts, the Kafka outbox and the audit log. Live connectivity and per-second telemetry are kept in memory.
- Each Engine keeps a small SQLite file, so an irrigation interrupted by a restart is closed and reported.

**Weather hold.** When a city is below 0 °C or has rain, drizzle, thunderstorm or snow, WM_W raises an alert. Stations located in that city finish any irrigation in progress normally, then show Out of Service and refuse new requests until the alert is cancelled. A weather hold never lifts a block set by an administrator.

**Project structure**

```text
WM_Central/       Central: TLS station server, Kafka service, SQLite schema, admin API, API_Central, audit log
WM_Registry/      Station registration REST API over HTTPS
WM_Front/         Node.js dashboard
WM_W/             Weather office
WM_FO/            Field Operator
WM_WS/WM_WS_M/    Station Monitor
WM_WS/WM_WS_E/    Station Engine
common/           Socket protocol, security, Kafka contract and transport, web consoles
config/           security.json (token lifetime), wm_w_cities.txt (WM_W's cities)
scripts/          gen_certs.sh (certificates), diagnose_railway.py (connection checks)
secrets/          Certificates and keys (gitignored, never committed)
docker-compose*.yml, Dockerfile
```

## How to run it

### Requirements

- Docker with the Docker Compose v2 plugin, and Git.
- For WM_W or any component run outside Docker: Python 3.12 with `pip install -r requirements.txt` (the commands below use a `.venv`), and Node.js 24 for the Front.
- An OpenWeather API key for WM_W, in `secrets/openweather.key` (one line) or `OPENWEATHER_API_KEY`.

### One-time setup

From the repository root, create the certificates and choose the secrets:

```bash
scripts/gen_certs.sh
```

```bash
export REGISTRY_ENROLLMENT_TOKEN="$(openssl rand -hex 24)"
export CENTRAL_ADMIN_TOKEN="$(openssl rand -hex 24)"
export API_READ_TOKEN="$(openssl rand -hex 24)"
export WEATHER_API_TOKEN="$(openssl rand -hex 24)"
export CENTRAL_ADMIN_PORT=8001
```

On macOS, port 5000 may already be in use (AirPlay Receiver); if so, also run `export CENTRAL_PUBLISHED_PORT=5001`.

The three API tokens must all be different. Keep `secrets/` and these values private.

### Run the whole system locally

Start Kafka, Central (with WM_Registry and API_Central), two stations (`WS_001`, `WS_002`, each a Monitor and an Engine) and the Front:

```bash
docker compose -f docker-compose.local.yml --profile front up -d --build
```

```bash
docker compose -f docker-compose.local.yml ps
```

| Service | Address |
|---|---|
| Front (dashboard) | http://localhost:8088, **Sign in** with `CENTRAL_ADMIN_TOKEN` |
| WS_001 Monitor / Engine consoles | http://localhost:7101 / http://localhost:7102 |
| WS_002 Monitor / Engine consoles | http://localhost:7103 / http://localhost:7104 |
| API_Central and admin API | http://localhost:8001 (`/api/v1`, `/v1`) |
| WM_Registry | https://localhost:8443 |
| Central station socket (TLS) | localhost:5000 |
| Kafka | localhost:9092 |

**Register and log in each station.** Open its Monitor console, press **Register** (location and enrollment token), then **Log in**. The console then shows the station panel: **Get new token**, **Update location**, **Re-authenticate with Central**, **Log out**, **Unregister station**. A station that restarts stays registered but waits for **Log in**. For unattended runs, `docker-compose.station.yml` accepts `WS_AUTO_REGISTER=true` (with `REGISTRY_ENROLLMENT_TOKEN` and the station location) and `WS_AUTO_LOGIN=true`; `docker-compose.local.yml` does not pass these variables.

**Start a Field Operator** in its own terminal. The seeded operator IDs are `OP_001` to `OP_010`; each FO must use its own ID:

```bash
docker compose -f docker-compose.local.yml --profile operator run --rm -it --service-ports fo
```

```bash
FO_OPERATOR_ID=OP_002 FO_PANEL_PORT=7202 docker compose -f docker-compose.local.yml --profile operator run --rm -it --service-ports fo
```

The FO menu lists the available stations and asks for a station and a duration; its web console is at http://localhost:7201 (7202 for the second). A request file with one JSON request per line, for example `{"ws_id": "WS_001", "duration_seconds": 5}`, can be run with `--request-file` or uploaded on the console: requests run one at a time with a 4-second pause.

**Start the weather office** (WM_W) from the host:

```bash
.venv/bin/python -m WM_W.WM_W --api-central-url http://127.0.0.1:8001 --cities-file config/wm_w_cities.txt --panel-port 7300
```

Its console is at http://localhost:7300. Cities can be added, changed or removed from its menu, its console, or by editing `config/wm_w_cities.txt` while it runs. OpenWeather's free plan allows 60 calls per minute, so keep the list to about four cities.

**Station and Central menus.** Attach to an Engine to use its menu, and detach with `Ctrl+P` then `Ctrl+Q`:

```bash
docker attach watermanagement-local-ws1-engine-1
```

Engine keys: `m` manual start, `s` stop, `f` simulate a fault, `c` clear it, `k` change the key at the Engine only (mismatch test), `h` help, `q` quit. Central's administration menu is available as a client of its admin API:

```bash
.venv/bin/python -m WM_Central.admin_client --url http://127.0.0.1:8001
```

**Stop** the system, keeping its data (`down -v` also deletes the databases and Kafka data):

```bash
docker compose -f docker-compose.local.yml --profile front down
```

### Deploy with Central in the cloud

In the real deployment Central, Kafka and the Front run on a cloud platform (Railway), and the stations, Field Operators and the weather office run as Docker containers on any machine that can reach them.

**Cloud services.**
1. **Kafka** with SASL_SSL authentication.
2. **Central**, built from the repository's `Dockerfile`, with a persistent volume for SQLite. WM_Registry and API_Central run inside it, because they share its database. Variables, besides the Kafka connection and `CENTRAL_ADMIN_TOKEN`:

   | Variable | Value |
   |---|---|
   | `CENTRAL_TLS_CERT_PEM`, `CENTRAL_TLS_KEY_PEM` | contents of `secrets/pki/server.crt` and `server.key` |
   | `REGISTRY_PORT` | for example `8443` |
   | `REGISTRY_ENROLLMENT_TOKEN`, `API_READ_TOKEN`, `WEATHER_API_TOKEN` | the secrets chosen above |

   Expose the station socket (5000) and `REGISTRY_PORT` through TCP proxies, and generate an HTTPS domain for the admin port; that domain is `<CENTRAL_DOMAIN>`. Create the certificate with the proxy host names in it: `scripts/gen_certs.sh <socket-proxy-host> <registry-proxy-host>`.
3. **Front**, a second service with root directory `WM_Front`, variables `API_CENTRAL_URL=https://<CENTRAL_DOMAIN>` and `API_READ_TOKEN`, and its own HTTPS domain. That domain is the public dashboard.

**Client machines.** Clone the repository, build the image, and put the connection settings (Kafka endpoint, SASL credentials and CA, Central host and port, `REGISTRY_URL`, `REGISTRY_ENROLLMENT_TOKEN`, `WM_CA_CERT_PATH`, `API_CENTRAL_URL`, `WEATHER_API_TOKEN`) in a private `.env.railway` file:

```bash
docker build -t watermanagement-app:local .
```

Start a watering station (Monitor and Engine), then register and log in from its Monitor console at http://localhost:7101. Use a separate project name, and different `MONITOR_PANEL_PORT` / `ENGINE_PANEL_PORT` values, for each additional station on the same machine:

```bash
WS_ID=WS_001 WS_LOCATION="North Garden" docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml up -d --no-build monitor engine
```

Start a Field Operator (console at http://localhost:7201):

```bash
docker compose --profile operator --env-file .env.railway -f docker-compose.local.yml -f docker-compose.railway.yml run --rm --no-deps -it -p 127.0.0.1:7201:7100 --entrypoint python fo -m WM_FO.WM_FO --kafka-host <KAFKA_HOST> --kafka-port <KAFKA_PORT> --operator-id OP_001 --panel-host 0.0.0.0 --panel-port 7100
```

Start the weather office (console at http://localhost:7301; attach to its menu with `docker attach wm-weather`):

```bash
docker compose --env-file .env.railway -f docker-compose.weather.yml up -d --no-build
```

Check that every connection works:

```bash
.venv/bin/python scripts/diagnose_railway.py --env-file .env.railway --auth-probe
```

### Run a component without Docker

Every component can also run directly from the virtual environment. Use `--help` for its options; `--panel-port` enables its web console.

| Component | Command |
|---|---|
| Central (with WM_Registry and API_Central) | `python -m WM_Central.WM_Central` |
| WM_Registry on its own | `python -m WM_Registry.WM_Registry` |
| Monitor | `python -m WM_WS.WM_WS_M.WM_WS_M` |
| Engine | `python -m WM_WS.WM_WS_E.WM_WS_E` |
| Field Operator | `python -m WM_FO.WM_FO` |
| Weather office | `python -m WM_W.WM_W` |
| Front | `API_CENTRAL_URL=... API_READ_TOKEN=... PORT=8088 node WM_Front/server.js` |

## Tests

pytest is not in `requirements.txt`, so install it in the virtual environment first:

```bash
python3.12 -m venv .venv && .venv/bin/python -m pip install -r requirements.txt pytest
```

Or with [uv](https://docs.astral.sh/uv/):

```bash
uv venv --python 3.12 .venv && uv pip install --python .venv/bin/python -r requirements.txt pytest
```

Some Monitor tests need a CA path in the environment:

```bash
WM_CA_LOCATION=secrets/pki/ca.crt .venv/bin/python -m pytest -q
```

The tests against a real Kafka broker are skipped unless `RUN_KAFKA_INTEGRATION=1` (needs `docker-compose.kafka.yml` running) or `RUN_KAFKA_SECURE_INTEGRATION=1` is set. The Front has its own tests, which need Node.js:

```bash
cd WM_Front && node --test
```
