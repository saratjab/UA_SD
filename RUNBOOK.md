# WaterManagement Release 2 — Test runbook (2 lab PCs + Railway)

How to run and test Release 2 with:
- **Railway (cloud):** Kafka, Central (with the embedded WM_Registry and API_Central) and the Front. Already deployed; Appendix A explains how they were set up.
- **PC1:** two watering stations, `WS_001` and `WS_002` (each one a Monitor and an Engine container).
- **PC2:** two Field Operators, `OP_001` and `OP_002`, and the weather office WM_W.

Everything on the lab PCs runs in **Docker**. The PCs never run Kafka or Central themselves.

Written 2026-12-05, rewritten for the two-PC layout 2026-12-10. The commands in §3–§6 are the ones the team already uses with Release 1 (station and FO commands), extended to Release 2 and the weather office.

- Feature details: `RELEASE2_PROGRESS.md` (phases 1a–1c) and `RELEASE2_PHASE2_PROGRESS.md` (phase 2).
- Docker and Compose details: `README.md`.

---

## 0. What runs where

| Where | Containers | Talks to | Local consoles |
|---|---|---|---|
| Railway | **Kafka** (SASL_SSL), **Central** (+ Registry + API_Central, SQLite on a volume), **Front** | — | Front: `https://<FRONT_DOMAIN>` |
| **PC1** | `wm-ws-ws-001-monitor-1`, `wm-ws-ws-001-engine-1` | Registry, Central socket (TLS), Kafka | Monitor http://localhost:7101, Engine http://localhost:7102 |
| **PC1** | `wm-ws-ws-002-monitor-1`, `wm-ws-ws-002-engine-1` | same | Monitor http://localhost:7103, Engine http://localhost:7104 |
| **PC2** | FO `OP_001` (one-off `run` container) | Kafka | http://localhost:7201 |
| **PC2** | FO `OP_002` (one-off `run` container) | Kafka | http://localhost:7202 |
| **PC2** | `wm-weather` (WM_W) | API_Central (HTTPS), OpenWeather | http://localhost:7301 |

```
PC1  Monitor ──HTTPS (our CA)──▶ Registry   [Railway Central, TCP proxy ③]
PC1  Monitor ──TLS socket (our CA)──▶ Central [Railway Central, TCP proxy ②]
PC1  Engine ◀──Kafka SASL_SSL, AES-256-GCM per station──▶ Central
PC2  FO ◀──Kafka SASL_SSL──▶ Central
PC2  WM_W ──HTTPS + WEATHER_API_TOKEN──▶ API_Central [Central domain ①]
Any  Browser ──HTTPS──▶ Front ──HTTPS + API_READ_TOKEN──▶ API_Central
```

The consoles are bound to `127.0.0.1`, so each one opens only on the PC that runs it.

---

## 1. One-time setup on BOTH PCs

### 1.1 Code and image

```bash
git clone https://github.com/saratjab/UA_SD.git
```

```bash
cd UA_SD && git fetch origin && git checkout <tested-branch>
```

```bash
docker build -t watermanagement-app:local .
```

Re-run the `docker build` after every `git pull`; the station, FO and weather commands use `--no-build` or the existing image.

### 1.2 Private files (never commit them; all are gitignored)

| File | PC1 | PC2 | Where it comes from |
|---|---|---|---|
| `.env.railway` (repository root) | yes | yes | §1.3 |
| `secrets/railway-kafka-ca.pem` | yes | yes | the Railway Kafka CA (team copy) |
| `secrets/pki/ca.crt` | yes | no | our CA from `scripts/gen_certs.sh` (Appendix A.1); use `station-ca.pem` with Registry option B |
| `secrets/openweather.key` | no | yes | the OpenWeather API key, one line |

### 1.3 `.env.railway`

Use **the same file on both PCs** and change only the absolute paths. Docker Compose checks every service in a file, not just the one you start: the FO command (§4.1) fails with `required variable REGISTRY_ENROLLMENT_TOKEN is missing a value` (or `API_READ_TOKEN`) unless both are set, even on PC2.

```dotenv
# --- Kafka (Railway Kafka TCP proxy): PC1 Engines and PC2 FOs ---
KAFKA_HOST=<KAFKA_PROXY_HOST>
KAFKA_PORT=<KAFKA_PROXY_PORT>
KAFKA_REQUIRE_SECURITY=true
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=<kafka user>
KAFKA_SASL_PASSWORD=<kafka password>
KAFKA_CA_CERT_PATH=/absolute/path/to/UA_SD/secrets/railway-kafka-ca.pem

# --- Central station socket (TCP proxy ②): PC1 Monitors ---
CENTRAL_HOST=<CENTRAL_PROXY_HOST>
CENTRAL_PORT=<CENTRAL_PROXY_PORT>

# --- Registry (TCP proxy ③, or the custom domain with option B): PC1 Monitors ---
REGISTRY_URL=https://<REGISTRY_PROXY_HOST>:<REGISTRY_PROXY_PORT>
REGISTRY_ENROLLMENT_TOKEN=<same as on Railway>
WM_CA_CERT_PATH=/absolute/path/to/UA_SD/secrets/pki/ca.crt

# --- API_Central: PC2 weather office ---
API_CENTRAL_URL=https://<CENTRAL_DOMAIN>
WEATHER_API_TOKEN=<same as on Railway>

# --- Needed only so Compose can read docker-compose.local.yml ---
API_READ_TOKEN=<same as on Railway>
```

- The paths must be **absolute** and the files must exist; Compose does not create them.
- On PC2, `WM_CA_CERT_PATH` is not used; it can point at any existing file.
- Do not put `CENTRAL_ADMIN_TOKEN` in this file on a shared lab PC; type it when a tool asks for it (§5).

---

## 2. Before starting: is Railway up?

From either PC:

```bash
curl https://<CENTRAL_DOMAIN>/api/v1/health
```

```bash
curl --cacert secrets/pki/ca.crt https://<REGISTRY_PROXY_HOST>:<REGISTRY_PROXY_PORT>/v1/health
```

```bash
curl https://<FRONT_DOMAIN>/healthz
```

The Central log on Railway should contain `CENTRAL_STARTED ... "tls":"on"` and `"registry_port":8443`. If not, see Appendix A.

---

## 3. PC1: the two watering stations

Open **one terminal per station**, in the `UA_SD` folder. Each station is its own Compose project (`wm-ws-ws-001`, `wm-ws-ws-002`), so each has its own containers and its own volumes (Monitor credential, Engine state).

### 3.1 Start WS_001 (terminal 1)

```bash
export WS_ID=WS_001 WS_LOCATION="West Garden" MONITOR_PANEL_PORT=7101 ENGINE_PANEL_PORT=7102
```

```bash
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml up -d --no-build monitor engine
```

### 3.2 Start WS_002 (terminal 2)

```bash
export WS_ID=WS_002 WS_LOCATION="South Garden" MONITOR_PANEL_PORT=7103 ENGINE_PANEL_PORT=7104
```

```bash
docker compose --project-name wm-ws-ws-002 --env-file .env.railway -f docker-compose.station.yml up -d --no-build monitor engine
```

The `export` lines matter: `WS_ID`, `WS_LOCATION` and the two ports are read by the compose command in **that** terminal. Do not reuse a terminal for the other station without running its `export` again.

### 3.3 Register each station (first start only)

1. Open the Monitor console: http://localhost:7101 for WS_001, http://localhost:7103 for WS_002.
2. The console opens on the **Register / Log in** screen. On the **Register** tab the location is pre-filled from `WS_LOCATION`; leave the enrollment token empty (it comes from `.env.railway`). Press **Register station**.
3. The page switches to the **Log in** tab. Press **Log in to WM_Central** (TLS socket challenge-response). The page becomes the station panel: Central link **Authenticated**, **AES key v1**. The Engine console (http://localhost:7102 or 7104) shows the same key version.
4. The credential is saved in the `monitor-state` volume, so later restarts skip Register: the console opens on **Log in**, and the station stays offline at Central until Log in is pressed (set `WS_AUTO_LOGIN=true` to log in automatically). The panel also has **Update location**, **Re-authenticate with Central**, **Log out** and **Unregister station**.

### 3.4 Check, follow logs, use the Engine menu

```bash
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml ps
```

```bash
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml logs -f --tail=100
```

The Engine has a terminal menu (`f` simulates a fault, `c` clears it). Attach to it, and detach with **Ctrl-P Ctrl-Q** (Ctrl-C would stop the Engine):

```bash
docker attach wm-ws-ws-001-engine-1
```

For WS_002 use `wm-ws-ws-002` / `wm-ws-ws-002-engine-1`. The compose commands need the `export` of that station in the terminal.

---

## 4. PC2: two Field Operators and the weather office

Open **three terminals** in the `UA_SD` folder.

### 4.1 Field Operator OP_001 (terminal 1)

```bash
FO_OPERATOR_ID=OP_001 FO_PANEL_PORT=7201 docker compose --profile operator --env-file .env.railway -f docker-compose.local.yml -f docker-compose.railway.yml run --rm --no-deps -it --service-ports fo
```

### 4.2 Field Operator OP_002 (terminal 2)

```bash
FO_OPERATOR_ID=OP_002 FO_PANEL_PORT=7202 docker compose --profile operator --env-file .env.railway -f docker-compose.local.yml -f docker-compose.railway.yml run --rm --no-deps -it --service-ports fo
```

- The operator ID must exist (and be active) in Central's database; check it in the Front (Operators) if a request is refused.
- Consoles: http://localhost:7201 (OP_001) and http://localhost:7202 (OP_002).
- Type `q` to exit. `--rm` removes the container.

### 4.3 Weather office WM_W (terminal 3)

1. Put the OpenWeather key in `secrets/openweather.key` (one line).
2. Edit `config/wm_w_cities.txt` if needed: one city per line (`City` or `City,CC`).
3. Start it in the background:

   ```bash
   docker compose --env-file .env.railway -f docker-compose.weather.yml up -d --no-build
   ```

4. Use its terminal menu (list, add, change and remove cities; option 7 changes the API key). Detach with **Ctrl-P Ctrl-Q**:

   ```bash
   docker attach wm-weather
   ```

5. Logs:

   ```bash
   docker logs -f --tail=100 wm-weather
   ```

- Console: http://localhost:7301 shows each city's weather and whether its alert is active in Central.
- The cities file and the key file are mounted from the PC, and WM_W re-reads them on its next check (every 4 s by default), so editing them needs no restart.
- If OpenWeather is unreachable, WM_W, Central's log and the Front show "Unable to access the weather. Connection to OpenWeather not available." and later "Connection to OpenWeather restored."

---

## 5. Admin tools (either PC)

- **Front:** `https://<FRONT_DOMAIN>`. **Sign in** (top right) with `CENTRAL_ADMIN_TOKEN` for admin actions (block/activate, restore keys, bulk actions, audit log).
- **Central admin menu**, in Docker too (it asks for the admin token, which is not echoed):

  ```bash
  docker run --rm -it watermanagement-app:local python -m WM_Central.admin_client --url https://<CENTRAL_DOMAIN>
  ```

The Release 1 `/panel` page no longer exists; use the Front.

---

## 6. Stop, restart, kill

### Stations (PC1)

Stop a station normally (keeps its credential and Engine state):

```bash
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml stop
```

Start it again (same `export` as §3.1 in the terminal):

```bash
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml up -d --no-build monitor engine
```

Stop or kill one container, for the resilience tests:

```bash
docker stop wm-ws-ws-001-engine-1
```

```bash
docker kill wm-ws-ws-001-monitor-1
```

```bash
docker start wm-ws-ws-001-monitor-1 wm-ws-ws-001-engine-1
```

Stop every station on the PC:

```bash
docker ps -q --filter name=wm-ws- | xargs docker stop
```

Start from scratch (deletes the station's credential and Engine state; it must register again):

```bash
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml down -v
```

### Field Operators and weather (PC2)

- FO: type `q`. To kill one instead: `docker ps --filter name=fo-run` and `docker kill <name>`.
- Weather:

  ```bash
  docker stop wm-weather
  ```

  ```bash
  docker start wm-weather
  ```

  ```bash
  docker compose --env-file .env.railway -f docker-compose.weather.yml down
  ```

`restart: unless-stopped` means station and weather containers come back after a PC or Docker restart, unless they were stopped by hand.

---

## 7. End-to-end test

Open side by side: the Front (signed in), the two Monitor consoles on PC1, the two FO consoles and the WM_W console on PC2.

| # | Where | Action | Expected |
|---|---|---|---|
| 1 | PC1 | Start WS_001 and WS_002 (§3), register both | Both panels switch to the station panel. Front: both stations, key **v1 active**. Logs: "registered in WM_Registry", "authenticated with Central (key v1)", "Encryption key v1 issued" |
| 2 | PC1 | Unregister WS_002, register it again with a wrong enrollment token | The form says "Wrong enrollment token."; Front Logs (Result: Problems) shows the refusal. Register it again correctly |
| 3 | PC2 | OP_001 requests 10 s irrigation on WS_001 | authorized → started → completed. Front shows it under "ongoing irrigations", then OP_001's *last seen* updates |
| 4 | PC2 | OP_001 on WS_001 and OP_002 on WS_002 at the same time | Both run independently and both show in the Front's "ongoing irrigations" |
| 5 | Front | **Restore keys** on WS_001's card | WS_001 goes offline at once, key **revoked**. Automatic reconnect gets `keys_revoked` |
| 6 | PC1 | WS_001 Monitor console → **Re-authenticate with Central** | key **v2** (`KEY_RENEWED`); the Engine gets v2; irrigation works again |
| 7 | Front | **Block** then **Activate** WS_002 | Front shows BLOCKED, then ACTIVE; an FO request while blocked is denied |
| 8 | Front | **All stations ▾**: start on all available, stop all, block all, activate all, restore keys of all (Central menu options 3, 9, 5, 7, 12) | One toast "N of M stations" listing any station refused or skipped and why; both stations change together |
| 9 | any | `curl -X DELETE -H "Authorization: Bearer <API_READ_TOKEN>" https://<CENTRAL_DOMAIN>/api/v1/stations/WS_001/key` | **403**, `API_UNAUTHORIZED` in the audit log |
| 10 | — | 5 wrong authentications for one station ID | `AUTH_LOCKOUT`; station ID locked for 5 min |
| 11 | Railway | Restart / stop the Central service | Front shows **Offline** and keeps its last data; Monitor, Engine, FO and WM_W logs show reconnect/retry, without crashing; after the restart everything reconnects and WM_W re-syncs its alerts |
| 12 | PC1 | `docker kill wm-ws-ws-001-engine-1`, then `docker start` it | Central marks WS_001 unavailable, then available again |
| 13 | Front | Audit log → **Verify integrity** | chain OK |
| 13b | Front | Logs → **Event type** `AUTH_FAILED`, **From**/**To** around step 10, then **Export CSV** and **Export JSON** | only those entries are listed; both files download with the same rows (signed in: with `source_ip` and `hash`); an `AUDIT_EXPORT` entry appears; Verify integrity is still OK |
| 13c | any | `curl -OJ -H "Authorization: Bearer <API_READ_TOKEN>" "https://<CENTRAL_DOMAIN>/api/v1/events/export?format=csv&from=2026-12-13&action=AUTH_FAILED"` | a `audit_<time>.csv` file with only that day's failed authentications |
| 14 | PC1 | Attach to WS_001's Engine, `f`, then `c` | fault alert in the Front, then resolved |
| 15 | PC2 + PC1 | Start a 30 s irrigation on WS_001; in WM_W add a city that is below 0 °C or raining now and set WS_001's location to it (Monitor → **Update location**) | The irrigation **ends normally**; then WS_001 shows **Out of service** with a "weather hold" chip; its Engine console shows "Out of service — weather alert"; a new FO request is denied with `WEATHER_ALERT`; Front → Weather lists the alert; Logs show `WEATHER_ALERT_RAISED`. WS_002 is not affected |
| 16 | PC2 | Remove that city in WM_W (menu option 4, console, or the file) | `WEATHER_ALERT_CANCELLED`; WS_001 is **Available** again |
| 17 | PC2 | `docker stop wm-weather`, wait, `docker start wm-weather` | Central keeps working; WM_W re-syncs the alerts when it is back |

Take screenshots of steps 1, 3–6, 9, 11, 13 and 15–16 for the report.

---

## 8. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `required variable REGISTRY_ENROLLMENT_TOKEN` / `API_READ_TOKEN is missing a value` (FO command) | `.env.railway` incomplete | the FO command reads `docker-compose.local.yml`, which needs both; use the full file (§1.3) |
| `required variable API_CENTRAL_URL` / `WEATHER_API_TOKEN` (weather) | not in `.env.railway` | add them (§1.3) |
| `Set WS_ID` / `Set WS_LOCATION` | `export` not run in this terminal | run the station's `export` line (§3) |
| `bind source path does not exist` | a path in `.env.railway` is wrong, relative, or the file is missing | absolute paths; check `secrets/` (§1.2) |
| `port is already allocated` | two instances with the same console port | each station/FO needs its own ports (§0) |
| Both stations show the same ID, or a station "lost" its registration | started with the wrong `--project-name` or `export` | one project per station: `wm-ws-ws-001`, `wm-ws-ws-002` |
| `pull access denied for watermanagement-app` | image not built on this PC | `docker build -t watermanagement-app:local .` |
| Monitor: `CERTIFICATE_VERIFY_FAILED` / `hostname mismatch` | proxy host not in the SAN, or the wrong `ca.crt` | Appendix A.1 step 4 (new server cert, same CA); check `WM_CA_CERT_PATH` |
| Monitor: Registry `CERTIFICATE_VERIFY_FAILED` with option B | CA file lacks the public roots | use `station-ca.pem` |
| Monitor: `not_registered` | not registered yet, or registered in another database | Register from the console; never run a separate Registry service |
| Monitor: `keys_revoked` | keys restored by an admin | **Re-authenticate with Central** |
| Monitor: `too_many_attempts` | lockout after 5 failures | wait 5 min |
| Engine/FO: Kafka SSL or SASL errors | Kafka CA path or credentials wrong | `KAFKA_CA_CERT_PATH` absolute and readable; user/password as on Railway |
| FO request refused: unknown operator | ID not in Central's database | use an existing active operator (Front → Operators) |
| WM_W: `API_Central refused WM_W: HTTP 401/403` | wrong `WEATHER_API_TOKEN` or URL | same value as on Central; `API_CENTRAL_URL=https://<CENTRAL_DOMAIN>` |
| WM_W: `OpenWeather rejected the API key` | wrong or not-yet-active key | check `secrets/openweather.key` (new keys can take a few minutes) |
| WM_W (Linux host): cannot read the key or save cities | the container runs as uid 10001 | `chmod 644 secrets/openweather.key config/wm_w_cities.txt` (add `o+w` on the cities file to edit it from the menu) |
| Engine or WM_W stopped after Ctrl-C in `docker attach` | Ctrl-C goes to the program | detach with Ctrl-P Ctrl-Q; `docker start <name>` |
| Front "Offline", logs show 403 | `API_CENTRAL_URL` on the Front points at a private / `http://` URL | `https://<CENTRAL_DOMAIN>` |
| Front 502, Central log shows `API_UNAUTHORIZED` | read tokens differ | same `API_READ_TOKEN` on Central and Front |
| Central (Railway) errors at start | configuration | Appendix A.6 |

---

## 9. Secrets checklist

- Never commit: `secrets/`, `.env.railway`, `*.pem`, `*.crt`, `*.key`, or any token (all gitignored, except tokens pasted into documents).
- Do not keep tokens in shared documents; if one was shared, rotate it.
- `ca.key` never leaves the PKI owner's PC. `server.key` lives only in the Railway variable.
- Rotate a token by changing it everywhere it is used:
  - `API_READ_TOKEN`: Central + Front (+ `.env.railway`)
  - `WEATHER_API_TOKEN`: Central + `.env.railway` on PC2
  - OpenWeather key: `secrets/openweather.key` on PC2
  - `REGISTRY_ENROLLMENT_TOKEN`: Central + `.env.railway` on both PCs
  - `CENTRAL_ADMIN_TOKEN`: Central + admins

---

## Appendix A. Railway (cloud part)

Already deployed. Use this when setting it up again or when Central does not start.

> **The Registry is not a separate Railway service, and must not become one.** It reads and writes the same SQLite file as Central (`station_credentials`, `station_keys`), and Railway volumes cannot be shared between services. "Deploying the Registry" means turning it on inside the Central service (`REGISTRY_PORT`) and exposing its port (A.4).

### A.1 One-time PKI (one person, one PC)

The CA is created **once** and is shared by every station. If it is regenerated, every station's `ca.crt` becomes wrong.

1. First create the Central TCP proxies (A.3), so you know their hostnames (`xxxx.proxy.rlwy.net`; the port is not part of the certificate).
2. Generate the certificates, passing every hostname the Monitors connect to:

   ```bash
   scripts/gen_certs.sh <central-tcp-proxy-host> <registry-tcp-proxy-host>
   ```

   The script writes `secrets/pki/{ca.key,ca.crt,server.key,server.crt}`. The SAN always includes `localhost`, `127.0.0.1`, `central` and `wm-central`.
3. Check the SAN:

   ```bash
   openssl x509 -in secrets/pki/server.crt -noout -ext subjectAltName
   ```

4. **If a proxy hostname changes later**, re-run the same command **without** `FORCE_CA=1`. It reuses the CA and makes only a new server certificate; update the two Railway variables, and the stations need nothing new.

| File | Goes to | Secret? |
|---|---|---|
| `ca.key` | stays on the PKI owner's PC (backup offline) | **yes** |
| `server.key` | Railway `CENTRAL_TLS_KEY_PEM` only | **yes** |
| `server.crt` | Railway `CENTRAL_TLS_CERT_PEM` | no |
| `ca.crt` | PC1 (`WM_CA_CERT_PATH`) | no (keep it with the team) |

### A.2 Central service variables

Keep every Release 1 variable (`KAFKA_HOST`, `KAFKA_PORT`, `KAFKA_*` SASL/CA, `CENTRAL_ADMIN_TOKEN`, `DB_PATH`, …), plus:

| Variable | Value | Notes |
|---|---|---|
| `WM_REQUIRE_TLS` | `true` | the default; set it explicitly anyway |
| `CENTRAL_TLS_CERT_PEM` | full contents of `secrets/pki/server.crt` | multi-line |
| `CENTRAL_TLS_KEY_PEM` | full contents of `secrets/pki/server.key` | secret, multi-line |
| `CENTRAL_ADMIN_PORT` | e.g. `8080` | pins the admin/API port |
| `REGISTRY_PORT` | `8443` | turns on the embedded Registry |
| `REGISTRY_ENROLLMENT_TOKEN` | long random secret | also in `.env.railway` |
| `API_READ_TOKEN` | long random secret, **different** from `CENTRAL_ADMIN_TOKEN` | Central refuses to start if they are equal |
| `WEATHER_API_TOKEN` | long random secret, **different** from both tokens above | also in `.env.railway` (PC2); it can only report weather |
| `AUDIT_LOG_PATH` | `/data/audit.jsonl` | optional JSON-lines copy of the audit log |
| `WM_ENCRYPT_STATION_MESSAGES` | `true` | the default |

- Do **not** set both `CENTRAL_TLS_CERT_PEM` and `CENTRAL_TLS_CERT_LOCATION`.
- Do **not** set `WM_REQUIRE_TLS=false`; that is for development only.
- Generate tokens with:

  ```bash
  python3 -c "import secrets; print(secrets.token_urlsafe(32))"
  ```

- The PEM variables must contain real line breaks (paste the file into **Variables → New Variable**, or use the Railway CLI linked to the Central service):

  ```bash
  railway variables --set "CENTRAL_TLS_CERT_PEM=$(cat secrets/pki/server.crt)" --set "CENTRAL_TLS_KEY_PEM=$(cat secrets/pki/server.key)"
  ```

### A.3 Networking (Settings → Networking)

| What | How | Port | Name in this runbook |
|---|---|---|---|
| Admin API + API_Central | **Generate Domain** | `CENTRAL_ADMIN_PORT` | ① `<CENTRAL_DOMAIN>` |
| Station socket | **TCP Proxy** | `5000` | ② `<CENTRAL_PROXY_HOST>:<CENTRAL_PROXY_PORT>` |
| Registry | **TCP Proxy** | `8443` | ③ `<REGISTRY_PROXY_HOST>:<REGISTRY_PROXY_PORT>` |
| Kafka | **TCP Proxy** on the Kafka service | Kafka port | `<KAFKA_PROXY_HOST>:<KAFKA_PROXY_PORT>` |

### A.4 Exposing the Registry

**Option A (preferred): a second TCP proxy on port 8443.** TLS is ours end to end; `REGISTRY_URL=https://<REGISTRY_PROXY_HOST>:<REGISTRY_PROXY_PORT>`.

**Option B (fallback): an HTTPS custom domain with target port 8443.**
- Set `REGISTRY_BEHIND_HTTPS_PROXY=true` on Central (the Registry then speaks plain HTTP inside Railway and requires `X-Forwarded-Proto: https`).
- The stations' CA file must trust our CA and the public roots:

  ```bash
  cat secrets/pki/ca.crt /etc/ssl/cert.pem > station-ca.pem
  ```

  On Linux the bundle is `/etc/ssl/certs/ca-certificates.crt`. Use `station-ca.pem` as `WM_CA_CERT_PATH`, and `REGISTRY_URL=https://<registry-custom-domain>`.
- Say in the report that the Registry's TLS ends at Railway's edge in this mode.

### A.5 Front service

1. **New → GitHub Repo →** the same repository and branch as Central; **Root Directory:** `WM_Front`.
2. Variables: `API_CENTRAL_URL=https://<CENTRAL_DOMAIN>` (origin only, no trailing `/`), `API_READ_TOKEN` (same as Central), optional `API_TIMEOUT_MS`. Leave `PORT` and `API_CENTRAL_CA_FILE` alone. Use the public domain, not `central.railway.internal` (that gets 403).
3. **Generate Domain** → `<FRONT_DOMAIN>`.
4. Checks: `/healthz` returns `{"status":"ok","service":"WM_Front"}`; `/` shows "Live"; `/api/v1/stations` returns JSON.

### A.6 Central start-up errors

A good start logs:

```
AUDIT SYSTEM CENTRAL_STARTED INFO ... {"registry_port":8443,"station_message_encryption":"on","tls":"on"}
Central <-> station Kafka messages are encrypted with per-station AES-256-GCM keys
```

| Symptom | Cause | Fix |
|---|---|---|
| `TLS is required ... no server certificate/key` | `CENTRAL_TLS_*_PEM` not set | A.1, A.2 |
| `TLS needs both a certificate and its private key` | only one of the two set | set both |
| `Configure only one of CENTRAL_TLS_CERT_PEM or CENTRAL_TLS_CERT_LOCATION` | both forms set | delete the `*_LOCATION` one |
| SSL `PEM lib` / `no start line` | PEM pasted with literal `\n` or truncated | re-paste with real line breaks |
| `API_READ_TOKEN must differ from CENTRAL_ADMIN_TOKEN` | same value | new read token, on Central **and** Front |
| `WEATHER_API_TOKEN must differ ...` | equals the admin or the read token | new weather token, on Central **and** `.env.railway` |
| `REGISTRY_ENROLLMENT_TOKEN is required` | `REGISTRY_PORT` set without the token | add it |

Check the station socket's TLS and hostname from PC1 (must print `Verify return code: 0 (ok)`):

```bash
openssl s_client -connect <CENTRAL_PROXY_HOST>:<CENTRAL_PROXY_PORT> -CAfile secrets/pki/ca.crt -verify_hostname <CENTRAL_PROXY_HOST> </dev/null | grep -E "Verify return code|subject="
```
