# WaterManagement Release 2 — Deployment and test runbook

How to deploy Release 2 on Railway (Central with the embedded WM_Registry, and the Front), then run and test the whole system from the lab PCs. Written 2026-12-05.

- Feature details: `RELEASE2_PROGRESS.md` (phases 1a–1c) and `RELEASE2_PHASE2_PROGRESS.md` (phase 2).
- Docker and Compose details: `README.md`.

---

## 0. What runs where

| Where | Service | What it runs | Public endpoints |
|---|---|---|---|
| Railway | **Kafka** (existing) | broker, SASL_SSL | TCP proxy (Kafka bootstrap) |
| Railway | **Central** (existing service, new variables) | WM_Central, **WM_Registry (embedded)**, API_Central, admin API, SQLite on a volume | ① HTTPS domain → admin port (`/v1`, `/api/v1`; the Release 1 `/panel` is gone)<br>② TCP proxy → `5000` (station TLS socket)<br>③ TCP proxy → `8443` (Registry), see §3.3 |
| Railway | **Front** (new service) | `WM_Front/` (Node.js dashboard) | HTTPS domain |
| Lab PCs | stations (Monitor + Engine), FOs | Docker containers | consoles on `localhost:7101/7102/7201` |

```
Monitor ──HTTPS (our CA)──▶ Registry  [Central service, REGISTRY_PORT, TCP proxy ③]
Monitor ──TLS socket (our CA)──▶ Central [Central service, 5000, TCP proxy ②]
Engine ◀──Kafka SASL_SSL, AES-256-GCM per station──▶ Central
FO ◀──Kafka SASL_SSL──▶ Central
Browser ──HTTPS──▶ Front ──HTTPS + API_READ_TOKEN──▶ API_Central [Central domain ①]
Admin browser ──HTTPS, "Sign in" with CENTRAL_ADMIN_TOKEN──▶ Front ──admin token (server-side session)──▶ API_Central
```

> **The Registry is not a separate Railway service, and must not become one.** It reads and writes the same SQLite file as Central (`station_credentials`, `station_keys`), and Railway volumes cannot be shared between services. A separate Registry service would have its own empty database, and stations registered there could never authenticate to Central. "Deploying the Registry" means turning it on inside the Central service (`REGISTRY_PORT`) and exposing its port (§3.3).

---

## 1. The error you got on Railway

```
ERROR wm_central: TLS configuration error: TLS is required (WM_REQUIRE_TLS=true) but no server
certificate/key is configured; run scripts/gen_certs.sh and set CENTRAL_TLS_CERT_LOCATION/...
```

**Cause:** configuration, not a code bug.
- Release 2 is secure by default: `WM_REQUIRE_TLS` defaults to `true` (`common/security.py`, `tls_settings_from_env`).
- Central therefore refuses to start its station socket and Registry without a server certificate (`server_tls_context`), and exits with code 2.
- The Railway Central service only has the Release 1 variables, and no PKI was ever generated (there is no `secrets/pki/`).
- Setting the Front or Registry up is not related to the error; Central fails before any of that.

**Fix:** generate the PKI (§2), then add `CENTRAL_TLS_CERT_PEM` and `CENTRAL_TLS_KEY_PEM` to the Central service (§3.1) and redeploy.
- Checked locally: without them Central exits with this exact message.
- With them it logs `CENTRAL_STARTED ... "tls":"on"` and goes on to Kafka.

Do **not** "fix" it with `WM_REQUIRE_TLS=false`. That runs the station socket in plaintext, and it is for development only.

---

## 2. One-time PKI (one person, one PC)

The CA is created **once** and is shared by every station. If it is regenerated, every station's `ca.crt` becomes wrong.

1. First create the Central TCP proxies (§3.2), so you know their hostnames. They look like `xxxx.proxy.rlwy.net`; the port is not part of the certificate.
2. Generate the certificates, passing every hostname the Monitors will connect to:

   ```bash
   scripts/gen_certs.sh <central-tcp-proxy-host> <registry-tcp-proxy-host>
   ```

   - Both proxies are often on the same `*.proxy.rlwy.net` host. Passing it twice is harmless.
   - The script writes `secrets/pki/{ca.key,ca.crt,server.key,server.crt}`; `secrets/` is gitignored.
   - The SAN always includes `localhost`, `127.0.0.1`, `central` and `wm-central`, so the same certificate also works for local runs.
3. Check the SAN:

   ```bash
   openssl x509 -in secrets/pki/server.crt -noout -ext subjectAltName
   ```

4. **If a proxy hostname changes later**, re-run the same command **without** `FORCE_CA=1`. It reuses the CA and makes only a new server certificate; update the two Railway variables, and the stations need nothing new.

Who gets what:

| File | Goes to | Secret? |
|---|---|---|
| `ca.key` | stays on the PKI owner's PC (backup offline) | **yes** — never upload |
| `server.key` | Railway `CENTRAL_TLS_KEY_PEM` only | **yes** |
| `server.crt` | Railway `CENTRAL_TLS_CERT_PEM` | no |
| `ca.crt` | every station PC (`WM_CA_CERT_PATH`) | no (but keep it with the team) |

---

## 3. Railway: Central service (Central + Registry + API_Central)

### 3.1 Variables

Keep every Release 1 variable (`KAFKA_HOST`, `KAFKA_PORT`, `KAFKA_*` SASL/CA, `CENTRAL_ADMIN_TOKEN`, `DB_PATH`, …), then add:

| Variable | Value | Notes |
|---|---|---|
| `WM_REQUIRE_TLS` | `true` | the default; set it explicitly anyway |
| `CENTRAL_TLS_CERT_PEM` | full contents of `secrets/pki/server.crt` | multi-line, see below |
| `CENTRAL_TLS_KEY_PEM` | full contents of `secrets/pki/server.key` | secret, multi-line |
| `CENTRAL_ADMIN_PORT` | e.g. `8080` | recommended: pin the admin/API port, so it doesn't depend on Railway's `PORT` |
| `REGISTRY_PORT` | `8443` | turns on the embedded Registry |
| `REGISTRY_ENROLLMENT_TOKEN` | long random secret | given only to whoever registers stations |
| `API_READ_TOKEN` | long random secret, **different** from `CENTRAL_ADMIN_TOKEN` | Central refuses to start if they are equal |
| `WEATHER_API_TOKEN` | long random secret, **different** from both tokens above | given only to WM_W (lab PC 1); it can only report weather |
| `AUDIT_LOG_PATH` | `/data/audit.jsonl` | optional JSON-lines copy of the audit log (on the volume) |
| `WM_ENCRYPT_STATION_MESSAGES` | `true` | the default |

Do **not** set both `CENTRAL_TLS_CERT_PEM` and `CENTRAL_TLS_CERT_LOCATION`; that is a configuration error.

Generate the tokens with:

```bash
python3 -c "import secrets; print(secrets.token_urlsafe(32))"
```

**Pasting the PEMs:**
- The variables must contain the real line breaks, from `-----BEGIN ...-----` to `-----END ...-----`.
- In the Railway UI (**Variables → New Variable**), paste the file contents into the value box.
- Or use the Railway CLI, linked to the Central service:

  ```bash
  railway variables --set "CENTRAL_TLS_CERT_PEM=$(cat secrets/pki/server.crt)" --set "CENTRAL_TLS_KEY_PEM=$(cat secrets/pki/server.key)"
  ```

- A value with literal `\n` text instead of real line breaks fails with an SSL/PEM error.

### 3.2 Networking (Settings → Networking)

| What | How | Port |
|---|---|---|
| Admin API + API_Central | **Public Networking → Generate Domain** (already done in Release 1) | the admin port (`CENTRAL_ADMIN_PORT`) |
| Station socket | **TCP Proxy** (already done in Release 1) | `5000` |
| Registry | **TCP Proxy** (new) | `8443` |

Write down three things:
- `<CENTRAL_DOMAIN>`: the HTTPS domain
- `<CENTRAL_PROXY_HOST>:<CENTRAL_PROXY_PORT>`: the station socket proxy
- `<REGISTRY_PROXY_HOST>:<REGISTRY_PROXY_PORT>`: the Registry proxy

### 3.3 Exposing the Registry

**Option A (preferred): a second TCP proxy on port 8443.**
- TLS is our own, end to end: the Monitor checks our certificate against `ca.crt` and the hostname against the SAN.
- `REGISTRY_URL=https://<REGISTRY_PROXY_HOST>:<REGISTRY_PROXY_PORT>`.
- Railway's docs say "one TCP proxy per service", but a later Railway forum post says several are now supported. Try it in the UI first.

**Option B (fallback, if Railway won't add a second TCP proxy): an HTTPS domain on port 8443.**
- The service's one generated domain is already used by the panel, so add a **custom domain** you control with target port `8443`.
- Set `REGISTRY_BEHIND_HTTPS_PROXY=true` on Central. The Registry then speaks plain HTTP inside Railway and rejects any request without `X-Forwarded-Proto: https`.
- Railway's edge serves a public certificate, so the stations' CA file must trust both our CA (for the socket) and the public roots (for the Registry):

  ```bash
  cat secrets/pki/ca.crt /etc/ssl/cert.pem > station-ca.pem
  ```

  On Linux the bundle is `/etc/ssl/certs/ca-certificates.crt`. Use `station-ca.pem` as `WM_CA_CERT_PATH`.
- `REGISTRY_URL=https://<registry-custom-domain>`.
- Say in the report that the Registry's TLS ends at Railway's edge in this mode.

If neither works, the remaining option is a code change that serves the Registry routes on the admin HTTP port. Ask before doing it.

### 3.4 Deploy and check the logs

Push the production branch (or **Redeploy**). A good start shows:

```
AUDIT SYSTEM CENTRAL_STARTED INFO ... {"registry_port":8443,"station_message_encryption":"on","tls":"on"}
Central <-> station Kafka messages are encrypted with per-station AES-256-GCM keys
```

You should also see the socket, Registry and admin servers listening. Then, from any PC, check the API:

```bash
curl https://<CENTRAL_DOMAIN>/api/v1/health
```

```bash
curl -H "Authorization: Bearer <API_READ_TOKEN>" https://<CENTRAL_DOMAIN>/api/v1/summary
```

Check the Registry, option A:

```bash
curl --cacert secrets/pki/ca.crt https://<REGISTRY_PROXY_HOST>:<REGISTRY_PROXY_PORT>/v1/health
```

Option B:

```bash
curl https://<registry-custom-domain>/v1/health
```

Check the station socket's TLS and hostname:

```bash
openssl s_client -connect <CENTRAL_PROXY_HOST>:<CENTRAL_PROXY_PORT> -CAfile secrets/pki/ca.crt -verify_hostname <CENTRAL_PROXY_HOST> </dev/null | grep -E "Verify return code|subject="
```

It must print `Verify return code: 0 (ok)`.

---

## 4. Railway: Front service (new)

1. **New → GitHub Repo →** the same repository, and the same production branch as Central.
2. **Settings → Source → Root Directory:** `WM_Front`. Railway then builds `WM_Front/Dockerfile` (node:24-alpine, runs as user `node`).
3. **Variables:**

   | Variable | Value |
   |---|---|
   | `API_CENTRAL_URL` | `https://<CENTRAL_DOMAIN>` (origin only: no path, no trailing `/`) |
   | `API_READ_TOKEN` | the **same** value as on the Central service |
   | `API_TIMEOUT_MS` | optional, default `5000` |

   - Railway sets `PORT`; leave it alone.
   - Leave `API_CENTRAL_CA_FILE` unset: Central's domain has a public certificate.
   - Use the **public** domain, not `central.railway.internal`. Central's HTTP server requires `X-Forwarded-Proto: https`, which only Railway's edge adds, so a private-network URL gets 403.
4. **Settings → Networking → Generate Domain:** this is the public dashboard URL, `<FRONT_DOMAIN>`.
5. Check it:
   - `https://<FRONT_DOMAIN>/healthz` returns `{"status":"ok","service":"WM_Front"}`.
   - `https://<FRONT_DOMAIN>/` shows the dashboard with "Live" in the header.
   - `https://<FRONT_DOMAIN>/api/v1/stations` returns JSON, with no token needed in the browser (the Front adds it).
   - If the logs show `API_CENTRAL_URL must be an http(s) origin` or `API_READ_TOKEN is required`, fix the variables.
   - Without Central it still starts, and the page shows "Offline" (502 `api_central_unreachable`).

The weather section shows "WM_W not connected yet" until phase 3; that is expected.

---

## 5. Lab PCs

### 5.1 One-time setup per PC

```bash
git clone https://github.com/saratjab/UA_SD.git
```

```bash
cd UA_SD && docker build -t watermanagement-app:local .
```

Copy onto each PC, outside git or in the gitignored `secrets/`:
- the Kafka CA: `secrets/railway-kafka-ca.pem`
- our CA: `secrets/pki/ca.crt` (or `station-ca.pem` with option B)

Then create `.env.railway` in the repository root. It is gitignored; never commit it.

```dotenv
# Central (station socket, TCP proxy ②)
CENTRAL_HOST=<CENTRAL_PROXY_HOST>
CENTRAL_PORT=<CENTRAL_PROXY_PORT>

# Registry (TCP proxy ③, or the custom domain with option B)
REGISTRY_URL=https://<REGISTRY_PROXY_HOST>:<REGISTRY_PROXY_PORT>
REGISTRY_ENROLLMENT_TOKEN=<same as on Railway>
WM_CA_CERT_PATH=/absolute/path/to/UA_SD/secrets/pki/ca.crt

# Kafka (Railway Kafka TCP proxy)
KAFKA_HOST=<KAFKA_PROXY_HOST>
KAFKA_PORT=<KAFKA_PROXY_PORT>
KAFKA_REQUIRE_SECURITY=true
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=<kafka user>
KAFKA_SASL_PASSWORD=<kafka password>
KAFKA_CA_CERT_PATH=/absolute/path/to/UA_SD/secrets/railway-kafka-ca.pem
```

### 5.2 Start a station (Monitor + Engine)

```bash
export WS_ID=WS_004 WS_LOCATION="West Garden"
```

```bash
docker compose --project-name wm-ws-ws-004 --env-file .env.railway -f docker-compose.station.yml up -d --no-build monitor engine
```

1. Open the Monitor console at http://localhost:7101. An unregistered station shows the **Register station** form: type the location (pre-filled from `WS_LOCATION`) and the enrollment token (leave it empty if `REGISTRY_ENROLLMENT_TOKEN` is set in `.env.railway`), then press **Register station**. The credential is saved in the `monitor-state` volume.
2. The Monitor authenticates with Central at once and the page becomes the station panel: Central link **Authenticated**, **AES key v1**, and the Engine console (http://localhost:7102) shows the same key version. The panel also has **Update location**, **Re-authenticate with Central** and **Unregister station**.
3. For a second station on the same PC, use a new `WS_ID`, project name, `MONITOR_PANEL_PORT` and `ENGINE_PANEL_PORT`.

### 5.3 Start a Field Operator

Use an operator ID that exists in Central's database:

```bash
docker compose --profile operator --env-file .env.railway -f docker-compose.local.yml -f docker-compose.railway.yml run --rm --no-deps -it -p 127.0.0.1:7201:7100 --entrypoint python fo -m WM_FO.WM_FO --kafka-host <KAFKA_PROXY_HOST> --kafka-port <KAFKA_PROXY_PORT> --operator-id OP_003 --panel-host 0.0.0.0 --panel-port 7100
```

### 5.4 Start the weather office (WM_W, lab PC 1)

Put the OpenWeather key in `secrets/openweather.key` (gitignored), then:

```bash
WEATHER_API_TOKEN=<WEATHER_API_TOKEN> .venv/bin/python -m WM_W.WM_W --api-central-url https://<CENTRAL_DOMAIN> --cities-file config/wm_w_cities.txt --panel-port 7300
```

```
docker logs -f wm-weather
```

- **Menu:** the terminal menu lists, adds, changes and removes cities.
- **File:** `config/wm_w_cities.txt` can be edited at any time; WM_W reloads it on its next check.
- **Console:** http://localhost:7300 shows each city's weather and whether its alert is active in Central.
- **Docker instead:** put `API_CENTRAL_URL=https://<CENTRAL_DOMAIN>` and `WEATHER_API_TOKEN` in `.env.railway`, then
  `docker compose --env-file .env.railway -f docker-compose.weather.yml run --rm --service-ports weather`
  (console on http://127.0.0.1:7301; the cities file and the key file are mounted and re-read live).
- **API key without restart:** edit `secrets/openweather.key` or use menu option 7.
- **OpenWeather down:** WM_W, Central's terminal and the Front show
  "Unable to access the weather. Connection to OpenWeather not available." and later "Connection to OpenWeather restored."

---

## 6. End-to-end test (the correction demo)

Open two pages side by side:
- the Front `https://<FRONT_DOMAIN>`, signed in with `CENTRAL_ADMIN_TOKEN` (**Sign in**, top right)
- the Monitor console http://localhost:7101

| # | Action | Expected |
|---|---|---|
| 1 | Start a station by command; register it on the Monitor page (location + token) | The page switches to the station panel. Front: the station appears, key **v1 active**. Logs: "registered in WM_Registry", "authenticated with Central (key v1)", "Encryption key v1 issued" |
| 2 | Register with a wrong enrollment token | The form says "Wrong enrollment token."; Front Logs (Result: Problems) shows the refusal |
| 3 | FO requests 10 s irrigation | authorized → started → completed. Front shows it under "ongoing irrigations", then the operator's *last seen* updates |
| 4 | Restore keys: **Restore keys** on the station card in the Front, or `curl -X DELETE -H "Authorization: Bearer <CENTRAL_ADMIN_TOKEN>" https://<CENTRAL_DOMAIN>/api/v1/stations/WS_004/key` | Station goes offline at once, key **revoked**. Automatic reconnect gets `keys_revoked` |
| 5 | Monitor console → **Re-authenticate with Central** | key **v2** (`KEY_RENEWED`); the Engine gets v2; irrigation works again |
| 6 | **Block** then **Activate** on the station card in the Front, or `curl -X PUT -H "Authorization: Bearer <CENTRAL_ADMIN_TOKEN>" -H "Content-Type: application/json" -d '{"state":"BLOCKED"}' https://<CENTRAL_DOMAIN>/api/v1/stations/WS_004/activation`, then `{"state":"ACTIVE"}` | Front shows BLOCKED, then ACTIVE; an FO request while blocked is denied |
| 6b | Signed in to the Front, **All stations ▾** (Stations view or Overview): *Start irrigation on all available stations*, *Stop all irrigations*, *Block all stations*, *Activate all stations*, *Restore keys of all stations*. Same as Central menu options 3, 9, 5, 7, 12 | One toast "N of M stations" listing any station refused or skipped and why; every station changes together |
| 7 | The same DELETE with `<API_READ_TOKEN>` | **403**, `API_UNAUTHORIZED` in the audit log |
| 8 | 5 wrong authentications for one station ID | `AUTH_LOCKOUT`; station ID locked for 5 min |
| 9 | Restart / stop the Central service on Railway | Front shows **Offline** and keeps its last data; WS and FO logs show reconnect attempts, without crashing; after restart everything reconnects |
| 10 | Panel → Audit log → **Verify integrity** | chain OK |
| 11 | Engine menu `f`, then `c` | fault alert in the Front, then resolved |
| 12 | Start a 30 s FO irrigation on a station, then in WM_W add a city that is below 0 °C or raining now and set the station's location to it (Monitor → **Update location**), or change the WM_W city to the station's location | The irrigation **ends normally** (time limit); then the station shows **Out of service** with a "weather hold" chip; the Engine console shows "Out of service — weather alert"; a new FO request is denied with `WEATHER_ALERT`; Front → Weather lists the alert and the held station; Logs show `WEATHER_ALERT_RAISED` |
| 13 | Remove that city in WM_W (menu option 4, console, or delete the line in the file) | Alert cancelled (`WEATHER_ALERT_CANCELLED`); the station is **Available** again |
| 14 | Stop Central while WM_W runs | WM_W logs `API_Central unreachable ... will retry` and keeps checking; after Central restarts it re-syncs the alerts |

Take screenshots of steps 1, 3, 4–5, 7, 9, 10 and 12–13 for the report.

---

## 7. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Central: `TLS is required ... no server certificate/key` | `CENTRAL_TLS_*_PEM` not set | §2, §3.1 |
| Central: `TLS needs both a certificate and its private key` | only one of the two set | set both |
| Central: `Configure only one of CENTRAL_TLS_CERT_PEM or CENTRAL_TLS_CERT_LOCATION` | both forms set | delete the `*_LOCATION` one on Railway |
| Central: SSL `PEM lib` / `no start line` | PEM pasted with literal `\n` or truncated | re-paste with real line breaks (§3.1) |
| Central: `API_READ_TOKEN must differ from CENTRAL_ADMIN_TOKEN` | same value | new read token, on Central **and** Front |
| Central: `WEATHER_API_TOKEN must differ ...` | it equals the admin or the read token | new weather token, on Central **and** WM_W |
| WM_W: `API_Central refused WM_W: HTTP 401/403` | wrong `WEATHER_API_TOKEN` or URL | same value as on Central; `API_CENTRAL_URL=https://<CENTRAL_DOMAIN>` |
| WM_W: `OpenWeather rejected the API key` | wrong or not-yet-active key | check `secrets/openweather.key` (new keys can take a few minutes to activate) |
| Central: `REGISTRY_ENROLLMENT_TOKEN is required` | `REGISTRY_PORT` set without the token | add it |
| Monitor: `CERTIFICATE_VERIFY_FAILED` / `hostname mismatch` | proxy host not in the SAN, or the wrong `ca.crt` | §2 step 4 (new server cert, same CA); check `WM_CA_CERT_PATH` |
| Monitor: Registry `CERTIFICATE_VERIFY_FAILED` with option B | CA file lacks the public roots | use `station-ca.pem` |
| Monitor: `not_registered` | not registered yet, or registered in another database | Register from the console; never run a separate Registry service |
| Monitor: `keys_revoked` | keys restored by an admin | press Authenticate (key renewal) |
| Monitor: `too_many_attempts` | lockout after 5 failures | wait 5 min |
| Front shows "Offline", logs show 403 | `API_CENTRAL_URL` points at a private / `http://` URL | use `https://<CENTRAL_DOMAIN>` |
| Front 502, Central log shows `API_UNAUTHORIZED` | read tokens differ | make both values equal |
| Admin/API 403 locally | `CENTRAL_ADMIN_REQUIRE_HTTPS=true` without a proxy | locally set it to `false` (Compose already does) |
| Container can't read a bind-mounted `server.key` (Linux) | uid 10001 vs mode 0600 | use `CENTRAL_TLS_KEY_PEM` instead of a file |
| Engine/FO: Kafka SSL errors | Kafka CA path wrong | `KAFKA_CA_CERT_PATH` absolute and readable |

---

## 8. Secrets checklist

- Never commit: `secrets/`, `.env.railway`, `*.pem`, `*.crt`, the tokens (all already gitignored, except tokens pasted elsewhere).
- `ca.key` never leaves the PKI owner's PC. `server.key` lives only in the Railway variable.
- Rotate a token by changing it everywhere it is used:
  - `API_READ_TOKEN`: Central + Front
  - `WEATHER_API_TOKEN`: Central + WM_W
  - OpenWeather key: only in `secrets/openweather.key` (or `OPENWEATHER_API_KEY`) on lab PC 1
  - `REGISTRY_ENROLLMENT_TOKEN`: Central + station PCs
  - `CENTRAL_ADMIN_TOKEN`: Central + admins
