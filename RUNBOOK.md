# WaterManagement — run commands (Railway + 2 lab PCs)

Fixed layout used every time:

| Where | What | Operator / Station | Panel |
|---|---|---|---|
| Railway | WM_Central + SQLite + Kafka (always running) | — | `https://<CENTRAL_DOMAIN>/panel` (asks for admin token) |
| Any PC | Central admin menu in a terminal | — | — |
| PC1 | FO-1 | `OP_001` | http://localhost:7201 |
| PC1 | FO-2 | `OP_002` | http://localhost:7202 |
| PC2 | WS_001 Monitor / Engine | `WS_001` (engine menu operator `OP_003`) | http://localhost:7101 / http://localhost:7102 |
| PC2 | WS_002 Monitor / Engine | `WS_002` (engine menu operator `OP_003`) | http://localhost:7103 / http://localhost:7104 |

`<CENTRAL_DOMAIN>` is Central's public HTTPS domain in Railway (Central service → Settings →
Networking → Public Networking → Generate Domain, targeting the `PORT` value, e.g.
`something.up.railway.app`). The admin token is Railway's `CENTRAL_ADMIN_TOKEN` variable on the
Central service. Central is only used from the browser; it is never started on a PC.

Every page is a live stream: events and state appear as they happen, without refreshing.

All commands run from the repository root (`cd UA_SD`).

---

## 0. Before every session (PC1 and PC2)

Each PC needs, in the repo root (never commit them):
- `.env.railway` (Railway hosts/ports + Kafka SASL credentials), with
  `KAFKA_CA_CERT_PATH=./secrets/railway-kafka-ca.pem`
- `secrets/railway-kafka-ca.pem`

Get the latest code and rebuild the image (needed after **any** code change, otherwise the
containers keep running the old code):

```bash
git pull
docker build -t watermanagement-app:local .
```

---

## 1. Central admin menu (any PC, own terminal)

With Python 3 (no packages needed):

```bash
export CENTRAL_ADMIN_URL=https://<CENTRAL_DOMAIN>
python3 -m WM_Central.admin_client
```

Or without Python, using the Docker image:

```bash
docker run --rm -it -e CENTRAL_ADMIN_URL=https://<CENTRAL_DOMAIN> watermanagement-app:local python -m WM_Central.admin_client
```

It asks for the admin token, then shows the menu:
`1` status of all stations · `2` start irrigation on one WS · `3` start on all ·
`4`/`5` block one/all · `6`/`7` activate one/all · `8`/`9` stop one/all · `0` quit.

Central's web console (the same menu, plus live stations and irrigations): open
`https://<CENTRAL_DOMAIN>/panel` in a browser and enter the token.
Central's own logs (live station table): Railway → Central service → Logs.

---

## 2. PC2 — Watering stations (start these before the FOs)

### WS_001 (terminal 1)

```bash
export WS_ID=WS_001 WS_LOCATION="West Garden" MONITOR_PANEL_PORT=7101 ENGINE_PANEL_PORT=7102
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml up -d --no-build monitor engine
```

### WS_002 (terminal 2)

```bash
export WS_ID=WS_002 WS_LOCATION="South Garden" MONITOR_PANEL_PORT=7103 ENGINE_PANEL_PORT=7104
docker compose --project-name wm-ws-ws-002 --env-file .env.railway -f docker-compose.station.yml up -d --no-build monitor engine
```

### Check / follow logs

```bash
docker ps --filter name=wm-ws-
docker logs -f wm-ws-ws-001-monitor-1
docker logs -f wm-ws-ws-001-engine-1
```

(use `ws-002` for the second station). Monitor logs should show the registration and
`HEALTH_OK` every second.

### Engine menu (station's own controls)

```bash
docker attach wm-ws-ws-001-engine-1
```

`m` start manual irrigation · `s` stop · `f` simulate fault (leak) · `c` clear fault · `q` quit Engine.
Leave the menu **without** stopping the Engine: `Ctrl+P` then `Ctrl+Q`
(`Ctrl+C` stops the Engine). For WS_002: `docker attach wm-ws-ws-002-engine-1`.

### Panels on PC2

- WS_001: Monitor http://localhost:7101 · Engine http://localhost:7102
- WS_002: Monitor http://localhost:7103 · Engine http://localhost:7104

---

## 3. PC1 — Field operators (each in its own terminal, stays in the foreground)

### FO-1 (terminal 1)

```bash
FO_OPERATOR_ID=OP_001 FO_PANEL_PORT=7201 docker compose --profile operator --env-file .env.railway -f docker-compose.local.yml -f docker-compose.railway.yml run --rm --no-deps -it --service-ports fo
```

### FO-2 (terminal 2)

```bash
FO_OPERATOR_ID=OP_002 FO_PANEL_PORT=7202 docker compose --profile operator --env-file .env.railway -f docker-compose.local.yml -f docker-compose.railway.yml run --rm --no-deps -it --service-ports fo
```

Each FO lists the available stations; type a station ID, then a duration in seconds. The menu
comes back right away, so the same FO can start another station while the first one waters.
`q` quits (the container is removed automatically).

Panels on PC1: FO-1 http://localhost:7201 · FO-2 http://localhost:7202

Each FO must use its **own** operator ID (`OP_001`, `OP_002`); never start two FOs with the same ID.

---

## 4. Quick test sequence

1. Central menu → `1`: WS_001 and WS_002 show `AVAILABLE`.
2. FO-1: `WS_001`, `30` → then immediately `WS_002`, `30`. Both water; FO-2 stays quiet.
3. Central menu → `1`: both `WATERING` with flow / volume / operator `OP_001`.
4. Central menu → `2`, `WS_001`, `duration`, `10` on an idle station → irrigation started by CENTRAL.
5. Engine WS_002 menu → `f`: Central shows `LEAK`, running irrigation ends; `c` clears it.
6. Central menu → `4` `WS_001` (Out of Service) → `6` `WS_001` (available again).
7. Central crash (professor's resilience test): FO-1 `WS_001`, `60`; while it waters, restart the
   Central service in Railway. The Monitor and Engine panels (and `docker compose logs -f`) show
   `CENTRAL_CONNECTION_LOST` / `CENTRAL_UNREACHABLE` ("Unable to connect to WM_Central"), FO-1
   shows the same and refuses new requests, and the watering finishes on its own. When Central is
   back: Monitor `CENTRAL_RECONNECTED` (with the outage duration), Engine `CENTRAL_REACHABLE`, the
   "WM_Central outages" card keeps the outage, and FO-1 prints the final summary
   ("result recovered after the WM_Central outage").

Timing knobs: Monitor → Central life message every health check (1 s); Central marks a WS
`DISCONNECTED` after `MONITOR_HEARTBEAT_TIMEOUT` (default 5 s) without one. Central → FO heartbeat
every 2 s on Kafka; an FO reports Central down after 6 s without one.

---

## 5. Stop everything at the end

PC1: type `q` in each FO.

PC2:

```bash
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml stop
docker compose --project-name wm-ws-ws-002 --env-file .env.railway -f docker-compose.station.yml stop
```

(`stop` keeps each Engine's state volume. Start again with the `export …` + `up -d` commands
from step 2. `down -v` instead of `stop` deletes the station containers and their state.)

Central and Kafka keep running on Railway; nothing to stop there.
