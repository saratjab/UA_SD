# WaterManagement Release 2 — Lab PCs (Windows, PowerShell)

PC1: stations WS_001, WS_002 · PC2: operators OP_001, OP_002 and WM_W · Railway: Kafka, Central, Front

## 1. Setup (both PCs)

```powershell
git clone https://github.com/saratjab/UA_SD.git
```

```powershell
cd UA_SD
```

```powershell
git fetch origin; git checkout main
```

```powershell
docker build -t watermanagement-app:local .
```

`.env.railway` (repository root, same file on both PCs):

```dotenv
KAFKA_HOST=<KAFKA_PROXY_HOST>
KAFKA_PORT=<KAFKA_PROXY_PORT>
KAFKA_REQUIRE_SECURITY=true
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=<kafka user>
KAFKA_SASL_PASSWORD=<kafka password>
KAFKA_CA_CERT_PATH=C:/path/to/UA_SD/secrets/railway-kafka-ca.pem
CENTRAL_HOST=<CENTRAL_PROXY_HOST>
CENTRAL_PORT=<CENTRAL_PROXY_PORT>
REGISTRY_URL=https://<REGISTRY_PROXY_HOST>:<REGISTRY_PROXY_PORT>
REGISTRY_ENROLLMENT_TOKEN=<token>
WM_CA_CERT_PATH=C:/path/to/UA_SD/secrets/pki/ca.crt
API_CENTRAL_URL=https://<CENTRAL_DOMAIN>
WEATHER_API_TOKEN=<token>
API_READ_TOKEN=<token>
```

## 2. Check Railway

```powershell
curl.exe https://<CENTRAL_DOMAIN>/api/v1/health
```

```powershell
curl.exe --cacert secrets/pki/ca.crt https://<REGISTRY_PROXY_HOST>:<REGISTRY_PROXY_PORT>/v1/health
```

```powershell
curl.exe https://<FRONT_DOMAIN>/healthz
```

## 3. PC1 — stations

### WS_001 (terminal 1)

```powershell
$env:WS_ID="WS_001"; $env:WS_LOCATION="West Garden"; $env:MONITOR_PANEL_PORT="7101"; $env:ENGINE_PANEL_PORT="7102"
```

```powershell
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml up -d --no-build monitor engine
```

Monitor http://localhost:7101 · Engine http://localhost:7102

### WS_002 (terminal 2)

```powershell
$env:WS_ID="WS_002"; $env:WS_LOCATION="South Garden"; $env:MONITOR_PANEL_PORT="7103"; $env:ENGINE_PANEL_PORT="7104"
```

```powershell
docker compose --project-name wm-ws-ws-002 --env-file .env.railway -f docker-compose.station.yml up -d --no-build monitor engine
```

Monitor http://localhost:7103 · Engine http://localhost:7104

### Status, logs, Engine menu

```powershell
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml ps
```

```powershell
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml logs -f --tail=100
```

```powershell
docker attach wm-ws-ws-001-engine-1
```

Detach: `Ctrl-P` `Ctrl-Q`

## 4. PC2 — Field Operators and WM_W

### OP_001 (terminal 1)

```powershell
$env:FO_OPERATOR_ID="OP_001"; $env:FO_PANEL_PORT="7201"
```

```powershell
docker compose --profile operator --env-file .env.railway -f docker-compose.local.yml -f docker-compose.railway.yml run --rm --no-deps -it --service-ports fo
```

Console http://localhost:7201

### OP_002 (terminal 2)

```powershell
$env:FO_OPERATOR_ID="OP_002"; $env:FO_PANEL_PORT="7202"
```

```powershell
docker compose --profile operator --env-file .env.railway -f docker-compose.local.yml -f docker-compose.railway.yml run --rm --no-deps -it --service-ports fo
```

Console http://localhost:7202

### WM_W (terminal 3)

```powershell
Set-Content -NoNewline secrets/openweather.key "<OPENWEATHER_API_KEY>"
```

```powershell
notepad config/wm_w_cities.txt
```

```powershell
docker compose --env-file .env.railway -f docker-compose.weather.yml up -d --no-build
```

```powershell
docker attach wm-weather
```

```powershell
docker logs -f --tail=100 wm-weather
```

Console http://localhost:7301

## 5. Admin

Front: `https://<FRONT_DOMAIN>`

```powershell
docker run --rm -it watermanagement-app:local python -m WM_Central.admin_client --url https://<CENTRAL_DOMAIN>
```

## 6. Stop, restart, kill

### Stations (PC1)

```powershell
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml stop
```

```powershell
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml up -d --no-build monitor engine
```

```powershell
docker stop wm-ws-ws-001-engine-1
```

```powershell
docker kill wm-ws-ws-001-monitor-1
```

```powershell
docker start wm-ws-ws-001-monitor-1 wm-ws-ws-001-engine-1
```

```powershell
docker stop $(docker ps -q --filter name=wm-ws-)
```

```powershell
docker compose --project-name wm-ws-ws-001 --env-file .env.railway -f docker-compose.station.yml down -v
```

### Field Operators and WM_W (PC2)

```powershell
docker ps --filter name=fo-run
```

```powershell
docker kill <container-name>
```

```powershell
docker stop wm-weather
```

```powershell
docker start wm-weather
```

```powershell
docker compose --env-file .env.railway -f docker-compose.weather.yml down
```
