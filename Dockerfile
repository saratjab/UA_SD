FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DB_PATH=/data/wm_central.db

WORKDIR /app

COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --create-home --uid 10001 app \
    && mkdir -p /data /engine-state /wm-state \
    && chown app:app /data /engine-state /wm-state

COPY common/ ./common/
COPY WM_Central/ ./WM_Central/
COPY WM_Registry/ ./WM_Registry/
COPY WM_WS/ ./WM_WS/
COPY WM_FO/ ./WM_FO/
COPY WM_W/ ./WM_W/

COPY --chown=app:app config/ ./config/

USER app

CMD ["python", "-m", "WM_Central.WM_Central"]

