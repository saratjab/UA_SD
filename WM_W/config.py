from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from urllib.parse import urlsplit

from .openweather import DEFAULT_URL, read_api_key


@dataclass(frozen=True)
class WeatherConfig:
    api_central_url: str
    weather_token: str
    openweather_key: str
    cities_file: str
    interval: float
    ca_cert: str | None
    openweather_url: str
    panel_host: str
    panel_port: int


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="WaterManagement weather office (WM_W)")
    parser.add_argument("--api-central-url", default=os.environ.get("API_CENTRAL_URL"),
                        help="API_Central origin, e.g. https://<central-domain> (default: $API_CENTRAL_URL)")
    parser.add_argument("--cities-file", default=os.environ.get("WM_W_CITIES_FILE", "config/wm_w_cities.txt"),
                        help="Cities to watch, one per line; edit it at any time (default: config/wm_w_cities.txt)")
    parser.add_argument("--api-key-file", default=os.environ.get("OPENWEATHER_API_KEY_FILE", "secrets/openweather.key"),
                        help="File with the OpenWeather API key when $OPENWEATHER_API_KEY is not set "
                             "(default: secrets/openweather.key, gitignored)")
    parser.add_argument("--interval", type=float, default=float(os.environ.get("WM_W_INTERVAL", "4")),
                        help="Seconds between weather checks (default: 4, as the PDF asks)")
    parser.add_argument("--ca-cert", default=os.environ.get("WM_CA_LOCATION") or None,
                        help="Extra CA to trust for API_Central (our PKI); the system store is always trusted")
    parser.add_argument("--openweather-url", default=os.environ.get("OPENWEATHER_URL", DEFAULT_URL),
                        help=argparse.SUPPRESS)
    parser.add_argument("--panel-host", default=os.environ.get("PANEL_HOST", "127.0.0.1"),
                        help="Interface for the web console (default: 127.0.0.1)")
    parser.add_argument("--panel-port", type=int, default=int(os.environ.get("PANEL_PORT", "0")),
                        help="Port for the web console; 0 disables it (default: $PANEL_PORT or 0)")
    return parser


def parse_args(argv: list[str] | None = None) -> WeatherConfig:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.api_central_url:
        parser.error("--api-central-url or API_CENTRAL_URL is required")
    url = urlsplit(args.api_central_url)
    if url.scheme not in {"http", "https"} or not url.hostname or url.path not in {"", "/"}:
        parser.error("API_CENTRAL_URL must be an origin like https://central.example.com (no path)")
    if url.scheme == "http" and url.hostname not in {"localhost", "127.0.0.1", "::1"}:
        parser.error("API_CENTRAL_URL must use https:// outside this machine (the token must not travel in clear)")
    token = os.environ.get("WEATHER_API_TOKEN", "").strip()
    if not token:
        parser.error("WEATHER_API_TOKEN is required (the weather-only API_Central token)")
    key = read_api_key(args.api_key_file)
    if not key:
        parser.error("set OPENWEATHER_API_KEY or put the key in --api-key-file")
    if args.interval <= 0:
        parser.error("--interval must be positive")
    if not 0 <= args.panel_port <= 65535:
        parser.error("--panel-port must be between 0 and 65535")
    return WeatherConfig(args.api_central_url.rstrip("/"), token, key, args.cities_file, args.interval,
                         args.ca_cert, args.openweather_url, args.panel_host, args.panel_port)
