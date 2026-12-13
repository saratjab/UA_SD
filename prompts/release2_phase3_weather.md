# Release 2, phase 3: WM_W weather office and the weather hold

## Prompt

> Implement phase 3 of Release 2: the WM_W weather office and the weather hold, as defined on pages 4–5 of the Release 2 specification. The OpenWeather API key is stored in `secrets/openweather.key` and must never appear in code, documentation or tests.
>
> 1. Create WM_W with a list of watched cities that can be edited at any time, without restarting, from a terminal menu, a web console or a file.
> 2. Every 4 seconds, query OpenWeather "Current weather data" for each city. Treat as bad weather a temperature below 0 °C, a condition of Rain, Drizzle, Thunderstorm or Snow, or a `rain` block in the response.
> 3. Report bad weather to Central through API_Central (`PUT /api/v1/weather/alerts/{city}`) and cancel the alert when the weather improves (`DELETE`). Reconcile with Central's current alerts on every cycle, so that outages and stale alerts are corrected automatically.
> 4. In Central, place stations located in an alerted city on weather hold: an irrigation in progress ends normally, after which the station is out of service and new requests are denied with `WEATHER_ALERT`. Keep the weather hold separate from an administrator's block, and notify the Engine idempotently.
> 5. Add a `WEATHER_API_TOKEN` scope limited to the weather endpoints, require TLS for any non-local host, validate every input, and audit `WEATHER_ALERT_RAISED` and `WEATHER_ALERT_CANCELLED`.
> 6. Show weather readings and alerts on the Front, and mark the stations on hold.
> 7. Add tests with OpenWeather and API_Central faked, and verify the flow on a live system against the real OpenWeather API.
