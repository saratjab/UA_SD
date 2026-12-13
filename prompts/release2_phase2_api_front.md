# Release 2, phase 2: API_Central and the public Front

## Prompt

> Implement phase 2 of Release 2: API_Central and the public Front, as defined in the "API_Central" and "Front" sections and Figure 1 of the Release 2 specification. Phases 1a–1c are complete; review the progress summary, then plan this phase before implementing it.
>
> 1. Build API_Central as a REST API under `/api/v1` inside Central's process, sharing its database and reusing the admin API's row builders and command executor. Expose health, summary, stations, operators, ongoing irrigations and events, together with `PUT /stations/{id}/activation` and `DELETE /stations/{id}/key`.
> 2. Record when each Field Operator was last active (`last_seen_at`, `last_seen_ip`) through an idempotent migration. The API shows the time, never the IP.
> 3. Build the Front as a separate Node.js service with no npm dependencies. It serves a dashboard (station registration, activation and key status, operators, errors, weather and alerts) and forwards an allowlist of read-only API paths, adding a read-only token held only on its server.
> 4. Apply least privilege with one token per role (`API_READ_TOKEN`, `CENTRAL_ADMIN_TOKEN` and, in phase 3, `WEATHER_API_TOKEN`), compare tokens in constant time, and refuse to start if two roles share the same token.
> 5. Never expose secrets: omit keys, credentials, salts, verifiers, hashes and IPs from API responses. Send strict security headers (CSP, `nosniff`, `X-Frame-Options: DENY`, `no-referrer`), drop client credentials in the proxy, and require HTTPS behind the Railway proxy.
> 6. Audit every rejected token (`API_UNAUTHORIZED`) and every write (`API_COMMAND`).
> 7. Add API and Front tests, including a scan of every response for secret fields, and verify the complete flow on a live system.
>
> The Central side of the weather alerts belongs to phase 3.
