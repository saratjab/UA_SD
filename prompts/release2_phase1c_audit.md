# Release 2, phase 1c: structured audit log in WM_Central

## Prompt

> Implement phase 1c of Release 2: a structured audit log in WM_Central, as defined in the "Audit Log" section of the Release 2 specification. Phases 1a (WM_Registry, PKI/TLS, challenge-response) and 1b (per-station AES keys) are already in place.
>
> 1. Record every relevant event with its date and time, who performed it and from where (station IP, operator IP), the action (successful and failed authentications, incidents such as leaks, station status changes, blocks, errors) and its parameters.
> 2. Store the entries in an `audit_log` table in Central's SQLite database with the fields `ts`, `category`, `action`, `outcome`, `actor_type`, `actor_id`, `source_ip`, `ws_id` and `details`, and optionally mirror them to a JSON-lines file (`AUDIT_LOG_PATH`).
> 3. Make the log tamper-evident: append-only (triggers refuse `UPDATE` and `DELETE`) and hash-chained (`SHA-256(prev_hash | row)`), with a verification routine that identifies the first altered entry.
> 4. Capture the origin of Kafka clients by having Field Operators and Engines report their IP in their messages, and take the client IP from `X-Forwarded-For` behind the HTTPS proxy.
> 5. Lock a station ID for 5 minutes after 5 failed authentications within 5 minutes, and raise an `AUTH_LOCKOUT` alert. Lock by station ID rather than by IP, because all stations reach Railway through the same TCP proxy.
> 6. Hook the log into the socket server, WM_Registry, key management, the admin API, Central's terminal menu and the Kafka flows. Expose it through `GET /v1/audit` (with filters), `GET /v1/audit/verify`, the admin panel and Central's terminal menu.
> 7. Ensure that writing an audit entry never breaks the operation being audited. Add tests for the required fields, tamper detection, append-only behaviour, lockout and each hook.
