# Release 2, phase 1b: per-station encryption of the Central ↔ station channel

## Prompt

> Implement phase 1b of Release 2: encryption of the channel between WM_Central and each watering station. Phase 1a (WM_Registry, PKI/TLS and challenge-response authentication) is already in place.
>
> 1. Issue a unique 256-bit symmetric key per station when it first authenticates, and deliver it in `AUTH_OK` over the TLS socket. The Monitor keeps the key in memory and hands it to its Engine over the health-check link.
> 2. Encrypt the Kafka messages between Central and the Engine (`wm.ws.commands`, `wm.ws.events` and the station's local-menu messages) with AES-256-GCM (`cryptography` package), using a random 96-bit nonce per message and associated data that binds the topic, station ID and key version. Field Operator traffic remains in plaintext.
> 3. Reject and log plaintext, tampered and old-key station messages. Seal messages at send time, so that queued outbox messages never leave with a revoked key.
> 4. Add a "restore keys" action to Central (terminal menu, admin API and panel) that revokes the station's key and closes its Monitor connection. Reconnections are refused with `keys_revoked`; only an explicit re-authentication from the Monitor obtains the next key version.
> 5. Enable encryption by default (`WM_ENCRYPT_STATION_MESSAGES=true`), keep Kafka SASL_SSL as an additional layer, and show the key state on the Monitor console and on the station cards.
> 6. Cover the change with tests on real wire bytes: tampering, replay, revocation, outbox behaviour and the end-to-end key handover.
