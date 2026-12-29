# RelayGate Antigravity Local Sidecar Bridge

`relaygate-agy-bridge.mjs` is the loopback-only HTTP IPC template intended to run inside an authorized Antigravity App Sidecar environment (where `agentapi send-message` is available). It bridges RelayGate Daemon follow-ups to the original Antigravity desktop conversation without creating an ACP copy.

## Security Model

- Binds strictly to `127.0.0.1` (rejects non-loopback peers).
- Requires `Authorization: Bearer <RELAYGATE_AGY_SIDECAR_TOKEN>` verified with `crypto.timingSafeEqual`.
- Requires an explicit comma-separated `RELAYGATE_SIDECAR_ALLOWED_CONVERSATIONS` allowlist (`*` is rejected).
- Invokes `agentapi` via `execFile(bin, ['send-message', conversationId, taggedText])` — never via a shell command string.
- Verifies `response.sendMessage.recipientId === conversationId`.
- Deduplicates in memory by `(conversationId, clientRequestId)`.
- Never modify global `~/.gemini/antigravity` configuration unless you explicitly authorize and configure your own dedicated sidecar entry.

## Environment Variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `RELAYGATE_SIDECAR_PORT` | `18765` | Loopback listening port (`0` for ephemeral port in tests) |
| `RELAYGATE_AGY_SIDECAR_TOKEN` | _(required)_ | Shared Bearer token between Daemon and Sidecar |
| `RELAYGATE_SIDECAR_ALLOWED_CONVERSATIONS` | _(required for sends)_ | Comma-separated allowlist of authorized `conversationId` values |
| `RELAYGATE_AGENTAPI_BIN` | `agentapi` | Binary path (can point to a mock executable in isolated tests) |

## HTTP API

- `GET /health` → `{ ok: true, service: "relaygate-agy-bridge" }`
- `POST /send-message` (`Authorization: Bearer <token>`)
  - Body: `{ conversationId, clientRequestId, text, senderUserId? }`
  - Response: `{ ok: true, recipientId, clientRequestId, receiptId, duplicate }`
