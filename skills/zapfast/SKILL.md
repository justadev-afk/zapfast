---
name: zapfast
description: Interact with WhatsApp through ZapFast's opt-in local REST API (127.0.0.1). Use when the user asks to read, search, list, monitor, react to, mark read/unread, or send WhatsApp messages/chats/files via ZapFast, check WhatsApp unreads, or open ZapFast Swagger docs.
---

# ZapFast Local REST API Skill

Control a locally running **ZapFast** desktop app over its opt-in loopback-only REST API (`http://127.0.0.1:<port>`, default port `17845`).

> **Opt-in & authentication:** The local REST API is disabled by default. When enabled in **ZapFast → Settings → Local API → Enable local REST API**, ZapFast automatically generates a random 256-bit Bearer API key required on all `/api/v1/*` routes. Swagger UI is at `http://127.0.0.1:<port>/docs` and OpenAPI 3.0.3 at `/openapi.json`.

## 1. Authenticate & Verify (`.env` + Retry Loop)

Credentials are stored in a dedicated user-only `.env` file (`chmod 600`):
`${XDG_CONFIG_HOME:-$HOME/.config}/zapfast-skill/.env`

**Never read ZapFast's internal `settings.json` to extract the API key** — always obtain the key from the user and store it in the skill's `.env` file.

### Step A — Load `.env` (if present)

```bash
ENV_FILE="${XDG_CONFIG_HOME:-$HOME/.config}/zapfast-skill/.env"
if [ -f "$ENV_FILE" ]; then
  set -a
  . "$ENV_FILE"
  set +a
fi
ZAPFAST_API_URL="${ZAPFAST_API_URL:-http://127.0.0.1:17845}"
```

### Step B — Check Server Health

```bash
curl -fsS "${ZAPFAST_API_URL}/health"
```

If `/health` fails to connect:
- Tell the user to open **ZapFast → Settings → Local API** and enable **Enable local REST API** (or tell you if they changed the port from `17845`).

### Step C — Verify the API Key (Ask & Save Until It Returns `200`)

If `ZAPFAST_API_KEY` is missing, OR if the verification call below does not return `200`:

```bash
HTTP_CODE=$(curl -sS -o /tmp/zapfast_status.json -w "%{http_code}" \
  -H "Authorization: Bearer ${ZAPFAST_API_KEY:-}" \
  "${ZAPFAST_API_URL}/api/v1/status")
echo "HTTP_CODE=$HTTP_CODE"
cat /tmp/zapfast_status.json
```

Handle the result strictly in a loop:

1. **`HTTP_CODE == 200`**: Auth succeeded. Proceed with the user's WhatsApp request.
2. **`HTTP_CODE == 423`**: ZapFast is behind App Lock. Ask the user to unlock ZapFast, then re-run the check.
3. **`HTTP_CODE == 401` (or `ZAPFAST_API_KEY` was empty)**:
   - Tell the user authentication failed (`401 Unauthorized`) or no API key is saved yet.
   - Ask the user to open **ZapFast → Settings → Local API**, click **Copy** next to **API key (Bearer)**, and paste it here (plus custom port if not `17845`).
   - Once the user provides the key, save it safely to `.env` with `0600` permissions:
     ```bash
     mkdir -p "$(dirname "$ENV_FILE")"
     umask 077
     cat > "$ENV_FILE" <<EOF
     ZAPFAST_API_URL=${ZAPFAST_API_URL}
     ZAPFAST_API_KEY=${NEW_KEY}
     EOF
     chmod 600 "$ENV_FILE"
     ```
   - **Immediately re-test `GET /api/v1/status`** with the saved key. If it still returns `401` (or fails), inform the user and ask for the key again until `GET /api/v1/status` returns `200`.

Never print or echo `ZAPFAST_API_KEY` back in full in responses or logs.

## 2. Safety Rules

- **Confirm before sending:** Unless the user explicitly asked to send a specific message, file, or reaction to a specific recipient right now, always show the resolved recipient (`name` + `jid`) and content and ask for confirmation before calling any `POST` send endpoint.
- **Resolve JIDs first:** Never guess a JID. Search via `GET /api/v1/chats?query=<name>` or `GET /api/v1/contacts?query=<name>` first and verify the exact `id` (e.g. `15551234567@s.whatsapp.net` for a direct chat or `120363000000000000@g.us` for a group).
- **Locked chats:** Locked chats are never exposed through the API (`403 Forbidden`).

## 3. Endpoints Reference

All `/api/v1/*` endpoints require `-H "Authorization: Bearer ${ZAPFAST_API_KEY}"` and accept an optional `account` query parameter (or JSON field on `POST`) to target a specific linked WhatsApp account; when omitted, the currently active account is used.

### System & Accounts

- `GET /health` — Health check (`ok`, `version`, `locked`, `port`) — no auth required
- `GET /docs` (or `/swagger`) — Interactive Swagger UI
- `GET /openapi.json` — OpenAPI 3.0.3 schema
- `GET /api/v1/status` — Auth check, app version, active account, and all accounts' connection/unread status
- `GET /api/v1/accounts` — List linked accounts

```bash
curl -fsS -H "Authorization: Bearer ${ZAPFAST_API_KEY}" \
  "${ZAPFAST_API_URL}/api/v1/status" | jq .
```

### List & Inspect Chats / Contacts

- `GET /api/v1/chats` — Query params: `query`, `unread_only=true`, `archived=exclude|include|only`, `kind=direct|group|broadcast`, `limit` (default `50`, max `500`), `offset`, `account`
- `GET /api/v1/chats/{jid}` — Chat details including `participants` and `description`
- `GET /api/v1/contacts` — Query params: `query`, `limit`, `account`

```bash
# List unread chats
curl -fsS -H "Authorization: Bearer ${ZAPFAST_API_KEY}" \
  "${ZAPFAST_API_URL}/api/v1/chats?unread_only=true" \
  | jq '.chats[] | {id, name, unread, last: .last.summary}'

# Find a chat by name
curl -fsS -H "Authorization: Bearer ${ZAPFAST_API_KEY}" \
  --get --data-urlencode "query=Alex" "${ZAPFAST_API_URL}/api/v1/chats" \
  | jq '.chats[] | {id, name, kind}'
```

### Read, Poll & Search Messages

- `GET /api/v1/chats/{jid}/messages` — Messages in ascending order. Query params: `limit` (default `50`, max `200`), `before_timestamp`, `before_id`, `after_timestamp`, `account`
- `GET /api/v1/messages/recent` — Newest messages across all unlocked chats. Query params: `since` (Unix seconds), `incoming_only=true`, `limit`, `account`
- `GET /api/v1/messages/search` — Full-text search. Query params: `q` (required), `chat` (optional JID), `limit`, `account`

```bash
# Last 20 messages in a chat
curl -fsS -H "Authorization: Bearer ${ZAPFAST_API_KEY}" \
  "${ZAPFAST_API_URL}/api/v1/chats/15551234567@s.whatsapp.net/messages?limit=20" \
  | jq '.messages[] | {id, timestamp, from_me, sender_name, kind, text, summary}'

# Recent incoming messages from the last hour
SINCE=$(( $(date +%s) - 3600 ))
curl -fsS -H "Authorization: Bearer ${ZAPFAST_API_KEY}" \
  "${ZAPFAST_API_URL}/api/v1/messages/recent?since=${SINCE}&incoming_only=true&limit=30" | jq .

# Search messages across all chats
curl -fsS -H "Authorization: Bearer ${ZAPFAST_API_KEY}" \
  --get --data-urlencode "q=invoice" "${ZAPFAST_API_URL}/api/v1/messages/search" | jq .
```

### Real-Time Incoming Stream (SSE)

- `GET /api/v1/events` — `text/event-stream` emitting `incoming_message`, `message_updated`, `chat_updated`, and `link_status`. Optional query params: `account`, `chat`, `token` (for `EventSource` clients that cannot set headers).

```bash
# Watch live incoming events for up to 30 seconds
curl -N -m 30 -H "Authorization: Bearer ${ZAPFAST_API_KEY}" \
  "${ZAPFAST_API_URL}/api/v1/events"
```

### Send Messages, Files, Reactions & Read State

- `POST /api/v1/chats/{jid}/messages` — Body: `{"text": "...", "reply_to": "optional_msg_id", "mentions": [], "account": "optional"}` → `201 Created` with `{id, chat, timestamp, status}`
- `POST /api/v1/chats/{jid}/files` — Body: `{"paths": ["/abs/path/file.png"], "caption": "optional", "as_document": false, "reply_to": "optional", "account": "optional"}` → `202 Accepted`
- `POST /api/v1/chats/{jid}/react` — Body: `{"message_id": "...", "emoji": "👍", "account": "optional"}` (empty `emoji` removes reaction)
- `POST /api/v1/chats/{jid}/read` — Body (optional): `{"receipts": true, "account": "optional"}`
- `POST /api/v1/chats/{jid}/unread` — Body (optional): `{"account": "optional"}`

```bash
# Send a text message
curl -fsS -X POST \
  -H "Authorization: Bearer ${ZAPFAST_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"text":"Hello!"}' \
  "${ZAPFAST_API_URL}/api/v1/chats/15551234567@s.whatsapp.net/messages" | jq .

# Mark chat as read
curl -fsS -X POST \
  -H "Authorization: Bearer ${ZAPFAST_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{}' \
  "${ZAPFAST_API_URL}/api/v1/chats/15551234567@s.whatsapp.net/read" | jq .
```
