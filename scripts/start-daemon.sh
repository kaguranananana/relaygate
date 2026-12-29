#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
JAR="$ROOT_DIR/relaygate-daemon/target/relaygate-daemon-0.1.0-SNAPSHOT.jar"
CLOUD_ENV_FILE="${RELAYGATE_CLOUD_ENV:-$HOME/.relaygate/cloud.env}"

# Auto-load saved local cloud config (~/.relaygate/cloud.env) without overriding caller env vars.
if [ -f "$CLOUD_ENV_FILE" ]; then
  while IFS='=' read -r k v; do
    [ -z "$k" ] && continue
    case "$k" in \#*) continue ;; esac
    k="$(printf '%s' "$k" | tr -d ' \t\r')"
    v="$(printf '%s' "$v" | sed -e 's/\r$//' -e 's/^"//' -e 's/"$//' -e "s/^'//" -e "s/'$//")"
    eval "cur_val=\${$k:-}"
    if [ -z "$cur_val" ] && [ -n "$v" ]; then
      export "$k=$v"
    fi
  done < "$CLOUD_ENV_FILE"
fi

# Auto-attach local Antigravity sidecar token if present and not explicitly overridden.
if [ -z "${RELAYGATE_AGY_SIDECAR_TOKEN:-}" ] && [ -f "$HOME/.relaygate/sidecar.token" ]; then
  export RELAYGATE_AGY_SIDECAR_TOKEN="$(tr -d '\r\n' < "$HOME/.relaygate/sidecar.token")"
  export RELAYGATE_AGY_SIDECAR_URL="${RELAYGATE_AGY_SIDECAR_URL:-http://127.0.0.1:18765}"
fi

if [ ! -f "$JAR" ]; then
  echo "Building relaygate-daemon..."
  (cd "$ROOT_DIR" && mvn -q -DskipTests package)
fi

if [ -n "${RELAYGATE_SERVER:-}" ]; then
  SERVER="${RELAYGATE_SERVER%/}"
  case "$SERVER" in
    https://*) WS_DERIVED="wss://${SERVER#https://}/ws" ;;
    http://*)  WS_DERIVED="ws://${SERVER#http://}/ws" ;;
    *)         WS_DERIVED="ws://${SERVER}/ws" ;;
  esac
  export RELAYGATE_CONTROL_URL="${RELAYGATE_CONTROL_URL:-$SERVER}"
  export RELAYGATE_WS_URL="${RELAYGATE_WS_URL:-$WS_DERIVED}"
else
  export RELAYGATE_CONTROL_URL="${RELAYGATE_CONTROL_URL:-http://localhost:8081}"
  export RELAYGATE_WS_URL="${RELAYGATE_WS_URL:-ws://localhost:8090/ws}"
fi

export RELAYGATE_USER_ID="${RELAYGATE_USER_ID:-$(whoami)}"
export RELAYGATE_NODE_ID="${RELAYGATE_NODE_ID:-mac-01}"
export RELAYGATE_DEVICE_NAME="${RELAYGATE_DEVICE_NAME:-$(scutil --get ComputerName 2>/dev/null || hostname)}"
export RELAYGATE_WORKDIR="${RELAYGATE_WORKDIR:-$PWD}"
export RELAYGATE_AUTHORIZED_ROOTS="${RELAYGATE_AUTHORIZED_ROOTS:-$RELAYGATE_WORKDIR}"
export RELAYGATE_CODEX_SANDBOX="${RELAYGATE_CODEX_SANDBOX:-workspace-write}"

if [ -z "${RELAYGATE_PASSCODE:-}" ] && [ -z "${RELAYGATE_AUTH_TOKEN:-}" ]; then
  echo "Usage: RELAYGATE_SERVER=http://<host>:8080 RELAYGATE_PASSCODE=<passcode> [RELAYGATE_AUTHORIZED_ROOTS=/path/to/projects] $0" >&2
  exit 1
fi

exec java -jar "$JAR"
