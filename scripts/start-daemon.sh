#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
JAR="$ROOT_DIR/relaygate-daemon/target/relaygate-daemon-0.1.0-SNAPSHOT.jar"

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
export RELAYGATE_WORKDIR="${RELAYGATE_WORKDIR:-$HOME}"

if [ -z "${RELAYGATE_PASSCODE:-}" ] && [ -z "${RELAYGATE_AUTH_TOKEN:-}" ]; then
  echo "Usage: RELAYGATE_SERVER=http://<host>:8080 RELAYGATE_PASSCODE=<passcode> $0" >&2
  exit 1
fi

exec java -jar "$JAR"
