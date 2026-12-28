#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export DEEPTUTOR_HOME="${DEEPTUTOR_HOME:-$SCRIPT_DIR}"
export DEEPTUTOR_STANDALONE_RUST="${DEEPTUTOR_STANDALONE_RUST:-1}"
export BACKEND_PORT="${BACKEND_PORT:-8001}"
export FRONTEND_PORT="${FRONTEND_PORT:-3000}"
export FRONTEND_HOST="${FRONTEND_HOST:-0.0.0.0}"

BACKEND_BIN="$SCRIPT_DIR/bin/deeptutor-server"
WEB_SERVER="$SCRIPT_DIR/web/server.js"

if [ ! -x "$BACKEND_BIN" ]; then
  echo "[ERROR] Missing executable: $BACKEND_BIN" >&2
  exit 1
fi

if [ -x "$SCRIPT_DIR/runtime/node" ]; then
  NODE_BIN="$SCRIPT_DIR/runtime/node"
elif command -v node >/dev/null 2>&1; then
  NODE_BIN="$(command -v node)"
else
  echo "[ERROR] Node.js runtime not found (neither bundled runtime/node nor system node)." >&2
  exit 1
fi

mkdir -p "$DEEPTUTOR_HOME/data"

BACKEND_PID=""
FRONTEND_PID=""

cleanup() {
  trap - INT TERM EXIT
  echo ""
  echo "Stopping DeepTutor-Ferris..."
  if [ -n "$FRONTEND_PID" ] && kill -0 "$FRONTEND_PID" 2>/dev/null; then
    kill "$FRONTEND_PID" 2>/dev/null || true
    wait "$FRONTEND_PID" 2>/dev/null || true
  fi
  if [ -n "$BACKEND_PID" ] && kill -0 "$BACKEND_PID" 2>/dev/null; then
    kill "$BACKEND_PID" 2>/dev/null || true
    wait "$BACKEND_PID" 2>/dev/null || true
  fi
}
trap cleanup INT TERM EXIT

echo "============================================================"
echo "  DeepTutor-Ferris (Pure Rust Standalone)"
echo "  Data Dir : $DEEPTUTOR_HOME/data"
echo "  Backend  : http://localhost:$BACKEND_PORT"
echo "  Web UI   : http://localhost:$FRONTEND_PORT"
echo "============================================================"

(
  cd "$DEEPTUTOR_HOME"
  PORT="$BACKEND_PORT" "$BACKEND_BIN"
) &
BACKEND_PID=$!

# Wait for backend health check (up to 20s)
READY=0
for _ in $(seq 1 40); do
  if ! kill -0 "$BACKEND_PID" 2>/dev/null; then
    echo "[ERROR] Backend server exited unexpectedly." >&2
    exit 1
  fi
  if command -v curl >/dev/null 2>&1; then
    if curl -fsS "http://127.0.0.1:$BACKEND_PORT/health/live" >/dev/null 2>&1; then
      READY=1
      break
    fi
  else
    READY=1
    sleep 1
    break
  fi
  sleep 0.5
done

if [ "$READY" -ne 1 ]; then
  echo "[WARN] Backend health check timed out; continuing to launch Web UI..."
fi

if [ -f "$WEB_SERVER" ]; then
  (
    cd "$SCRIPT_DIR/web"
    PORT="$FRONTEND_PORT" \
    HOSTNAME="$FRONTEND_HOST" \
    BACKEND_PORT="$BACKEND_PORT" \
    NEXT_PUBLIC_API_BASE="http://localhost:$BACKEND_PORT" \
    "$NODE_BIN" "$WEB_SERVER"
  ) &
  FRONTEND_PID=$!

  if [ "${DEEPTUTOR_OPEN_BROWSER:-1}" = "1" ]; then
    sleep 2
    if command -v open >/dev/null 2>&1; then
      open "http://localhost:$FRONTEND_PORT" >/dev/null 2>&1 || true
    elif command -v xdg-open >/dev/null 2>&1; then
      xdg-open "http://localhost:$FRONTEND_PORT" >/dev/null 2>&1 || true
    fi
  fi

  wait "$FRONTEND_PID"
else
  echo "[INFO] Web bundle not found; running Rust API server only."
  wait "$BACKEND_PID"
fi
