#!/usr/bin/env bash
set -euo pipefail

export DEEPTUTOR_HOME="${DEEPTUTOR_HOME:-/app}"
export DEEPTUTOR_STANDALONE_RUST="${DEEPTUTOR_STANDALONE_RUST:-1}"
export DEEPTUTOR_BIND_HOST="${DEEPTUTOR_BIND_HOST:-0.0.0.0}"
export BACKEND_PORT="${BACKEND_PORT:-8001}"
export FRONTEND_PORT="${FRONTEND_PORT:-3000}"
export FRONTEND_HOST="${FRONTEND_HOST:-0.0.0.0}"

mkdir -p "$DEEPTUTOR_HOME/data"

BACKEND_PID=""
FRONTEND_PID=""

cleanup() {
  trap - INT TERM EXIT
  echo "[entrypoint] Shutting down DeepTutor-Ferris..."
  if [ -n "$FRONTEND_PID" ] && kill -0 "$FRONTEND_PID" 2>/dev/null; then
    kill -TERM "$FRONTEND_PID" 2>/dev/null || true
    wait "$FRONTEND_PID" 2>/dev/null || true
  fi
  if [ -n "$BACKEND_PID" ] && kill -0 "$BACKEND_PID" 2>/dev/null; then
    kill -TERM "$BACKEND_PID" 2>/dev/null || true
    wait "$BACKEND_PID" 2>/dev/null || true
  fi
}
trap cleanup INT TERM EXIT

echo "============================================================"
echo "  DeepTutor-Ferris (Docker Pure-Rust Standalone)"
echo "  Data Dir : $DEEPTUTOR_HOME/data"
echo "  Backend  : http://0.0.0.0:$BACKEND_PORT"
echo "  Web UI   : http://0.0.0.0:$FRONTEND_PORT"
echo "============================================================"

# 1. Start pure-Rust backend server
(
  cd "$DEEPTUTOR_HOME"
  PORT="$BACKEND_PORT" exec /app/bin/deeptutor-server
) &
BACKEND_PID=$!

# 2. Wait for Rust backend health check (up to 30s)
READY=0
for _ in $(seq 1 60); do
  if ! kill -0 "$BACKEND_PID" 2>/dev/null; then
    echo "[entrypoint] ERROR: Rust backend exited unexpectedly during startup." >&2
    exit 1
  fi
  if curl -fsS "http://127.0.0.1:${BACKEND_PORT}/health/live" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.5
done

if [ "$READY" -ne 1 ]; then
  echo "[entrypoint] WARN: Backend health check timed out after 30s; continuing..." >&2
fi

# 3. Start prebuilt Next.js standalone Web UI
(
  cd /app/web
  PORT="$FRONTEND_PORT" \
  HOSTNAME="$FRONTEND_HOST" \
  BACKEND_PORT="$BACKEND_PORT" \
  DEEPTUTOR_API_BASE_URL="http://127.0.0.1:${BACKEND_PORT}" \
  DEEPTUTOR_HOME="$DEEPTUTOR_HOME" \
  NODE_ENV="production" \
  exec node /app/web/server.js
) &
FRONTEND_PID=$!

# Monitor both services: if either exits, terminate the container cleanly.
set +e
wait -n "$BACKEND_PID" "$FRONTEND_PID"
EXIT_CODE=$?
set -e

echo "[entrypoint] A core process exited with status $EXIT_CODE; stopping container..."
cleanup
exit "$EXIT_CODE"
