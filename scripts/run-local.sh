#!/usr/bin/env bash
# Run the control plane and two local Envoys without Docker, for environments
# where Docker Compose is unavailable. Mirrors docker-compose.yml: the only
# difference is that the compose service name "control-plane" is rewritten to
# 127.0.0.1 in temporary copies of the envoy configs; nothing else differs.
#
#   bash scripts/run-local.sh
#
# Envoy 1 (trial target edge-proxy-1): ingress :10000, admin :9901
# Envoy 2 (edge-proxy-2, fan-out peer): ingress :10001, admin :9902
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENVOY_BIN="${ENVOY_BIN:-envoy}"
LOG_DIR="${LOG_DIR:-$ROOT/.run}"
mkdir -p "$LOG_DIR"

ENVOY1_PID=""
ENVOY2_PID=""
CP_PID=""

cleanup() {
  local code=$?
  [[ -n "${ENVOY2_PID:-}" ]] && kill "$ENVOY2_PID" 2>/dev/null || true
  [[ -n "${ENVOY1_PID:-}" ]] && kill "$ENVOY1_PID" 2>/dev/null || true
  [[ -n "${CP_PID:-}" ]] && kill "$CP_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  exit "$code"
}
trap cleanup INT TERM EXIT

sed 's/address: control-plane,/address: 127.0.0.1,/' \
  "$ROOT/envoy/envoy.yaml" >"$LOG_DIR/envoy.local.yaml"
sed 's/address: control-plane,/address: 127.0.0.1,/' \
  "$ROOT/envoy/envoy-edge2.yaml" >"$LOG_DIR/envoy-edge2.local.yaml"

cd "$ROOT"
python3 -m app.server >"$LOG_DIR/control-plane.log" 2>&1 &
CP_PID=$!

for _ in $(seq 1 50); do
  if python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=1)" 2>/dev/null; then
    break
  fi
  sleep 0.2
done

"$ENVOY_BIN" -c "$LOG_DIR/envoy.local.yaml" --log-level info \
  --base-id 0 >"$LOG_DIR/envoy.log" 2>&1 &
ENVOY1_PID=$!

"$ENVOY_BIN" -c "$LOG_DIR/envoy-edge2.local.yaml" --log-level info \
  --base-id 1 >"$LOG_DIR/envoy-edge2.log" 2>&1 &
ENVOY2_PID=$!

echo "control plane: http://127.0.0.1:8000  grpc 127.0.0.1:18000"
echo "envoy edge-proxy-1: ingress http://127.0.0.1:10000  admin http://127.0.0.1:9901"
echo "envoy edge-proxy-2: ingress http://127.0.0.1:10001  admin http://127.0.0.1:9902"
echo "logs: $LOG_DIR"
wait
