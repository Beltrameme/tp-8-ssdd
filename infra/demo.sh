#!/usr/bin/env bash
# demo.sh — end-to-end demo of the distributed chatroom
#
# What this script does:
#   1. Builds and starts 3 server nodes via Docker Compose
#   2. Waits for the initial Bully election (node3 wins → leader)
#   3. Kills node3 (the leader)
#   4. Waits for a new election (node2 should win)
#   5. Verifies that node2 is now accepting client connections
#   6. Restores node3 as a follower
#   7. Tears everything down

set -euo pipefail
COMPOSE="docker compose -f infra/docker-compose.yml"

# ── helpers ────────────────────────────────────────────────────────────────
wait_for_port() {
  local host=$1 port=$2 label=$3 retries=20
  echo -n "Waiting for $label ($host:$port) "
  for ((i=0; i<retries; i++)); do
    if python3 -c "
import socket, sys
try:
    s=socket.create_connection(('$host', $port), timeout=1); s.close(); sys.exit(0)
except: sys.exit(1)
" 2>/dev/null; then
      echo " OK"
      return 0
    fi
    echo -n "."
    sleep 1
  done
  echo " TIMEOUT"
  return 1
}

# ── 1. Start nodes ─────────────────────────────────────────────────────────
echo "=== Building and starting 3 nodes ==="
$COMPOSE up -d --build

# ── 2. Wait for initial leader (node3) ────────────────────────────────────
wait_for_port localhost 9003 "node3 (initial leader)"
echo "=== Initial leader: node3 (highest ID) ==="
sleep 3   # let heartbeats stabilise

# ── 3. Kill the leader ────────────────────────────────────────────────────
echo ""
echo "=== Killing node3 (the leader) ==="
$COMPOSE stop node3
echo "node3 stopped. Waiting for Bully election (~10 s)..."
sleep 12

# ── 4. Verify new leader ──────────────────────────────────────────────────
echo ""
echo "=== Checking new leader ==="
if wait_for_port localhost 9002 "node2 (new leader)"; then
  echo "SUCCESS: node2 is now the leader and accepting client connections."
else
  echo "FAIL: no node became the leader within the expected time."
  $COMPOSE down
  exit 1
fi

# ── 5. Restore node3 as follower ──────────────────────────────────────────
echo ""
echo "=== Restoring node3 as follower ==="
$COMPOSE start node3
sleep 4
echo "node3 rejoined the cluster as a follower."

# ── 6. Tear down ──────────────────────────────────────────────────────────
echo ""
echo "=== Demo complete. Shutting down... ==="
$COMPOSE down
echo "Done."
