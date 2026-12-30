#!/usr/bin/env bash
set -euo pipefail

BASE_DIR="$HOME/ssle-consensus"
ALPINE_IP="${ALPINE_IP:-10.255.255.35}"
MODE="${1:-all}" # all | bft | mtd

echo "=== [1/4] Compiling local Python files ==="
python3 -m py_compile "$BASE_DIR"/*.py "$BASE_DIR"/bft/*.py "$BASE_DIR"/mtd/*.py

deploy_bft() {
  echo "=== [2/4] Deploying & starting BFT nodes (node0..node3) ==="
  for i in 0 1 2 3; do
    incus exec "node$i" -- mkdir -p /opt/consensus/bft
    incus file push "$BASE_DIR/bft/bft_common.py" "node$i/opt/consensus/bft/bft_common.py"
    incus file push "$BASE_DIR/bft/om1_node.py" "node$i/opt/consensus/bft/om1_node.py"
    incus file push "$BASE_DIR/bft/pbft_node.py" "node$i/opt/consensus/bft/pbft_node.py"
    incus exec "node$i" -- pkill -f "pbft_node.py" || true
    incus exec "node$i" -- sh -c "nohup python3 /opt/consensus/bft/pbft_node.py --id $i --view 0 > /tmp/pbft_node.log 2>&1 &"
  done
  sleep 1
}

deploy_mtd() {
  echo "=== [3/4] Deploying & starting MTD variants (node0, node1, mtd-alpine @ $ALPINE_IP) ==="

  # Ensure mtd-alpine has static IP 10.255.255.35 and python3
  if ! incus list mtd-alpine -c 4 --format csv | grep -q "$ALPINE_IP"; then
    incus config device override mtd-alpine eth0 ipv4.address="$ALPINE_IP" 2>/dev/null || \
      incus config device add mtd-alpine eth0 nic network=incusbr0 ipv4.address="$ALPINE_IP"
    incus restart mtd-alpine
    sleep 2
  fi
  incus exec mtd-alpine -- sh -c "command -v python3 >/dev/null 2>&1 || apk add --no-cache python3"

  # Variant A: Python stdlib (http.server) on node0:6001
  incus exec node0 -- mkdir -p /opt/consensus/mtd
  incus file push "$BASE_DIR/mtd/bank_py_stdlib.py" node0/opt/consensus/mtd/bank_py_stdlib.py
  incus exec node0 -- sh -c "pkill -f bank_py_stdlib.py || true; nohup python3 /opt/consensus/mtd/bank_py_stdlib.py --port 6001 --variant py-debian --os debian --lib http.server > /tmp/mtd_py.log 2>&1 &"

  # Variant B: Go (net/http) if go is available, else Python asyncio.streams on node1:6002
  incus exec node1 -- mkdir -p /opt/consensus/mtd
  if command -v go >/dev/null 2>&1; then
    GOOS=linux GOARCH=amd64 go build -o /tmp/bank_go "$BASE_DIR/mtd/bank_go.go"
    incus file push /tmp/bank_go node1/opt/consensus/mtd/bank_go
    incus exec node1 -- sh -c "chmod +x /opt/consensus/mtd/bank_go && pkill -f /opt/consensus/mtd/bank_go || true; nohup /opt/consensus/mtd/bank_go --addr 0.0.0.0:6002 --variant go-debian --os debian --lib net/http > /tmp/mtd_go.log 2>&1 &"
  elif incus exec node1 -- sh -c "command -v go >/dev/null 2>&1"; then
    incus file push "$BASE_DIR/mtd/bank_go.go" node1/opt/consensus/mtd/bank_go.go
    incus exec node1 -- sh -c "go build -o /opt/consensus/mtd/bank_go /opt/consensus/mtd/bank_go.go && pkill -f /opt/consensus/mtd/bank_go || true; nohup /opt/consensus/mtd/bank_go --addr 0.0.0.0:6002 --variant go-debian --os debian --lib net/http > /tmp/mtd_go.log 2>&1 &"
  else
    incus file push "$BASE_DIR/mtd/bank_alt_lib.py" node1/opt/consensus/mtd/bank_alt_lib.py
    incus exec node1 -- sh -c "pkill -f bank_alt_lib.py || true; nohup python3 /opt/consensus/mtd/bank_alt_lib.py --host 0.0.0.0 --port 6002 --variant py-alt-lib --os debian --lib asyncio.streams > /tmp/mtd_node1.log 2>&1 &"
  fi

  # Variant C: Python asyncio.streams on Alpine (mtd-alpine:6003)
  incus exec mtd-alpine -- mkdir -p /opt/consensus/mtd
  incus file push "$BASE_DIR/mtd/bank_alt_lib.py" mtd-alpine/opt/consensus/mtd/bank_alt_lib.py
  incus exec mtd-alpine -- sh -c "pkill -f bank_alt_lib.py || true; nohup python3 /opt/consensus/mtd/bank_alt_lib.py --host 0.0.0.0 --port 6003 --variant py-alpine --os alpine-3.24 --lib asyncio.streams > /tmp/mtd_alpine.log 2>&1 &"

  sleep 1
}

echo "=== [4/4] Running test suites (mode=$MODE) ==="
case "$MODE" in
  bft)
    deploy_bft
    python3 "$BASE_DIR/bft/run_bft_tests.py"
    ;;
  mtd)
    deploy_mtd
    python3 "$BASE_DIR/mtd/run_mtd_tests.py" --go-url "http://10.255.255.31:6002" --alpine-url "http://${ALPINE_IP}:6003"
    ;;
  all)
    deploy_bft
    python3 "$BASE_DIR/bft/run_bft_tests.py"
    deploy_mtd
    python3 "$BASE_DIR/mtd/run_mtd_tests.py" --go-url "http://10.255.255.31:6002" --alpine-url "http://${ALPINE_IP}:6003"
    ;;
  *)
    echo "Usage: $0 [all|bft|mtd]"
    exit 1
    ;;
esac

echo "=== ALL REQUESTED DEPLOYMENTS & TESTS PASSED ==="
