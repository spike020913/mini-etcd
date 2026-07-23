#!/usr/bin/env bash
# Starts a local mini-etcd cluster (default 5 nodes) in the background.
#
#   ./scripts/start_cluster.sh [N] [extra mini-etcd flags...]
#
# Node i listens on 127.0.0.1:600i (clients) and 127.0.0.1:700i (raft),
# data in ./data/nI, logs in ./logs/nI.log, pid in ./data/nI.pid.
set -euo pipefail
cd "$(dirname "$0")/.."

N="${1:-5}"
shift || true
BIN="./build/mini-etcd"
[ -x "$BIN" ] || { echo "error: $BIN not found — build first (see README)"; exit 1; }

CLUSTER=""
for i in $(seq 1 "$N"); do
  CLUSTER="${CLUSTER:+$CLUSTER,}$i=127.0.0.1:$((6000 + i)):$((7000 + i))"
done

mkdir -p data logs
for i in $(seq 1 "$N"); do
  if [ -f "data/n$i.pid" ] && kill -0 "$(cat "data/n$i.pid")" 2>/dev/null; then
    echo "node $i already running (pid $(cat "data/n$i.pid"))"
    continue
  fi
  "$BIN" --id "$i" --cluster "$CLUSTER" --data-dir "data/n$i" "$@" \
    >>"logs/n$i.log" 2>&1 &
  echo $! > "data/n$i.pid"
  echo "node $i: pid $! client=127.0.0.1:$((6000 + i)) raft=127.0.0.1:$((7000 + i))"
done

ENDPOINTS=$(seq 1 "$N" | sed 's/.*/127.0.0.1:600&/' | paste -sd, -)
echo
echo "cluster up. try:"
echo "  ./build/mini-etcd-cli --endpoints $ENDPOINTS status"
echo "  ./build/mini-etcd-cli --endpoints $ENDPOINTS put hello world"
echo "  ./build/mini-etcd-cli --endpoints $ENDPOINTS get hello"
