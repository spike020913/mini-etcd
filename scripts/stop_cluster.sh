#!/usr/bin/env bash
# Stops all nodes started by start_cluster.sh. Data dirs are kept; restart
# with start_cluster.sh and the cluster recovers from disk.
set -uo pipefail
cd "$(dirname "$0")/.."

for pidfile in data/n*.pid; do
  [ -f "$pidfile" ] || continue
  pid=$(cat "$pidfile")
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" && echo "stopped $(basename "$pidfile" .pid) (pid $pid)"
  fi
  rm -f "$pidfile"
done
echo "done. (data/ kept; 'rm -rf data logs' for a clean slate)"
