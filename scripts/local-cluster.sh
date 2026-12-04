#!/usr/bin/env bash
# Run a local 3-node raftkv cluster.
#
#   scripts/local-cluster.sh start   # build and start nodes 1-3 in the background
#   scripts/local-cluster.sh stop    # stop them
#   scripts/local-cluster.sh kill N  # kill node N (simulate a crash)
#   scripts/local-cluster.sh run N   # (re)start node N
#   scripts/local-cluster.sh clean   # stop and delete all data
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RUN="$ROOT/.cluster"
PEERS="1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"

start_node() {
  local id=$1
  mkdir -p "$RUN/data/$id" "$RUN/logs"
  "$ROOT/bin/raftkv" -id "$id" -peers "$PEERS" -data "$RUN/data/$id" -http ":900$id" \
    >"$RUN/logs/$id.log" 2>&1 &
  echo $! >"$RUN/$id.pid"
  echo "node $id: pid $(cat "$RUN/$id.pid"), grpc 127.0.0.1:700$id, http :900$id"
}

stop_node() {
  local id=$1 sig=${2:-TERM}
  if [[ -f "$RUN/$id.pid" ]]; then
    kill "-$sig" "$(cat "$RUN/$id.pid")" 2>/dev/null || true
    rm -f "$RUN/$id.pid"
  fi
}

case "${1:-}" in
  start)
    (cd "$ROOT" && go build -o bin/ ./cmd/...)
    for id in 1 2 3; do start_node "$id"; done
    echo "export RAFTKV_PEERS=$PEERS"
    ;;
  stop)  for id in 1 2 3; do stop_node "$id"; done ;;
  kill)  stop_node "$2" KILL; echo "node $2 killed" ;;
  run)   start_node "$2" ;;
  clean) for id in 1 2 3; do stop_node "$id"; done; rm -rf "$RUN" ;;
  *) sed -n '2,9p' "$0"; exit 2 ;;
esac
