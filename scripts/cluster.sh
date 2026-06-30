#!/usr/bin/env bash
# Brings up a chain of N nodes on localhost. Each node knows the previous one
# (peer exchange fills in the rest).
# Usage: scripts/cluster.sh [N] [DIFFICULTY] [MAX_OUT] [MAX_IN]   (defaults: 3 4 0 0; 0 = unbounded)
set -euo pipefail

N="${1:-3}"
DIFF="${2:-4}"
MAXOUT="${3:-0}"
MAXIN="${4:-0}"
BASE_TCP=9001
BASE_HTTP=10001
NET="pow-gossip-go"

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"
mkdir -p bin logs

echo "building..."
go build -o bin/node ./cmd/node

pids=()
cleaned=0
cleanup() {
  (( cleaned )) && return   # EXIT trap may fire after a signal; run once
  cleaned=1
  echo
  echo "stopping cluster..."
  if (( ${#pids[@]} )); then
    for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
    for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  fi
}
# Explicit INT/TERM handlers exit (which fires the EXIT trap); the `cleaned` guard above keeps
# cleanup to a single run. Relying on EXIT alone for SIGINT is not portable across bash versions.
trap 'cleanup; exit 130' INT TERM
trap cleanup EXIT

# wait_ready polls HTTP /peers. The node binds its TCP gossip listener before HTTP, so once
# HTTP answers the TCP port is already accepting and the next node can safely dial it.
wait_ready() {
  local http="$1" tries=100
  while (( tries-- > 0 )); do
    if curl -sf "localhost:$http/peers" >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  echo "node http $http not ready in time" >&2
  return 1
}

for (( i=1; i<=N; i++ )); do
  tcp=$(( BASE_TCP + i - 1 ))
  http=$(( BASE_HTTP + i - 1 ))
  peers=""
  (( i > 1 )) && peers="127.0.0.1:$(( BASE_TCP + i - 2 ))"

  args=(-port "$tcp" -http "$http" -difficulty "$DIFF" -max-out "$MAXOUT" -max-in "$MAXIN" -network "$NET")
  [[ -n "$peers" ]] && args+=(-peers "$peers")

  bin/node "${args[@]}" >"logs/node$i.log" 2>&1 &
  pids+=($!)
  # Wait until the node is up before starting the next one (which dials this port).
  wait_ready "$http"
  printf 'node%-2d tcp=%-5d http=%-5d peers=%-16s log=logs/node%d.log\n' \
    "$i" "$tcp" "$http" "${peers:-<none>}" "$i"
done

last_http=$(( BASE_HTTP + N - 1 ))
echo
echo "cluster up ($N nodes, difficulty=$DIFF). try:"
echo "  curl -X POST localhost:$BASE_HTTP/broadcast -d '{\"text\":\"go\"}'"
echo "  curl localhost:$last_http/mempool"
echo "  curl localhost:$last_http/peers"
echo
echo "Ctrl-C to stop all nodes."
wait
