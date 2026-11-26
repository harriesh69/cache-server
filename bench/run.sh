#!/usr/bin/env bash
# Benchmarks this server, real Redis, and the 3-node proxy setup with
# redis-benchmark. Usage: bench/run.sh [path/to/my_redis_server] [path/to/cacheproxy]
set -euo pipefail
SERVER=${1:-./build/my_redis_server}
PROXY=${2:-./proxy/cacheproxy}
N=${N:-200000}
KEYSPACE=100000
for b in "$SERVER" "$PROXY"; do [ -x "$b" ] || { echo "missing binary: $b" >&2; exit 1; }; done
WORKDIR=$(mktemp -d)
PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; rm -rf "$WORKDIR"; }
trap cleanup EXIT

start() { "$@" >/dev/null 2>&1 & PIDS+=($!); sleep 0.5; }

# rps <port> <clients> <pipeline> -> "SET GET" requests/sec
rps() {
  timeout 300 redis-benchmark -p "$1" -t set,get -n "$N" -r "$KEYSPACE" -c "$2" -P "$3" --csv 2>/dev/null |
    awk -F'","' '/"SET"|"GET"/ {gsub(/"/,"",$2); printf "%d ", $2}'
}

echo "cpu: $(nproc) cores, $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | xargs)"
echo "redis: $(redis-server --version | awk '{print $3}')"
echo

start "$SERVER" --port 7401 --save-interval 0 --dump "$WORKDIR/a.db" --capacity 1000000
start redis-server --port 7402 --save "" --appendonly no
start "$SERVER" --port 7411 --workers 1 --save-interval 0 --dump "$WORKDIR/n1.db" --capacity 1000000
start "$SERVER" --port 7412 --workers 1 --save-interval 0 --dump "$WORKDIR/n2.db" --capacity 1000000
start "$SERVER" --port 7413 --workers 1 --save-interval 0 --dump "$WORKDIR/n3.db" --capacity 1000000
start "$PROXY" -listen :7410 -nodes 127.0.0.1:7411,127.0.0.1:7412,127.0.0.1:7413 -metrics ""

printf "%-22s %-22s %-22s %-22s\n" "clients / pipeline" "this server SET GET" "redis SET GET" "proxy+3 nodes SET GET"
for cfg in "1 1" "50 1" "200 1" "1000 1" "50 16"; do
  set -- $cfg
  printf "%-22s %-22s %-22s %-22s\n" "c=$1 P=$2" "$(rps 7401 $1 $2)" "$(rps 7402 $1 $2)" "$(rps 7410 $1 $2)"
done
