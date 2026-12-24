#!/usr/bin/env bash
# What it costs to survive a restart: Caz with and without --persist, next to
# Redis with its append-only file, all syncing once a second. 1 million keys,
# 64-byte values, 120 connections, 4 CPUs each. Takes about 80 seconds.
#
#   docker build -t caz:dev . && bench/persist.sh
set -euo pipefail
redis=redis:8.12.2
names=(caz-persist-a caz-persist-b caz-persist-c caz-persist-d)
trap 'docker rm -f -v "${names[@]}" >/dev/null 2>&1' EXIT

start() { docker run -d --name "$1" --cpuset-cpus 0-3 -v /data "${@:2}" >/dev/null; }
same=(--network "container:${names[0]}")
start "${names[0]}" caz:dev --threads 4 --port 7000
start "${names[1]}" "${same[@]}" caz:dev --threads 4 --port 7001 --persist --dir /data
aof=(--save "" --appendonly yes --appendfsync everysec)
start "${names[2]}" "${same[@]}" "$redis" redis-server --port 7002 "${aof[@]}"
start "${names[3]}" "${same[@]}" "$redis" redis-server --port 7003 "${aof[@]}" --io-threads 4
sleep 1

echo "server, test, thousand ops/s, p50 ms, p99 ms"
docker run --rm "${same[@]}" --cpuset-cpus 4-9 --entrypoint sh redislabs/memtier_benchmark:latest -c '
m() {
    port=$1; what=$2; shift 2
    memtier_benchmark -s 127.0.0.1 -p $port -t 6 -c 20 -d 64 --key-maximum=1000000 --test-time=2 --hide-histogram "$@" 2>/dev/null |
        awk -v what="$what" "/^Totals/{printf \"%s, %d, %s, %s\n\", what, \$2/1000, \$6, \$7}"
}
for round in 1 2 3; do
    for v in "7000 Caz" "7001 Caz --persist" "7002 Redis AOF" "7003 Redis AOF 4 I/O threads"; do
        port=${v%% *}; name=${v#* }
        m $port "$name, SET" --ratio=1:0
        m $port "$name, SET pipeline 16" --ratio=1:0 --pipeline=16
        m $port "$name, 90% GET" --ratio=1:9
    done
done' | sort
