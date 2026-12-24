#!/usr/bin/env bash
# Caz in containers with little memory, as in a pod: load more than fits, mix
# reads and writes, kill it, start it again and count the keys. Takes about a
# minute.
#
#   docker build -t caz:dev . && bench/pod.sh
set -euo pipefail
trap 'docker ps -aq --filter "name=^caz-podtest-" | xargs docker rm -f -v >/dev/null 2>&1' EXIT

one() {
    local limit=$1 keys=$2 name=caz-podtest-$1 since load
    ready() { until docker logs --since "$1" "$name" 2>&1 | grep -q "^caz 0"; do sleep 0.1; done; }
    count() { docker run --rm --network "container:$name" redis:8.12.2 redis-cli DBSIZE; }
    load=(docker run --rm --network "container:$name" redislabs/memtier_benchmark:latest -s 127.0.0.1 --hide-histogram
        --key-prefix= -d 1000 --key-minimum=1 --key-maximum="$keys" -t 4 -c 10)
    docker run -d --name "$name" --cpus 4 --memory "$limit" --memory-swap "$limit" --read-only -v /data \
        caz:dev --dir /data --persist --threads 4 >/dev/null
    ready 1h
    "${load[@]}" --pipeline=4 --ratio=1:0 --key-pattern=P:P -n allkeys >/dev/null 2>&1
    "${load[@]}" --ratio=1:1 --key-pattern=R:R --test-time=4 >/dev/null 2>&1
    before=$(count)
    docker kill "$name" >/dev/null
    since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    killed=$(docker inspect -f '{{.State.OOMKilled}}' "$name")
    docker start "$name" >/dev/null
    ready "$since"
    after=$(count)
    "${load[@]}" --ratio=1:4 --key-pattern=R:R --test-time=4 >/dev/null 2>&1
    echo "$limit: $keys keys written, $before before the kill, $after after; killed for memory: $killed," \
        "$(docker inspect -f '{{.State.OOMKilled}}' "$name"); $(docker logs --since "$since" "$name" 2>&1 | grep loaded)"
    [ "$before" = "$keys" ] && [ "$after" = "$keys" ] && [ "$(docker inspect -f '{{.State.Running}}' "$name")" = true ]
}
one 128m 300000 & a=$!
one 256m 1000000 & b=$!
wait $a && wait $b
one 1280m 3000000
