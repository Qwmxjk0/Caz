#!/usr/bin/env bash
# Gives Redis and Caz 256 MB each, stores 1 GB in both, and looks at what is left.
# Needs Docker and an image of Caz: docker build -t caz .
set -euo pipefail
sessions=1000000

cleanup() { docker rm -f -v demo-redis demo-caz >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup

cli() {
    local name=$1
    shift
    echo "\$ redis-cli -h $name $*"
    docker run --rm --network "container:demo-$name" redis:8.12.2 redis-cli "$@"
}
fill() {
    docker run --rm --network "container:demo-$1" redislabs/memtier_benchmark:latest -s 127.0.0.1 --hide-histogram \
        -t 4 -c 8 --pipeline=16 --ratio=1:0 --key-pattern=P:P -n allkeys -d 1000 -R \
        --key-prefix=session: --key-minimum=1 --key-maximum=$sessions >/dev/null 2>&1
}

echo "# Two servers, 256 MB of memory each"
echo "\$ redis-server --maxmemory 256mb --maxmemory-policy allkeys-lru"
docker run -d --name demo-redis redis:8.12.2 \
    redis-server --save "" --maxmemory 256mb --maxmemory-policy allkeys-lru >/dev/null
echo "\$ caz --maxmemory 256mb --dir /data"
docker run -d --name demo-caz "${CAZ_IMAGE:-caz}" --maxmemory 256mb --dir /data >/dev/null
sleep 1
echo
echo "# Store 1,000,000 sessions of 1 kB in each: 1 GB"
fill redis
fill caz
for name in redis caz; do
    echo
    echo "# What does $name still have?"
    cli "$name" DBSIZE
    cli "$name" STRLEN session:1
done
