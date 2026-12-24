#!/usr/bin/env bash
# Checks a Docker image: it runs, answers, and keeps its data when it is killed.
# Usage: image.sh <image>
set -euo pipefail
image=$1
name=caz-image-test-$$
trap 'docker rm -f -v "$name" >/dev/null 2>&1' EXIT

cli() { docker run --rm --network "container:$name" redis:8.12.2 redis-cli "$@"; }
is() { [ "$1" = "$2" ] || { echo "got '$1' instead of '$2'" >&2; docker logs "$name" >&2; exit 1; }; }
ready() {
    for _ in {1..50}; do
        [ "$(cli ping 2>/dev/null)" = PONG ] && return
        sleep 0.2
    done
    is "no answer" PONG
}

docker run -d --name "$name" --read-only -v /data "$image" --maxmemory 64mb --dir /data --persist >/dev/null
ready
is "$(cli set hello world EX 600)" OK
is "$(cli get hello)" world
docker kill "$name" >/dev/null
docker start "$name" >/dev/null
ready
is "$(cli get hello)" world
[ "$(cli ttl hello)" -gt 0 ] || is "no expiry" "an expiry"
echo "ok: $image ($(docker image inspect -f '{{.Architecture}}' "$image"))"
