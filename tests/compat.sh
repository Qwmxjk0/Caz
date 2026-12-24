#!/usr/bin/env bash
# Compares Caz with a real Redis, with all data in RAM and with most of it on
# SSD, both at once; then lets several processes race for the same keys on each,
# and on Redis as a check of the test itself; then kills and restarts Caz over
# and over. Needs Docker, Python 3 and Cargo. Usage: compat.sh [seconds]
set -euo pipefail
cd "$(dirname "$0")/.."
seconds=${1:-30}
redis=redis:8.12.2
dir=$(mktemp -d)
pids=()

cleanup() {
    [ ${#pids[@]} -eq 0 ] || kill "${pids[@]}" 2>/dev/null || true
    docker rm -f -v caz-compat-1 caz-compat-2 >/dev/null 2>&1 || true
    rm -rf "$dir"
}
trap cleanup EXIT

cargo build --release --locked
for i in 1 2; do
    docker run -d --name "caz-compat-$i" -p "127.0.0.1:717$i:6379" "$redis" redis-server --save "" >/dev/null
done
target/release/caz --port 7181 --threads 4 & pids+=($!)
target/release/caz --port 7182 --threads 4 --maxmemory 64mb --dir "$dir" --persist & pids+=($!)
for port in 7171 7172 7181 7182; do
    for try in {1..50}; do
        # A Docker port can accept before the server behind it does: ask it.
        exec 3<>"/dev/tcp/127.0.0.1/$port" && printf 'PING\r\n' >&3 && read -r -t 2 -u 3 pong && [[ $pong == +PONG* ]] && break
        [ "$try" -lt 50 ] || { echo "nothing answers on port $port" >&2; exit 1; }
        sleep 0.2
    done 2>/dev/null
done
exec 3>&-

python3 tests/compat.py --caz 7181 --redis 7171 --seconds "$seconds" & ram=$!
python3 tests/compat.py --caz 7182 --redis 7172 --seconds "$seconds" --big --keys 20000 --need-disk & ssd=$!
status=0
wait $ram || status=1
wait $ssd || status=1

for args in "7171" "7181" "7182 --fill"; do
    echo "racing pods on port $args"
    # shellcheck disable=SC2086
    python3 tests/pods.py --port $args || status=1
done
python3 tests/restart.py --redis 7171 --seconds $((seconds * 2)) || status=1
exit $status
