#!/usr/bin/env python3
"""Benchmarks Caz against other Redis-protocol servers, all in Docker.

    docker build -t caz:dev .
    bench/compare.py [--only caz,redis] [--seconds 5] [--rounds 3] [--out results.json]

Every server gets the same CPUs and is told to use all of them; memtier_benchmark
runs on the other CPUs, inside the server's network namespace, so traffic stays
on loopback. Persistence is off everywhere it can be turned off.
"""
import argparse, json, re, shlex, statistics, subprocess, sys, time

SERVERS = {  # name: (image, port, arguments); {n} is the number of CPUs
    "caz": ("caz:dev", 6379, "--threads {n}"),
    "redis": ("redis:8.12.2", 6379, 'redis-server --save "" --appendonly no'),
    "redis-io": ("redis:8.12.2", 6379, 'redis-server --save "" --appendonly no --io-threads {n}'),
    "valkey-io": ("valkey/valkey:9.2.2", 6379, 'valkey-server --save "" --appendonly no --io-threads {n} --protected-mode no'),
    "keydb": ("eqalpha/keydb:latest", 6379, 'keydb-server --save "" --appendonly no --server-threads {n} --protected-mode no'),
    "dragonfly": ("docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1", 6379, "dragonfly --logtostderr --proactor_threads {n} --dbfilename="),
    "garnet": ("ghcr.io/microsoft/garnet:latest", 6379, "--bind 0.0.0.0 --protected-mode no"),
    "kividb": ("kividb/kividb:v1.3.0", 6380, "--protected-mode no --threads {n}"),
    "kvrocks": ("apache/kvrocks:2.17.0", 6666, "--workers {n}"),
}
# With --tier: 3 GB of values for 1 GB of data memory, in a container that may use
# 1.25 GB in all, page cache included. Redis and KiviDB have no disk tier, so they
# can only evict: watch their hit rate.
# Garnet has a disk tier too, but reads from it hung on our machine with every
# setting we tried, so there is nothing to report for it.
LIMIT = "1280m"
TIERED = {
    "caz": "--threads {n} --maxmemory 1gb --dir /data",
    "dragonfly": "dragonfly --logtostderr --proactor_threads {n} --dbfilename= --maxmemory=1gb --tiered_prefix=/data/tier",
    "kvrocks": "--workers {n} --rocksdb.block_cache_size 1024",
    "redis": 'redis-server --save "" --appendonly no --maxmemory 1gb --maxmemory-policy allkeys-lru',
    "kividb": "--protected-mode no --threads {n} --maxmemory 1gb --maxmemory-policy allkeys-lru",
}
CLIENT = "redislabs/memtier_benchmark:latest"
NAME = "caz-bench-server"


def sh(*cmd, check=True):
    r = subprocess.run(cmd, capture_output=True, text=True)
    if check and r.returncode:
        sys.exit(f"{' '.join(cmd)}\n{r.stdout}{r.stderr}")
    return r.stdout + r.stderr


def memtier(port, o, *extra):
    args = shlex.join(["-s", "127.0.0.1", "-p", str(port), "--hide-histogram", "-d", str(o.size), "--key-prefix=key:", *extra])
    out = sh("docker", "run", "--rm", "--network", f"container:{NAME}", "--cpuset-cpus", o.client_cpus, "--entrypoint", "sh", CLIENT,
             "-c", f"memtier_benchmark {args} --json-out-file=/tmp/out.json >/tmp/log 2>&1 || {{ tail -5 /tmp/log; exit 1; }}; cat /tmp/out.json")
    # memtier leaves trailing commas in its JSON.
    return json.loads(re.sub(r",(\s*})", r"\1", out))["ALL STATS"]["Totals"]


def rss_mb():
    out = sh("docker", "run", "--rm", "--pid", f"container:{NAME}", "debian:bookworm-slim", "sh", "-c", "cat /proc/[0-9]*/status | grep VmRSS")
    return max(int(line.split()[1]) for line in out.splitlines() if "VmRSS" in line) / 1024


def start(name, o):
    image, port, args = SERVERS[name]
    limit = []
    if o.tier:
        args, limit = TIERED[name], ["--memory", LIMIT, "--memory-swap", LIMIT]
    sh("docker", "rm", "-f", "-v", NAME, check=False)
    sh("docker", "run", "-d", "--name", NAME, "--cpuset-cpus", o.server_cpus, "--ulimit", "nofile=100000", "--security-opt", "seccomp=unconfined", *limit,
       image, *shlex.split(args.format(n=o.threads)))
    for _ in range(50):
        r = subprocess.run(["docker", "run", "--rm", "--network", f"container:{NAME}", "redis:8.12.2", "redis-cli", "-p", str(port), "ping"], capture_output=True, text=True)
        if "PONG" in r.stdout:
            return port
        time.sleep(0.2)
    sys.exit(f"{name} did not start:\n" + sh("docker", "logs", NAME, check=False)[-2000:])


def tier_row(port, o):
    common = ["-R", f"--key-maximum={o.keys}", "--distinct-client-seed"]
    t = memtier(port, o, "-t", "4", "-c", "8", "--pipeline=8", "--ratio=1:0", "--key-pattern=P:P", "-n", "allkeys", *common)
    row = {"load": t["Ops/sec"]}
    time.sleep(10)  # let compactions and write-back settle
    load = ["-t", "6", "-c", str(o.conns), f"--test-time={o.seconds}", *common]
    for label, extra in (("GET zipf", ["--ratio=0:1", "--key-pattern=Z:Z"]), ("GET uniform", ["--ratio=0:1", "--key-pattern=R:R"]), ("90/10 zipf", ["--ratio=1:9", "--key-pattern=Z:Z"])):
        t = memtier(port, o, *load, *extra)
        row[label] = t["Ops/sec"]
        row[f"{label} p99"] = t["Percentile Latencies"]["p99.00"]
        if extra[0] == "--ratio=0:1":
            row[f"{label} hit%"] = 100 * t["Hits/sec"] / max(1, t["Hits/sec"] + t["Misses/sec"])
    row["rss_mb"] = rss_mb()
    return row


def save(o, runs):
    """After every server, so that an interrupted run is not lost."""
    if o.out:
        median = {n: {k: statistics.median(v) for k, v in r.items()} for n, r in runs.items() if r}
        with open(o.out, "w") as f:
            json.dump({"options": vars(o), "runs": runs, "median": median}, f, indent=1)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--only")
    p.add_argument("--seconds", type=int, default=5)
    p.add_argument("--rounds", type=int, default=1)
    p.add_argument("--keys", type=int, default=1_000_000)
    p.add_argument("--size", type=int, default=64)
    p.add_argument("--threads", type=int, default=4)
    p.add_argument("--server-cpus", default="0-3")
    p.add_argument("--client-cpus", default="4-9")
    p.add_argument("--conns", type=int, default=20, help="per client thread, of 6")
    p.add_argument("--pipelines", default="1,16")
    p.add_argument("--tier", action="store_true", help="benchmark data larger than memory")
    p.add_argument("--out")
    o = p.parse_args()
    if o.tier:
        o.keys, o.size = 3_000_000, 1024
    names = o.only.split(",") if o.only else list(TIERED if o.tier else SERVERS)
    runs = {n: {} for n in names}
    try:
        for r in range(o.rounds):
            for name in names if r % 2 == 0 else names[::-1]:
                port = start(name, o)
                if o.tier:
                    row = tier_row(port, o)
                    for k, v in row.items():
                        runs[name].setdefault(k, []).append(v)
                    print(f"{name:10}", "  ".join(f"{k} {v:,.0f}" if v > 1000 else f"{k} {v:.1f}" for k, v in row.items()), flush=True)
                    save(o, runs)
                    continue
                base = rss_mb()
                memtier(port, o, "-t", "4", "-c", "4", "--pipeline=64", "--ratio=1:0", "--key-pattern=P:P", f"--key-maximum={o.keys}", "-n", "allkeys")
                row = {"mem_mb": rss_mb() - base}
                for pipe in map(int, o.pipelines.split(",")):
                    for op, ratio in (("SET", "1:0"), ("GET", "0:1")):
                        t = memtier(port, o, "-t", "6", "-c", str(o.conns), f"--pipeline={pipe}", f"--ratio={ratio}", "--key-pattern=R:R",
                                    f"--key-maximum={o.keys}", f"--test-time={o.seconds}", "--distinct-client-seed")
                        row[f"{op} P{pipe}"] = t["Ops/sec"]
                        row[f"{op} P{pipe} p99"] = t["Percentile Latencies"]["p99.00"]
                        if op == "GET" and t["Misses/sec"] > 0.01 * t["Ops/sec"]:
                            print(f"warning: {name} missed {t['Misses/sec']:.0f} keys/s", file=sys.stderr)
                for k, v in row.items():
                    runs[name].setdefault(k, []).append(v)
                print(f"{name:10}", "  ".join(f"{k} {v / 1000:.0f}k" if not k.endswith("p99") and k != "mem_mb" else f"{k.split()[-1]} {v:.2f}" for k, v in row.items()), flush=True)
                save(o, runs)
    finally:
        sh("docker", "rm", "-f", "-v", NAME, check=False)


main()
