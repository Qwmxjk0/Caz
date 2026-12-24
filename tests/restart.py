#!/usr/bin/env python3
"""Kills Caz with SIGKILL, over and over, and checks what is left after a restart.

    tests/restart.py --redis 6379 [--caz target/release/caz] [--seconds 40]

Starts Caz itself, on a directory of its own, each time with another number of
threads and sometimes with a memory limit. The data in Redis is wiped.
"""
import argparse, pathlib, random, signal, subprocess, sys, tempfile, threading, time

from compat import Client, encode, fuzz

running = []
KEYS = 15000  # with these values, several times the memory limit below


class Server:
    def __init__(self, o, rng, dir):
        limit = rng.choice([[], ["--maxmemory", "48mb"]])
        args = [o.caz, "--port", str(o.port), "--threads", str(rng.randrange(1, 7)), "--persist", "--dir", dir, *limit]
        self.what = " ".join(args[3:5] + limit)
        self.out = tempfile.TemporaryFile("w+")
        self.process = subprocess.Popen(args, stdout=self.out, stderr=subprocess.STDOUT)
        running[:] = [self.process]
        for _ in range(600):
            if self.process.poll() is not None:
                fail(f"Caz did not start:\n{self.log()}")
            try:
                self.client = Client(o.port)
                if f"process_id:{self.process.pid}\r" not in self.client.call("INFO").decode():
                    fail(f"another server is using port {o.port}")
                return
            except OSError:
                time.sleep(0.05)
        fail("Caz took more than 30 s to start")

    def log(self):
        self.out.seek(0)
        return self.out.read()

    def kill(self):
        if self.process.poll() is not None:
            fail(f"Caz stopped on its own ({self.process.returncode}):\n{self.log()}")
        self.process.send_signal(signal.SIGKILL)
        self.process.wait()


def fail(message):
    sys.exit(f"FAILED {message}")


def generation(dir):
    return max([int(f.name.split("-")[1]) for f in pathlib.Path(dir).glob("caz-*-*.log")], default=0)


def compare(caz, redis, what):
    """Every key must have the same value and expiry on both."""
    names = [b"key:%d" % i + tail for i in range(KEYS) for tail in (b"", b"x" * 30)]
    if (a := caz.call("DBSIZE")) != (b := redis.call("DBSIZE")):
        fail(f"{what}: {a} keys, Redis has {b}")
    for at in range(0, len(names), 200):
        part = names[at:at + 200]
        data = b"".join(encode(["GET", n]) + encode(["PTTL", n]) for n in part)
        caz.send(data)
        got = [(caz.reply(), caz.reply()) for _ in part]
        redis.send(data)
        for name, (value, ttl) in zip(part, got):
            want, want_ttl = redis.reply(), redis.reply()
            if value != want or abs(ttl - want_ttl) > 1500 or (ttl < 0) != (want_ttl < 0):
                fail(f"{what}: {name} is {value!r:.200} for {ttl} ms, Redis has {want!r:.200} for {want_ttl} ms")


def fill(caz, redis, rng):
    """More than fits in RAM, as the random commands now and then delete all."""
    block = rng.randbytes(20_000)
    for at in range(0, KEYS, 500):
        batch = []
        for k in range(at, at + 500):
            start = rng.randrange(8000)
            batch.append(encode(["SET", b"key:%d" % k, block[start:start + rng.randrange(1000, 12_000)]]))
        for c in (caz, redis):
            c.send(b"".join(batch))
            for _ in batch:
                if (r := c.reply()) != b"+OK\r\n":
                    fail(f"SET: {r}")


def same_as_redis(o, rng, dir, end):
    """The same random commands as in compat.py, with a kill between rounds."""
    redis = Client(o.redis)
    redis.call("FLUSHALL")
    rounds = commands = spilled = 0
    server = Server(o, rng, dir)
    while time.time() < end:
        commands += fuzz(server.client, redis, rng.randrange(10**9), rng.choice([0.3, 1]), KEYS, True)
        if rng.random() < 0.8:
            # Enough history for a rewrite of the logs: hit any stage of it.
            start, patience = generation(dir), time.time() + 3
            while generation(dir) == start and time.time() < patience:
                fill(server.client, redis, rng)
            time.sleep(rng.uniform(0, 1))
        info = server.client.call("INFO").decode()
        spilled += int(info.split("cold_bytes:")[1].split()[0]) > 0
        server.kill()
        before, server = server.what, Server(o, rng, dir)
        compare(server.client, redis, f"round {rounds}, from {before} to {server.what}")
        rounds += 1
    server.kill()
    if not spilled:
        fail("no values were moved to SSD, so that was not tested")
    print(f"ok     {rounds} kills after {commands} random commands, {spilled} with values on SSD: same data as Redis", flush=True)


class Writer(threading.Thread):
    """Appends 0, 1, 2, ... to its own keys, and remembers what was confirmed."""

    def __init__(self, port, id, keys, batch):
        super().__init__(daemon=True)
        self.client, self.id, self.keys, self.batch = Client(port), id, keys, batch
        self.sent, self.confirmed = dict.fromkeys(range(keys), 0), dict.fromkeys(range(keys), 0)

    def run(self):
        rng = random.Random(self.id)
        filler = rng.randbytes(3000)
        try:
            while True:
                batch = [rng.randrange(self.keys) for _ in range(self.batch)]
                data = []
                for k in batch:
                    if self.sent[k] >= 2000:
                        continue
                    data += [encode(["APPEND", f"seq:{self.id}:{k}", b"%07d;" % self.sent[k]]), encode(["SET", f"fill:{self.id}:{k}", filler])]
                    self.sent[k] += 1
                self.client.send(b"".join(data))
                done = {}
                for k in batch[:len(data) // 2] if len(data) == 2 * len(batch) else []:
                    done[k] = self.client.reply() // 8
                    self.client.reply()
                    self.confirmed[k] = done[k]
                if len(data) != 2 * len(batch):
                    return
        except (OSError, EOFError, ValueError):
            pass


def nothing_confirmed_is_lost(o, rng, dir, end):
    """Kills Caz in the middle of writes, sometimes damaging a file as well."""
    kills = damaged = checked = rewrites = 0
    server = Server(o, rng, dir)
    while time.time() < end:
        server.client.call("FLUSHALL")
        start = generation(dir)
        writers = [Writer(o.port, i, 40, rng.choice([1, 10, 50])) for i in range(8)]
        for w in writers:
            w.start()
        time.sleep(rng.uniform(0.1, 2.5))
        server.kill()
        for w in writers:
            w.join()
        kills += 1
        rewrites += generation(dir) > start
        damage = rng.random() < 0.3
        if damage:
            # As after a power cut: the end of a file is missing or wrong.
            newest = generation(dir)
            file = rng.choice(sorted(pathlib.Path(dir).glob(f"caz-{newest}-*.log")))
            size = file.stat().st_size
            if size > 100:
                at = rng.randrange(max(8, size - 200_000), size)
                with open(file, "r+b") as f:
                    if rng.random() < 0.5:
                        f.truncate(at)
                    else:
                        f.seek(at)
                        f.write(rng.randbytes(min(100, size - at)))
                damaged += 1
        server = Server(o, rng, dir)
        for w in writers:
            for k in range(w.keys):
                got = server.client.call("GET", f"seq:{w.id}:{k}") or b""
                n = len(got) // 8
                if got != b"".join(b"%07d;" % i for i in range(n)):
                    fail(f"seq:{w.id}:{k} is not a run of numbers after a restart: {got[:80]!r}")
                if n > w.sent[k] or (n < w.confirmed[k] and not damage):
                    fail(f"seq:{w.id}:{k} has {n} appends, {w.confirmed[k]} were confirmed and {w.sent[k]} sent ({server.what})\n{server.log()}")
                checked += w.confirmed[k]
    server.kill()
    if not rewrites:
        fail("no log was rewritten, so that was not tested")
    print(f"ok     {kills} kills during writes, {rewrites} with a log rewrite before, {damaged} with a damaged file: "
          f"{checked} confirmed appends, none lost but in damaged files", flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--redis", type=int, required=True)
    p.add_argument("--caz", default="target/release/caz")
    p.add_argument("--port", type=int, default=7191)
    p.add_argument("--seconds", type=float, default=40)
    p.add_argument("--seed", type=int)
    o = p.parse_args()
    o.seed = random.randrange(10**9) if o.seed is None else o.seed
    print(f"       seed {o.seed}", flush=True)
    for test in (same_as_redis, nothing_confirmed_is_lost):
        with tempfile.TemporaryDirectory() as dir:
            try:
                test(o, random.Random(o.seed), dir, time.time() + o.seconds / 2)
            finally:
                for process in running:
                    process.kill()


if __name__ == "__main__":
    main()
