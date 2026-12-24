#!/usr/bin/env python3
"""Sends the same random commands to Caz and to a real Redis and compares every
reply. Needs nothing but Python and two running servers whose data may be wiped:

    tests/compat.py --caz 6380 --redis 6379 [--big] [--seconds 30] [--seed 1]

--big uses values from 64 bytes to 40 kB, for testing the SSD tier: start Caz
with a small --maxmemory and a --dir, and check that disk_reads grew.
"""
import argparse, random, socket, sys, time


class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.file = self.sock.makefile("rb", 1 << 16)

    def send(self, data, cuts=()):
        last = 0
        for cut in [*cuts, len(data)]:
            self.sock.sendall(data[last:cut])
            last = cut

    def reply(self):
        line = self.file.readline()
        if not line.endswith(b"\r\n"):
            raise EOFError("connection closed")
        kind, rest = line[:1], line[1:-2]
        if kind == b"$":
            if rest == b"-1":
                return None
            return self.file.read(int(rest) + 2)[:-2]
        if kind == b"*":
            return [self.reply() for _ in range(int(rest))]
        if kind == b":":
            return int(rest)
        return line

    def call(self, *args):
        self.send(encode(args))
        return self.reply()


def encode(args):
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        a = a if isinstance(a, bytes) else str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(a), a))
    return b"".join(out)


def value(rng, big):
    if rng.random() < 0.2:
        return str(rng.choice([0, 1, -5, 42, 2**63 - 1, -(2**63), rng.randrange(10**6)])).encode()
    size = rng.choice([64, 100, 1000, 5000, 40000]) + rng.randrange(20) if big else rng.choice([0, 1, 5, 21, 22, 23, 24, 100, 3000])
    return rng.randbytes(size)


def command(rng, keys, big, known):
    key = lambda: b"key:%d" % rng.randrange(keys) + b"x" * (rng.randrange(2) * 30)
    ttl = lambda: rng.choice([100, 1000, 100000, 0, -1, "abc", 2**63 - 1])
    val = lambda: value(rng, big)
    case = lambda w: rng.choice([w, w.lower()])

    def guess():
        """A key and a value for IFEQ, right more often than not."""
        if known and rng.random() < 0.8:
            k = rng.choice(list(known))
            v = known[k]
            # Same length but different: the case that has to look at the bytes.
            return k, v if not v or rng.random() < 0.7 else v[:-1] + bytes([v[-1] ^ 1])
        return key(), val()

    def compare_and_set():
        k, old = guess()
        extra = rng.choice([[], [], ["GET"], ["EX", 100000], ["KEEPTTL"], ["PXAT", 1], ["NX"], ["IFNE", old], ["IFEQ", old]])
        return ["SET", k, val(), case(rng.choice(["IFEQ", "IFEQ", "IFNE"])), old] + extra

    def compare_and_delete():
        k, old = guess()
        return ["DELEX", k] + rng.choice([[case("IFEQ"), old], [case("IFNE"), old], [], ["IFEQ"], ["huh", old], ["IFEQ", old, "x"]])

    pick = rng.random()
    if pick > 0.85:
        return rng.choice([compare_and_set, compare_and_set, compare_and_delete])()
    if pick < 0.30:
        return ["GET", key()]
    if pick < 0.50:
        return ["SET", key(), val()]
    options = [
        lambda: ["SET", key(), val()] + rng.choice([[case("NX")], [case("XX")], ["GET"], ["NX", "GET"], ["XX", "GET"], ["NX", "XX"], ["KEEPTTL"], ["EX"], ["IFEQ"], ["EX", 1000000, "EX", 100000], ["EX", 100000, "PX", 100000], ["BAD"]]),
        lambda: ["SET", key(), val(), rng.choice(["EX", "PX"]), ttl()] + rng.choice([[], ["NX"], ["GET"], ["KEEPTTL"]]),
        lambda: ["SET", key(), val(), "PXAT", rng.choice([1, 99999999999999])],
        lambda: [rng.choice(["SETEX", "PSETEX"]), key(), ttl(), val()],
        lambda: ["SETNX", key(), val()],
        lambda: ["GETSET", key(), val()],
        lambda: ["GETDEL", key()],
        lambda: ["DEL"] + [key() for _ in range(rng.randrange(4))],
        lambda: [rng.choice(["EXISTS", "TOUCH", "UNLINK"])] + [key() for _ in range(rng.randrange(1, 4))],
        lambda: ["MGET"] + [key() for _ in range(rng.randrange(0, 12))],
        lambda: ["MSET"] + [f() for _ in range(rng.randrange(0, 6)) for f in (key, val)],
        lambda: ["MSET", key(), val(), key()],
        lambda: ["APPEND", key(), val()[:200]],
        lambda: ["STRLEN", key()],
        lambda: [rng.choice(["INCR", "DECR"]), key()],
        lambda: [rng.choice(["INCRBY", "DECRBY"]), key(), rng.choice([1, -7, 2**63 - 1, -(2**63), "x", "1.5"])],
        lambda: [rng.choice(["EXPIRE", "PEXPIRE"]), key(), ttl()] + rng.choice([[], [], ["NX"], ["XX"], ["GT"], ["lt"], ["NX", "GT"], ["GT", "LT"], ["huh"]]),
        lambda: [rng.choice(["EXPIREAT", "PEXPIREAT"]), key(), rng.choice([1, 99999999999])],
        lambda: ["PERSIST", key()],
        lambda: ["TTL", key()],
        lambda: ["PTTL", key()],
        lambda: ["TYPE", key()],
        lambda: ["DBSIZE"],
        lambda: ["PING"] + rng.choice([[], ["hi"], ["a", "b"]]),
        lambda: ["ECHO", val()],
        lambda: ["SELECT", rng.choice(["0"])],
        lambda: rng.choice([["GET"], ["GET", "a", "b"], ["SET", "a"], ["NOSUCH", "a"], ["TTL"]]),
        lambda: ["FLUSHALL"] if rng.random() < (0.002 if big else 0.02) else ["PING"],
    ]
    return rng.choice(options)()


def same(cmd, a, b):
    # The clock differs between the servers by however long the pipeline took.
    if cmd[0] in ("TTL", "PTTL") and isinstance(a, int) and isinstance(b, int) and a > 0 and b > 0:
        return abs(a - b) <= (1 if cmd[0] == "TTL" else 1000)
    return a == b


def fuzz(caz, redis, seed, seconds, keys, big):
    """Returns how many commands both answered alike, or exits."""
    rng = random.Random(seed)
    count, end = 0, time.time() + seconds
    known = {}  # what some keys held lately, so that IFEQ has a chance to match
    while time.time() < end:
        batch = [command(rng, keys, big, known) for _ in range(rng.choice([1, 1, 3, 20, 200]))]
        # Short TTLs would expire at slightly different moments on each side.
        batch = [["PING"] if any(a in (100, 1000) for a in c[2:] if isinstance(a, int)) and c[0] in ("PEXPIRE", "PSETEX", "SET") else c for c in batch]
        data = b"".join(map(encode, batch))
        cuts = sorted(rng.randrange(len(data)) for _ in range(rng.choice([0, 0, 3])))
        caz.send(data, cuts)
        got = [caz.reply() for _ in batch]
        redis.send(data)
        want = [redis.reply() for _ in batch]
        for cmd, a, b in zip(batch, got, want):
            if not same(cmd, a, b):
                show = lambda x: repr(x)[:300]
                sys.exit(f"MISMATCH (seed {seed}, after {count} commands)\n  command {show(cmd)}\n  caz     {show(a)}\n  redis   {show(b)}")
        for cmd, b in zip(batch, want):
            if cmd[0] == "GET" and len(cmd) == 2 and b is not None:
                known[cmd[1]] = b
            elif cmd[0] == "SET" and len(cmd) == 3 and b == b"+OK\r\n":
                known[cmd[1]] = cmd[2]
        count += len(batch)
    return count


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--caz", type=int, required=True)
    p.add_argument("--redis", type=int, required=True)
    p.add_argument("--big", action="store_true")
    p.add_argument("--keys", type=int)
    p.add_argument("--need-disk", action="store_true", help="fail unless some values were read from disk")
    p.add_argument("--seconds", type=float, default=20)
    p.add_argument("--seed", type=int, default=None)
    o = p.parse_args()
    seed = o.seed if o.seed is not None else random.randrange(10**9)
    caz, redis = Client(o.caz), Client(o.redis)
    for c in (caz, redis):
        c.call("FLUSHALL")
    count = fuzz(caz, redis, seed, o.seconds, o.keys or (3000 if o.big else 300), o.big)
    info = caz.call("INFO").decode()
    reads = int(info.split("disk_reads:")[1].split()[0])
    if o.need_disk and reads == 0:
        sys.exit("no value was read from disk, so the SSD tier was not tested")
    print(f"ok: {count} commands gave identical replies (seed {seed}, {reads} values read from disk)")


if __name__ == "__main__":
    main()
