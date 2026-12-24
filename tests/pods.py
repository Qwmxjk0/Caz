#!/usr/bin/env python3
"""Many processes sharing one server, the way stateless pods would.

    tests/pods.py --port 6379 [--pods 8] [--fill]

Works against Caz or Redis 8.4 and later. Deletes nothing but its own keys,
which start with "pods:". --fill first stores 100 MB, so that with a small
--maxmemory the shared values keep moving to SSD between updates.
"""
import argparse, multiprocessing as mp, os, random, sys, time

from compat import Client

OK = b"+OK\r\n"
PADDING = b"." * 5000


def counter(c, pod, o):
    """Atomic by itself: nothing to guard."""
    for _ in range(o.rounds):
        c.call("INCR", "pods:hits")


def optimistic(c, pod, o):
    """Read, change, and write back only if nobody else wrote in between."""
    rng, retries = random.Random(pod), 0
    for n in range(o.rounds):
        key = f"pods:session:{rng.randrange(o.sessions)}"
        while True:
            old = c.call("GET", key)
            new = b"%d|" % (int(old.split(b"|")[0]) + 1) + PADDING
            if c.call("SET", key, new, "IFEQ", old) == OK:
                break
            retries += 1
        if o.fill:
            c.call("SET", f"pods:fill:{rng.randrange(o.fill_keys)}", rng.randbytes(5000))
    return retries


def locked(c, pod, o):
    """An unguarded read and write, made safe by a lock around it."""
    waits = 0
    for n in range(o.rounds // 10):
        token = f"{pod}-{n}-{os.urandom(8).hex()}"
        while c.call("SET", "pods:lock", token, "NX", "PX", 30000) != OK:
            waits += 1
        value = int(c.call("GET", "pods:balance"))
        c.call("SET", "pods:balance", value + 1)
        if c.call("DELEX", "pods:lock", "IFEQ", token) != 1:
            raise SystemExit("lost a lock that had not expired")
    return waits


def work(task, pod, o, start, results):
    c = Client(o.port)
    start.wait()
    results.put(task(c, pod, o) or 0)


def run(task, o):
    start, results = mp.Barrier(o.pods), mp.Queue()
    pods = [mp.Process(target=work, args=(task, i, o, start, results)) for i in range(o.pods)]
    for p in pods:
        p.start()
    for p in pods:
        p.join()
        if p.exitcode:
            sys.exit(f"{task.__name__}: a pod failed")
    return sum(results.get() for _ in pods)


def expect(what, want, got, note=""):
    print(f"{'ok' if want == got else 'FAILED':7}{what}: {got} of {want}{note}", flush=True)
    return want == got


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--pods", type=int, default=8)
    p.add_argument("--rounds", type=int, default=2000)
    p.add_argument("--fill", action="store_true")
    o = p.parse_args()
    o.fill_keys, o.sessions = 20000, 200 if o.fill else 5
    c = Client(o.port)
    good = True

    c.call("SET", "pods:hits", 0)
    run(counter, o)
    good &= expect("INCR", o.pods * o.rounds, int(c.call("GET", "pods:hits")))

    for i in range(o.sessions):
        c.call("SET", f"pods:session:{i}", b"0|" + PADDING)
    for i in range(o.fill_keys if o.fill else 0):
        c.call("SET", f"pods:fill:{i}", random.randbytes(5000))
    retries = run(optimistic, o)
    total = sum(int(c.call("GET", f"pods:session:{i}").split(b"|")[0]) for i in range(o.sessions))
    good &= expect("GET, then SET IFEQ", o.pods * o.rounds, total, f" ({retries} conflicts caught and retried)")
    if retries == 0:
        print("FAILED the pods never collided, so this proved nothing")
        good = False

    c.call("SET", "pods:balance", 0)
    waits = run(locked, o)
    good &= expect("lock with SET NX and DELEX IFEQ", o.pods * (o.rounds // 10), int(c.call("GET", "pods:balance")), f" ({waits} waits)")

    # A pod that slept past its lock's expiry must not release the next owner's.
    c.call("SET", "pods:lock", "slow", "NX", "PX", 50)
    time.sleep(0.1)
    took_over = c.call("SET", "pods:lock", "next", "NX", "PX", 30000) == OK
    good &= expect("late release leaves the next owner's lock", (True, 0, b"next"),
                   (took_over, c.call("DELEX", "pods:lock", "IFEQ", "slow"), c.call("GET", "pods:lock")))
    if o.fill:
        time.sleep(0.2)
        info = c.call("INFO").decode()
        reads = int(info.split("disk_reads:")[1].split()[0]) if "disk_reads:" in info else 0
        print(f"       {reads} values read from disk")

    for key in ["hits", "balance", "lock"] + [f"session:{i}" for i in range(o.sessions)] + [f"fill:{i}" for i in range(o.fill_keys if o.fill else 0)]:
        c.call("DEL", f"pods:{key}")
    sys.exit(not good)


if __name__ == "__main__":
    main()
