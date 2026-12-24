#!/usr/bin/env python3
"""Rewrites the benchmark tables in README.md from bench/results/*.json."""
import json, pathlib, re

root = pathlib.Path(__file__).parent
NAMES = {
    "caz": "**Caz**", "redis": "Redis 8.12.2", "redis-io": "Redis 8.12.2, 4 I/O threads", "valkey-io": "Valkey 9.2.2, 4 I/O threads",
    "keydb": "KeyDB 6.3.4", "dragonfly": "Dragonfly 2.2.1", "garnet": "Garnet 2.2.15", "kividb": "KiviDB 1.3.0", "kvrocks": "Kvrocks 2.17.0",
}
EVICTS = {"redis", "kividb"}


def table(head, rows):
    return "\n".join(["| " + " | ".join(head) + " |", "|---|" + "---:|" * (len(head) - 1)] + ["| " + " | ".join(r) + " |" for r in rows])


def k(v):
    return f"{v / 1000:,.0f}k"


def memory():
    m = json.load(open(root / "results/memory.json"))["median"]
    order = sorted(m, key=lambda n: -m[n]["GET P16"])
    return table(["", "SET", "GET", "SET, pipeline 16", "GET, pipeline 16", "RAM for 1M keys"],
                 [[NAMES[n], k(m[n]["SET P1"]), k(m[n]["GET P1"]), k(m[n]["SET P16"]), k(m[n]["GET P16"]), f"{m[n]['mem_mb']:.0f} MB"] for n in order])


def tier():
    m = json.load(open(root / "results/tier.json"))["median"]
    order = sorted(m, key=lambda n: (n in EVICTS, -m[n]["GET uniform"]))
    return table(["", "Data kept", "Load", "GET, uniform", "p99", "GET, Zipf", "p99", "90% GET, Zipf", "Process RAM"],
                 [[NAMES[n], f"{m[n]['GET uniform hit%']:.0f}%", k(m[n]["load"]), k(m[n]["GET uniform"]), f"{m[n]['GET uniform p99']:.1f} ms",
                   *(["–"] * 3 if n in EVICTS else [k(m[n]["GET zipf"]), f"{m[n]['GET zipf p99']:.1f} ms", k(m[n]["90/10 zipf"])]),
                   f"{m[n]['rss_mb'] / 1024:.2f} GB"] for n in order])


readme = root.parent / "README.md"
text = readme.read_text()
for name, make in (("memory", memory), ("tier", tier)):
    text = re.sub(rf"(<!-- {name} -->\n).*?(<!-- /{name} -->)", lambda m: m[1] + make() + "\n" + m[2], text, flags=re.S)
readme.write_text(text)
