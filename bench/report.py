#!/usr/bin/env python3
"""Rewrites the benchmark tables in README.md, and draws its chart, from bench/results/*.json."""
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


def chart(ink, muted, caz, other):
    """Reads per second as bars, for one of GitHub's two themes."""
    m = json.load(open(root / "results/memory.json"))["median"]
    order = sorted(m, key=lambda n: -m[n]["GET P16"])
    left, width, line, top = 226, 440, 32, 74
    out = ['<text x="0" y="20" class="title">Reads per second, data in RAM</text>',
           '<text x="0" y="42" class="note">Millions, 64-byte values, pipeline of 16, 4 CPUs each, median of three rounds</text>']
    for i, n in enumerate(order):
        y, w = top + i * line, width * m[n]["GET P16"] / m[order[0]]["GET P16"]
        bold = ' font-weight="600"' if n == "caz" else ""
        out.append(f'<text x="{left - 12}" y="{y + 14}" text-anchor="end"{bold}>{NAMES[n].strip("*")}</text>'
                   f'<path d="M{left} {y}h{w - 4:.1f}a4 4 0 0 1 4 4v12a4 4 0 0 1-4 4H{left}z" fill="{caz if n == "caz" else other}"/>'
                   f'<text x="{left + w + 10:.1f}" y="{y + 14}"{bold}>{m[n]["GET P16"] / 1e6:.1f}</text>')
    height = top + len(order) * line - 4
    return "\n".join([
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 720 {height}" width="720" height="{height}" role="img">',
        "<title>Reads per second of nine server setups</title>",
        f"<style>text{{font:14px -apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif;fill:{ink}}}"
        f"[font-weight]{{font-weight:600}}.title{{font-size:17px;font-weight:600}}.note{{font-size:13px;fill:{muted}}}</style>",
        *out, "</svg>\n"])


(root / "results/reads-light.svg").write_text(chart("#1f2328", "#59636e", "#257de0", "#c4c9d0"))
(root / "results/reads-dark.svg").write_text(chart("#e6edf3", "#9198a1", "#338ced", "#454c56"))

readme = root.parent / "README.md"
text = readme.read_text()
for name, make in (("memory", memory), ("tier", tier)):
    text = re.sub(rf"(<!-- {name} -->\n).*?(<!-- /{name} -->)", lambda m: m[1] + make() + "\n" + m[2], text, flags=re.S)
readme.write_text(text)
