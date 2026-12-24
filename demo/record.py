#!/usr/bin/env python3
"""Runs demo.sh and turns what it prints into demo.svg, an animated terminal.

Every line in the picture is real output, shown when it appeared; only pauses
longer than two seconds are cut short.
"""
import html, pathlib, subprocess, time

here = pathlib.Path(__file__).parent
MAX_PAUSE, HOLD = 2.0, 6.0
WIDTH, LINE, TOP, LEFT = 760, 22, 58, 24

lines, clock, last = [], 0.3, None
with subprocess.Popen([here / "demo.sh"], stdout=subprocess.PIPE, text=True, bufsize=1) as p:
    for line in p.stdout:
        now = time.monotonic()
        if last is not None:
            clock += min(max(now - last, 0.35), MAX_PAUSE)
        last = now
        lines.append((clock, line.rstrip("\n")))
        print(line, end="")
if p.returncode:
    raise SystemExit("demo.sh failed")

total = clock + HOLD
height = TOP + LINE * len(lines) + 10
style, body = [], []
for i, (at, text) in enumerate(lines):
    if not text:
        continue
    kind = "note" if text[0] == "#" else "cmd" if text[0] == "$" else "out"
    start = 100 * at / total
    style.append(f"@keyframes l{i}{{0%,{start:.2f}%{{opacity:0}}{start + 0.01:.2f}%,100%{{opacity:1}}}}#l{i}{{animation:l{i} {total:.1f}s infinite}}")
    body.append(f'<text id="l{i}" class="{kind}" x="{LEFT}" y="{TOP + LINE * i}">{html.escape(text)}</text>')
(here / "demo.svg").write_text(f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}" width="{WIDTH}" height="{height}" role="img">
<title>Redis and Caz each get 256 MB and 1 GB of sessions</title>
<style>
text{{font:15px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;white-space:pre}}
.note{{fill:#8b949e}}.cmd{{fill:#e6edf3}}.out{{fill:#7ee787;font-weight:600}}
{"".join(style)}
@media (prefers-reduced-motion:reduce){{text{{animation:none!important}}}}
</style>
<rect x=".5" y=".5" width="{WIDTH - 1}" height="{height - 1}" rx="10" fill="#0d1117" stroke="#30363d"/>
<circle cx="24" cy="22" r="6" fill="#ff5f57"/><circle cx="44" cy="22" r="6" fill="#febc2e"/><circle cx="64" cy="22" r="6" fill="#28c840"/>
{chr(10).join(body)}
</svg>
""")
