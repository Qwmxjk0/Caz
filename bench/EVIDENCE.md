# Evidence

What was measured on 25 December 2026, how, and what it does not show. Claims in
the README that are not in its two large benchmark tables come from here.

Machine: Apple M4 laptop, 10 cores, low-power mode off. Servers ran in a Linux VM
(OrbStack, kernel 7.2, 7.8 GB) on CPUs 0–3, the load generator (memtier) on CPUs
4–9, unless noted. Numbers are medians of three rounds unless noted; rounds
alternated between the variants. Differences below about 10% are noise.

## Surviving a restart

| Check | Result | Repeat it with |
|---|---|---|
| Random commands on Caz and Redis, SIGKILL, restart with another number of threads or memory limit, compare every key and expiry | same data after every kill (10 to 20 kills per run) | `tests/restart.py` |
| SIGKILL while 8 clients append numbered records | in the longest run 3,159,170 confirmed appends after 29 kills, none lost, doubled or out of order | same |
| The end of a file cut off or overwritten, as a power cut might leave it | starts, and every key holds an earlier state of itself | same |
| A rewritten log read without the ones before it | identical to the data in memory | `cargo test rewritten` |
| Containers with 128 MB, 256 MB and 1.25 GB: load 2 to 4 times the memory, mixed traffic, SIGKILL, restart | all keys back, never killed for memory | `bench/pod.sh` |
| Time to load 3 million keys of 1 kB with 1 GB of RAM | 4.1 s and 8.2 s in two runs | same |
| Disk full (200 MB volume, 300 MB of data) | changes refused with `MISCONF`, reads go on | by hand |

**Do the tests notice bugs?** Four were planted on purpose. Replying before the log
is written, leaving deletes out of the log, and losing values on SSD during a
rewrite were all caught. Deleting the old logs before every shard had finished its
new one was **not** caught in four runs: the kill has to hit a very short moment.

**Not shown:** a real power cut. The files are synced once a second, so one can lose
about the last second, but this was only imitated by damaging files.

### What it costs

`bench/persist.sh`, 1 million keys, 64 bytes; every round is in
[`persist.csv`](results/2026-12-25/persist.csv). Thousand operations per second:

| | SET | SET, pipeline 16 | 90% GET |
|---|---:|---:|---:|
| Caz | 1,079 | 6,466 | 1,146 |
| Caz `--persist` | 985 | 4,691 | 1,068 |
| Redis 8.12.2, AOF every second, 4 I/O threads | 685 | 2,570 | 743 |
| Redis 8.12.2, AOF every second | 583 | 1,937 | 698 |

An earlier run of the same test gave 948 and 4,627 for `--persist`, and 1,130 and
6,285 without.

## Many clients changing one key

`tests/pods.py`, 8 processes, against Redis, Caz in RAM and Caz with values on SSD:

| | Expected | Caz |
|---|---:|---:|
| `INCR` | 16,000 | 16,000 |
| `GET`, then `SET … IFEQ`, retry on conflict | 16,000 | 16,000 (about 12,000 conflicts) |
| Lock with `SET NX PX`, release with `DELEX IFEQ` | 1,600 | 1,600 |
| For contrast: `GET`, then plain `SET` (another run) | 24,000 | 5,054 |

## Handing work between cores

A profile of 1 million requests per second showed 0.02 to 0.03% of the time in the
mailbox locks, but 3.5% (7.7% with pipelines) in waking sleeping threads. So the lock
stayed, and threads now look for more work for 10 µs before they sleep. Thousand
operations per second, 20% SET:

| | No waiting | Always wait | Wait only while it pays off (now) |
|---|---:|---:|---:|
| One command at a time | 1,040 | 1,141 | 1,157 |
| Pipeline of 16 | 6,565 | 7,708 | 7,628 |
| Slowest 1%, pipeline of 16 | 0.79 ms | 1.25 ms | 1.34 ms |
| CPU time for 6 s of light load, 20k per second | 2.2 s | 3.7 s | 2.6 s |

## Memory

Loading 1 million values of 1 kB into a 256 MB container used to get Caz killed,
although it counted only 192 MB. Three things were not in that count: holes left by
values that had moved to SSD, freed memory the allocator kept, and huge pages, which
Linux counts in full until all of one is given back. Caz now closes the holes, returns
memory, does without huge pages when it uses an SSD, and corrects itself by the real
size of the process.

| | Before | After |
|---|---:|---:|
| Process RAM with `--maxmemory 1gb` and 3 GB of data | 1.14 GB | 1.02 GB |
| Seven containers from 128 MB to 1.25 GB, under load | 256 MB one killed | none killed |

While data pours in, it still went 10 to 15% over the setting for a few seconds. Two
side by side comparisons on SSD, in opposite order, showed no loss of speed; uniform
reads were 30% slower in one and 11% faster in the other, so that test says little.
Single runs are in
[`waiting-and-memory-limit.json`](results/2026-12-25/waiting-and-memory-limit.json);
"after" there is a build that still waited 10 µs with values on SSD, which slowed
reads from disk and was then removed.

## A variable in the same process

`bench/node.mjs`, Node.js 24, everything directly on macOS, 100,000 values of 1 kB:

| | One read at a time | 200 at once |
|---|---:|---:|
| `Map` in Node.js | 0.06 µs | – |
| Redis | 21 µs | 753k per second |
| Caz | 34 µs | 801k per second |
