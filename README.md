<div align="center">

# Caz

**A key-value server for data that has outgrown your RAM.**

Speaks the Redis protocol, uses every core, and moves the values<br>
you rarely read to SSD instead of throwing them away.

[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-257de0?style=flat-square)](LICENSE)
[![Written in Rust](https://img.shields.io/badge/written_in-Rust-257de0?style=flat-square)](Cargo.toml)
[![Protocol: RESP2 and RESP3](https://img.shields.io/badge/protocol-RESP2_%2F_RESP3-257de0?style=flat-square)](#commands)
[![Status: early](https://img.shields.io/badge/status-early-lightgrey?style=flat-square)](#what-survives-what)

[How to use](#how-to-use) · [Benchmarks](#benchmarks) · [Features](#features-compared) · [Commands](#commands) · [How it works](#how-it-works)

<img src="demo/demo.svg" width="760" alt="Redis and Caz each get 256 MB of memory and a million 1 kB sessions. Redis has 246,837 left, Caz has all 1,000,000.">

<sub>A recording of <a href="demo/demo.sh"><code>demo/demo.sh</code></a>, which you can run yourself</sub>

</div>

## Why Caz

| | Caz | Redis 8.12.2 |
|---|---:|---:|
| 3 GB of values in 1 GB of memory: keys kept | **100%** | 27% |
| Reads per second, pipeline of 16 | **5.4 million** | 3.5 million |
| Writes per second that survive a restart | **985k** | 685k |

Same laptop, 4 CPUs each. Redis has 4 I/O threads in the last two rows, which is faster
than its default. [All numbers and their limits](#benchmarks).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="bench/results/reads-dark.svg">
  <img src="bench/results/reads-light.svg" width="720" alt="Reads per second with data in RAM and a pipeline of 16. Caz is first with 5.4 million; the exact numbers are under Benchmarks.">
</picture>

> [!NOTE]
> **Status: early.** Strings and expiry only. Data survives a restart with
> `--persist`, but there is no replication, so no failover, and no password. Use it
> on a network you trust, for data you could rebuild.

## How to use

### 1. Start it

```bash
docker run -p 127.0.0.1:6379:6379 -v caz-data:/data ghcr.io/qwmxjk0/caz --maxmemory 1gb --dir /data --persist
```

There is no password yet, so this lets in only programs on the same machine. The image
runs on Intel, AMD and ARM; to build it yourself, run `docker build -t caz .` in a clone
of this repository.

| Option | What it does |
|---|---|
| `--maxmemory 1gb` | RAM for data. In a container with a memory limit you can leave it out: Caz then uses 75% of the limit |
| `--dir /data` | Moves values that do not fit in RAM to this directory, which should be on an SSD |
| `--persist` | Keeps the data across restarts, in the same directory |

### 2. Connect with the Redis client you already have

```bash
redis-cli set hello world EX 60
```

Python, with `pip install redis`:

```python
import redis

db = redis.Redis(host="localhost", port=6379, decode_responses=True)
db.set("session:42", "Ada", ex=3600)  # gone after an hour
print(db.get("session:42"))           # Ada
print(db.incr("visits"))              # 1
```

Node.js, with `npm install redis`:

```js
import { createClient } from 'redis';

const db = await createClient({ url: 'redis://localhost:6379' }).connect();
await db.set('session:42', 'Ada', { EX: 3600 }); // gone after an hour
console.log(await db.get('session:42'));         // Ada
await db.close();
```

[These commands](#commands) work. Lists, hashes and the other types do not yet.

### 3. Run it on Kubernetes

The size of the server is three numbers in [`deploy/kubernetes.yaml`](deploy/kubernetes.yaml):
memory, CPU and disk. Set them in a clone of this repository, then:

```bash
kubectl apply -f deploy/kubernetes.yaml
```

Your pods then reach it at `caz:6379`. The file has not been tried on a real cluster
yet, only containers with memory limits in Docker.

### When many pods use one key

Commands on one key run one at a time, whichever connection they come from, so
these are safe without further care:

| To do this | Use |
|---|---|
| Count, or limit a rate | `INCR` |
| Let one pod do a job | `SET job:7 <random token> NX PX 30000` |
| Release that lock, but only if it is still yours | `DELEX job:7 IFEQ <token>` |
| Change a value nobody else has changed since you read it | `SET key <new> IFEQ <old>`, and on a nil reply read again and retry |

A plain `GET` followed by a `SET` is not safe, here or in Redis: two pods can read
the same value, and one update is lost. And a lock with an expiry can run out while
its owner is still working, so let your database have the last word on anything
like a payment. `tests/pods.py` runs all of these with 8 processes at once.

## Benchmarks

Caz against other servers that speak the same protocol, all in Docker on one
machine, each with 4 CPUs and set to use all of them. Median of three
rounds, in operations per second.

### Data larger than RAM

3 GB of values (3 million × 1 kB) with a 1 GB memory setting, in a container
limited to 1.25 GB including page cache. 120 connections, no pipelining.

<!-- tier -->
|  | Data kept | Load | GET, uniform | p99 | GET, Zipf | p99 | 90% GET, Zipf | Process RAM |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Caz** | 100% | 1,106k | 399k | 0.9 ms | 645k | 0.8 ms | 651k | 1.10 GB |
| Dragonfly 2.2.1 | 100% | 181k | 376k | 1.2 ms | 400k | 1.4 ms | 331k | 0.96 GB |
| Kvrocks 2.17.0 | 100% | 292k | 297k | 0.9 ms | 384k | 0.8 ms | 360k | 1.23 GB |
| KiviDB 1.3.0 | 33% | 1,194k | 1,047k | 0.4 ms | – | – | – | 1.02 GB |
| Redis 8.12.2 | 27% | 850k | 523k | 0.4 ms | – | – | – | 1.03 GB |
<!-- /tier -->

Redis and KiviDB have no disk tier, so they throw data away: they answer fast,
but mostly with "not found". The Zipf test is left out for them because it
would make them look worse than they are: the popular keys were loaded, and so
evicted, first, and the test does not put missing keys back as an application
would.

### Data that fits in RAM

1 million keys, 64-byte values, 120 connections.

<!-- memory -->
|  | SET | GET | SET, pipeline 16 | GET, pipeline 16 | RAM for 1M keys |
|---|---:|---:|---:|---:|---:|
| **Caz** | 942k | 927k | 5,077k | 5,357k | 102 MB |
| Garnet 2.2.15 | 737k | 661k | 4,324k | 4,754k | 226 MB |
| KiviDB 1.3.0 | 1,055k | 941k | 3,971k | 4,593k | 111 MB |
| Redis 8.12.2, 4 I/O threads | 681k | 665k | 3,240k | 3,477k | 123 MB |
| Valkey 9.2.2, 4 I/O threads | 747k | 708k | 2,291k | 3,011k | 112 MB |
| Dragonfly 2.2.1 | 807k | 700k | 2,831k | 2,906k | 110 MB |
| Redis 8.12.2 | 546k | 566k | 2,130k | 2,889k | 122 MB |
| KeyDB 6.3.4 | 506k | 325k | 881k | 1,074k | 170 MB |
| Kvrocks 2.17.0 | 310k | 466k | 485k | 943k | 108 MB |
<!-- /memory -->

### With data that survives a restart

1 million keys, 64-byte values, 120 connections, files synced once a second:

| | SET | SET, pipeline 16 | 90% GET |
|---|---:|---:|---:|
| **Caz** `--persist` | 985k | 4,691k | 1,068k |
| Redis 8.12.2 with AOF, 4 I/O threads | 685k | 2,570k | 743k |
| Redis 8.12.2 with AOF | 583k | 1,937k | 698k |

Without `--persist`, Caz did 1,079k, 6,466k and 1,146k in the same run.

### Read these numbers with care

- They come from a Linux VM on a laptop with 10 cores, shared with the load
  generator. The same server often moved by 10 to 30% between rounds, so treat close
  results as a tie.
- Disk reads went to the VM's virtual disk. A real NVMe drive will behave differently.
- The first two tables were measured without `--persist`, and before the latest
  changes to Caz.

[`bench/README.md`](bench/README.md) has the rest of the caveats and how to run this
yourself; [`bench/EVIDENCE.md`](bench/EVIDENCE.md) has what is behind the other claims
here, and what was not tested.

## Features compared

| | Caz | Redis 8 | Valkey | KeyDB | Dragonfly | Garnet | KiviDB | Kvrocks |
|---|---|---|---|---|---|---|---|---|
| Runs commands on many cores | ✅ | I/O only | I/O only | ✅ | ✅ | ✅ | ✅ | ✅ |
| Values on SSD | ✅ | – | – | ✅ | ✅ | ✅ | – | ✅ all data |
| Strings and expiry | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Lists, hashes, sets, sorted sets | – | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Survives a restart | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Replication | – | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Cluster | – | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Lua scripts | – | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Password | – | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| License | Apache-2.0 | RSALv2 / SSPL / AGPL | BSD-3 | BSD-3 | source-available | MIT | AGPL-3.0 | Apache-2.0 |

If you need any row where Caz has a dash, use one of the others today.

## Who it is for

Teams with one Redis that holds sessions, cached pages or AI results, where the
bill grows with the data although only a part of it is read often. Point your
Redis client at Caz and give it a memory limit and an SSD.

It fits when values are 64 bytes or larger. Keys, smaller values, and values
over a size that depends on the limit (1/128 of one shard's memory, at most
512 kB) always stay in RAM. When there is nothing left to move, writes fail
with the same `OOM` error Redis gives.

If the data fits inside one process and may differ between them, a variable is far
faster: on the same laptop a `Map` in Node.js took 0.06 µs per read and Caz 34 µs, most
of it the trip through the network stack. (Redis took 21 µs: one client that sends
one command at a time gains nothing from many cores, and pays for the hop between
them.) Caz is for what several processes
have to agree on, or what has to outlive any one of them.

## What survives what

With `--persist`, a reply is sent only after the change is in a file:

| | Without `--persist` | With it |
|---|---|---|
| Caz is killed or crashes, the pod restarts | everything is lost | nothing that was confirmed is lost |
| The machine loses power | everything is lost | up to about the last second is lost |
| The disk is lost | everything is lost | everything is lost: there are no replicas yet |

When the disk is full, Caz refuses changes with a `MISCONF` error, as Redis does, and
goes on answering reads. The files can grow to twice the size of the data before they
are rewritten next to the old ones, and values moved out of RAM take space of their
own, so give it a disk of five times the data. Starting took 4 to 8 seconds for 3 GB;
until then Caz does not accept connections.

## Commands

`GET` `SET` (all options except `IFDEQ` and `IFDNE`) `DELEX` (same) `SETNX` `SETEX` `PSETEX` `GETSET` `GETDEL`
`MGET` `MSET` `APPEND` `STRLEN` `INCR` `DECR` `INCRBY` `DECRBY` `DEL` `UNLINK` `EXISTS` `TOUCH` `TYPE`
`EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `TTL` `PTTL` `PERSIST` `DBSIZE` `FLUSHALL` `FLUSHDB`
`PING` `ECHO` `SELECT 0` `HELLO` `CLIENT` `CONFIG GET` `INFO` `QUIT`

Two differences from Redis:

- Commands with several keys, like `MSET`, are not atomic across keys: another
  client may see some of them applied before the rest.
- Commands in one pipeline run in order for each key, but not across keys.

## How it works

Each core runs its own event loop and owns one part of the keys, so the data needs no
locks. Values nobody has read lately move to a file on SSD, and reading one back takes
a single disk read. With `--persist`, each core also logs its changes to a file of its
own. More in [`docs/how-it-works.md`](docs/how-it-works.md).

## Tests

```bash
cargo test --release
```

The next one needs Docker. It sends the same random commands to Caz and to a real
Redis and compares every reply, lets 8 processes fight over the same keys, and kills
and restarts Caz again and again to see what is left:

```bash
tests/compat.sh
```

## License

[Apache-2.0](LICENSE)
