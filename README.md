# Caz

A key-value server for data that has outgrown your RAM. It speaks the Redis
protocol, uses every core, and moves the values you rarely read to SSD instead
of evicting them.

![Redis and Caz each get 256 MB of memory and a million 1 kB sessions. Redis has 246,837 left, Caz has all 1,000,000.](demo/demo.svg)

This is a recording of [`demo/demo.sh`](demo/demo.sh), which you can run yourself.

## Quick start

From a clone of this repository:

```bash
docker build -t caz .
docker run -p 6379:6379 -v caz-data:/data caz --maxmemory 1gb --dir /data --persist
redis-cli set hello world EX 60
```

In a container with a memory limit you can leave `--maxmemory` out: Caz then uses
75% of the limit. On Kubernetes, start from
[`deploy/kubernetes.yaml`](deploy/kubernetes.yaml), where the size of the server
is three numbers: memory, CPU and disk. There is no published image yet, so
build it and push it to your own registry first.

> **Status: early.** Strings and expiry only. Data survives a restart with
> `--persist`, but there is no replication, so no failover, and no password. Use it
> on a network you trust, for data you could rebuild.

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

Without `--persist`, Caz did 1,079k, 6,466k and 1,146k in the same run. How this and
the other claims here were measured, and what they do not show, is in
[`bench/EVIDENCE.md`](bench/EVIDENCE.md).

### Read these numbers with care

- They were measured without `--persist`, and before the latest changes to Caz. In a short comparison of
  Caz with itself, those made reads and pipelines in RAM 6 to 14% faster, changed
  nothing beyond the noise on SSD, and cut the process RAM in the first table to
  1.02 GB. The slowest 1% of unpipelined writes took up to 0.8 ms instead of 0.5 to 0.7.
- They come from a Linux VM on a laptop (Apple M4, 10 cores, shared with the load
  generator), not from server hardware. Between rounds the same server often
  moved by 10 to 30%, and Valkey, KeyDB and Garnet by more, so treat close results
  as a tie. Every round is in `bench/results`.
- Disk reads went to the VM's virtual disk, and macOS may have served some of them
  from its own cache. A real NVMe drive will behave differently.
- Caz writes through the Linux page cache, so it can use whatever the container
  has left. With `--dir`, on Linux, it holds its own memory to `--maxmemory`, but
  can be 10 to 15% over for a few seconds while data pours in. Without `--dir` the
  setting counts only the data.
- 4 CPUs is a small server. We have not measured how any of this scales beyond that.
- Garnet can move data to SSD too, but its disk reads hung on this machine with
  every setting we tried, so it is missing from the first table.

Run them yourself; it takes about 25 minutes and 10 GB of disk. On a laptop, turn
low-power mode off first: it more than halved every result here.

```bash
docker build -t caz:dev .
```

```bash
bench/compare.py --rounds 3 --seconds 3 --out bench/results/memory.json
```

```bash
bench/compare.py --tier --rounds 3 --seconds 4 --out bench/results/tier.json
```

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

## Many pods, one key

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

- **One shard per core.** Each thread runs its own event loop and owns one part
  of the keys, so the data needs no locks. A pipeline is split by shard, sent to
  the owners as one message each, and the replies are put back in order. Under
  load a thread waits 10 µs for more work before it sleeps, because waking it is
  what costs most in passing a message.
- **One allocation per key.** Key, value and expiry are packed together with 3
  bytes of overhead, or 11 with an expiry; the hash table holds only a pointer.
- **SSD as overflow.** When memory runs out, a clock hand finds values nobody
  has read lately and appends them to a file in large segments. Their location
  stays in RAM, so reading one takes a single disk read, done by separate
  threads. A value that is read twice moves back. Segments that are mostly dead
  get compacted.
- **Memory that is really given back.** Moving values out leaves holes that the
  system cannot reuse, so entries are moved together along the way, and ten times
  a second the process compares its real size with the limit and corrects itself.
- **A log per shard.** Every change to a shard passes through one place, which adds
  it to the shard's file; one write covers all connections of a round. On start all
  shards read all files, so the number of cores may change. Rewriting a log needs no
  fork: the shard goes on logging to a new file and adds the older keys bit by bit.
- **Ready for replication.** The same feed can bring a second copy of a shard up to
  date, which a test checks. Sending it over a network, and failover, are not
  written yet.

## Tests

```bash
cargo test --release
```

`tests/compat.py` sends the same random commands to Caz and to a real Redis and
compares every reply. This runs it with and without values on SSD, using Docker
for Redis:

```bash
tests/compat.sh
```

The same script then runs `tests/pods.py`, in which 8 processes fight over the same
counters, sessions and locks, against Redis and against Caz; and `tests/restart.py`,
which kills Caz again and again, restarts it, and compares what is left with Redis
and with what clients were told.

CI runs both on Linux, and the first one on macOS too, for every pull request and
every push to `main`.

## License

[Apache-2.0](LICENSE)
