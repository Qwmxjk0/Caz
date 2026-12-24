# Benchmarks

The tables are in the [main README](../README.md#benchmarks). What was measured for
the other claims there is in [EVIDENCE.md](EVIDENCE.md).

## Read the numbers with care

- The two large tables were measured without `--persist`, and before the latest
  changes to Caz. In a short comparison of Caz with itself, those made reads and
  pipelines in RAM 6 to 14% faster, changed nothing beyond the noise on SSD, and cut
  the process RAM in the first table to 1.02 GB. The slowest 1% of unpipelined writes took up to 0.8 ms instead of 0.5 to 0.7.
- They come from a Linux VM on a laptop (Apple M4, 10 cores, shared with the load
  generator), not from server hardware. Between rounds the same server often
  moved by 10 to 30%, and Valkey, KeyDB and Garnet by more, so treat close results
  as a tie. Every round is in [`results`](results).
- Disk reads went to the VM's virtual disk, and macOS may have served some of them
  from its own cache. A real NVMe drive will behave differently.
- Caz writes through the Linux page cache, so it can use whatever the container
  has left. With `--dir`, on Linux, it holds its own memory to `--maxmemory`, but
  can be 10 to 15% over for a few seconds while data pours in. Without `--dir` the
  setting counts only the data.
- 4 CPUs is a small server. We have not measured how any of this scales beyond that.
- Garnet can move data to SSD too, but its disk reads hung on this machine with
  every setting we tried, so it is missing from the first table.

## Run them yourself

The two large tables take about 25 minutes and 10 GB of disk. On a laptop, turn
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

This puts the results into the README:

```bash
bench/report.py
```

| Script | Measures |
|---|---|
| `compare.py` | Caz and seven other servers, in RAM or with `--tier` on SSD |
| `persist.sh` | what `--persist` costs, next to Redis with its append-only file |
| `pod.sh` | loading, killing and restarting Caz in small containers |
| `node.mjs` | a variable in Node.js, next to Caz and Redis |
