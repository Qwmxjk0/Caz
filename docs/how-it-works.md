# How Caz works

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
