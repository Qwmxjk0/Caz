//! Tests that drive a shard directly, without a network.

use caz::log::{self, Log, Reader};
use caz::resp::{Span, put_bulk};
use caz::store::{Change, Cmd, Op, Reply, RewriteStep, Shard};
use caz::tier::Tier;
use foldhash::quality::RandomState;
use std::hash::BuildHasher;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};

struct Driver {
    shard: Shard,
    hasher: RandomState,
}

impl Driver {
    fn new(budget: usize, tier: bool) -> Driver {
        let hasher = RandomState::default();
        let tier = tier.then(|| Tier::open(&std::env::temp_dir(), rand_id(), budget).unwrap());
        let mut shard = Shard::new(hasher.clone(), budget, tier);
        shard.now = 1_000_000;
        Driver { shard, hasher }
    }

    /// Runs a command and does the disk I/O the server's threads would do.
    fn run(&mut self, cmd: Cmd, words: &[&[u8]]) -> Vec<u8> {
        let (mut input, mut args) = (vec![], vec![]);
        for w in words {
            let start = input.len() as u32;
            input.extend_from_slice(w);
            args.push(Span { start, end: input.len() as u32 });
        }
        let hash = words.first().map_or(0, |key| self.hasher.hash_one(*key));
        let op = Op { cmd, hash, first: 0, count: args.len() as u32 };
        let (mut out, mut holes) = (vec![], vec![]);
        self.shard.exec(op, &args, &input, &mut Reply { out: &mut out, holes: &mut holes, resp3: false });
        for hole in holes {
            let gap = &mut out[hole.pos..hole.pos + hole.len];
            self.shard.tier.as_ref().unwrap().file.read_exact_at(gap, hole.offset).unwrap();
            if let Some(mut p) = hole.promote {
                p.data = (&*gap).into();
                self.shard.promote(p);
            }
        }
        self.disk();
        out
    }

    fn disk(&mut self) {
        while !self.shard.flushes.is_empty() {
            for f in std::mem::take(&mut self.shard.flushes) {
                let tier = self.shard.tier.as_mut().unwrap();
                tier.file.write_all_at(&f.data, f.offset).unwrap();
                tier.flushed(f.seg, true);
            }
            let Some((seg, len, pin)) = self.shard.tier.as_mut().unwrap().maintain() else { continue };
            let tier = self.shard.tier.as_ref().unwrap();
            let mut data = vec![0; len];
            tier.file.read_exact_at(&mut data, tier.offset(seg)).unwrap();
            self.shard.compact(seg, &data);
            drop(pin);
        }
    }
}

fn rand_id() -> usize {
    RandomState::default().hash_one(std::thread::current().id()) as usize
}

fn bulk(data: &[u8]) -> Vec<u8> {
    let mut out = vec![];
    put_bulk(&mut out, data);
    out
}

fn value(key: u32, version: u32) -> Vec<u8> {
    let size = 100 + (key as usize * 37 + version as usize * 101) % 3000;
    format!("{key}:{version}:").into_bytes().into_iter().cycle().take(size).collect()
}

/// Overwrites a data set ten times the RAM budget again and again. Every value
/// must stay readable, RAM must stay under the limit, and compaction must keep
/// the file from growing without end.
#[test]
fn values_survive_eviction_and_compaction() {
    let budget = 4 << 20;
    let keys = 25_000u32;
    let mut d = Driver::new(budget, true);
    let mut versions = vec![0u32; keys as usize];
    let mut x = 12345u64;
    for i in 0..200_000u32 {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let k = if i < keys { i } else { (x >> 33) as u32 % keys };
        let key = format!("key:{k}");
        if i < keys || x >> 20 & 1 == 0 {
            versions[k as usize] = i;
            assert_eq!(d.run(Cmd::Set, &[key.as_bytes(), &value(k, i)]), b"+OK\r\n");
        } else {
            assert_eq!(d.run(Cmd::Get, &[key.as_bytes()]), bulk(&value(k, versions[k as usize])));
        }
        assert!(d.shard.memory() <= budget + 64 * 1024, "{} bytes in RAM", d.shard.memory());
    }
    for k in 0..keys {
        assert_eq!(d.run(Cmd::Get, &[format!("key:{k}").as_bytes()]), bulk(&value(k, versions[k as usize])));
    }
    let tier = d.shard.tier.as_ref().unwrap();
    assert!(tier.live_bytes > 8 * budget as u64);
    assert!(tier.file_bytes() < 3 * tier.live_bytes, "{} on disk for {}", tier.file_bytes(), tier.live_bytes);
    d.run(Cmd::Flush, &[]);
    assert_eq!((d.shard.len, d.shard.tier.as_ref().unwrap().live_bytes), (0, 0));
}

#[test]
fn without_a_tier_a_full_shard_refuses_writes_but_still_reads() {
    let mut d = Driver::new(1 << 20, false);
    let mut stored = 0;
    while d.run(Cmd::Set, &[format!("k{stored}").as_bytes(), &[7; 1000]]) == b"+OK\r\n" {
        stored += 1;
        assert!(stored < 2000, "the limit was never enforced");
    }
    assert!(stored > 500);
    assert_eq!(d.run(Cmd::Get, &[b"k0"]), bulk(&[7; 1000]));
    d.run(Cmd::Del, &[b"k0"]);
    d.run(Cmd::Del, &[b"k1"]);
    d.shard.now += 1000;
    assert_eq!(d.run(Cmd::Set, &[b"new", &[7; 1000]]), b"+OK\r\n");
}

#[test]
fn expired_keys_leave_without_being_read() {
    let mut d = Driver::new(0, false);
    for i in 0..5000 {
        d.run(Cmd::SetEx, &[format!("t{i}").as_bytes(), b"10", b"some value that needs the heap"]);
    }
    d.run(Cmd::Set, &[b"stays", b"1"]);
    d.shard.now += 9_999;
    d.shard.expire_step(usize::MAX);
    assert_eq!(d.shard.len, 5001);
    d.shard.now += 1;
    assert_eq!(d.run(Cmd::Get, &[b"t42"]), b"$-1\r\n");
    d.shard.expire_step(usize::MAX);
    assert_eq!(d.shard.len, 1);
}

/// The groundwork for replication: a second shard that only receives the
/// change feed must end up with the same data and expiries, whatever the first
/// one did with its memory in between.
#[test]
fn replaying_the_change_feed_rebuilds_the_shard() {
    enum Owned {
        Put(Vec<u8>, Vec<u8>, u64),
        Append(Vec<u8>, Vec<u8>),
        Expiry(Vec<u8>, u64),
        Del(Vec<u8>),
        Clear,
    }
    let log: Arc<Mutex<Vec<(u64, Owned)>>> = Arc::default();
    let mut main = Driver::new(3 << 20, true);
    let sink = log.clone();
    main.shard.feed = Some(Box::new(move |seq, change| {
        let owned = match change {
            Change::Put { key, val, expiry } => Owned::Put(key.into(), val.into(), expiry),
            Change::Append { key, tail } => Owned::Append(key.into(), tail.into()),
            Change::Expiry { key, at } => Owned::Expiry(key.into(), at),
            Change::Del { key } => Owned::Del(key.into()),
            Change::Clear => Owned::Clear,
        };
        sink.lock().unwrap().push((seq, owned));
    }));
    let mut x = 99u64;
    for i in 0..60_000u32 {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let k = (x >> 33) as u32 % 6000;
        let (key, val) = (format!("key:{k}"), value(k, i));
        let key = key.as_bytes();
        match (x >> 20) % 12 {
            0 => main.run(Cmd::Incr, &[format!("n:{}", k % 50).as_bytes()]),
            1 => main.run(Cmd::Append, &[key, b"tail"]),
            2 => main.run(Cmd::Del, &[key]),
            3 => main.run(Cmd::PExpire, &[key, b"500"]),
            4 => main.run(Cmd::Persist, &[key]),
            5 => main.run(Cmd::GetDel, &[key]),
            6 => main.run(Cmd::Set, &[key, &val, b"PX", b"900"]),
            7 => main.run(Cmd::Set, &[key, &val, b"KEEPTTL"]),
            8 => {
                // Whatever the key holds, wherever it is, this must match it.
                let old = main.run(Cmd::Get, &[key]);
                match old.strip_suffix(b"\r\n").and_then(|r| r.splitn(2, |&b| b == b'\n').nth(1)) {
                    Some(old) if i % 2 == 0 => {
                        assert_eq!(main.run(Cmd::Set, &[key, &val, b"IFEQ", old]), b"+OK\r\n");
                        assert_eq!(main.run(Cmd::DelEx, &[key, b"IFEQ", &val[1..]]), b":0\r\n");
                        vec![]
                    }
                    Some(old) => main.run(Cmd::DelEx, &[key, b"IFEQ", old]),
                    None => main.run(Cmd::DelEx, &[key, b"IFEQ", b""]),
                }
            }
            _ => main.run(Cmd::Set, &[key, &val]),
        };
        if i == 20_000 {
            main.run(Cmd::Flush, &[]);
        }
        main.shard.now += 1;
        if i % 100 == 0 {
            main.shard.expire_step(1000);
        }
    }
    assert!(main.shard.tier.as_ref().unwrap().live_bytes > 0, "nothing was spilled");

    let mut copy = Driver::new(0, false);
    for (i, (seq, change)) in log.lock().unwrap().iter().enumerate() {
        assert_eq!(*seq, i as u64 + 1, "gap in the sequence");
        copy.shard
            .apply(match change {
                Owned::Put(key, val, expiry) => Change::Put { key, val, expiry: *expiry },
                Owned::Append(key, tail) => Change::Append { key, tail },
                Owned::Expiry(key, at) => Change::Expiry { key, at: *at },
                Owned::Del(key) => Change::Del { key },
                Owned::Clear => Change::Clear,
            })
            .unwrap();
    }
    assert_eq!((copy.shard.len, copy.shard.seq), (main.shard.len, main.shard.seq));
    copy.shard.now = main.shard.now;
    let names = (0..6000).map(|k| format!("key:{k}")).chain((0..50).map(|k| format!("n:{k}")));
    for key in names {
        for cmd in [Cmd::PTtl, Cmd::Get] {
            assert_eq!(copy.run(cmd, &[key.as_bytes()]), main.run(cmd, &[key.as_bytes()]), "{key}");
        }
    }
}

/// Rewrites the log while commands go on, and checks that the new log is
/// complete by itself. That is what allows the old one to be deleted.
#[test]
fn a_rewritten_log_is_complete() {
    let dir = std::env::temp_dir().join(format!("caz-test-{}", rand_id()));
    std::fs::create_dir(&dir).unwrap();
    let mut main = Driver::new(8 << 20, true);
    let mut seed = 7u64;
    let mut random = |n: u64| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 33) % n
    };
    let mut names: Vec<String> = (0..8000).map(|k| format!("key:{k}")).collect();
    names.push("never".into());
    let (mut spilled, mut segments) = (false, 0);
    for generation in 1..=6 {
        let file = log::create(&dir, generation, 1).unwrap().pop().unwrap();
        if main.shard.log.is_none() {
            main.shard.log = Some(Log::new(file));
        } else {
            assert!(main.shard.start_rewrite(Log::new(file)).is_ok());
        }
        let mut commands = 0;
        loop {
            let key = names[random(8000) as usize].as_bytes();
            let val = vec![b'a' + random(26) as u8; 100 + random(4000) as usize];
            match random(20) {
                0 => main.run(Cmd::Del, &[key]),
                1 => main.run(Cmd::Append, &[key, b"tail"]),
                2 => main.run(Cmd::PExpire, &[key, b"3000"]),
                3 => main.run(Cmd::Persist, &[key]),
                4..8 => main.run(Cmd::Get, &[key]),
                8 if random(4000) == 0 => main.run(Cmd::Flush, &[]),
                _ => main.run(Cmd::Set, &[key, &val]),
            };
            main.shard.now += random(3) / 2;
            commands += 1;
            if generation == 1 {
                if commands == 30_000 {
                    break;
                }
                continue;
            }
            match main.shard.rewrite_step(3000) {
                RewriteStep::Wait => {}
                RewriteStep::Done => break,
                RewriteStep::Read(seg) => {
                    let tier = main.shard.tier.as_ref().unwrap();
                    let (offset, len, _pin) = tier.segment(seg).unwrap();
                    let mut data = vec![0; len];
                    tier.file.read_exact_at(&mut data, offset).unwrap();
                    segments += 1;
                    // Things go on while the segment is being read.
                    for _ in 0..random(50) {
                        main.run(Cmd::Set, &[names[random(8000) as usize].as_bytes(), &val]);
                    }
                    main.shard.rewrite_segment(seg, Some(&data));
                }
            }
        }
        spilled |= main.shard.tier.as_ref().unwrap().live_bytes > 1 << 20;
        assert!(main.shard.log.as_mut().unwrap().commit());

        let mut copy = Driver::new(0, false);
        let mut reader = Reader::open(&dir.join(format!("caz-{generation}-0.log"))).unwrap();
        while let Some(frame) = reader.next_frame().unwrap() {
            log::changes(frame).for_each(|c| copy.shard.apply(c).unwrap());
        }
        assert_eq!(reader.ignored(), 0);
        assert_eq!(copy.shard.len, main.shard.len, "generation {generation}");
        copy.shard.now = main.shard.now;
        for key in &names {
            for cmd in [Cmd::PTtl, Cmd::Get] {
                assert_eq!(copy.run(cmd, &[key.as_bytes()]), main.run(cmd, &[key.as_bytes()]), "{key} in {generation}");
            }
        }
    }
    assert!(spilled && segments > 0, "no values on SSD, so that was not tested");
    std::fs::remove_dir_all(&dir).unwrap();
}
