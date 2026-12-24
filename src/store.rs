//! One shard of the keyspace. Exactly one thread ever touches it, so there are
//! no locks and no atomics on the data path.

use crate::entry::{Entry, Val};
use crate::log::Log;
use crate::resp::*;
use crate::tier::{self, Flush, Found, Loc, Pin, Tier};
use foldhash::quality::RandomState;
use hashbrown::HashTable;
use hashbrown::hash_table::Entry as Slot;
use std::hash::BuildHasher;
use std::io;

fn is_digest_option(word: &[u8]) -> bool {
    word.eq_ignore_ascii_case(b"IFDEQ") || word.eq_ignore_ascii_case(b"IFDNE")
}

/// Each shard is split into many small tables, so that growing one is a short
/// pause instead of a rehash of everything.
const TABLES: usize = 256;
const OOM: &str = "OOM command not allowed when used memory > 'maxmemory'.";
const SYNTAX: &str = "ERR syntax error";
const DISK: &str = "ERR could not read the value from disk";
const NO_DIGEST: &str = "ERR Caz does not support IFDEQ and IFDNE; compare the value itself with IFEQ or IFNE";
const NO_LOG: &str = "MISCONF Caz cannot write to its log on disk, so it accepts no changes until that works again.";
const NOT_INT: &str = "ERR value is not an integer or out of range";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cmd {
    Get,
    Set,
    SetNx,
    SetEx,
    PSetEx,
    GetSet,
    GetDel,
    Del,
    DelEx,
    Exists,
    Append,
    Strlen,
    Incr,
    Decr,
    IncrBy,
    DecrBy,
    Expire,
    PExpire,
    ExpireAt,
    PExpireAt,
    Ttl,
    PTtl,
    Persist,
    Type,
    DbSize,
    Flush,
}

impl Cmd {
    fn only_reads(self) -> bool {
        matches!(self, Cmd::Get | Cmd::Exists | Cmd::Strlen | Cmd::Ttl | Cmd::PTtl | Cmd::Type | Cmd::DbSize)
    }
}

/// A command for one shard. Its arguments (key first, command name left out)
/// are `args[first..first + count]` of the batch it travels in.
#[derive(Clone, Copy, Debug)]
pub struct Op {
    pub cmd: Cmd,
    pub hash: u64,
    pub first: u32,
    pub count: u32,
}

/// A gap left in a reply for a value that has to come from disk.
pub struct Hole {
    pub pos: usize,
    pub len: usize,
    pub offset: u64,
    pub pin: Pin,
    /// Set when the value should move back to RAM once it has been read.
    pub promote: Option<Promote>,
}

pub struct Promote {
    pub hash: u64,
    pub key: Box<[u8]>,
    pub loc: Loc,
    pub data: Box<[u8]>,
}

/// One change to a shard, as its effect rather than the command that caused
/// it: expiries are absolute and INCR carries its result, so replaying the
/// changes in order on another machine gives the same data.
#[derive(Debug, PartialEq, Eq)]
pub enum Change<'a> {
    Put { key: &'a [u8], val: &'a [u8], expiry: u64 },
    Append { key: &'a [u8], tail: &'a [u8] },
    Expiry { key: &'a [u8], at: u64 },
    Del { key: &'a [u8] },
    Clear,
}

impl Change<'_> {
    pub fn key(&self) -> &[u8] {
        match self {
            Change::Put { key, .. } | Change::Append { key, .. } | Change::Expiry { key, .. } | Change::Del { key } => {
                key
            }
            Change::Clear => &[],
        }
    }
}

/// Receives every change with its sequence number.
pub type Feed = Box<dyn FnMut(u64, Change) + Send>;

/// Progress in copying the data to a new log. See `log`.
#[derive(Default)]
struct Rewrite {
    /// The next table to go through.
    hand: usize,
    /// Segments with values the new log does not have yet.
    segments: Vec<u32>,
    /// One of them is being read.
    reading: bool,
    /// This pass over the tables came across something not yet copied.
    found: bool,
}

pub enum RewriteStep {
    /// Read this segment and pass it to `rewrite_segment`.
    Read(u32),
    Wait,
    Done,
}

pub struct Shard {
    tables: Vec<HashTable<Entry>>,
    hasher: RandomState,
    pub now: u64,
    pub len: usize,
    volatile: usize,
    heap: usize,
    table_bytes: usize,
    /// RAM for keys and values; 0 means no limit.
    limit: usize,
    /// How far to stay below the limit, to make up for what `heap` cannot see:
    /// holes in the allocator's pages, connections, buffers.
    trim: usize,
    pub tier: Option<Tier>,
    /// Segment writes for the caller to hand to the I/O threads.
    pub flushes: Vec<Flush>,
    evict_hand: usize,
    expire_hand: usize,
    /// Until when to not bother looking for more to evict.
    full_until: u64,
    /// The same for `trim`, which may ask for more than there is to evict.
    trimmed_until: u64,
    /// Values read from disk while the shard waited.
    pub disk_reads: u64,
    /// Number of the last change made to this shard.
    pub seq: u64,
    /// Where replication will attach. Nothing in the server sets it yet.
    pub feed: Option<Feed>,
    /// Where changes go to survive a restart, if they should.
    pub log: Option<Log>,
    /// Entries with this mark are complete in the current log. Without a
    /// rewrite going on, all have it.
    mark: bool,
    rewrite: Option<Rewrite>,
}

#[inline]
fn table_of(hash: u64) -> usize {
    (hash >> 40) as usize % TABLES
}

impl Shard {
    pub fn new(hasher: RandomState, budget: usize, tier: Option<Tier>) -> Shard {
        let reserve = tier.as_ref().map_or(0, Tier::reserve);
        Shard {
            tables: (0..TABLES).map(|_| HashTable::new()).collect(),
            hasher,
            now: 0,
            len: 0,
            volatile: 0,
            heap: 0,
            table_bytes: 0,
            limit: if budget == 0 { 0 } else { budget.saturating_sub(reserve).max(1) },
            trim: 0,
            tier,
            flushes: vec![],
            evict_hand: 0,
            expire_hand: 0,
            full_until: 0,
            trimmed_until: 0,
            disk_reads: 0,
            seq: 0,
            feed: None,
            log: None,
            mark: false,
            rewrite: None,
        }
    }

    /// Asks the shard to stay `bytes` below its limit.
    pub fn set_trim(&mut self, bytes: usize) {
        if self.tier.is_some() {
            self.trim = bytes.min(self.limit / 4 * 3);
            self.has_room();
            if self.trim > 0 {
                // Nothing goes back to the system before the allocator is asked.
                unsafe { libmimalloc_sys::mi_collect(false) }
            }
        }
    }

    pub fn memory(&self) -> usize {
        self.data_memory() + self.tier.as_ref().map_or(0, Tier::memory)
    }

    #[inline]
    fn data_memory(&self) -> usize {
        self.heap + self.table_bytes
    }

    /// The one place every change to the data goes through. Moving a value
    /// between RAM and SSD is not a change.
    #[inline]
    fn record(&mut self, change: Change) {
        self.seq += 1;
        if let Some(log) = &mut self.log
            && change != Change::Clear
        {
            log.append(&change);
        }
        if let Some(feed) = &mut self.feed {
            feed(self.seq, change);
        }
    }

    /// Applies a change made earlier or by another copy of this shard. Its time
    /// may lie in the past, so nothing here looks at the clock.
    pub fn apply(&mut self, change: Change) -> io::Result<()> {
        match change {
            Change::Put { key, val, expiry } => self.put(self.hasher.hash_one(key), key, val, Some(expiry)),
            Change::Append { key, tail } => {
                self.extend(self.hasher.hash_one(key), key, tail)?;
            }
            Change::Expiry { key, at } => {
                self.set_expiry(self.hasher.hash_one(key), key, at);
            }
            Change::Del { key } => {
                self.remove(self.hasher.hash_one(key), key);
            }
            Change::Clear => self.clear(),
        }
        // Even if there is no room left, a change already made has to stand.
        self.has_room();
        Ok(())
    }

    // ---- entries ----------------------------------------------------------

    /// The live entry for a key. An expired one is removed on the way.
    #[inline]
    fn get(&mut self, hash: u64, key: &[u8]) -> Option<&mut Entry> {
        let table = &mut self.tables[table_of(hash)];
        if self.volatile > 0 && table.find(hash, |e| e.key() == key).is_some_and(|e| e.expired(self.now)) {
            self.remove(hash, key);
            return None;
        }
        self.tables[table_of(hash)].find_mut(hash, |e| e.key() == key)
    }

    /// Accounts for an entry that is leaving the table.
    fn forget(&mut self, e: &Entry) {
        self.len -= 1;
        self.volatile -= (e.expiry() != 0) as usize;
        self.heap -= e.memory();
        if let Some(loc) = e.cold() {
            self.tier.as_mut().unwrap().release(e.key().len(), loc);
        }
    }

    fn remove(&mut self, hash: u64, key: &[u8]) -> bool {
        let Ok(slot) = self.tables[table_of(hash)].find_entry(hash, |e| e.key() == key) else {
            return false;
        };
        let (entry, _) = slot.remove();
        self.forget(&entry);
        self.record(Change::Del { key });
        true
    }

    /// Sets (or with 0 clears) the expiry of a key, returning whether it exists.
    fn set_expiry(&mut self, hash: u64, key: &[u8], at: u64) -> bool {
        let Some(e) = self.tables[table_of(hash)].find_mut(hash, |e| e.key() == key) else { return false };
        self.volatile = self.volatile + (at != 0) as usize - (e.expiry() != 0) as usize;
        let memory = e.memory();
        e.set_expiry(at);
        self.heap = self.heap + e.memory() - memory;
        self.record(Change::Expiry { key, at });
        true
    }

    /// Stores a value. `expiry` of None keeps whatever expiry the key has.
    fn put(&mut self, hash: u64, key: &[u8], val: &[u8], expiry: Option<u64>) {
        let table = &mut self.tables[table_of(hash)];
        let before = table.allocation_size();
        let hasher = &self.hasher;
        let at;
        match table.entry(hash, |e| e.key() == key, |e| hasher.hash_one(e.key())) {
            Slot::Occupied(mut slot) => {
                let e = slot.get_mut();
                let (old, cold, memory) = (e.expiry(), e.cold(), e.memory());
                at = expiry.unwrap_or(old);
                e.set(val, at);
                e.set_used(true);
                e.set_logged(self.mark);
                self.heap = self.heap + e.memory() - memory;
                self.volatile = self.volatile + (at != 0) as usize - (old != 0) as usize;
                if let Some(loc) = cold {
                    self.tier.as_mut().unwrap().release(key.len(), loc);
                }
            }
            Slot::Vacant(slot) => {
                at = expiry.unwrap_or(0);
                let mut e = Entry::new(key, val, at);
                e.set_logged(self.mark);
                self.heap += e.memory();
                self.volatile += (at != 0) as usize;
                self.len += 1;
                slot.insert(e);
                self.table_bytes += self.tables[table_of(hash)].allocation_size() - before;
            }
        }
        self.record(Change::Put { key, val, expiry: at });
    }

    // ---- memory limit -----------------------------------------------------

    /// Makes room if over the limit. False if there is nothing left to move.
    #[inline]
    fn has_room(&mut self) -> bool {
        self.limit == 0 || self.data_memory() <= self.limit - self.trim || self.make_room()
    }

    #[cold]
    fn make_room(&mut self) -> bool {
        if self.data_memory() <= self.limit {
            // Only the trim is missing. It may ask for more than there is, so
            // search in short bursts, and rarely if that finds little.
            let before = self.data_memory();
            if self.now >= self.trimmed_until && !self.evict_to(self.limit - self.trim, TABLES / 2) {
                let productive = self.data_memory() < before - before / 64;
                self.trimmed_until = self.now + if productive { 10 } else { 200 };
            }
            return true;
        }
        // The first lap clears the "used" marks, the second moves the values.
        if self.now < self.full_until {
            return false;
        }
        let fits = self.evict_to(self.limit, 2 * TABLES);
        if !fits {
            self.full_until = self.now + 100;
        }
        fits
    }

    fn evict_to(&mut self, target: usize, steps: usize) -> bool {
        for _ in 0..steps {
            self.evict_step();
            if self.data_memory() <= target {
                return true;
            }
        }
        false
    }

    /// Runs the clock hand over one table, moving idle values to disk and
    /// closing the holes that earlier moves left in memory.
    fn evict_step(&mut self) {
        let Some(tier) = &mut self.tier else { return };
        let table = &mut self.tables[self.evict_hand];
        self.evict_hand = (self.evict_hand + 1) % TABLES;
        for e in table.iter_mut() {
            let used = e.used();
            e.set_used(false);
            match e.val() {
                Val::Bytes(val) if !used && tier.accepts(val.len()) => {
                    let (loc, flush) = tier.append(e.key(), val);
                    if let Some(flush) = flush {
                        Self::submit(tier, &mut self.flushes, flush);
                    }
                    let memory = e.memory();
                    e.set_cold(loc);
                    self.heap = self.heap + e.memory() - memory;
                }
                _ => {
                    e.defragment();
                }
            }
        }
    }

    fn submit(tier: &mut Tier, flushes: &mut Vec<Flush>, flush: Flush) {
        use std::os::unix::fs::FileExt;
        if tier.backlogged() {
            let ok = tier.file.write_all_at(&flush.data, flush.offset).is_ok();
            tier.flushed(flush.seg, ok);
        } else {
            flushes.push(flush);
        }
    }

    /// Moves a value that keeps being read back into RAM.
    pub fn promote(&mut self, p: Promote) {
        self.warm(p.hash, &p.key, p.loc, &p.data);
        self.has_room();
    }

    /// Puts data read from disk back in place, unless the value has been
    /// overwritten or moved since.
    fn warm(&mut self, hash: u64, key: &[u8], loc: Loc, data: &[u8]) {
        let Some(e) = self.tables[table_of(hash)].find_mut(hash, |e| e.key() == key) else { return };
        if e.cold() != Some(loc) {
            return;
        }
        let memory = e.memory();
        e.set(data, e.expiry());
        e.set_used(true);
        self.heap = self.heap + e.memory() - memory;
        self.tier.as_mut().unwrap().release(key.len(), loc);
    }

    /// Rewrites what is still live in a mostly dead segment.
    pub fn compact(&mut self, seg: u32, data: &[u8]) {
        let tier = self.tier.as_mut().unwrap();
        for (key, loc) in tier::records(seg, data) {
            let hash = self.hasher.hash_one(key);
            let Some(e) = self.tables[table_of(hash)].find_mut(hash, |e| e.key() == key) else { continue };
            if e.cold() != Some(loc) {
                continue;
            }
            let val = &data[loc.off as usize..(loc.off + loc.len) as usize];
            let (new, flush) = tier.append(key, val);
            if let Some(flush) = flush {
                Self::submit(tier, &mut self.flushes, flush);
            }
            e.set_cold(new);
            tier.release(key.len(), loc);
        }
        tier.compaction_done();
    }

    /// Background expiry: scans tables until `budget` entries were looked at.
    pub fn expire_step(&mut self, budget: usize) {
        let mut seen = 0;
        for _ in 0..TABLES {
            if self.volatile == 0 || seen >= budget {
                return;
            }
            let i = self.expire_hand;
            self.expire_hand = (i + 1) % TABLES;
            let now = self.now;
            seen += self.tables[i].len();
            let dead: Vec<Entry> = self.tables[i].extract_if(|e| e.expired(now)).collect();
            for e in &dead {
                self.forget(e);
                self.record(Change::Del { key: e.key() });
            }
        }
    }

    fn clear(&mut self) {
        for i in 0..TABLES {
            let mut table = std::mem::take(&mut self.tables[i]);
            for e in table.drain() {
                self.forget(&e);
                if let Some(log) = &mut self.log {
                    log.append(&Change::Del { key: e.key() });
                }
            }
        }
        self.table_bytes = 0;
        self.full_until = 0;
        self.record(Change::Clear);
    }

    // ---- log --------------------------------------------------------------

    /// Moves on to an empty log, and starts copying the data to it. Gives the
    /// log back if the current one is not complete yet.
    pub fn start_rewrite(&mut self, new: Log) -> Result<(), Log> {
        if !self.log.as_mut().unwrap().commit() {
            return Err(new);
        }
        self.log = Some(new);
        self.mark = !self.mark;
        self.rewrite = Some(Rewrite::default());
        Ok(())
    }

    pub fn rewriting(&self) -> bool {
        self.rewrite.is_some()
    }

    /// Copies up to about `budget` bytes.
    pub fn rewrite_step(&mut self, budget: usize) -> RewriteStep {
        let (Some(rewrite), Some(log)) = (&mut self.rewrite, &mut self.log) else { return RewriteStep::Wait };
        if rewrite.reading || log.refuses() {
            return RewriteStep::Wait;
        }
        let mut copied = 0;
        let stop = rewrite.hand + 16;
        while rewrite.hand < TABLES {
            if rewrite.hand == stop {
                return RewriteStep::Wait;
            }
            for e in self.tables[rewrite.hand].iter_mut().filter(|e| e.logged() != self.mark) {
                rewrite.found = true;
                if copied >= budget {
                    return RewriteStep::Wait;
                }
                let val = match e.val() {
                    Val::Bytes(val) => val,
                    Val::Cold(loc) => match self.tier.as_ref().unwrap().find(loc) {
                        Found::Memory(val) => val,
                        Found::Disk { .. } => {
                            rewrite.segments.push(loc.seg);
                            continue;
                        }
                    },
                };
                copied += e.key().len() + val.len() + 32;
                log.append(&Change::Put { key: e.key(), val, expiry: e.expiry() });
                e.set_logged(self.mark);
            }
            rewrite.segments.sort_unstable();
            rewrite.segments.dedup();
            rewrite.hand += 1;
        }
        while let Some(seg) = rewrite.segments.pop() {
            if self.tier.as_ref().unwrap().segment(seg).is_some() {
                rewrite.reading = true;
                return RewriteStep::Read(seg);
            }
        }
        // Values can have moved to other segments meanwhile, so look again
        // until a whole pass finds everything marked. Marks are never lost.
        if rewrite.found {
            (rewrite.hand, rewrite.found) = (0, false);
            return RewriteStep::Wait;
        }
        self.rewrite = None;
        RewriteStep::Done
    }

    /// Copies what is still live in a segment, or tries later if it could not
    /// be read.
    pub fn rewrite_segment(&mut self, seg: u32, data: Option<&[u8]>) {
        let (Some(rewrite), Some(log)) = (&mut self.rewrite, &mut self.log) else { return };
        rewrite.reading = false;
        for (key, loc) in tier::records(seg, data.unwrap_or_default()) {
            let hash = self.hasher.hash_one(key);
            let Some(e) = self.tables[table_of(hash)].find_mut(hash, |e| e.key() == key) else { continue };
            if e.cold() == Some(loc) && e.logged() != self.mark {
                let val = &data.unwrap()[loc.off as usize..(loc.off + loc.len) as usize];
                log.append(&Change::Put { key, val, expiry: e.expiry() });
                e.set_logged(self.mark);
            }
        }
    }

    // ---- commands ---------------------------------------------------------

    /// Writes a value as a bulk reply, or leaves a hole for it if it is on disk.
    #[inline]
    fn reply(&mut self, hash: u64, key: &[u8], ctx: &mut Reply) {
        let limited = self.limit != 0;
        let Some(e) = self.get(hash, key) else { return put_null(ctx.out, ctx.resp3) };
        let recent = e.used();
        if limited {
            e.set_used(true);
        }
        let loc = match e.val() {
            Val::Cold(loc) => loc,
            Val::Bytes(val) => return put_bulk(ctx.out, val),
        };
        match self.tier.as_ref().unwrap().find(loc) {
            Found::Memory(data) => put_bulk(ctx.out, data),
            Found::Disk { offset, pin } => {
                let len = loc.len as usize;
                put_header(ctx.out, b'$', len);
                let pos = ctx.out.len();
                ctx.out.resize(pos + len, 0);
                ctx.out.extend_from_slice(b"\r\n");
                // Only a second read since the hand passed earns a place in RAM.
                let promote = recent.then(|| Promote { hash, key: key.into(), loc, data: Box::default() });
                ctx.holes.push(Hole { pos, len, offset, pin, promote });
            }
        }
    }

    pub fn exec(&mut self, op: Op, args: &[Span], input: &[u8], ctx: &mut Reply) {
        let args = &args[op.first as usize..(op.first + op.count) as usize];
        let arg = |i: usize| args[i].of(input);
        let hash = op.hash;
        if self.log.as_ref().is_some_and(Log::refuses) && !op.cmd.only_reads() {
            return put_error(ctx.out, NO_LOG);
        }
        match op.cmd {
            Cmd::Get => self.reply(hash, arg(0), ctx),
            Cmd::Set => {
                if args.len() == 2 {
                    return self.store(hash, arg(0), arg(1), Some(0), ctx.out);
                }
                self.set(hash, args, input, ctx);
            }
            Cmd::SetNx => {
                if self.get(hash, arg(0)).is_some() {
                    return put_int(ctx.out, 0);
                }
                if !self.has_room() {
                    return put_error(ctx.out, OOM);
                }
                self.put(hash, arg(0), arg(1), Some(0));
                put_int(ctx.out, 1);
            }
            Cmd::SetEx | Cmd::PSetEx => {
                let (unit, name) = if op.cmd == Cmd::SetEx { (1000, "setex") } else { (1, "psetex") };
                match self.deadline(arg(1), unit, false, name) {
                    Ok(at) => self.store(hash, arg(0), arg(2), Some(at), ctx.out),
                    Err(e) => put_error(ctx.out, &e),
                }
            }
            Cmd::GetSet => {
                if !self.has_room() {
                    return put_error(ctx.out, OOM);
                }
                self.reply(hash, arg(0), ctx);
                self.put(hash, arg(0), arg(1), Some(0));
            }
            Cmd::GetDel => {
                self.reply(hash, arg(0), ctx);
                self.remove(hash, arg(0));
            }
            Cmd::Del => {
                let found = self.get(hash, arg(0)).is_some() && self.remove(hash, arg(0));
                put_int(ctx.out, found as i64);
            }
            Cmd::DelEx => self.delete_if(hash, args, input, ctx.out),
            Cmd::Exists => {
                let found = self.get(hash, arg(0)).is_some();
                put_int(ctx.out, found as i64);
            }
            Cmd::Strlen => {
                let len = self.get(hash, arg(0)).map_or(0, |e| e.val_len());
                put_int(ctx.out, len as i64);
            }
            Cmd::Type => {
                let found = self.get(hash, arg(0)).is_some();
                ctx.out.extend_from_slice(if found { b"+string\r\n" } else { b"+none\r\n" });
            }
            Cmd::Append => self.append(hash, arg(0), arg(1), ctx.out),
            Cmd::Incr => self.add(hash, arg(0), Some(1), ctx.out),
            Cmd::Decr => self.add(hash, arg(0), Some(-1), ctx.out),
            Cmd::IncrBy => self.add(hash, arg(0), parse_i64(arg(1)), ctx.out),
            Cmd::DecrBy => match parse_i64(arg(1)) {
                Some(i64::MIN) => put_error(ctx.out, "ERR decrement would overflow"),
                n => self.add(hash, arg(0), n.map(|n| -n), ctx.out),
            },
            Cmd::Expire | Cmd::PExpire | Cmd::ExpireAt | Cmd::PExpireAt => {
                self.expire(op.cmd, hash, args, input, ctx.out)
            }
            Cmd::Ttl | Cmd::PTtl => {
                let now = self.now;
                let left = match self.get(hash, arg(0)).map(|e| e.expiry()) {
                    None => -2,
                    Some(0) => -1,
                    Some(at) if op.cmd == Cmd::PTtl => (at - now) as i64,
                    Some(at) => ((at - now + 500) / 1000) as i64,
                };
                put_int(ctx.out, left);
            }
            Cmd::Persist => {
                let had = self.get(hash, arg(0)).is_some_and(|e| e.expiry() != 0);
                if had {
                    self.set_expiry(hash, arg(0), 0);
                }
                put_int(ctx.out, had as i64);
            }
            Cmd::DbSize => put_int(ctx.out, self.len as i64),
            Cmd::Flush => {
                self.clear();
                ctx.out.extend_from_slice(b"+OK\r\n");
            }
        }
    }

    #[inline]
    fn store(&mut self, hash: u64, key: &[u8], val: &[u8], expiry: Option<u64>, out: &mut Vec<u8>) {
        if !self.has_room() {
            return put_error(out, OOM);
        }
        self.put(hash, key, val, expiry);
        out.extend_from_slice(b"+OK\r\n");
    }

    /// Turns a TTL or timestamp argument into Unix milliseconds.
    fn deadline(&self, arg: &[u8], unit: i64, absolute: bool, cmd: &str) -> Result<u64, String> {
        let n = parse_i64(arg).ok_or(NOT_INT)?;
        let base = if absolute { 0 } else { self.now as i64 };
        n.checked_mul(unit)
            .filter(|&ms| ms > 0)
            .and_then(|ms| ms.checked_add(base))
            .map(|ms| ms as u64)
            .ok_or_else(|| format!("ERR invalid expire time in '{cmd}' command"))
    }

    /// Whether a key's value is exactly `want`; None if there is no such key.
    ///
    /// Comparing and acting on the result have to be one step, so this waits
    /// for the disk if it must. A cold value of another length never needs it.
    fn compare(&mut self, hash: u64, key: &[u8], want: &[u8]) -> io::Result<Option<bool>> {
        let Some(e) = self.get(hash, key) else { return Ok(None) };
        let loc = match e.val() {
            Val::Bytes(val) => return Ok(Some(val == want)),
            Val::Cold(loc) if loc.len as usize != want.len() => return Ok(Some(false)),
            Val::Cold(loc) => loc,
        };
        self.disk_reads += 1;
        let data = self.tier.as_ref().unwrap().read_now(loc)?;
        let equal = data == want;
        if !equal {
            // Clients retry after a mismatch: spare them the next read.
            self.warm(hash, key, loc, &data);
        }
        Ok(Some(equal))
    }

    /// DELEX: deletes a key only if its value is, or is not, the given one.
    fn delete_if(&mut self, hash: u64, args: &[Span], input: &[u8], out: &mut Vec<u8>) {
        let key = args[0].of(input);
        if self.get(hash, key).is_none() {
            return put_int(out, 0);
        }
        if args.len() > 1 {
            let (word, want) = (args[1].of(input), args[2].of(input));
            let delete_if_equal = match () {
                _ if word.eq_ignore_ascii_case(b"IFEQ") => true,
                _ if word.eq_ignore_ascii_case(b"IFNE") => false,
                _ if is_digest_option(word) => return put_error(out, NO_DIGEST),
                _ => return put_error(out, "ERR Invalid condition. Use IFEQ, IFNE, IFDEQ, or IFDNE"),
            };
            match self.compare(hash, key, want) {
                Ok(equal) if equal == Some(delete_if_equal) => {}
                Ok(_) => return put_int(out, 0),
                Err(_) => return put_error(out, DISK),
            }
        }
        let removed = self.remove(hash, key);
        put_int(out, removed as i64);
    }

    /// SET with options.
    fn set(&mut self, hash: u64, args: &[Span], input: &[u8], ctx: &mut Reply) {
        /// When to write. At most one kind can be given, though it may be repeated.
        #[derive(Clone, Copy)]
        enum When<'a> {
            Always,
            Missing,
            Exists,
            Equal(&'a [u8]),
            NotEqual(&'a [u8]),
        }
        let (key, val) = (args[0].of(input), args[1].of(input));
        let (mut when, mut get, mut keep) = (When::Always, false, false);
        let mut ttl: Option<(&[u8], i64, bool)> = None;
        let mut words = args[2..].iter().map(|a| a.of(input));
        while let Some(word) = words.next() {
            let is = |s: &str| word.eq_ignore_ascii_case(s.as_bytes());
            let ok = if is("NX") {
                let ok = matches!(when, When::Always | When::Missing);
                when = When::Missing;
                ok
            } else if is("XX") {
                let ok = matches!(when, When::Always | When::Exists);
                when = When::Exists;
                ok
            } else if is("IFEQ") {
                let ok = matches!(when, When::Always | When::Equal(_));
                words.next().map(|want| when = When::Equal(want)).is_some() && ok
            } else if is("IFNE") {
                let ok = matches!(when, When::Always | When::NotEqual(_));
                words.next().map(|want| when = When::NotEqual(want)).is_some() && ok
            } else if is("GET") {
                get = true;
                true
            } else if is("KEEPTTL") {
                keep = true;
                ttl.is_none()
            } else if is_digest_option(word) {
                return put_error(ctx.out, NO_DIGEST);
            } else {
                let kind = match () {
                    _ if is("EX") => Some((1000, false)),
                    _ if is("PX") => Some((1, false)),
                    _ if is("EXAT") => Some((1000, true)),
                    _ if is("PXAT") => Some((1, true)),
                    _ => None,
                };
                match (kind, words.next()) {
                    (Some((unit, absolute)), Some(n)) => {
                        let ok = !keep && ttl.is_none_or(|(_, u, a)| (u, a) == (unit, absolute));
                        ttl = Some((n, unit, absolute));
                        ok
                    }
                    _ => false,
                }
            };
            if !ok {
                return put_error(ctx.out, SYNTAX);
            }
        }
        let expiry = match ttl {
            None if keep => None,
            None => Some(0),
            Some((n, unit, absolute)) => match self.deadline(n, unit, absolute, "set") {
                Ok(at) => Some(at),
                Err(e) => return put_error(ctx.out, &e),
            },
        };
        if !self.has_room() {
            return put_error(ctx.out, OOM);
        }
        let write = match when {
            When::Always => Ok(true),
            When::Missing => Ok(self.get(hash, key).is_none()),
            When::Exists => Ok(self.get(hash, key).is_some()),
            When::Equal(want) => self.compare(hash, key, want).map(|equal| equal == Some(true)),
            // As in Redis, a key that does not exist counts as different.
            When::NotEqual(want) => self.compare(hash, key, want).map(|equal| equal != Some(true)),
        };
        let Ok(write) = write else { return put_error(ctx.out, DISK) };
        if get {
            self.reply(hash, key, ctx);
        } else if write {
            ctx.out.extend_from_slice(b"+OK\r\n");
        } else {
            put_null(ctx.out, ctx.resp3);
        }
        if write && expiry.is_some_and(|at| at != 0 && at <= self.now) {
            // An EXAT or PXAT in the past: the key is gone the moment it is set.
            self.remove(hash, key);
        } else if write {
            self.put(hash, key, val, expiry);
        }
    }

    fn append(&mut self, hash: u64, key: &[u8], tail: &[u8], out: &mut Vec<u8>) {
        if !self.has_room() {
            return put_error(out, OOM);
        }
        let Some(e) = self.get(hash, key) else {
            self.put(hash, key, tail, Some(0));
            return put_int(out, tail.len() as i64);
        };
        if e.val_len() + tail.len() > MAX_BULK {
            return put_error(out, "ERR string exceeds maximum allowed size (proto-max-bulk-len)");
        }
        match self.extend(hash, key, tail) {
            Ok(len) => put_int(out, len as i64),
            Err(_) => put_error(out, DISK),
        }
    }

    /// Adds to the end of a value, creating it if need be.
    fn extend(&mut self, hash: u64, key: &[u8], tail: &[u8]) -> io::Result<usize> {
        let Some(e) = self.tables[table_of(hash)].find_mut(hash, |e| e.key() == key) else {
            self.put(hash, key, tail, Some(0));
            return Ok(tail.len());
        };
        if let Some(loc) = e.cold() {
            // Rare enough to wait for the disk right here.
            self.disk_reads += 1;
            let data = self.tier.as_ref().unwrap().read_now(loc)?;
            self.warm(hash, key, loc, &data);
        }
        let e = self.tables[table_of(hash)].find_mut(hash, |e| e.key() == key).unwrap();
        let memory = e.memory();
        let len = e.append(tail);
        e.set_used(true);
        self.heap = self.heap + e.memory() - memory;
        self.record(Change::Append { key, tail });
        Ok(len)
    }

    fn add(&mut self, hash: u64, key: &[u8], by: Option<i64>, out: &mut Vec<u8>) {
        let Some(by) = by else { return put_error(out, NOT_INT) };
        if !self.has_room() {
            return put_error(out, OOM);
        }
        // Integers are far below MIN_SPILL, so a cold value is never one.
        let old = match self.get(hash, key) {
            None => Some(0),
            Some(e) => match e.val() {
                Val::Bytes(val) => parse_i64(val),
                Val::Cold(_) => None,
            },
        };
        let Some(old) = old else { return put_error(out, NOT_INT) };
        let Some(new) = old.checked_add(by) else {
            return put_error(out, "ERR increment or decrement would overflow");
        };
        let mut text = Vec::with_capacity(20);
        put_i64(&mut text, new);
        self.put(hash, key, &text, None);
        put_int(out, new);
    }

    fn expire(&mut self, cmd: Cmd, hash: u64, args: &[Span], input: &[u8], out: &mut Vec<u8>) {
        let key = args[0].of(input);
        let (unit, absolute, name) = match cmd {
            Cmd::Expire => (1000, false, "expire"),
            Cmd::PExpire => (1, false, "pexpire"),
            Cmd::ExpireAt => (1000, true, "expireat"),
            _ => (1, true, "pexpireat"),
        };
        let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
        for a in &args[2..] {
            let word = a.of(input);
            match () {
                _ if word.eq_ignore_ascii_case(b"NX") => nx = true,
                _ if word.eq_ignore_ascii_case(b"XX") => xx = true,
                _ if word.eq_ignore_ascii_case(b"GT") => gt = true,
                _ if word.eq_ignore_ascii_case(b"LT") => lt = true,
                _ => {
                    let word = String::from_utf8_lossy(word).replace(['\r', '\n'], " ");
                    return put_error(out, &format!("ERR Unsupported option {word}"));
                }
            }
        }
        if nx && (xx || gt || lt) {
            return put_error(out, "ERR NX and XX, GT or LT options at the same time are not compatible");
        }
        if gt && lt {
            return put_error(out, "ERR GT and LT options at the same time are not compatible");
        }
        let Some(n) = parse_i64(args[1].of(input)) else { return put_error(out, NOT_INT) };
        let base = if absolute { 0 } else { self.now as i64 };
        let Some(at) = n.checked_mul(unit).and_then(|ms| ms.checked_add(base)) else {
            return put_error(out, &format!("ERR invalid expire time in '{name}' command"));
        };
        let now = self.now as i64;
        let Some(e) = self.get(hash, key) else { return put_int(out, 0) };
        let old = e.expiry() as i64;
        // No expiry counts as infinitely far away.
        let skip = nx && old != 0 || xx && old == 0 || gt && (old == 0 || at <= old) || lt && old != 0 && at >= old;
        if skip {
            return put_int(out, 0);
        }
        if at <= now {
            self.remove(hash, key);
        } else {
            self.set_expiry(hash, key, at as u64);
        }
        put_int(out, 1);
    }
}

/// Where a shard writes its replies.
pub struct Reply<'a> {
    pub out: &'a mut Vec<u8>,
    pub holes: &'a mut Vec<Hole>,
    pub resp3: bool,
}
