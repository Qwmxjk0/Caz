//! Networking and the messages between cores.
//!
//! Every worker thread runs its own event loop and owns one shard. It reads a
//! pipeline of commands from a connection, splits it by shard, runs its own
//! part and mails the others to the workers that own them; once every part is
//! back it writes the replies out in the order the commands came in.

// Batches are boxed because they travel between threads: only a pointer moves.
#![allow(clippy::vec_box)]

use crate::log::{self, Log, LogFile, Reader};
use crate::resp::*;
use crate::store::{Cmd, Hole, Op, Promote, Reply, RewriteStep, Shard};
use crate::tier::{Flush, Pin, Tier};
use foldhash::quality::RandomState;
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token, Waker};
use std::collections::VecDeque;
use std::fs::File;
use std::hash::BuildHasher;
use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const LISTENER: Token = Token(usize::MAX - 1);
const WAKER: Token = Token(usize::MAX - 2);
/// How long a worker with nothing to do keeps looking before it sleeps. Waking
/// a sleeping thread is a system call for the sender, and was the largest cost
/// of passing work between shards; the mailbox lock hardly showed up.
const LINGER: Duration = Duration::from_micros(10);
const TICK: Duration = Duration::from_millis(100);
/// Commands taken from one connection before its replies are sent.
const MAX_OPS: usize = 1024;
const READ_BUF: usize = 16 * 1024;
/// Buffers that grew beyond this are given back once empty.
const KEEP_BUF: usize = 1024 * 1024;
/// Unsent replies on one connection before the server stops reading from it.
const MAX_UNSENT: usize = 256 * 1024 * 1024;
const EXPIRE_SCAN: usize = 20_000;
/// How often the logs are synced, in ms. A power cut loses at most this much.
const SYNC_EVERY: u64 = 1000;
/// Logs are rewritten once they take twice the size of the data, and this.
const LOG_SLACK: u64 = 64 * 1024 * 1024;
/// Bytes of data each shard copies to a new log per millisecond.
const REWRITE_STEP: usize = 256 * 1024;

pub struct Config {
    pub addr: SocketAddr,
    pub threads: usize,
    /// Total RAM for data; 0 means no limit.
    pub maxmemory: usize,
    /// Where files go: cold values once `maxmemory` is reached, and the logs.
    pub dir: Option<PathBuf>,
    /// Keep logs, so that the data survives a restart.
    pub persist: bool,
}

impl Config {
    /// Whether values can move to SSD.
    pub fn tiered(&self) -> bool {
        self.dir.is_some() && self.maxmemory > 0
    }
}

// ---- messages -------------------------------------------------------------

/// The commands of one pipeline that belong to one shard, and their replies.
#[derive(Default)]
struct Batch {
    origin: usize,
    conn: usize,
    shard: usize,
    resp3: bool,
    /// Dropped by the shard when it is done, so the connection can reuse it.
    input: Option<Arc<Buf>>,
    ops: Vec<Op>,
    args: Vec<Span>,
    out: Vec<u8>,
    /// Where each reply ends in `out`.
    ends: Vec<usize>,
    holes: Vec<Hole>,
    /// A disk read failed, so `out` is not usable.
    failed: bool,
    taken: usize,
}

impl Batch {
    fn next_reply(&mut self) -> &[u8] {
        let start = if self.taken == 0 { 0 } else { self.ends[self.taken - 1] };
        let end = self.ends[self.taken];
        self.taken += 1;
        &self.out[start..end]
    }
}

enum Msg {
    Conn(TcpStream),
    Request(Box<Batch>),
    Response(Box<Batch>),
    Promote(Box<Promote>),
    Flushed {
        seg: u32,
        ok: bool,
    },
    /// A segment to compact or, `for_log`, to copy to the new log.
    Segment {
        seg: u32,
        data: io::Result<Vec<u8>>,
        _pin: Pin,
        for_log: bool,
    },
    Listen(TcpListener),
    /// The file to log to from now on.
    NewLog(File),
    Synced {
        ok: bool,
        then: Then,
    },
}

/// Why a log was synced.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Then {
    Nothing,
    /// It is about to be succeeded by a new one.
    Switch,
    /// It is the new one, and now complete.
    Finish,
}

/// A worker's inbox. Aligned so that two never share a cache line.
#[repr(align(128))]
struct Mailbox {
    queue: Mutex<Vec<Msg>>,
    asleep: AtomicBool,
    waker: Waker,
}

impl Mailbox {
    fn post(&self, msgs: &mut Vec<Msg>) {
        self.queue.lock().unwrap().append(msgs);
        // The owner sets `asleep` before its last look at the queue, and the
        // lock orders that against the append above: no wakeup is lost.
        if self.asleep.load(SeqCst) && self.asleep.swap(false, SeqCst) {
            let _ = self.waker.wake();
        }
    }
}

enum Job {
    Read { batch: Box<Batch>, file: Arc<File> },
    Write { shard: usize, file: Arc<File>, flush: Flush },
    ReadSegment { shard: usize, file: Arc<File>, seg: u32, offset: u64, len: usize, pin: Pin, for_log: bool },
    Sync { shard: usize, file: Arc<File>, then: Then },
    CreateLogs,
    DeleteOldLogs,
}

#[derive(Default)]
struct Jobs {
    queue: Mutex<VecDeque<Job>>,
    ready: Condvar,
}

impl Jobs {
    fn push(&self, job: Job) {
        self.queue.lock().unwrap().push_back(job);
        self.ready.notify_one();
    }
}

#[repr(align(128))]
#[derive(Default)]
struct Stats {
    keys: AtomicU64,
    memory: AtomicU64,
    cold_bytes: AtomicU64,
    file_bytes: AtomicU64,
    conns: AtomicU64,
    commands: AtomicU64,
    disk_reads: AtomicU64,
    seq: AtomicU64,
    log_bytes: AtomicU64,
    log_refuses: AtomicU64,
}

/// What the shards have to agree on about their logs.
#[derive(Default)]
struct Logs {
    /// The data is loaded, and the current files exist.
    ready: AtomicBool,
    generation: AtomicU64,
    /// Size of the files before the current ones.
    old_bytes: AtomicU64,
    rewriting: AtomicBool,
    /// Shards whose new log is complete.
    finished: AtomicUsize,
    /// What to load on start.
    files: Vec<LogFile>,
    /// Keeps a second server out of the directory.
    _lock: Option<File>,
}

struct Shared {
    config: Config,
    hasher: RandomState,
    mail: Vec<Mailbox>,
    jobs: Jobs,
    stats: Vec<Stats>,
    /// How far the shards together should stay below `maxmemory`.
    trim: AtomicUsize,
    logs: Logs,
    started: Instant,
}

impl Shared {
    /// Compares the memory really in use with `maxmemory`. Called 10 times a
    /// second; small steps, because evicting frees whole pages only in time.
    fn watch_memory(&self) {
        let Some(used) = private_memory() else { return };
        let (max, trim) = (self.config.maxmemory as i64, self.trim.load(Relaxed) as i64);
        let step = (used as i64 - max) / 8;
        self.trim.store((trim + step).clamp(0, max) as usize, Relaxed);
    }
}

impl Shared {
    fn sum(&self, f: fn(&Stats) -> &AtomicU64) -> u64 {
        self.stats.iter().map(|s| f(s).load(Relaxed)).sum()
    }

    fn log_bytes(&self) -> u64 {
        self.logs.old_bytes.load(Relaxed) + self.sum(|s| &s.log_bytes)
    }

    /// Has the logs rewritten when they are mostly history.
    fn watch_logs(&self) {
        let data = self.sum(|s| &s.memory) + self.sum(|s| &s.cold_bytes);
        if self.config.persist
            && self.log_bytes() > LOG_SLACK + 2 * data
            && self.sum(|s| &s.log_refuses) == 0
            && self.logs.ready.load(Relaxed)
            && !self.logs.rewriting.swap(true, Relaxed)
        {
            self.logs.finished.store(0, Relaxed);
            self.jobs.push(Job::CreateLogs);
        }
    }
}

/// The shard a key belongs to. Uses bits 16..40, apart from the ones that pick
/// the table and the bucket.
#[inline]
fn shard_of(hash: u64, shards: usize) -> usize {
    (((hash >> 16) & 0xff_ffff) as usize * shards) >> 24
}

/// RAM this process has to itself, leaving out the page cache. Linux only.
fn private_memory() -> Option<usize> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let mut pages = statm.split(' ').skip(1).map(|n| n.parse::<usize>());
    let (resident, shared) = (pages.next()?.ok()?, pages.next()?.ok()?);
    Some((resident - shared.min(resident)) * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize)
}

/// Blocking disk I/O, so the event loops never wait for the SSD.
fn io_thread(shared: Arc<Shared>) {
    loop {
        let job = {
            let mut queue = shared.jobs.queue.lock().unwrap();
            loop {
                match queue.pop_front() {
                    Some(job) => break job,
                    None => queue = shared.jobs.ready.wait(queue).unwrap(),
                }
            }
        };
        match job {
            Job::Read { mut batch, file } => {
                let mut promoted = vec![];
                for hole in std::mem::take(&mut batch.holes) {
                    let gap = &mut batch.out[hole.pos..hole.pos + hole.len];
                    if let Err(e) = file.read_exact_at(gap, hole.offset) {
                        eprintln!("caz: reading a value from disk failed: {e}");
                        batch.failed = true;
                    } else if let Some(mut p) = hole.promote {
                        p.data = (&*gap).into();
                        promoted.push(Msg::Promote(Box::new(p)));
                    }
                }
                if !promoted.is_empty() {
                    shared.mail[batch.shard].post(&mut promoted);
                }
                shared.mail[batch.origin].post(&mut vec![Msg::Response(batch)]);
            }
            Job::Write { shard, file, flush } => {
                let result = file.write_all_at(&flush.data, flush.offset);
                if let Err(e) = &result {
                    eprintln!("caz: writing to disk failed, keeping values in RAM from now on: {e}");
                }
                drop(flush.data);
                shared.mail[shard].post(&mut vec![Msg::Flushed { seg: flush.seg, ok: result.is_ok() }]);
            }
            Job::ReadSegment { shard, file, seg, offset, len, pin, for_log } => {
                let mut data = vec![0; len];
                let data = file.read_exact_at(&mut data, offset).map(|_| data);
                shared.mail[shard].post(&mut vec![Msg::Segment { seg, data, _pin: pin, for_log }]);
            }
            Job::Sync { shard, file, then } => {
                let result = file.sync_data();
                if let Err(e) = &result {
                    eprintln!("caz: syncing the log failed, refusing changes until a restart: {e}");
                }
                shared.mail[shard].post(&mut vec![Msg::Synced { ok: result.is_ok(), then }]);
            }
            Job::CreateLogs => {
                let generation = shared.logs.generation.fetch_add(1, Relaxed) + 1;
                match log::create(shared.config.dir.as_ref().unwrap(), generation, shared.mail.len()) {
                    Ok(files) => {
                        for (mail, file) in shared.mail.iter().zip(files) {
                            mail.post(&mut vec![Msg::NewLog(file)]);
                        }
                    }
                    Err(e) => {
                        eprintln!("caz: could not start new logs, trying again later: {e}");
                        std::thread::sleep(Duration::from_secs(10));
                        shared.logs.rewriting.store(false, Relaxed);
                    }
                }
            }
            Job::DeleteOldLogs => {
                let generation = shared.logs.generation.load(Relaxed);
                if let Err(e) = log::delete_before(shared.config.dir.as_ref().unwrap(), generation) {
                    eprintln!("caz: could not delete old logs: {e}");
                }
                shared.logs.old_bytes.store(0, Relaxed);
                shared.logs.rewriting.store(false, Relaxed);
            }
        }
    }
}

// ---- connections ----------------------------------------------------------

/// A read buffer: `data[pos..len]` is what has been received but not parsed.
struct Buf {
    data: Vec<u8>,
    pos: usize,
    len: usize,
}

/// How to put the reply to a pipeline together.
enum Step {
    /// The next reply from this shard.
    Take(u32),
    /// Bytes `start..end` of `Conn::literals`.
    Literal(u32, u32),
    /// The sum of the integers the next n steps take, or the first error.
    Sum(u32),
    /// +OK if the next n steps all take a +OK, else the first error.
    All(u32),
}

struct Conn {
    stream: TcpStream,
    input: Arc<Buf>,
    /// End of the last command taken. Moves into `input` once the shards are
    /// done with the buffer.
    parsed: usize,
    /// Bytes the buffer must hold before parsing again is worthwhile.
    need: usize,
    readable: bool,
    /// The peer has shut down, so a short read does not mean "drained".
    hangup: bool,
    closing: bool,
    resp3: bool,
    /// Parts of the current pipeline that are still out with other threads.
    pending: usize,
    parts: Vec<Option<Box<Batch>>>,
    touched: Vec<u32>,
    steps: Vec<Step>,
    literals: Vec<u8>,
    out: Vec<u8>,
    sent: usize,
}

enum Flow {
    Continue,
    Wait,
    Close,
}

struct Worker {
    id: usize,
    shared: Arc<Shared>,
    poll: Poll,
    listener: Option<TcpListener>,
    accept_again: bool,
    next_worker: usize,
    conns: Vec<Option<Box<Conn>>>,
    free_conns: Vec<usize>,
    shard: Shard,
    outbox: Vec<Vec<Msg>>,
    spare: Vec<Box<Batch>>,
    args: Vec<Span>,
    commands: u64,
    disk_reads: u64,
    /// Connections whose replies wait for the log to be written.
    unlogged: Vec<usize>,
    /// The log is still to be loaded or created, so nothing may change yet.
    loading: bool,
    /// Bytes of the current log that were or are being synced.
    synced: u64,
    syncing: bool,
    last_sync: u64,
    /// The new log is complete but for a sync.
    finishing: bool,
    next_log: Option<File>,
}

fn unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

/// Decides whether a worker with nothing to do should sleep yet.
///
/// Lingering pays off under load, when the next message is microseconds away,
/// and only burns CPU otherwise. So after `MISSES` vain attempts in a row, the
/// next `SKIPS` times go straight to sleep.
#[derive(Default)]
struct Idle {
    never: bool,
    since: Option<Instant>,
    lingering: bool,
    misses: u32,
    skip: u32,
}

impl Idle {
    fn should_sleep(&mut self, busy: bool) -> bool {
        const MISSES: u32 = 8;
        const SKIPS: u32 = 100;
        if busy {
            if self.lingering {
                self.misses = 0;
            }
            (self.since, self.lingering) = (None, false);
            return false;
        }
        let since = *self.since.get_or_insert_with(|| {
            self.lingering = self.skip == 0 && !self.never;
            self.skip = self.skip.saturating_sub(1);
            Instant::now()
        });
        if self.lingering && since.elapsed() < LINGER {
            return false;
        }
        if self.lingering {
            self.lingering = false;
            self.misses += 1;
            if self.misses == MISSES {
                (self.misses, self.skip) = (0, SKIPS);
            }
        }
        true
    }
}

impl Worker {
    fn run(mut self) {
        let mut events = Events::with_capacity(1024);
        let mut inbox: Vec<Msg> = vec![];
        let (mut busy, mut last_tick) = (false, 0);
        let shared = self.shared.clone();
        let mail = &shared.mail[self.id];
        // With values on SSD, the I/O threads have better use for the CPU.
        let mut idle = Idle { never: shared.config.tiered(), ..Idle::default() };
        loop {
            let mut timeout = Duration::ZERO;
            let sleep = idle.should_sleep(busy);
            if sleep {
                mail.asleep.store(true, SeqCst);
                if mail.queue.lock().unwrap().is_empty() {
                    timeout = if self.shard.rewriting() { Duration::from_millis(1) } else { TICK };
                }
            }
            match self.poll.poll(&mut events, Some(timeout)) {
                Err(e) if e.kind() != ErrorKind::Interrupted => panic!("poll failed: {e}"),
                _ => {}
            }
            if sleep {
                mail.asleep.store(false, SeqCst);
            }
            self.shard.now = unix_ms();
            busy = false;
            for event in &events {
                match event.token() {
                    WAKER => {}
                    LISTENER => self.accept_again = true,
                    Token(i) => {
                        busy = true;
                        let Some(conn) = self.conns.get_mut(i).and_then(Option::as_mut) else { continue };
                        conn.readable |= event.is_readable();
                        conn.hangup |= event.is_read_closed() || event.is_error();
                        self.drive(i);
                    }
                }
            }
            if self.accept_again {
                self.accept();
            }
            self.send_outbox();
            busy |= self.read_mail(&mut inbox);
            if self.shard.now != last_tick {
                self.maintain(self.shard.now / 100 != last_tick / 100);
                last_tick = self.shard.now;
            }
            self.commit();
            for i in std::mem::take(&mut self.unlogged) {
                if self.conns[i].is_some() {
                    self.drive(i);
                }
            }
            busy |= !self.unlogged.is_empty();
            self.send_outbox();
        }
    }

    fn read_mail(&mut self, inbox: &mut Vec<Msg>) -> bool {
        std::mem::swap(&mut *self.shared.mail[self.id].queue.lock().unwrap(), inbox);
        let any = !inbox.is_empty();
        for msg in inbox.drain(..) {
            self.receive(msg);
        }
        any
    }

    /// Writes changes to the log. Until then nobody may learn of them.
    fn commit(&mut self) {
        if let Some(log) = &mut self.shard.log
            && log.dirty()
        {
            log.commit();
        }
    }

    fn send_outbox(&mut self) {
        if self.outbox.iter().any(|msgs| !msgs.is_empty()) {
            self.commit();
        }
        for (to, msgs) in self.outbox.iter_mut().enumerate() {
            if !msgs.is_empty() {
                self.shared.mail[to].post(msgs);
            }
        }
    }

    fn receive(&mut self, msg: Msg) {
        match msg {
            Msg::Conn(stream) => self.add_conn(stream),
            Msg::Request(batch) => {
                if let Some(batch) = self.execute(batch) {
                    self.outbox[batch.origin].push(Msg::Response(batch));
                }
            }
            Msg::Response(batch) => {
                let i = batch.conn;
                let conn = self.conns[i].as_mut().unwrap();
                conn.pending -= 1;
                let shard = batch.shard;
                conn.parts[shard] = Some(batch);
                if conn.pending == 0 {
                    match self.finish(i) {
                        true => self.drive(i),
                        false => self.close(i),
                    }
                }
            }
            Msg::Promote(p) => {
                self.shard.promote(*p);
                self.submit_flushes();
            }
            Msg::Flushed { seg, ok } => self.shard.tier.as_mut().unwrap().flushed(seg, ok),
            Msg::Segment { seg, data, for_log: true, .. } => {
                if let Err(e) = &data {
                    eprintln!("caz: reading values for the log failed: {e}");
                }
                self.shard.rewrite_segment(seg, data.as_deref().ok());
            }
            Msg::Segment { seg, data, .. } => {
                match data {
                    Ok(data) => self.shard.compact(seg, &data),
                    Err(e) => {
                        eprintln!("caz: compaction read failed: {e}");
                        self.shard.tier.as_mut().unwrap().compaction_done();
                    }
                }
                self.submit_flushes();
            }
            Msg::Listen(mut listener) => {
                let registry = self.poll.registry();
                registry
                    .register(&mut listener, LISTENER, Interest::READABLE)
                    .expect("could not register the listener");
                self.listener = Some(listener);
                self.accept_again = true;
            }
            Msg::NewLog(file) if self.loading => {
                self.shard.log = Some(Log::new(file));
                self.loading = false;
            }
            Msg::NewLog(file) => self.next_log = Some(file),
            Msg::Synced { ok, then } => {
                self.syncing = false;
                if !ok {
                    self.shard.log.as_mut().unwrap().broken = true;
                } else if then == Then::Switch {
                    self.switch_log();
                } else if then == Then::Finish
                    && self.shared.logs.finished.fetch_add(1, Relaxed) + 1 == self.outbox.len()
                {
                    self.shared.jobs.push(Job::DeleteOldLogs);
                }
            }
        }
    }

    /// Reads the logs and applies what belongs to this shard.
    fn load(&mut self) -> io::Result<()> {
        let shared = self.shared.clone();
        let mut inbox = vec![];
        for file in &shared.logs.files {
            let name = file.path.display();
            let mut reader = Reader::open(&file.path).map_err(|e| io::Error::new(e.kind(), format!("{name}: {e}")))?;
            let mut frames = 0;
            while let Some(frame) = reader.next_frame()? {
                self.shard.now = unix_ms();
                for change in log::changes(frame) {
                    if shard_of(shared.hasher.hash_one(change.key()), shared.mail.len()) == self.id {
                        self.shard.apply(change)?;
                    }
                }
                self.submit_flushes();
                self.read_mail(&mut inbox);
                frames += 1;
                if frames % 16 == 0 {
                    self.maintain(true);
                }
            }
            if self.id == 0 && reader.ignored() > 0 {
                eprintln!(
                    "caz: {name} ends in {} bytes that a crash left incomplete; keeping a copy",
                    reader.ignored()
                );
                let _ = std::fs::hard_link(&file.path, file.path.with_extension("incomplete"));
            }
        }
        Ok(())
    }

    /// Starts using the new log. The old one was just synced, so what is left
    /// to sync is little; it must be on disk before anything that follows it.
    fn switch_log(&mut self) {
        let log = self.shard.log.as_mut().unwrap();
        let old_len = log.len;
        if !log.commit() {
            return;
        }
        if let Err(e) = log.file.sync_data() {
            eprintln!("caz: syncing the log failed, refusing changes until a restart: {e}");
            log.broken = true;
            return;
        }
        let Some(file) = self.next_log.take() else { return };
        if self.shard.start_rewrite(Log::new(file)).is_ok() {
            self.synced = 0;
            self.shared.logs.old_bytes.fetch_add(old_len, Relaxed);
        }
    }

    fn maintain_log(&mut self, tick: bool) {
        if self.shard.rewriting() {
            match self.shard.rewrite_step(REWRITE_STEP) {
                RewriteStep::Read(seg) => {
                    let tier = self.shard.tier.as_ref().unwrap();
                    let (offset, len, pin) = tier.segment(seg).unwrap();
                    let file = tier.file.clone();
                    self.shared.jobs.push(Job::ReadSegment {
                        shard: self.id,
                        file,
                        seg,
                        offset,
                        len,
                        pin,
                        for_log: true,
                    });
                }
                RewriteStep::Done => self.finishing = true,
                RewriteStep::Wait => {}
            }
        }
        let now = self.shard.now;
        let Some(log) = &mut self.shard.log else { return };
        if tick && log.failed {
            log.commit();
        }
        if !self.syncing && !log.refuses() {
            let then = match () {
                _ if self.finishing => Then::Finish,
                _ if self.next_log.is_some() => Then::Switch,
                _ if log.len != self.synced && now >= self.last_sync + SYNC_EVERY => Then::Nothing,
                _ => return,
            };
            if log.commit() {
                (self.syncing, self.finishing) = (true, false);
                (self.synced, self.last_sync) = (log.len, now);
                self.shared.jobs.push(Job::Sync { shard: self.id, file: log.file.clone(), then });
            }
        }
    }

    fn maintain(&mut self, tick: bool) {
        if tick {
            if !self.loading {
                self.shard.expire_step(EXPIRE_SCAN);
            }
            if self.id == 0 {
                if self.shared.config.tiered() {
                    self.shared.watch_memory();
                }
                self.shared.watch_logs();
            }
            self.shard.set_trim(self.shared.trim.load(Relaxed) / self.outbox.len());
            self.submit_flushes();
        }
        if let Some(tier) = &mut self.shard.tier
            && let Some((seg, len, pin)) = tier.maintain()
        {
            let offset = tier.offset(seg);
            let file = tier.file.clone();
            self.shared.jobs.push(Job::ReadSegment { shard: self.id, file, seg, offset, len, pin, for_log: false });
        }
        self.maintain_log(tick);
        let stats = &self.shared.stats[self.id];
        stats.keys.store(self.shard.len as u64, Relaxed);
        stats.memory.store(self.shard.memory() as u64, Relaxed);
        stats.commands.store(self.commands, Relaxed);
        stats.disk_reads.store(self.disk_reads + self.shard.disk_reads, Relaxed);
        stats.seq.store(self.shard.seq, Relaxed);
        if let Some(log) = &self.shard.log {
            stats.log_bytes.store(log.len, Relaxed);
            stats.log_refuses.store(log.refuses() as u64, Relaxed);
        }
        stats.conns.store((self.conns.len() - self.free_conns.len()) as u64, Relaxed);
        if let Some(tier) = &self.shard.tier {
            stats.cold_bytes.store(tier.live_bytes, Relaxed);
            stats.file_bytes.store(tier.file_bytes(), Relaxed);
        }
    }

    fn accept(&mut self) {
        let Some(listener) = &self.listener else { return };
        self.accept_again = false;
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    self.outbox[self.next_worker].push(Msg::Conn(stream));
                    self.next_worker = (self.next_worker + 1) % self.outbox.len();
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if matches!(e.kind(), ErrorKind::Interrupted | ErrorKind::ConnectionAborted) => {}
                Err(e) => {
                    // Out of file descriptors, most likely: try again next tick.
                    eprintln!("caz: accept failed: {e}");
                    self.accept_again = true;
                    return;
                }
            }
        }
    }

    fn add_conn(&mut self, mut stream: TcpStream) {
        let _ = stream.set_nodelay(true);
        let i = self.free_conns.pop().unwrap_or_else(|| {
            self.conns.push(None);
            self.conns.len() - 1
        });
        let interest = Interest::READABLE | Interest::WRITABLE;
        if let Err(e) = self.poll.registry().register(&mut stream, Token(i), interest) {
            eprintln!("caz: could not register a connection: {e}");
            self.free_conns.push(i);
            return;
        }
        self.conns[i] = Some(Box::new(Conn {
            stream,
            input: Arc::new(Buf { data: vec![0; READ_BUF], pos: 0, len: 0 }),
            parsed: 0,
            need: 1,
            readable: false,
            hangup: false,
            closing: false,
            resp3: false,
            pending: 0,
            parts: (0..self.outbox.len()).map(|_| None).collect(),
            touched: vec![],
            steps: vec![],
            literals: vec![],
            out: vec![],
            sent: 0,
        }));
    }

    fn close(&mut self, i: usize) {
        if let Some(mut conn) = self.conns[i].take() {
            debug_assert_eq!(conn.pending, 0);
            let _ = self.poll.registry().deregister(&mut conn.stream);
            self.free_conns.push(i);
        }
    }

    /// Moves a connection along until it has to wait for something.
    fn drive(&mut self, i: usize) {
        loop {
            match self.advance(i) {
                Flow::Continue => {}
                Flow::Wait => return,
                Flow::Close => return self.close(i),
            }
        }
    }

    fn advance(&mut self, i: usize) -> Flow {
        let conn = self.conns[i].as_mut().unwrap();
        if conn.pending > 0 {
            return Flow::Wait;
        }
        if !conn.closing && conn.out.len() - conn.sent < MAX_UNSENT && conn.input.len >= conn.need {
            self.plan(i);
            self.dispatch(i);
            let conn = self.conns[i].as_mut().unwrap();
            if conn.pending > 0 {
                return Flow::Wait;
            }
            return if self.finish(i) { Flow::Continue } else { Flow::Close };
        }
        if conn.out.len() > conn.sent && self.shard.log.as_ref().is_some_and(Log::dirty) {
            // One write to the log then covers every connection of this round.
            self.unlogged.push(i);
            return Flow::Wait;
        }
        if !conn.flush() {
            return Flow::Close;
        }
        let unsent = conn.out.len() - conn.sent;
        if conn.closing {
            return if unsent == 0 { Flow::Close } else { Flow::Wait };
        }
        if !conn.readable || unsent >= MAX_UNSENT {
            return Flow::Wait;
        }
        conn.fill()
    }

    /// Parses the commands that have arrived and sorts them by shard.
    fn plan(&mut self, i: usize) {
        let conn = &mut **self.conns[i].as_mut().unwrap();
        let mut planner = Planner {
            worker: self.id,
            conn: i,
            shards: self.outbox.len(),
            shared: &self.shared,
            spare: &mut self.spare,
            input: &conn.input,
            resp3: &mut conn.resp3,
            closing: &mut conn.closing,
            parts: &mut conn.parts,
            touched: &mut conn.touched,
            steps: &mut conn.steps,
            literals: &mut conn.literals,
        };
        let mut pos = conn.input.pos;
        let mut need = pos + 1;
        for _ in 0..MAX_OPS {
            match parse(&conn.input.data[..conn.input.len], pos, &mut self.args) {
                Parsed::Command(end) => {
                    pos = end;
                    need = end + 1;
                    if !self.args.is_empty() {
                        self.commands += 1;
                        if !planner.command(&self.args) {
                            break;
                        }
                    }
                }
                Parsed::Incomplete(n) => {
                    need = n;
                    break;
                }
                Parsed::Error(e) => {
                    planner.error(&format!("ERR Protocol error: {e}"));
                    *planner.closing = true;
                    break;
                }
            }
        }
        conn.need = need;
        conn.parsed = pos;
    }

    /// Runs this shard's part of the pipeline and mails out the rest.
    fn dispatch(&mut self, i: usize) {
        let conn = self.conns[i].as_mut().unwrap();
        conn.pending = conn.touched.len();
        let mut own = None;
        for &s in &conn.touched {
            let mut batch = conn.parts[s as usize].take().unwrap();
            batch.input = Some(conn.input.clone());
            if s as usize == self.id {
                own = Some(batch);
            } else {
                self.outbox[s as usize].push(Msg::Request(batch));
            }
        }
        if let Some(batch) = own.and_then(|b| self.execute(b)) {
            let conn = self.conns[i].as_mut().unwrap();
            conn.pending -= 1;
            let shard = batch.shard;
            conn.parts[shard] = Some(batch);
        }
    }

    /// Runs a batch on this worker's shard. None if it went on to the disk.
    fn execute(&mut self, mut batch: Box<Batch>) -> Option<Box<Batch>> {
        let b = &mut *batch;
        let input = b.input.take().unwrap();
        let mut reply = Reply { out: &mut b.out, holes: &mut b.holes, resp3: b.resp3 };
        for &op in &b.ops {
            self.shard.exec(op, &b.args, &input.data, &mut reply);
            b.ends.push(reply.out.len());
        }
        drop(input);
        self.submit_flushes();
        if batch.holes.is_empty() {
            return Some(batch);
        }
        // The I/O thread replies on its own, so the log has to be written now.
        self.commit();
        self.disk_reads += batch.holes.len() as u64;
        let file = self.shard.tier.as_ref().unwrap().file.clone();
        self.shared.jobs.push(Job::Read { batch, file });
        None
    }

    fn submit_flushes(&mut self) {
        for flush in self.shard.flushes.drain(..) {
            let file = self.shard.tier.as_ref().unwrap().file.clone();
            self.shared.jobs.push(Job::Write { shard: self.id, file, flush });
        }
    }

    /// Puts the replies of a finished pipeline in order. False on failure.
    fn finish(&mut self, i: usize) -> bool {
        let conn = &mut **self.conns[i].as_mut().unwrap();
        let ok = conn.assemble();
        for s in conn.touched.drain(..) {
            let mut b = conn.parts[s as usize].take().unwrap();
            if b.out.capacity() > KEEP_BUF {
                b.out = vec![];
            }
            b.ops.clear();
            b.args.clear();
            b.out.clear();
            b.ends.clear();
            b.taken = 0;
            if self.spare.len() < 1024 {
                self.spare.push(b);
            }
        }
        conn.steps.clear();
        conn.literals.clear();
        conn.settle_input();
        ok
    }
}

impl Conn {
    fn assemble(&mut self) -> bool {
        let parts = &mut self.parts;
        if self.touched.iter().any(|&s| parts[s as usize].as_ref().unwrap().failed) {
            return false;
        }
        let mut steps = self.steps.iter();
        while let Some(step) = steps.next() {
            let mut take = |step: Option<&Step>, f: &mut dyn FnMut(&[u8])| {
                let Some(Step::Take(s)) = step else { unreachable!() };
                f(parts[*s as usize].as_mut().unwrap().next_reply());
            };
            match step {
                Step::Take(s) => {
                    let reply = parts[*s as usize].as_mut().unwrap().next_reply();
                    self.out.extend_from_slice(reply);
                }
                Step::Literal(start, end) => {
                    self.out.extend_from_slice(&self.literals[*start as usize..*end as usize]);
                }
                Step::Sum(n) => {
                    let mut sum = Ok(0);
                    for _ in 0..*n {
                        take(steps.next(), &mut |r| match (&mut sum, r[0]) {
                            (Ok(sum), b':') => *sum += parse_i64(&r[1..r.len() - 2]).unwrap(),
                            (Ok(_), _) => sum = Err(r.to_vec()),
                            (Err(_), _) => {}
                        });
                    }
                    match sum {
                        Ok(sum) => put_int(&mut self.out, sum),
                        Err(e) => self.out.extend_from_slice(&e),
                    }
                }
                Step::All(n) => {
                    let mut error: Option<Vec<u8>> = None;
                    for _ in 0..*n {
                        take(steps.next(), &mut |r| {
                            if r[0] == b'-' && error.is_none() {
                                error = Some(r.to_vec());
                            }
                        });
                    }
                    self.out.extend_from_slice(error.as_deref().unwrap_or(b"+OK\r\n"));
                }
            }
        }
        true
    }

    /// Drops what has been parsed from the read buffer.
    fn settle_input(&mut self) {
        let buf = Arc::get_mut(&mut self.input).expect("a shard kept the read buffer");
        buf.pos = self.parsed;
        if buf.pos == buf.len {
            self.need -= buf.pos;
            (buf.pos, buf.len) = (0, 0);
            if buf.data.len() > KEEP_BUF {
                buf.data = vec![0; READ_BUF];
            }
        }
    }

    /// Reads once from the socket.
    fn fill(&mut self) -> Flow {
        let buf = Arc::get_mut(&mut self.input).expect("a shard kept the read buffer");
        if buf.len == buf.data.len() || self.need > buf.data.len() {
            if buf.pos > 0 {
                buf.data.copy_within(buf.pos..buf.len, 0);
                buf.len -= buf.pos;
                self.need -= buf.pos;
                buf.pos = 0;
            }
            // Double at most, so that a client has to send data to get memory.
            if buf.len == buf.data.len() || self.need > buf.data.len() {
                buf.data.resize(buf.data.len() * 2, 0);
            }
        }
        let room = buf.data.len() - buf.len;
        match self.stream.read(&mut buf.data[buf.len..]) {
            Ok(0) => Flow::Close,
            Ok(n) => {
                buf.len += n;
                // A short read has drained the socket: skip the extra syscall.
                self.readable = n == room || self.hangup;
                Flow::Continue
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                self.readable = false;
                Flow::Continue
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => Flow::Continue,
            Err(_) => Flow::Close,
        }
    }

    /// Writes what the socket will take. False if the connection is gone.
    fn flush(&mut self) -> bool {
        while self.sent < self.out.len() {
            match self.stream.write(&self.out[self.sent..]) {
                Ok(0) => return false,
                Ok(n) => self.sent += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return true,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return false,
            }
        }
        self.sent = 0;
        self.out.clear();
        if self.out.capacity() > KEEP_BUF {
            self.out = vec![];
        }
        true
    }
}

// ---- commands -------------------------------------------------------------

struct Planner<'a> {
    worker: usize,
    conn: usize,
    shards: usize,
    shared: &'a Shared,
    spare: &'a mut Vec<Box<Batch>>,
    input: &'a Buf,
    resp3: &'a mut bool,
    closing: &'a mut bool,
    parts: &'a mut Vec<Option<Box<Batch>>>,
    touched: &'a mut Vec<u32>,
    steps: &'a mut Vec<Step>,
    literals: &'a mut Vec<u8>,
}

impl Planner<'_> {
    fn literal(&mut self, write: impl FnOnce(&mut Vec<u8>)) {
        let start = self.literals.len() as u32;
        write(self.literals);
        self.steps.push(Step::Literal(start, self.literals.len() as u32));
    }

    fn error(&mut self, msg: &str) {
        self.literal(|out| put_error(out, msg));
    }

    fn send(&mut self, shard: usize, cmd: Cmd, hash: u64, args: &[Span]) {
        let batch = self.parts[shard].get_or_insert_with(|| {
            self.touched.push(shard as u32);
            let mut b = self.spare.pop().unwrap_or_default();
            (b.origin, b.conn, b.shard, b.resp3) = (self.worker, self.conn, shard, *self.resp3);
            b
        });
        let first = batch.args.len() as u32;
        batch.args.extend_from_slice(args);
        batch.ops.push(Op { cmd, hash, first, count: args.len() as u32 });
        self.steps.push(Step::Take(shard as u32));
    }

    #[inline]
    fn keyed(&mut self, cmd: Cmd, args: &[Span]) {
        let hash = self.shared.hasher.hash_one(args[0].of(&self.input.data));
        self.send(shard_of(hash, self.shards), cmd, hash, args);
    }

    fn everywhere(&mut self, cmd: Cmd) {
        for shard in 0..self.shards {
            self.send(shard, cmd, 0, &[]);
        }
    }

    /// Plans one command. False to stop here and reply before going on.
    fn command(&mut self, args: &[Span]) -> bool {
        let input = &self.input.data;
        let name = args[0].of(input);
        let mut upper = [0u8; 16];
        if name.len() > upper.len() {
            self.unknown(args);
            return true;
        }
        upper[..name.len()].copy_from_slice(name);
        upper.make_ascii_uppercase();
        let rest = &args[1..];
        let n = rest.len();
        // Arity as Redis checks it: before anything else about the command.
        let (cmd, arity_ok) = match &upper[..name.len()] {
            b"GET" => (Cmd::Get, n == 1),
            b"SET" => (Cmd::Set, n >= 2),
            b"SETNX" => (Cmd::SetNx, n == 2),
            b"SETEX" => (Cmd::SetEx, n == 3),
            b"PSETEX" => (Cmd::PSetEx, n == 3),
            b"GETSET" => (Cmd::GetSet, n == 2),
            b"GETDEL" => (Cmd::GetDel, n == 1),
            b"DELEX" => (Cmd::DelEx, n == 1 || n == 3),
            b"APPEND" => (Cmd::Append, n == 2),
            b"STRLEN" => (Cmd::Strlen, n == 1),
            b"INCR" => (Cmd::Incr, n == 1),
            b"DECR" => (Cmd::Decr, n == 1),
            b"INCRBY" => (Cmd::IncrBy, n == 2),
            b"DECRBY" => (Cmd::DecrBy, n == 2),
            b"EXPIRE" => (Cmd::Expire, n >= 2),
            b"PEXPIRE" => (Cmd::PExpire, n >= 2),
            b"EXPIREAT" => (Cmd::ExpireAt, n >= 2),
            b"PEXPIREAT" => (Cmd::PExpireAt, n >= 2),
            b"TTL" => (Cmd::Ttl, n == 1),
            b"PTTL" => (Cmd::PTtl, n == 1),
            b"PERSIST" => (Cmd::Persist, n == 1),
            b"TYPE" => (Cmd::Type, n == 1),
            other => return self.special(other, args),
        };
        if arity_ok {
            self.keyed(cmd, rest);
        } else {
            self.wrong_arity(name);
        }
        true
    }

    /// Commands that touch several keys, or none.
    fn special(&mut self, upper: &[u8], args: &[Span]) -> bool {
        let input = &self.input.data;
        let name = args[0].of(input);
        let rest = &args[1..];
        let n = rest.len();
        match upper {
            b"DEL" | b"UNLINK" | b"EXISTS" | b"TOUCH" if n >= 1 => {
                let cmd = if matches!(upper, b"DEL" | b"UNLINK") { Cmd::Del } else { Cmd::Exists };
                self.steps.push(Step::Sum(n as u32));
                rest.chunks(1).for_each(|key| self.keyed(cmd, key));
            }
            b"MGET" if n >= 1 => {
                self.literal(|out| put_header(out, b'*', n));
                rest.chunks(1).for_each(|key| self.keyed(Cmd::Get, key));
            }
            b"MSET" if n >= 2 && n.is_multiple_of(2) => {
                self.steps.push(Step::All(n as u32 / 2));
                rest.chunks(2).for_each(|pair| self.keyed(Cmd::Set, pair));
            }
            b"DBSIZE" if n == 0 => {
                self.steps.push(Step::Sum(self.shards as u32));
                self.everywhere(Cmd::DbSize);
            }
            b"FLUSHALL" | b"FLUSHDB" if n <= 1 => {
                self.steps.push(Step::All(self.shards as u32));
                self.everywhere(Cmd::Flush);
            }
            b"PING" if n == 0 => self.literal(|out| out.extend_from_slice(b"+PONG\r\n")),
            b"PING" | b"ECHO" if n == 1 => self.literal(|out| put_bulk(out, rest[0].of(input))),
            b"SELECT" if n == 1 => match rest[0].of(input) {
                b"0" => self.ok(),
                _ => self.error("ERR DB index is out of range"),
            },
            b"QUIT" => {
                self.ok();
                *self.closing = true;
                return false;
            }
            b"HELLO" => {
                self.hello(rest);
                // The protocol may have changed for the commands after it.
                return false;
            }
            b"CLIENT" if n >= 1 => match &rest[0].of(input).to_ascii_uppercase()[..] {
                b"SETINFO" | b"SETNAME" => self.ok(),
                b"ID" => {
                    let id = self.conn * self.shards + self.worker + 1;
                    self.literal(|out| put_int(out, id as i64));
                }
                b"GETNAME" => {
                    let resp3 = *self.resp3;
                    self.literal(|out| put_null(out, resp3));
                }
                _ => self.error("ERR unknown subcommand. Caz supports CLIENT SETINFO, SETNAME, GETNAME and ID."),
            },
            b"COMMAND" => self.literal(|out| put_header(out, b'*', 0)),
            b"CONFIG" if n >= 2 && rest[0].of(input).eq_ignore_ascii_case(b"GET") => self.config_get(&rest[1..]),
            b"CONFIG" => self.error("ERR Caz is configured with command-line flags; only CONFIG GET works"),
            b"INFO" => self.info(),
            b"DEL" | b"UNLINK" | b"EXISTS" | b"TOUCH" | b"MGET" | b"MSET" | b"DBSIZE" | b"FLUSHALL" | b"FLUSHDB"
            | b"PING" | b"ECHO" | b"SELECT" | b"CLIENT" => self.wrong_arity(name),
            _ => self.unknown(args),
        }
        true
    }

    fn ok(&mut self) {
        self.literal(|out| out.extend_from_slice(b"+OK\r\n"));
    }

    fn wrong_arity(&mut self, name: &[u8]) {
        let name = String::from_utf8_lossy(name).to_lowercase();
        self.error(&format!("ERR wrong number of arguments for '{name}' command"));
    }

    fn unknown(&mut self, args: &[Span]) {
        let show = |a: &Span| {
            let a = a.of(&self.input.data);
            String::from_utf8_lossy(&a[..a.len().min(128)]).replace(['\r', '\n'], " ")
        };
        let mut msg = format!("ERR unknown command '{}', with args beginning with: ", show(&args[0]));
        for a in args[1..].iter().take(8) {
            msg += &format!("'{}' ", show(a));
        }
        self.error(&msg);
    }

    fn hello(&mut self, args: &[Span]) {
        let input = &self.input.data;
        match args.first().map(|a| a.of(input)) {
            None => {}
            Some(b"2") => *self.resp3 = false,
            Some(b"3") => *self.resp3 = true,
            Some(_) => return self.error("NOPROTO unsupported protocol version"),
        }
        if args.iter().skip(1).any(|a| a.of(input).eq_ignore_ascii_case(b"AUTH")) {
            return self.error("ERR Caz has no authentication; connect without a password");
        }
        let resp3 = *self.resp3;
        self.literal(|out| {
            if resp3 {
                put_header(out, b'%', 5);
            } else {
                put_header(out, b'*', 10);
            }
            for (k, v) in
                [("server", "caz"), ("version", env!("CARGO_PKG_VERSION")), ("mode", "standalone"), ("role", "master")]
            {
                put_bulk(out, k.as_bytes());
                put_bulk(out, v.as_bytes());
            }
            put_bulk(out, b"proto");
            put_int(out, if resp3 { 3 } else { 2 });
        });
    }

    fn config_get(&mut self, names: &[Span]) {
        let mut found = vec![];
        for name in names {
            let name = String::from_utf8_lossy(name.of(&self.input.data)).to_lowercase();
            let value = match &name[..] {
                "save" => String::new(),
                "appendonly" => if self.shared.config.persist { "yes" } else { "no" }.into(),
                "maxmemory" => self.shared.config.maxmemory.to_string(),
                "databases" => "1".into(),
                _ => continue,
            };
            found.extend([name, value]);
        }
        let resp3 = *self.resp3;
        self.literal(|out| {
            if resp3 {
                put_header(out, b'%', found.len() / 2);
            } else {
                put_header(out, b'*', found.len());
            }
            found.iter().for_each(|s| put_bulk(out, s.as_bytes()));
        });
    }

    fn info(&mut self) {
        let sum = |f| self.shared.sum(f);
        let text = format!(
            "# Server\r\ncaz_version:{}\r\nredis_mode:standalone\r\nprocess_id:{}\r\nshards:{}\r\nuptime_in_seconds:{}\r\n\
             # Clients\r\nconnected_clients:{}\r\n\
             # Memory\r\nused_memory:{}\r\nmaxmemory:{}\r\n\
             # Tier\r\ncold_bytes:{}\r\ndisk_file_bytes:{}\r\ndisk_reads:{}\r\n\
             # Persistence\r\naof_enabled:{}\r\naof_current_size:{}\r\naof_rewrite_in_progress:{}\r\naof_last_write_status:{}\r\n\
             # Stats\r\ntotal_commands_processed:{}\r\nchanges:{}\r\n\
             # Replication\r\nrole:master\r\nconnected_slaves:0\r\n\
             # Keyspace\r\ndb0:keys={}\r\n",
            env!("CARGO_PKG_VERSION"),
            std::process::id(),
            self.shards,
            self.shared.started.elapsed().as_secs(),
            sum(|s| &s.conns),
            sum(|s| &s.memory),
            self.shared.config.maxmemory,
            sum(|s| &s.cold_bytes),
            sum(|s| &s.file_bytes),
            sum(|s| &s.disk_reads),
            self.shared.config.persist as u8,
            self.shared.log_bytes(),
            self.shared.logs.rewriting.load(Relaxed) as u8,
            if sum(|s| &s.log_refuses) == 0 { "ok" } else { "err" },
            sum(|s| &s.commands),
            sum(|s| &s.seq),
            sum(|s| &s.keys),
        );
        self.literal(|out| put_bulk(out, text.as_bytes()));
    }
}

/// Takes the directory for this process and finds the logs in it.
fn open_logs(dir: &Path) -> io::Result<Logs> {
    let lock = File::options().create(true).truncate(false).write(true).open(dir.join("caz.lock"))?;
    lock.try_lock().map_err(|_| io::Error::new(ErrorKind::WouldBlock, "another Caz is using the directory"))?;
    let mut files = log::list(dir)?;
    let newest = files.last().map_or(0, |f| f.generation);
    // Every start creates files, and not all of them get used.
    for file in files.extract_if(.., |f| f.len <= log::EMPTY) {
        std::fs::remove_file(&file.path)?;
    }
    for file in &files {
        // They may come from a process that was killed before it synced them.
        File::open(&file.path)?.sync_all()?;
    }
    let old_bytes = files.iter().map(|f| f.len).sum::<u64>().into();
    Ok(Logs { generation: newest.into(), old_bytes, files, _lock: Some(lock), ..Logs::default() })
}

/// Starts the server, loads the data, and returns the address it listens on.
pub fn start(config: Config) -> io::Result<SocketAddr> {
    let n = config.threads;
    let hasher = RandomState::default();
    let budget = config.maxmemory / n;
    let logs = match &config.dir {
        Some(dir) if config.persist => open_logs(dir)?,
        _ => Logs::default(),
    };
    let mut shards = vec![];
    for i in 0..n {
        let dir = config.dir.as_deref().filter(|_| config.tiered());
        let tier = dir.map(|dir| Tier::open(dir, i, budget)).transpose()?;
        shards.push(Shard::new(hasher.clone(), budget, tier));
    }
    let polls = (0..n).map(|_| Poll::new()).collect::<io::Result<Vec<_>>>()?;
    let mut mail = vec![];
    for poll in &polls {
        let waker = Waker::new(poll.registry(), WAKER)?;
        mail.push(Mailbox { queue: Mutex::default(), asleep: AtomicBool::new(false), waker });
    }
    let io_threads = if config.dir.is_some() { (n * 4).clamp(16, 64) } else { 0 };
    let shared = Arc::new(Shared {
        config,
        hasher,
        mail,
        jobs: Jobs::default(),
        stats: (0..n).map(|_| Stats::default()).collect(),
        trim: AtomicUsize::new(0),
        logs,
        started: Instant::now(),
    });
    for i in 0..io_threads {
        let shared = shared.clone();
        std::thread::Builder::new().name(format!("caz-io-{i}")).spawn(move || io_thread(shared))?;
    }
    let (loaded, results) = mpsc::channel();
    for (id, (poll, shard)) in polls.into_iter().zip(shards).enumerate() {
        let mut worker = Worker {
            id,
            shared: shared.clone(),
            poll,
            listener: None,
            accept_again: false,
            next_worker: 0,
            conns: vec![],
            free_conns: vec![],
            shard,
            outbox: (0..n).map(|_| vec![]).collect(),
            spare: vec![],
            args: vec![],
            commands: 0,
            disk_reads: 0,
            unlogged: vec![],
            loading: shared.config.persist,
            synced: 0,
            syncing: false,
            last_sync: 0,
            finishing: false,
            next_log: None,
        };
        let loaded = loaded.clone();
        std::thread::Builder::new().name(format!("caz-shard-{id}")).spawn(move || {
            // Entries must be allocated by the thread that will own them.
            let result = worker.load().map(|()| worker.shard.len);
            let ok = result.is_ok();
            let _ = loaded.send(result);
            if ok {
                worker.run();
            }
        })?;
    }
    let mut keys = 0;
    for result in results.iter().take(n) {
        keys += result?;
    }
    if let (true, Some(dir)) = (shared.config.persist, &shared.config.dir) {
        if !shared.logs.files.is_empty() {
            let (mb, time) = (shared.logs.old_bytes.load(Relaxed) >> 20, shared.started.elapsed());
            println!("caz: loaded {keys} keys from {mb} MB of logs in {:.1} s", time.as_secs_f64());
        }
        let files = log::create(dir, shared.logs.generation.load(Relaxed) + 1, n)?;
        for (mail, file) in shared.mail.iter().zip(files) {
            mail.post(&mut vec![Msg::NewLog(file)]);
        }
        shared.logs.generation.fetch_add(1, Relaxed);
        shared.logs.ready.store(true, Relaxed);
    }
    // Clients are let in only when the data is there.
    let listener = TcpListener::bind(shared.config.addr)?;
    let addr = listener.local_addr()?;
    shared.mail[0].post(&mut vec![Msg::Listen(listener)]);
    Ok(addr)
}
