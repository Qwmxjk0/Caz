//! The SSD tier: where a shard puts values it has not used lately.
//!
//! Each shard owns one file, divided into fixed-size segments that are written
//! once, sequentially, and reused when nothing in them is live any more. Keys
//! and value locations stay in RAM, so reading a cold value costs one disk read.
//!
//! This is overflow space, not durability: the file is unlinked as soon as it
//! is opened, and the index that gives it meaning lives in memory.

use std::fs::File;
use std::io;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::sync::Arc;

/// Smaller values stay in RAM: moving them would save next to nothing.
pub const MIN_SPILL: usize = 64;
/// Segments being written in the background; past this the shard writes the
/// next one itself, which is what slows writers down to the speed of the disk.
const MAX_FLUSHING: usize = 4;
const HEADER: usize = 8;

/// Where a cold value lives. `off` is the offset of the value itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Loc {
    pub seg: u32,
    pub off: u32,
    pub len: u32,
}

/// Held by a pending read, so its segment is not overwritten underneath it.
pub type Pin = Arc<()>;

enum State {
    Free,
    /// Being filled, in `Tier::open`.
    Open,
    /// Full and on its way to disk; reads are served from this copy.
    Flushing(Arc<Vec<u8>>),
    OnDisk,
    /// Nothing live, but reads may still be running against it.
    Retiring,
}

struct Seg {
    state: State,
    live: u32,
    used: u32,
    queued: bool,
    pin: Pin,
}

pub enum Found<'a> {
    Memory(&'a [u8]),
    Disk { offset: u64, pin: Pin },
}

pub struct Flush {
    pub seg: u32,
    pub offset: u64,
    pub data: Arc<Vec<u8>>,
}

pub struct Tier {
    pub file: Arc<File>,
    seg_size: usize,
    segs: Vec<Seg>,
    free: Vec<u32>,
    retiring: Vec<u32>,
    compact: Vec<u32>,
    compacting: bool,
    cur: u32,
    open: Vec<u8>,
    flushing: usize,
    /// Set when a write fails (disk full, say): nothing more is spilled.
    pub failed: bool,
    pub live_bytes: u64,
}

fn record_size(key: usize, val: usize) -> u32 {
    (HEADER + key + val) as u32
}

impl Tier {
    pub fn open(dir: &Path, shard: usize, budget: usize) -> io::Result<Tier> {
        // Write buffers come out of the shard's RAM budget, so scale with it.
        let seg_size = (budget / 32).clamp(64 * 1024, 2 * 1024 * 1024).next_multiple_of(4096);
        let path = dir.join(format!("caz-{}-{shard}.tmp", std::process::id()));
        let file = File::options().read(true).write(true).create_new(true).mode(0o600).open(&path)?;
        std::fs::remove_file(&path)?;
        // Keep the file out of the page cache where that is one call. On Linux
        // it does go through the cache, which the kernel shrinks when it needs to.
        #[cfg(target_os = "macos")]
        unsafe {
            use std::os::fd::AsRawFd;
            libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1);
        }
        let mut tier = Tier {
            file: Arc::new(file),
            seg_size,
            segs: vec![],
            free: vec![],
            retiring: vec![],
            compact: vec![],
            compacting: false,
            cur: 0,
            open: vec![],
            flushing: 0,
            failed: false,
            live_bytes: 0,
        };
        tier.cur = tier.take_segment();
        Ok(tier)
    }

    fn take_segment(&mut self) -> u32 {
        let id = self.free.pop().unwrap_or_else(|| {
            self.segs.push(Seg { state: State::Free, live: 0, used: 0, queued: false, pin: Pin::default() });
            self.segs.len() as u32 - 1
        });
        let seg = &mut self.segs[id as usize];
        debug_assert!(matches!(seg.state, State::Free) && seg.live == 0);
        seg.state = State::Open;
        seg.used = 0;
        seg.queued = false;
        id
    }

    /// The most RAM the write buffers can take.
    pub fn reserve(&self) -> usize {
        (MAX_FLUSHING + 1) * self.seg_size
    }

    /// Bytes of RAM the write buffers hold now.
    pub fn memory(&self) -> usize {
        self.open.capacity() + self.flushing * self.seg_size
    }

    /// Whether a value of this size is worth moving to disk. Large ones are
    /// not, because they would waste too much of a segment's tail.
    #[inline]
    pub fn accepts(&self, len: usize) -> bool {
        !self.failed && len >= MIN_SPILL && len <= self.seg_size / 4
    }

    pub fn backlogged(&self) -> bool {
        self.flushing > MAX_FLUSHING
    }

    pub fn offset(&self, seg: u32) -> u64 {
        seg as u64 * self.seg_size as u64
    }

    pub fn file_bytes(&self) -> u64 {
        self.segs.len() as u64 * self.seg_size as u64
    }

    /// Adds a record, returning its location and, if that filled a segment,
    /// the write the caller must hand to an I/O thread.
    pub fn append(&mut self, key: &[u8], val: &[u8]) -> (Loc, Option<Flush>) {
        let size = record_size(key.len(), val.len());
        let flush = (self.open.len() + size as usize > self.seg_size).then(|| self.seal()).flatten();
        if self.open.capacity() == 0 {
            self.open.reserve_exact(self.seg_size);
        }
        self.open.extend_from_slice(&(key.len() as u32).to_le_bytes());
        self.open.extend_from_slice(&(val.len() as u32).to_le_bytes());
        self.open.extend_from_slice(key);
        let loc = Loc { seg: self.cur, off: self.open.len() as u32, len: val.len() as u32 };
        self.open.extend_from_slice(val);
        let seg = &mut self.segs[self.cur as usize];
        seg.live += size;
        seg.used += size;
        self.live_bytes += size as u64;
        (loc, flush)
    }

    fn seal(&mut self) -> Option<Flush> {
        let id = self.cur;
        let seg = &mut self.segs[id as usize];
        if seg.live == 0 {
            // Everything in it was already overwritten: start it again.
            seg.used = 0;
            self.open.clear();
            return None;
        }
        let data = Arc::new(std::mem::take(&mut self.open));
        seg.state = State::Flushing(data.clone());
        self.flushing += 1;
        self.cur = self.take_segment();
        Some(Flush { seg: id, offset: self.offset(id), data })
    }

    pub fn flushed(&mut self, id: u32, ok: bool) {
        if !ok {
            // The data stays readable from memory; just stop adding to it.
            self.failed = true;
            return;
        }
        self.flushing -= 1;
        self.segs[id as usize].state = State::OnDisk;
        self.settle(id);
    }

    /// Marks a record dead.
    pub fn release(&mut self, key_len: usize, loc: Loc) {
        let size = record_size(key_len, loc.len as usize);
        self.segs[loc.seg as usize].live -= size;
        self.live_bytes -= size as u64;
        self.settle(loc.seg);
    }

    fn settle(&mut self, id: u32) {
        let seg = &mut self.segs[id as usize];
        if !matches!(seg.state, State::OnDisk) {
            return;
        }
        if seg.live == 0 {
            seg.state = State::Retiring;
            self.retiring.push(id);
        } else if !seg.queued && seg.live < seg.used / 2 {
            seg.queued = true;
            self.compact.push(id);
        }
    }

    pub fn find(&self, loc: Loc) -> Found<'_> {
        let range = loc.off as usize..(loc.off + loc.len) as usize;
        let seg = &self.segs[loc.seg as usize];
        match &seg.state {
            State::Open => Found::Memory(&self.open[range]),
            State::Flushing(data) => Found::Memory(&data[range]),
            State::OnDisk => Found::Disk { offset: self.offset(loc.seg) + loc.off as u64, pin: seg.pin.clone() },
            State::Free | State::Retiring => unreachable!("read of a dead segment"),
        }
    }

    /// Blocking read, for the rare commands that must modify a cold value.
    pub fn read_now(&self, loc: Loc) -> io::Result<Vec<u8>> {
        match self.find(loc) {
            Found::Memory(data) => Ok(data.to_vec()),
            Found::Disk { offset, .. } => {
                let mut data = vec![0; loc.len as usize];
                self.file.read_exact_at(&mut data, offset)?;
                Ok(data)
            }
        }
    }

    /// Frees segments no reader holds, and picks the next one to compact:
    /// its id, the bytes to read and a pin for the read.
    pub fn maintain(&mut self) -> Option<(u32, usize, Pin)> {
        let (segs, free) = (&mut self.segs, &mut self.free);
        self.retiring.retain(|&id| {
            let seg = &mut segs[id as usize];
            let idle = Arc::get_mut(&mut seg.pin).is_some();
            if idle {
                seg.state = State::Free;
                free.push(id);
            }
            !idle
        });
        if self.compacting || self.failed || self.backlogged() {
            return None;
        }
        while let Some(id) = self.compact.pop() {
            let seg = &self.segs[id as usize];
            if seg.queued && matches!(seg.state, State::OnDisk) {
                self.compacting = true;
                return Some((id, seg.used as usize, seg.pin.clone()));
            }
        }
        None
    }

    /// What to read to get a whole segment: offset, length and a pin. None if it
    /// is not on disk (any more).
    pub fn segment(&self, id: u32) -> Option<(u64, usize, Pin)> {
        let seg = &self.segs[id as usize];
        matches!(seg.state, State::OnDisk).then(|| (self.offset(id), seg.used as usize, seg.pin.clone()))
    }

    pub fn compaction_done(&mut self) {
        self.compacting = false;
    }
}

/// Walks the records of a segment: key, and the location of its value.
pub fn records(seg: u32, data: &[u8]) -> impl Iterator<Item = (&[u8], Loc)> {
    let mut p = 0;
    std::iter::from_fn(move || {
        let head = data.get(p..p + HEADER)?;
        let klen = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
        let vlen = u32::from_le_bytes(head[4..].try_into().unwrap()) as usize;
        let off = p + HEADER + klen;
        let key = data.get(p + HEADER..off)?;
        p = off + vlen;
        Some((key, Loc { seg, off: off as u32, len: vlen as u32 }))
    })
}
