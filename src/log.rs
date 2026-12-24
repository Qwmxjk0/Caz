//! The log that lets data survive a restart.
//!
//! Every shard appends its changes to a file of its own, `caz-<generation>-
//! <shard>.log`, and a reply only leaves once the changes it reports are in the
//! file. On start every shard reads all files, generation by generation, and
//! keeps the keys that now belong to it, so the number of shards may change. All
//! records of a key within one generation are in one file, and every record is
//! about one key, so the order between files does not matter.
//!
//! When the files have grown far beyond the data, all shards move on to a new
//! generation. Each keeps logging its changes there and, bit by bit, adds the
//! keys that are not in it yet. Reading the old generations and then the new
//! one is correct at any moment in between; once the new one is complete and
//! synced, the old ones go, oldest first.
//!
//! ```text
//! file:   MAGIC, then frames
//! frame:  payload length:4 | CRC-32 of the payload:4 | payload: records
//! record: kind:1 | key length:4 | key | then, depending on the kind,
//!         expiry:8 and/or value length:4 | value
//! ```

use crate::store::Change;
use std::fs::File;
use std::io::{self, BufReader, ErrorKind, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const MAGIC: &[u8; 8] = b"CAZLOG1\n";
/// Size of a file without any changes.
pub const EMPTY: u64 = MAGIC.len() as u64;
const FRAME: usize = 8;
/// Frames are cut here, unless a single value is larger.
const FULL: usize = 1024 * 1024;

const PUT: u8 = 1;
const APPEND: u8 = 2;
const EXPIRY: u8 = 3;
const DEL: u8 = 4;

/// The end of one shard's file, where its changes are added.
pub struct Log {
    pub file: Arc<File>,
    /// Bytes in the file.
    pub len: u64,
    /// The frame being filled, with room for its header.
    buf: Vec<u8>,
    /// The last write failed, so the shard must not accept changes.
    pub failed: bool,
    /// A sync failed. What the file holds is unknown, and trying again could
    /// wrongly succeed, so this lasts until a restart.
    pub broken: bool,
}

impl Log {
    pub fn new(file: File) -> Log {
        Log { file: Arc::new(file), len: MAGIC.len() as u64, buf: vec![0; FRAME], failed: false, broken: false }
    }

    /// Whether there are changes the file does not have and could take.
    #[inline]
    pub fn dirty(&self) -> bool {
        self.buf.len() > FRAME && !self.failed
    }

    #[inline]
    pub fn refuses(&self) -> bool {
        self.failed || self.broken
    }

    pub fn append(&mut self, change: &Change) {
        let mut head = |kind: u8, key: &[u8]| {
            self.buf.push(kind);
            self.buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
            self.buf.extend_from_slice(key);
        };
        match change {
            Change::Put { key, val, expiry } => {
                head(PUT, key);
                self.buf.extend_from_slice(&expiry.to_le_bytes());
                self.buf.extend_from_slice(&(val.len() as u32).to_le_bytes());
                self.buf.extend_from_slice(val);
            }
            Change::Append { key, tail } => {
                head(APPEND, key);
                self.buf.extend_from_slice(&(tail.len() as u32).to_le_bytes());
                self.buf.extend_from_slice(tail);
            }
            Change::Expiry { key, at } => {
                head(EXPIRY, key);
                self.buf.extend_from_slice(&at.to_le_bytes());
            }
            Change::Del { key } => head(DEL, key),
            Change::Clear => unreachable!("logged as one Del per key"),
        }
        if self.buf.len() >= FULL && !self.failed {
            self.commit();
        }
    }

    /// Hands everything to the system, which keeps it even if this process is
    /// killed. If that fails the changes stay here for the next attempt.
    pub fn commit(&mut self) -> bool {
        let size = self.buf.len() - FRAME;
        if size == 0 {
            return true;
        }
        let crc = crc32fast::hash(&self.buf[FRAME..]);
        self.buf[..4].copy_from_slice(&(size as u32).to_le_bytes());
        self.buf[4..FRAME].copy_from_slice(&crc.to_le_bytes());
        match self.file.write_all_at(&self.buf, self.len) {
            Ok(()) => {
                if self.failed {
                    eprintln!("caz: writing to the log works again");
                }
                self.failed = false;
                self.len += self.buf.len() as u64;
                self.buf.truncate(FRAME);
                self.buf.shrink_to(2 * FULL);
            }
            Err(e) if !self.failed => {
                eprintln!("caz: writing to the log failed, refusing changes until it works: {e}");
                self.failed = true;
            }
            Err(_) => {}
        }
        !self.failed
    }
}

// ---- files ----------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct LogFile {
    pub generation: u64,
    pub path: PathBuf,
    pub len: u64,
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// The log files in a directory, in the order to read them.
pub fn list(dir: &Path) -> io::Result<Vec<LogFile>> {
    let mut found = vec![];
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let parts = name.to_str().and_then(|n| n.strip_prefix("caz-")?.strip_suffix(".log")?.split_once('-'));
        let Some((generation, shard)) = parts else { continue };
        if let (Ok(generation), Ok(_)) = (generation.parse(), shard.parse::<u32>()) {
            found.push(LogFile { generation, path: entry.path(), len: entry.metadata()?.len() });
        }
    }
    found.sort_by(|a, b| (a.generation, &a.path).cmp(&(b.generation, &b.path)));
    Ok(found)
}

/// Creates the files of a new generation, one per shard.
pub fn create(dir: &Path, generation: u64, shards: usize) -> io::Result<Vec<File>> {
    let files = (0..shards)
        .map(|shard| {
            let path = dir.join(format!("caz-{generation}-{shard}.log"));
            let mut file = File::options().write(true).create_new(true).open(path)?;
            file.write_all(MAGIC)?;
            Ok(file)
        })
        .collect::<io::Result<_>>()?;
    sync_dir(dir)?;
    Ok(files)
}

/// Deletes the generations before `keep`. An older one may hold a key that a
/// newer one deletes, so each must be gone for good before the next goes.
pub fn delete_before(dir: &Path, keep: u64) -> io::Result<()> {
    let files = list(dir)?;
    for generation in files.chunk_by(|a, b| a.generation == b.generation) {
        if generation[0].generation < keep {
            for file in generation {
                std::fs::remove_file(&file.path)?;
            }
            sync_dir(dir)?;
        }
    }
    Ok(())
}

// ---- reading --------------------------------------------------------------

/// Reads a file frame by frame.
pub struct Reader {
    file: BufReader<File>,
    left: u64,
    frame: Vec<u8>,
}

impl Reader {
    pub fn open(path: &Path) -> io::Result<Reader> {
        let file = File::open(path)?;
        let left = file.metadata()?.len();
        let mut reader = Reader { file: BufReader::with_capacity(256 * 1024, file), left, frame: vec![] };
        let mut magic = [0; MAGIC.len()];
        if left >= MAGIC.len() as u64 {
            reader.file.read_exact(&mut magic)?;
            if magic != *MAGIC {
                return Err(io::Error::new(ErrorKind::InvalidData, "not a log of this version of Caz"));
            }
            reader.left -= MAGIC.len() as u64;
        }
        Ok(reader)
    }

    /// The records of the next frame. None at the end, or where a crash left
    /// the file incomplete; `ignored` then tells how much was not read.
    pub fn next_frame(&mut self) -> io::Result<Option<&[u8]>> {
        if self.left < FRAME as u64 {
            return Ok(None);
        }
        let mut head = [0; FRAME];
        self.file.read_exact(&mut head)?;
        let size = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(head[4..].try_into().unwrap());
        if size == 0 || size as u64 > self.left - FRAME as u64 {
            return Ok(None);
        }
        self.frame.resize(size, 0);
        self.file.read_exact(&mut self.frame)?;
        if crc32fast::hash(&self.frame) != crc {
            return Ok(None);
        }
        self.left -= (FRAME + size) as u64;
        Ok(Some(&self.frame))
    }

    /// Bytes from the first unreadable frame to the end of the file.
    pub fn ignored(&self) -> u64 {
        self.left
    }
}

/// The changes in a frame.
pub fn changes(mut data: &[u8]) -> impl Iterator<Item = Change<'_>> {
    // The checksum matched, so the data is what `append` wrote.
    fn take<'a>(data: &mut &'a [u8], n: usize) -> &'a [u8] {
        let (head, tail) = data.split_at(n);
        *data = tail;
        head
    }
    fn number(data: &mut &[u8]) -> u64 {
        u64::from_le_bytes(take(data, 8).try_into().unwrap())
    }
    fn bytes<'a>(data: &mut &'a [u8]) -> &'a [u8] {
        let n = u32::from_le_bytes(take(data, 4).try_into().unwrap());
        take(data, n as usize)
    }
    std::iter::from_fn(move || {
        if data.is_empty() {
            return None;
        }
        let kind = take(&mut data, 1)[0];
        let key = bytes(&mut data);
        Some(match kind {
            PUT => {
                let expiry = number(&mut data);
                Change::Put { key, expiry, val: bytes(&mut data) }
            }
            APPEND => Change::Append { key, tail: bytes(&mut data) },
            EXPIRY => Change::Expiry { key, at: number(&mut data) },
            DEL => Change::Del { key },
            _ => panic!("unknown record in a log with a valid checksum"),
        })
    })
}
