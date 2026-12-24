//! A key, its value and its expiry packed into one allocation.
//!
//! The tables hold only a pointer per key, and looking a key up touches one
//! block instead of chasing separate key and value allocations. Layout:
//!
//! ```text
//! flags:1 | key length:1 or 4 | value length:1 or 4 | expiry:0 or 8 | key | value
//! ```
//!
//! The value part holds the bytes themselves; or, for a value on SSD, its
//! segment and offset; or, for large and growing values, a pointer to a `Vec`.
//!
//! All the `unsafe` of the data path is in this file.

// An entry has room for one pointer, and a bare `Vec` is three words.
#![allow(clippy::box_collection)]

use crate::tier::Loc;
use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::ptr::{self, NonNull};

/// Used since the eviction hand last passed.
const USED: u8 = 1;
const EXPIRY: u8 = 2;
const COLD: u8 = 4;
/// The value part is a `Box<Vec<u8>>`.
const BOXED: u8 = 8;
const LONG_KEY: u8 = 16;
const LONG_VAL: u8 = 32;
/// See `Entry::logged`.
const LOGGED: u8 = 64;

/// Larger values get their own allocation, so that changing the expiry does
/// not copy them.
const MAX_PACKED: usize = 4096;

pub struct Entry(NonNull<u8>);

// An entry owns what it points to, like a Box does.
unsafe impl Send for Entry {}

pub enum Val<'a> {
    Bytes(&'a [u8]),
    Cold(Loc),
}

enum NewVal<'a> {
    Bytes(&'a [u8]),
    Boxed(Box<Vec<u8>>),
    Cold(Loc),
}

/// What an allocator really uses for a request of `n` bytes.
pub fn alloc_size(n: usize) -> usize {
    match n {
        0..=128 => n.next_multiple_of(16),
        _ => n.next_multiple_of(n.next_power_of_two() / 8),
    }
}

impl Entry {
    pub fn new(key: &[u8], val: &[u8], expiry: u64) -> Entry {
        Self::build(key, Self::pick(val), expiry)
    }

    fn pick(val: &[u8]) -> NewVal<'_> {
        if val.len() <= MAX_PACKED { NewVal::Bytes(val) } else { NewVal::Boxed(Box::new(val.to_vec())) }
    }

    fn build(key: &[u8], val: NewVal, expiry: u64) -> Entry {
        let (kind, len, part) = match &val {
            NewVal::Bytes(b) => (0, b.len(), b.len()),
            NewVal::Boxed(_) => (BOXED, 0, 8),
            NewVal::Cold(loc) => (COLD, loc.len as usize, 8),
        };
        let mut flags = USED | kind;
        if expiry != 0 {
            flags |= EXPIRY;
        }
        if key.len() > u8::MAX as usize {
            flags |= LONG_KEY;
        }
        if len > u8::MAX as usize {
            flags |= LONG_VAL;
        }
        let size = Self::header(flags) + key.len() + part;
        let layout = Layout::from_size_align(size, 8).unwrap();
        // SAFETY: `size` is not zero, and every write below stays inside it:
        // `header` counts the same fields that are written here.
        unsafe {
            let p = NonNull::new(alloc(layout)).unwrap_or_else(|| handle_alloc_error(layout));
            p.write(flags);
            let mut at = p.add(1);
            for (long, n) in [(flags & LONG_KEY != 0, key.len()), (flags & LONG_VAL != 0, len)] {
                if long {
                    at.cast::<u32>().write_unaligned(n as u32);
                    at = at.add(4);
                } else {
                    at.write(n as u8);
                    at = at.add(1);
                }
            }
            if expiry != 0 {
                at.cast::<u64>().write_unaligned(expiry);
                at = at.add(8);
            }
            ptr::copy_nonoverlapping(key.as_ptr(), at.as_ptr(), key.len());
            at = at.add(key.len());
            match val {
                NewVal::Bytes(b) => ptr::copy_nonoverlapping(b.as_ptr(), at.as_ptr(), b.len()),
                NewVal::Boxed(v) => at.cast::<*mut Vec<u8>>().write_unaligned(Box::into_raw(v)),
                NewVal::Cold(loc) => at.cast::<[u32; 2]>().write_unaligned([loc.seg, loc.off]),
            }
            Entry(p)
        }
    }

    #[inline]
    fn header(flags: u8) -> usize {
        let long = |bit| if flags & bit != 0 { 4 } else { 1 };
        1 + long(LONG_KEY) + long(LONG_VAL) + if flags & EXPIRY != 0 { 8 } else { 0 }
    }

    #[inline]
    fn flags(&self) -> u8 {
        // SAFETY: the block always starts with its flags.
        unsafe { self.0.read() }
    }

    #[inline]
    fn lens(&self) -> (usize, usize) {
        let flags = self.flags();
        // SAFETY: `build` wrote the lengths in exactly these places and widths.
        unsafe {
            let (k, v) = match flags & LONG_KEY != 0 {
                true => (self.0.add(1).cast::<u32>().read_unaligned() as usize, 5),
                false => (self.0.add(1).read() as usize, 2),
            };
            let v = match flags & LONG_VAL != 0 {
                true => self.0.add(v).cast::<u32>().read_unaligned() as usize,
                false => self.0.add(v).read() as usize,
            };
            (k, v)
        }
    }

    #[inline]
    pub fn key(&self) -> &[u8] {
        // SAFETY: the key follows the header and is initialised.
        unsafe { std::slice::from_raw_parts(self.0.add(Self::header(self.flags())).as_ptr(), self.lens().0) }
    }

    /// Start of the value part.
    #[inline]
    fn part(&self) -> NonNull<u8> {
        // SAFETY: header and key lie inside the block.
        unsafe { self.0.add(Self::header(self.flags()) + self.lens().0) }
    }

    /// The `Vec` of a BOXED entry.
    #[inline]
    fn boxed(&self) -> *mut Vec<u8> {
        debug_assert!(self.flags() & BOXED != 0);
        // SAFETY: a BOXED entry's value part is the pointer `build` put there.
        unsafe { self.part().cast::<*mut Vec<u8>>().read_unaligned() }
    }

    #[inline]
    pub fn val(&self) -> Val<'_> {
        let flags = self.flags();
        // SAFETY: the flags say which of the three forms `build` wrote, and
        // the borrow of `self` keeps the block and its Vec alive and unchanged.
        unsafe {
            if flags & (COLD | BOXED) == 0 {
                Val::Bytes(std::slice::from_raw_parts(self.part().as_ptr(), self.lens().1))
            } else if flags & BOXED != 0 {
                Val::Bytes(&*self.boxed())
            } else {
                let [seg, off] = self.part().cast::<[u32; 2]>().read_unaligned();
                Val::Cold(Loc { seg, off, len: self.lens().1 as u32 })
            }
        }
    }

    pub fn cold(&self) -> Option<Loc> {
        match self.val() {
            Val::Cold(loc) => Some(loc),
            Val::Bytes(_) => None,
        }
    }

    pub fn val_len(&self) -> usize {
        match self.val() {
            Val::Bytes(b) => b.len(),
            Val::Cold(loc) => loc.len as usize,
        }
    }

    /// Expiry in Unix milliseconds; 0 means never.
    #[inline]
    pub fn expiry(&self) -> u64 {
        if self.flags() & EXPIRY == 0 {
            return 0;
        }
        let at = Self::header(self.flags()) - 8;
        // SAFETY: with EXPIRY set, the header ends with the expiry.
        unsafe { self.0.add(at).cast::<u64>().read_unaligned() }
    }

    #[inline]
    pub fn expired(&self, now: u64) -> bool {
        let at = self.expiry();
        at != 0 && at <= now
    }

    #[inline]
    pub fn used(&self) -> bool {
        self.flags() & USED != 0
    }

    #[inline]
    pub fn set_used(&mut self, used: bool) {
        let flags = self.flags();
        let new = if used { flags | USED } else { flags & !USED };
        if new != flags {
            // SAFETY: USED does not affect the layout.
            unsafe { self.0.write(new) }
        }
    }

    /// A mark the shard uses to tell which entries its current log file holds.
    /// It stays when the entry changes.
    #[inline]
    pub fn logged(&self) -> bool {
        self.flags() & LOGGED != 0
    }

    #[inline]
    pub fn set_logged(&mut self, logged: bool) {
        let flags = self.flags();
        let new = if logged { flags | LOGGED } else { flags & !LOGGED };
        if new != flags {
            // SAFETY: LOGGED does not affect the layout.
            unsafe { self.0.write(new) }
        }
    }

    fn replace(&mut self, mut new: Entry) {
        new.set_logged(self.logged());
        *self = new;
    }

    pub fn set_expiry(&mut self, at: u64) {
        let flags = self.flags();
        if flags & EXPIRY != 0 {
            let pos = Self::header(flags) - 8;
            // SAFETY: as in `expiry`. 0 is a valid value there.
            unsafe { self.0.add(pos).cast::<u64>().write_unaligned(at) }
        } else if at != 0 {
            let val = if flags & BOXED != 0 {
                NewVal::Boxed(self.take_box())
            } else {
                match self.val() {
                    Val::Bytes(b) => NewVal::Bytes(b),
                    Val::Cold(loc) => NewVal::Cold(loc),
                }
            };
            self.replace(Self::build(self.key(), val, at));
        }
    }

    /// Moves the `Vec` out, leaving an empty one behind.
    fn take_box(&mut self) -> Box<Vec<u8>> {
        // SAFETY: BOXED is set, and `&mut self` makes this the only access.
        Box::new(std::mem::take(unsafe { &mut *self.boxed() }))
    }

    /// Replaces the value; `expiry` of 0 means never.
    #[inline]
    pub fn set(&mut self, val: &[u8], expiry: u64) {
        let flags = self.flags();
        let has_slot = flags & EXPIRY != 0;
        if flags & (COLD | BOXED) == 0 && self.lens().1 == val.len() && has_slot == (expiry != 0) {
            // SAFETY: the packed value has exactly this length, and `val`
            // cannot overlap a block that is borrowed mutably.
            unsafe { ptr::copy_nonoverlapping(val.as_ptr(), self.part().as_ptr(), val.len()) }
            self.set_expiry(expiry);
        } else {
            self.replace(Self::build(self.key(), Self::pick(val), expiry));
        }
    }

    pub fn set_cold(&mut self, loc: Loc) {
        let used = self.used();
        self.replace(Self::build(self.key(), NewVal::Cold(loc), self.expiry()));
        self.set_used(used);
    }

    /// Moves the entry out of an allocator page that is mostly holes, so that the
    /// page can empty and be used for something else. True if it moved.
    ///
    /// Only the thread that allocated the entry may call this.
    pub fn defragment(&mut self) -> bool {
        // SAFETY: the pointer is to a live block. The allocator requires that
        // no other thread uses the block's page, which holds because a shard's
        // entries are allocated and freed by its own thread. For a block it
        // does not own (tests use another allocator) it answers false.
        let sparse = unsafe {
            libmimalloc_sys::mi_unsafe_heap_page_is_under_utilized(ptr::null_mut(), self.0.as_ptr().cast(), 80)
        };
        if sparse {
            self.relocate();
        }
        sparse
    }

    fn relocate(&mut self) {
        let size = self.block_size();
        let layout = Layout::from_size_align(size, 8).unwrap();
        // SAFETY: both blocks have `size` bytes and do not overlap. The old one
        // is freed without dropping what it points to, which now belongs to
        // the copy.
        unsafe {
            let new = NonNull::new(alloc(layout)).unwrap_or_else(|| handle_alloc_error(layout));
            ptr::copy_nonoverlapping(self.0.as_ptr(), new.as_ptr(), size);
            dealloc(self.0.as_ptr(), layout);
            self.0 = new;
        }
    }

    /// Appends to a value in RAM, returning its new length.
    pub fn append(&mut self, tail: &[u8]) -> usize {
        if self.flags() & BOXED == 0 {
            let Val::Bytes(old) = self.val() else { panic!("append to a cold value") };
            let mut data = Vec::with_capacity((old.len() + tail.len()) * 2);
            data.extend_from_slice(old);
            self.replace(Self::build(self.key(), NewVal::Boxed(Box::new(data)), self.expiry()));
        }
        // SAFETY: BOXED is set, and `&mut self` makes this the only access.
        let vec = unsafe { &mut *self.boxed() };
        vec.extend_from_slice(tail);
        vec.len()
    }

    fn block_size(&self) -> usize {
        let (key, val) = self.lens();
        let flags = self.flags();
        Self::header(flags) + key + if flags & (COLD | BOXED) != 0 { 8 } else { val }
    }

    /// RAM this entry takes, apart from its slot in the table.
    #[inline]
    pub fn memory(&self) -> usize {
        let block = alloc_size(self.block_size());
        if self.flags() & BOXED == 0 {
            return block;
        }
        // SAFETY: BOXED is set.
        block + 32 + alloc_size(unsafe { (*self.boxed()).capacity() })
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        // SAFETY: the Vec came from Box::into_raw, the block from `alloc` with
        // this same layout, and nothing can use either after this.
        unsafe {
            if self.flags() & BOXED != 0 {
                drop(Box::from_raw(self.boxed()));
            }
            dealloc(self.0.as_ptr(), Layout::from_size_align(self.block_size(), 8).unwrap());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(e: &Entry) -> &[u8] {
        match e.val() {
            Val::Bytes(b) => b,
            Val::Cold(_) => panic!("cold"),
        }
    }

    #[test]
    fn every_transition_keeps_key_value_and_expiry() {
        assert_eq!(size_of::<Option<Entry>>(), 8);
        for klen in [0, 1, 255, 256, 5000] {
            for vlen in [0, 1, 255, 256, 4096, 4097, 100_000] {
                for expiry in [0, 77] {
                    let (key, val) = (vec![b'k'; klen], vec![b'v'; vlen]);
                    let mut e = Entry::new(&key, &val, expiry);
                    assert!(!e.logged());
                    e.set_logged(true);
                    let check = |e: &Entry, val: &[u8], at: u64| {
                        assert_eq!((e.key(), bytes(e), e.expiry()), (&key[..], val, at));
                        assert_eq!(e.val_len(), val.len());
                    };
                    check(&e, &val, expiry);
                    for at in [99, 0, 12345] {
                        e.set_expiry(at);
                        check(&e, &val, at);
                    }
                    let same = vec![b'w'; vlen];
                    e.set(&same, 5);
                    check(&e, &same, 5);
                    e.set(&same, 0);
                    check(&e, &same, 0);
                    e.set_expiry(8);
                    assert_eq!(e.append(b"++"), vlen + 2);
                    e.append(b"--");
                    e.relocate();
                    check(&e, &[&same[..], b"++--"].concat(), 8);
                    let loc = Loc { seg: 3, off: 1 << 30, len: vlen as u32 };
                    e.set_used(false);
                    e.set_cold(loc);
                    assert_eq!((e.key(), e.cold(), e.expiry(), e.used()), (&key[..], Some(loc), 8, false));
                    e.relocate();
                    e.set_expiry(9);
                    assert_eq!((e.cold(), e.expiry()), (Some(loc), 9));
                    e.set(&val, 0);
                    check(&e, &val, 0);
                    assert!(e.used());
                    assert!(e.logged());
                }
            }
        }
    }

    #[test]
    fn small_entries_are_small() {
        // 11-byte key and 64-byte value: 3 bytes of overhead.
        assert_eq!(Entry::new(b"key:1234567", &[0; 64], 0).memory(), 80);
    }
}
