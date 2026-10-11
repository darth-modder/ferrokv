use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::ptr::{self, NonNull};

const EXPIRE: u64 = 1 << 32;
const EMBED: u64 = 1 << 34;
const VERSION_SHIFT: u32 = 35;
const VERSION_MASK: u64 = (1 << 29) - 1;
const INT: u64 = 1 << 4;
const RAW: u64 = 2 << 4;
const EMBSTR: u64 = 8 << 4;
const NO_EXPIRE: i64 = -1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Encoding {
    Int,
    Embstr,
    Raw,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EntryPtr(NonNull<u8>);

fn sds_hdr(len: usize, key: bool) -> usize {
    if key && len < 32 {
        1
    } else if len <= 252 {
        3
    } else if len <= 65535 {
        5
    } else {
        9
    }
}
fn sds_size(len: usize, key: bool) -> usize {
    sds_hdr(len, key) + len + 1
}
fn write_sds(dst: *mut u8, value: &[u8], key: bool) {
    let hdr = sds_hdr(value.len(), key);
    // SAFETY: caller reserves sds_size(value.len(), key) writable bytes.
    unsafe {
        match hdr {
            1 => *dst = (value.len() as u8) << 3,
            3 => {
                *dst = 1;
                *dst.add(1) = value.len() as u8;
                *dst.add(2) = value.len() as u8;
            }
            5 => {
                *dst = 2;
                ptr::write_unaligned(dst.add(1).cast::<u16>(), value.len() as u16);
                ptr::write_unaligned(dst.add(3).cast::<u16>(), value.len() as u16);
            }
            _ => {
                *dst = 3;
                ptr::write_unaligned(dst.add(1).cast::<u32>(), value.len() as u32);
                ptr::write_unaligned(dst.add(5).cast::<u32>(), value.len() as u32);
            }
        }
        ptr::copy_nonoverlapping(value.as_ptr(), dst.add(hdr), value.len());
        *dst.add(hdr + value.len()) = 0;
    }
}
unsafe fn read_sds<'a>(dst: *const u8) -> (&'a [u8], usize) {
    // SAFETY: dst points into a live entry allocation holding a valid SDS header and bytes.
    unsafe {
        let ty = *dst & 7;
        let (hdr, len) = match ty {
            0 => (1, (*dst >> 3) as usize),
            1 => (3, *dst.add(1) as usize),
            2 => (5, ptr::read_unaligned(dst.add(1).cast::<u16>()) as usize),
            _ => (9, ptr::read_unaligned(dst.add(1).cast::<u32>()) as usize),
        };
        (std::slice::from_raw_parts(dst.add(hdr), len), hdr + len + 1)
    }
}
fn int_value(bytes: &[u8]) -> Option<i64> {
    let s = std::str::from_utf8(bytes).ok()?;
    let n = s.parse::<i64>().ok()?;
    if n.to_string().as_bytes() == bytes {
        Some(n)
    } else {
        None
    }
}

impl EntryPtr {
    pub fn new(key: &[u8], value: &[u8], expire: Option<i64>, version: u32) -> Self {
        let integer = int_value(value);
        let enc = if integer.is_some() {
            Encoding::Int
        } else if 8
            + 1
            + sds_size(key.len(), true)
            + sds_size(value.len(), false)
            + usize::from(expire.is_some()) * 8
            <= 128
            && value.len() <= 252
        {
            Encoding::Embstr
        } else {
            Encoding::Raw
        };
        let base = if enc == Encoding::Embstr { 8 } else { 16 };
        let mut has_expire = expire.is_some() || key.len() >= 128;
        let min = base
            + usize::from(has_expire) * 8
            + 1
            + sds_size(key.len(), true)
            + if enc == Encoding::Embstr {
                sds_size(value.len(), false).max(8)
            } else {
                0
            };
        let layout = Layout::from_size_align(min, 8).expect("entry layout");
        if !has_expire && alloc_acct::usable_size(layout) >= min + 8 {
            has_expire = true;
        }
        let size = base
            + usize::from(has_expire) * 8
            + 1
            + sds_size(key.len(), true)
            + if enc == Encoding::Embstr {
                sds_size(value.len(), false).max(8)
            } else {
                0
            };
        let layout = Layout::from_size_align(size, 8).expect("entry layout");
        // SAFETY: valid nonzero layout; failure is handled before dereference.
        let raw = unsafe { alloc(layout) };
        if raw.is_null() {
            handle_alloc_error(layout);
        }
        let p = Self(NonNull::new(raw).expect("allocator returned non-null"));
        let flags = match enc {
            Encoding::Int => INT,
            Encoding::Embstr => EMBSTR,
            Encoding::Raw => RAW,
        } | if has_expire { EXPIRE } else { 0 }
            | if enc == Encoding::Embstr { EMBED } else { 0 }
            | ((version as u64) << VERSION_SHIFT);
        // SAFETY: all offsets below are within the new allocation.
        unsafe {
            ptr::write_unaligned(raw.cast::<u64>(), flags);
            if enc == Encoding::Int {
                ptr::write_unaligned(raw.add(8).cast::<i64>(), integer.expect("integer"));
            }
            if enc == Encoding::Raw {
                let vl =
                    Layout::from_size_align(sds_size(value.len(), false), 8).expect("value layout");
                let vp = alloc(vl);
                if vp.is_null() {
                    handle_alloc_error(vl);
                }
                write_sds(vp, value, false);
                ptr::write_unaligned(raw.add(8).cast::<*mut u8>(), vp);
            }
            let mut tail = raw.add(base);
            if has_expire {
                ptr::write_unaligned(tail.cast::<i64>(), expire.unwrap_or(NO_EXPIRE));
                tail = tail.add(8);
            }
            *tail = sds_hdr(key.len(), true) as u8;
            tail = tail.add(1);
            write_sds(tail, key, true);
            if enc == Encoding::Embstr {
                write_sds(tail.add(sds_size(key.len(), true)), value, false);
            }
        }
        p
    }
    fn bits(self) -> u64 {
        // SAFETY: entry pointer remains live while accessed through the table.
        unsafe { ptr::read_unaligned(self.0.as_ptr().cast::<u64>()) }
    }
    pub fn encoding(self) -> Encoding {
        match self.bits() & (15 << 4) {
            INT => Encoding::Int,
            EMBSTR => Encoding::Embstr,
            _ => Encoding::Raw,
        }
    }
    pub fn version(self) -> u32 {
        ((self.bits() >> VERSION_SHIFT) & VERSION_MASK) as u32
    }
    pub fn set_version(self, version: u32) {
        let bits = (self.bits() & !(VERSION_MASK << VERSION_SHIFT))
            | (((version as u64) & VERSION_MASK) << VERSION_SHIFT);
        // SAFETY: pointer is live and this is the sole executor's mutation.
        unsafe {
            ptr::write_unaligned(self.0.as_ptr().cast::<u64>(), bits);
        }
    }
    fn tail(self) -> *mut u8 {
        let base = if self.encoding() == Encoding::Embstr {
            8
        } else {
            16
        };
        // SAFETY: base and optional expire are within the entry allocation.
        unsafe {
            self.0
                .as_ptr()
                .add(base + if self.bits() & EXPIRE != 0 { 8 } else { 0 })
        }
    }
    pub fn key(&self) -> &[u8] {
        // SAFETY: tail starts with the key prefix; the SDS immediately follows it.
        unsafe { read_sds(self.tail().add(1)).0 }
    }
    pub fn value(self) -> Vec<u8> {
        match self.encoding() {
            Encoding::Int => {
                // SAFETY: integer encoding stores an i64 in the pointer word.
                unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<i64>()) }
                    .to_string()
                    .into_bytes()
            }
            Encoding::Raw => {
                // SAFETY: raw encoding stores a live SDS allocation pointer.
                let p = unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>()) };
                unsafe { read_sds(p).0.to_vec() }
            }
            Encoding::Embstr => {
                // SAFETY: the embedded SDS follows the key SDS within the allocation.
                let sds = unsafe { self.tail().add(1 + sds_size(self.key().len(), true)) };
                unsafe { read_sds(sds).0.to_vec() }
            }
        }
    }
    pub fn expire(self) -> Option<i64> {
        if self.bits() & EXPIRE == 0 {
            return None;
        }
        let base = if self.encoding() == Encoding::Embstr {
            8
        } else {
            16
        };
        // SAFETY: flag implies the allocation reserves this i64 slot.
        let t = unsafe { ptr::read_unaligned(self.0.as_ptr().add(base).cast::<i64>()) };
        if t == NO_EXPIRE { None } else { Some(t) }
    }
    pub fn has_expire_slot(self) -> bool {
        self.bits() & EXPIRE != 0
    }
    pub fn size(self) -> usize {
        let base = if self.encoding() == Encoding::Embstr {
            8
        } else {
            16
        };
        base + usize::from(self.has_expire_slot()) * 8
            + 1
            + sds_size(self.key().len(), true)
            + if self.encoding() == Encoding::Embstr {
                sds_size(self.value().len(), false).max(8)
            } else {
                0
            }
    }
    pub fn allocation_bytes(self) -> usize {
        let mut bytes =
            alloc_acct::usable_size(Layout::from_size_align(self.size(), 8).expect("entry layout"));
        if self.encoding() == Encoding::Raw {
            let n = sds_size(self.value().len(), false);
            bytes += alloc_acct::usable_size(Layout::from_size_align(n, 8).expect("value layout"));
        }
        bytes
    }
    pub fn set_expire_in_place(self, expire: Option<i64>) -> bool {
        if !self.has_expire_slot() {
            return false;
        }
        let base = if self.encoding() == Encoding::Embstr {
            8
        } else {
            16
        };
        // SAFETY: flag implies the slot exists and the caller has exclusive access.
        unsafe {
            ptr::write_unaligned(
                self.0.as_ptr().add(base).cast::<i64>(),
                expire.unwrap_or(NO_EXPIRE),
            );
        }
        true
    }
    pub fn as_ptr(self) -> *mut u8 {
        self.0.as_ptr()
    }
    /// # Safety
    /// Caller must remove every non-owning table reference first.
    pub unsafe fn destroy(self) {
        let layout = Layout::from_size_align(self.size(), 8).expect("entry layout");
        if self.encoding() == Encoding::Raw {
            // SAFETY: raw encoding owns this SDS allocation.
            let p = unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>()) };
            let vl = Layout::from_size_align(sds_size(self.value().len(), false), 8)
                .expect("value layout");
            // SAFETY: pointer and layout match the raw-value allocation.
            unsafe {
                dealloc(p, vl);
            }
        }
        // SAFETY: pointer and layout match the entry allocation.
        unsafe {
            dealloc(self.0.as_ptr(), layout);
        }
    }
    /// # Safety
    /// Caller guarantees a live entry pointer allocated by EntryPtr::new.
    pub unsafe fn from_raw(raw: *mut u8) -> Self {
        // SAFETY: caller guarantees non-null live pointer.
        Self(unsafe { NonNull::new_unchecked(raw) })
    }
}
