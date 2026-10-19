use crate::ValueRef;
use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicU64, Ordering};

/// An SDS allocation detached from an entry. Its layout is retained for a writer-thread free.
pub struct RawValue {
    ptr: NonNull<u8>,
    len: usize,
    alloc: usize,
}
// SAFETY: RawValue exclusively owns its detached allocation; after detachment the entry
// holds a null pointer and the writer is the only thread that reads or frees these bytes.
unsafe impl Send for RawValue {}
impl RawValue {
    pub fn bytes(&self) -> &[u8] {
        // SAFETY: ptr is a live SDS allocation owned by self, with len bytes after its header.
        unsafe { read_sds(self.ptr.as_ptr()).0 }
    }
    pub fn allocation_bytes(&self) -> usize {
        self.alloc
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}
impl Drop for RawValue {
    fn drop(&mut self) {
        let layout = Layout::from_size_align(sds_size(self.len, false), 8).expect("value layout");
        // SAFETY: ptr came from EntryPtr::new with precisely this SDS layout, and self is
        // its sole owner after EntryPtr::detach_raw replaced the entry pointer with null.
        unsafe { dealloc(self.ptr.as_ptr(), layout) };
    }
}

const EXPIRE: u64 = 1 << 32;
const EMBED: u64 = 1 << 34;
const VERSION_SHIFT: u32 = 35;
const VERSION_MASK: u64 = (1 << 29) - 1;
const LRU_SHIFT: u32 = 8;
const LRU_MASK: u64 = (1 << 24) - 1;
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

/// How the value object of a string key was made (object.c creation functions).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum StrKind {
    /// `tryObjectEncoding()`: integer, embstr or raw by value.
    #[default]
    Auto,
    /// `createStringObject()`: embstr or raw, never integer encoded.
    NoInt,
    /// `createRawStringObject()`: always raw.
    Raw,
}

/// SDS allocation state of a raw string that differs from a fresh `sdsnewlen()`: the header
/// type and the usable size of the allocation (always a jemalloc size class).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SdsState {
    pub sds_type: u8,
    pub bufsize: usize,
}
const SDS_STATE_VALID: u64 = 1 << 8;
const SDS_STATE_TYPE_SHIFT: u32 = 9;
const SDS_STATE_CLASS_SHIFT: u32 = 12;
impl SdsState {
    pub(crate) fn encode(self) -> u64 {
        SDS_STATE_VALID
            | (u64::from(self.sds_type) << SDS_STATE_TYPE_SHIFT)
            | ((size_class_index(self.bufsize) as u64) << SDS_STATE_CLASS_SHIFT)
    }
    pub(crate) fn decode(bits: u64) -> Option<Self> {
        (bits & SDS_STATE_VALID != 0).then(|| Self {
            sds_type: ((bits >> SDS_STATE_TYPE_SHIFT) & 7) as u8,
            bufsize: size_class_from_index(((bits >> SDS_STATE_CLASS_SHIFT) & 0xfffff) as usize),
        })
    }
}

/// How a new string entry is built.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StringSpec {
    pub kind: StrKind,
    pub sds: Option<SdsState>,
    /// The object is created with the key's previous expire (later removed again).
    pub ghost_expire: bool,
    /// The expire slot of a kept object stays reserved.
    pub reserve_slot: bool,
    /// LRU word of the new object; `None` initialises it from the current clock.
    pub lru: Option<u32>,
}

/// Bytes of the SDS state word after every entry (not part of the modelled object size).
/// LRU now occupies the header's 24-bit field; the allocation size is unchanged.
const STATE_BYTES: usize = 4;
thread_local! { static LRU_CLOCK: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
/// The cached LRU clock (seconds, 24 bits) of the executor thread, used to initialise new
/// objects.
pub fn lru_clock() -> u32 {
    LRU_CLOCK.with(std::cell::Cell::get)
}
/// port of valkey-9.1.2 lrulfu.c:lrulfu_updateClockAndPolicy
pub fn set_lru_clock(clock: u32) {
    LRU_CLOCK.with(|c| c.set(clock & 0x00ff_ffff));
}

/// jemalloc size class of a request, with the 8-byte quantum of the reference build.
pub fn size_class(size: usize) -> usize {
    if size <= 64 {
        return size.max(1).div_ceil(8) * 8;
    }
    let base = 1usize << (usize::BITS - 1 - (size - 1).leading_zeros());
    let step = base / 4;
    size.div_ceil(step) * step
}
fn size_class_index(size: usize) -> usize {
    let class = size_class(size);
    if class <= 64 {
        return class / 8;
    }
    let base = 1usize << (usize::BITS - 1 - (class - 1).leading_zeros());
    let step = base / 4;
    8 + (base.trailing_zeros() as usize - 6) * 4 + (class - base) / step
}
fn size_class_from_index(index: usize) -> usize {
    if index <= 8 {
        return index.max(1) * 8;
    }
    let n = index - 8 - 1;
    let group = n / 4;
    let base = 64usize << group;
    base + (n % 4 + 1) * (base / 4)
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct EntryPtr(NonNull<u8>);

/// SDS header size for a string of `len` bytes (Valkey sds.h): sdshdr5-like 1 byte (keys
/// under 32 bytes), sdshdr8 = 3, sdshdr16 = 5, sdshdr32 = 9, sdshdr64 = 17.
fn sds_hdr(len: usize, key: bool) -> usize {
    if key && len < 32 {
        1
    } else if len <= 252 {
        3
    } else if len <= 65530 {
        5
    } else if len as u64 <= u64::from(u32::MAX) - 10 {
        9
    } else {
        17
    }
}
fn sds_size(len: usize, key: bool) -> usize {
    sds_hdr(len, key) + len + 1
}
/// Writes the SDS header for `len` into `dst` and returns the header size.
///
/// # Safety
/// `dst` must have `sds_hdr(len, key)` writable bytes.
unsafe fn write_hdr(dst: *mut u8, len: usize, key: bool) -> usize {
    let hdr = sds_hdr(len, key);
    // SAFETY: the caller reserves `hdr` writable bytes; each branch writes within them.
    unsafe {
        match hdr {
            1 => *dst = (len as u8) << 3,
            3 => {
                *dst = 1;
                *dst.add(1) = len as u8;
                *dst.add(2) = len as u8;
            }
            5 => {
                *dst = 2;
                ptr::write_unaligned(dst.add(1).cast::<u16>(), len as u16);
                ptr::write_unaligned(dst.add(3).cast::<u16>(), len as u16);
            }
            9 => {
                *dst = 3;
                ptr::write_unaligned(dst.add(1).cast::<u32>(), len as u32);
                ptr::write_unaligned(dst.add(5).cast::<u32>(), len as u32);
            }
            _ => {
                *dst = 4;
                ptr::write_unaligned(dst.add(1).cast::<u64>(), len as u64);
                ptr::write_unaligned(dst.add(9).cast::<u64>(), len as u64);
            }
        }
    }
    hdr
}
fn write_sds(dst: *mut u8, value: &[u8], key: bool) {
    // SAFETY: caller reserves sds_size(value.len(), key) writable bytes.
    unsafe {
        let hdr = write_hdr(dst, value.len(), key);
        ptr::copy_nonoverlapping(value.as_ptr(), dst.add(hdr), value.len());
        *dst.add(hdr + value.len()) = 0;
    }
}
/// Reads an SDS header, returning (header size, length).
///
/// # Safety
/// `dst` must point to a valid SDS header.
unsafe fn read_hdr(dst: *const u8) -> (usize, usize) {
    // SAFETY: the caller guarantees a valid header of the size implied by its type byte.
    unsafe {
        match *dst & 7 {
            0 => (1, (*dst >> 3) as usize),
            1 => (3, *dst.add(1) as usize),
            2 => (5, ptr::read_unaligned(dst.add(1).cast::<u16>()) as usize),
            3 => (9, ptr::read_unaligned(dst.add(1).cast::<u32>()) as usize),
            _ => (17, ptr::read_unaligned(dst.add(1).cast::<u64>()) as usize),
        }
    }
}
unsafe fn read_sds<'a>(dst: *const u8) -> (&'a [u8], usize) {
    // SAFETY: dst points into a live entry allocation holding a valid SDS header and bytes.
    unsafe {
        let (hdr, len) = read_hdr(dst);
        (std::slice::from_raw_parts(dst.add(hdr), len), hdr + len + 1)
    }
}
/// Valkey never stores a negative expire and -1 means "none", which is also this
/// module's `NO_EXPIRE` sentinel. Map every negative value to `None` so that
/// `expire().is_some()` is the single definition of "has an expire".
pub(crate) fn normalize_expire(expire: Option<i64>) -> Option<i64> {
    expire.filter(|&t| t >= 0)
}
pub(crate) fn is_canonical_int(bytes: &[u8]) -> bool {
    int_value(bytes).is_some()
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
        Self::create(key, value, expire, version, StringSpec::default())
    }
    // port of valkey-9.1.2 object.c:createStringObjectWithKeyAndExpire
    // port of valkey-9.1.2 object.c:createUnembeddedObjectWithKeyAndExpire
    pub fn create(
        key: &[u8],
        value: &[u8],
        expire: Option<i64>,
        version: u32,
        spec: StringSpec,
    ) -> Self {
        let expire = normalize_expire(expire);
        let integer = if spec.kind == StrKind::Auto {
            int_value(value)
        } else {
            None
        };
        // `ghost_expire`: the object is created with the previous expire of the key, which is
        // removed again afterwards (db.c:dbSetValue followed by removeExpire).
        let embed_expire = expire.is_some() || spec.ghost_expire;
        let enc = if spec.kind == StrKind::Raw {
            Encoding::Raw
        } else if integer.is_some() {
            Encoding::Int
        } else if 8
            + 1
            + sds_size(key.len(), true)
            + sds_size(value.len(), false)
            + usize::from(embed_expire) * 8
            <= 128
            && value.len() <= 252
        {
            Encoding::Embstr
        } else {
            Encoding::Raw
        };
        let base = if enc == Encoding::Embstr { 8 } else { 16 };
        let mut has_expire =
            embed_expire || (enc != Encoding::Embstr && key.len() >= 128) || spec.reserve_slot;
        let min = base
            + usize::from(has_expire) * 8
            + 1
            + sds_size(key.len(), true)
            + if enc == Encoding::Embstr {
                sds_size(value.len(), false).max(8)
            } else {
                0
            };
        // The allocator's slack is free space for an expire field (object.c creation functions).
        if !has_expire && size_class(min) >= min + 8 {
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
        let layout = Layout::from_size_align(size + STATE_BYTES, 8).expect("entry layout");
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
            | ((u64::from(spec.lru.unwrap_or_else(lru_clock)) & LRU_MASK) << LRU_SHIFT)
            | ((version as u64) << VERSION_SHIFT);
        // SAFETY: all offsets below are within the new allocation.
        unsafe {
            // SAFETY: the allocation is 8-byte aligned and the header has exactly 8 bytes.
            ptr::write(raw.cast::<AtomicU64>(), AtomicU64::new(flags));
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
            ptr::write_unaligned(
                raw.add(size).cast::<u32>(),
                if enc == Encoding::Raw {
                    spec.sds.map_or(0, SdsState::encode) as u32
                } else {
                    0
                },
            );
        }
        p
    }
    /// The 24-bit LRU timestamp (seconds) in the atomic entry header.
    pub fn lru(self) -> u32 {
        ((self.bits() >> LRU_SHIFT) & LRU_MASK) as u32
    }
    pub fn set_lru(self, lru: u32, concurrent_snapshot: bool) {
        let field = (u64::from(lru) & LRU_MASK) << LRU_SHIFT;
        let header = self.header();
        if concurrent_snapshot {
            let mut old = header.load(Ordering::Acquire);
            loop {
                let new = (old & !(LRU_MASK << LRU_SHIFT)) | field;
                match header.compare_exchange_weak(old, new, Ordering::AcqRel, Ordering::Acquire) {
                    Ok(_) => break,
                    Err(now) => old = now,
                }
            }
        } else {
            let old = header.load(Ordering::Relaxed);
            header.store((old & !(LRU_MASK << LRU_SHIFT)) | field, Ordering::Relaxed);
        }
    }
    /// The SDS type and allocation size a raw value was grown to, when it is not the fresh
    /// `sdsnewlen()` default.
    pub fn sds_state(self) -> Option<SdsState> {
        if self.encoding() == Encoding::Raw {
            // SAFETY: every entry carries an initialized trailing state word at `size()`.
            let bits =
                unsafe { ptr::read_unaligned(self.0.as_ptr().add(self.size()).cast::<u32>()) };
            SdsState::decode(u64::from(bits))
        } else {
            None
        }
    }
    fn bits(self) -> u64 {
        self.header().load(Ordering::Acquire)
    }
    fn header(&self) -> &AtomicU64 {
        // SAFETY: EntryPtr is only used while the allocation remains live. This reference
        // is tied to the borrowed pointer; the header was initialized as AtomicU64 at create.
        unsafe { &*self.0.as_ptr().cast::<AtomicU64>() }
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
        self.header().store(bits, Ordering::Relaxed);
    }
    /// Mark the entry from the snapshot reader without losing a concurrent LRU CAS.
    #[cfg(any(test, feature = "snapshot-thread"))]
    pub fn mark_version(self, version: u32) -> bool {
        let header = self.header();
        let mut old = header.load(Ordering::Acquire);
        loop {
            if ((old >> VERSION_SHIFT) & VERSION_MASK) as u32 >= version {
                return false;
            }
            let new = (old & !(VERSION_MASK << VERSION_SHIFT))
                | (((version as u64) & VERSION_MASK) << VERSION_SHIFT);
            match header.compare_exchange_weak(old, new, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return true,
                Err(now) => old = now,
            }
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
                if p.is_null() {
                    // A detached Raw entry has no value; reading through the null pointer
                    // would be undefined behaviour, so refuse rather than return garbage.
                    panic!("value() on a detached Raw entry");
                }
                // SAFETY: p is the live SDS owned by this entry.
                unsafe { read_sds(p).0.to_vec() }
            }
            Encoding::Embstr => {
                // SAFETY: the embedded SDS follows the key SDS within the allocation.
                let sds = unsafe { self.tail().add(1 + sds_size(self.key().len(), true)) };
                unsafe { read_sds(sds).0.to_vec() }
            }
        }
    }
    /// Borrow the value bytes directly from the owning allocation, avoiding a copy.
    ///
    /// # Safety
    /// The entry must stay live for the whole of `'a`: the caller must guarantee that the
    /// table owning this entry is not mutated while the returned slice is used, and that a
    /// Raw value is neither detached ([`EntryPtr::detach_raw`]) nor freed for all of `'a`.
    /// A Raw entry already detached returns `None`; an integer entry has no byte slice.
    pub unsafe fn value_bytes<'a>(self) -> Option<&'a [u8]> {
        match self.encoding() {
            Encoding::Int => None,
            Encoding::Raw => {
                // SAFETY: the entry is live; the pointer word holds either a live SDS
                // allocation or null after `detach_raw`.
                let p = unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>()) };
                if p.is_null() {
                    None
                } else {
                    // SAFETY: p is a live SDS owned by this entry for the caller-chosen `'a`.
                    Some(unsafe { read_sds(p).0 })
                }
            }
            Encoding::Embstr => {
                // SAFETY: the embedded SDS lives inside the live entry allocation for `'a`.
                let sds = unsafe { self.tail().add(1 + sds_size(self.key().len(), true)) };
                Some(unsafe { read_sds(sds).0 })
            }
        }
    }
    /// Reference the value as an integer, bytes, or (during a snapshot) a moved Raw SDS.
    ///
    /// # Safety
    /// As [`EntryPtr::value_bytes`]: the owning entry must stay live for `'a`, and a Raw
    /// value must not be detached or freed while the returned reference lives. Calling this
    /// on a detached Raw entry (pointer nulled by `detach_raw`) is a programming error and
    /// panics, rather than silently reading the null word as `Integer(0)`.
    pub unsafe fn value_ref<'a>(self) -> ValueRef<'a> {
        match self.encoding() {
            Encoding::Int => {
                // SAFETY: integer encoding stores an i64 in the pointer word of the live entry.
                let n = unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<i64>()) };
                ValueRef::Integer(n)
            }
            Encoding::Raw => {
                // SAFETY: the entry is live; the pointer word is a live SDS or null.
                let p = unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>()) };
                if p.is_null() {
                    // A detached Raw entry has no value. Reading the null pointer word as an
                    // integer would silently yield 0, and every caller here expects a live
                    // entry, so make the invariant violation impossible to misread.
                    panic!("value_ref on a detached Raw entry");
                }
                // SAFETY: p is a live SDS owned by this entry for the caller-chosen `'a`.
                ValueRef::Bytes(unsafe { read_sds(p).0 })
            }
            Encoding::Embstr => {
                // SAFETY: the embedded SDS lives inside the live entry allocation for `'a`.
                let sds = unsafe { self.tail().add(1 + sds_size(self.key().len(), true)) };
                ValueRef::Bytes(unsafe { read_sds(sds).0 })
            }
        }
    }
    pub fn detach_raw(self) -> Option<RawValue> {
        if self.encoding() != Encoding::Raw {
            return None;
        }
        // SAFETY: the entry is live and the executor has exclusive mutation access.
        let p = unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>()) };
        if p.is_null() {
            return None;
        }
        // SAFETY: p points to the raw SDS and its header gives its exact allocation layout.
        let len = unsafe { read_hdr(p).1 };
        let layout = Layout::from_size_align(sds_size(len, false), 8).expect("value layout");
        // SAFETY: nulling the entry's pointer transfers sole ownership to RawValue.
        unsafe { ptr::write_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>(), ptr::null_mut()) };
        Some(RawValue {
            ptr: NonNull::new(p).expect("live raw SDS"),
            len,
            alloc: alloc_acct::usable_size(layout),
        })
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
                sds_size(self.embedded_value_len(), false).max(8)
            } else {
                0
            }
    }
    /// Length of the embedded value of an embstr entry, read from its SDS header.
    fn embedded_value_len(self) -> usize {
        let key_len = self.key().len();
        // SAFETY: an embstr entry holds its value SDS right after the key SDS.
        unsafe { read_hdr(self.tail().add(1 + sds_size(key_len, true))).1 }
    }
    pub fn value_len(self) -> usize {
        match self.encoding() {
            Encoding::Int => self.value().len(),
            // SAFETY: the entry is live for this call and the borrowed bytes are only measured.
            _ => unsafe { self.value_bytes() }.map_or(0, <[u8]>::len),
        }
    }
    pub fn allocation_bytes(self) -> usize {
        let mut bytes =
            alloc_acct::usable_size(Layout::from_size_align(self.size(), 8).expect("entry layout"));
        if self.encoding() == Encoding::Raw
            // SAFETY: `self` is a live entry during this call, so the borrowed value bytes
            // are valid for the (immediately consumed) length computation.
            && let Some(value) = unsafe { self.value_bytes() }
        {
            let n = sds_size(value.len(), false);
            bytes += alloc_acct::usable_size(Layout::from_size_align(n, 8).expect("value layout"));
        }
        bytes
    }
    pub fn set_expire_in_place(self, expire: Option<i64>) -> bool {
        let expire = normalize_expire(expire);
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
        let layout = Layout::from_size_align(self.size() + STATE_BYTES, 8).expect("entry layout");
        if self.encoding() == Encoding::Raw {
            // SAFETY: raw encoding owns this SDS allocation.
            let p = unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>()) };
            if !p.is_null() {
                // SAFETY: p is the live raw SDS held by this entry.
                let len = unsafe { read_hdr(p).1 };
                let vl = Layout::from_size_align(sds_size(len, false), 8).expect("value layout");
                // SAFETY: pointer and layout match the raw-value allocation.
                unsafe { dealloc(p, vl) };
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atomic_header_keeps_lru_version_and_raw_state() {
        assert_eq!(std::mem::size_of::<AtomicU64>(), 8);
        let state = SdsState {
            sds_type: 2,
            bufsize: 512,
        };
        let e = EntryPtr::create(
            b"raw",
            &[b'x'; 300],
            None,
            1,
            StringSpec {
                kind: StrKind::Raw,
                sds: Some(state),
                lru: Some(7),
                ..StringSpec::default()
            },
        );
        assert_eq!(e.sds_state(), Some(state));
        e.set_lru(9, true);
        assert!(e.mark_version(2));
        assert_eq!((e.lru(), e.version()), (9, 2));
        assert!(!e.mark_version(2));
        // SAFETY: the entry has no table owner or outstanding references.
        unsafe { e.destroy() };
    }

    #[test]
    fn hdr_class_boundaries() {
        for (len, key, hdr) in [
            (0, true, 1),
            (31, true, 1),
            (32, true, 3),
            (31, false, 3),
            (252, false, 3),
            (253, false, 5),
            (65530, false, 5),
            (65531, false, 9),
            (65536, false, 9),
            (u32::MAX as usize - 10, false, 9),
            (u32::MAX as usize - 9, false, 17),
            (u32::MAX as usize + 1, false, 17),
            (u32::MAX as usize + 1, true, 17),
        ] {
            assert_eq!(sds_hdr(len, key), hdr, "len {len} key {key}");
        }
    }

    #[test]
    fn hdr_roundtrip_all_classes() {
        // Header-only round trip, so the 64-bit class is tested without allocating 4 GiB.
        for len in [
            0usize,
            31,
            32,
            252,
            253,
            65535,
            65536,
            u32::MAX as usize,
            u32::MAX as usize + 1,
            5_000_000_000,
        ] {
            for key in [true, false] {
                let mut buf = [0u8; 32];
                // SAFETY: buf holds the largest (17-byte) header.
                let hdr = unsafe { write_hdr(buf.as_mut_ptr(), len, key) };
                assert_eq!(hdr, sds_hdr(len, key));
                // SAFETY: the header was just written.
                assert_eq!(unsafe { read_hdr(buf.as_ptr()) }, (hdr, len));
            }
        }
    }

    #[test]
    fn negative_expire_is_none() {
        for t in [-1, -2, i64::MIN] {
            let e = EntryPtr::new(b"k", b"v", Some(t), 0);
            assert_eq!(e.expire(), None);
            // SAFETY: e is not referenced elsewhere.
            unsafe { e.destroy() };
        }
    }

    #[test]
    fn value_bytes_none_on_detached_raw() {
        let e = EntryPtr::new(b"k", &[b'x'; 300], None, 0);
        assert_eq!(e.encoding(), Encoding::Raw);
        let raw = e.detach_raw().expect("raw value");
        // SAFETY: e is live; its Raw pointer is null after detach.
        assert!(unsafe { e.value_bytes() }.is_none());
        drop(raw);
        // SAFETY: e is not referenced elsewhere and its value was already detached.
        unsafe { e.destroy() };
    }

    #[test]
    fn value_ref_panics_on_detached_raw() {
        let e = EntryPtr::new(b"k", &[b'x'; 300], None, 0);
        let raw = e.detach_raw().expect("raw value");
        let result = std::panic::catch_unwind(|| {
            // SAFETY: e is live; the guard is the thing under test (it must panic, not read
            // the null pointer word as Integer(0)).
            let _ = unsafe { e.value_ref() };
        });
        assert!(
            result.is_err(),
            "value_ref must reject a detached Raw entry"
        );
        drop(raw);
        // SAFETY: e is not referenced elsewhere and its value was already detached.
        unsafe { e.destroy() };
    }

    #[test]
    fn value_panics_on_detached_raw() {
        let e = EntryPtr::new(b"k", &[b'x'; 300], None, 0);
        let raw = e.detach_raw().expect("raw value");
        let result = std::panic::catch_unwind(|| {
            // e is live but its Raw pointer is null; value() must not read through it.
            let _ = e.value();
        });
        assert!(result.is_err(), "value must reject a detached Raw entry");
        drop(raw);
        // SAFETY: e is not referenced elsewhere and its value was already detached.
        unsafe { e.destroy() };
    }
}
