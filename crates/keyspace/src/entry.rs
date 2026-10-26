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

// The entry header bit table (ADR-0007 section 1):
//   bits 0-3   object type (`OBJ_*`; string = 0)
//   bits 4-7   Valkey `OBJ_ENCODING_*` (RAW = 0)
//   bits 8-31  LRU
//   bit  32    has_expire
//   bit  33    SNAP_CLAIM
//   bit  34    embedded value
//   bits 35-63 snapshot version
const TYPE_MASK: u64 = 15;
const ENC_SHIFT: u32 = 4;
const ENC_MASK: u64 = 15;
const EXPIRE: u64 = 1 << 32;
const SNAP_CLAIM: u64 = 1 << 33;
const EMBED: u64 = 1 << 34;
const VERSION_SHIFT: u32 = 35;
const VERSION_MASK: u64 = (1 << 29) - 1;
const LRU_SHIFT: u32 = 8;
const LRU_MASK: u64 = (1 << 24) - 1;
const NO_EXPIRE: i64 = -1;

/// The Valkey `OBJ_*` object type kept in header bits 0-3.
// port of valkey-9.1.2 server.h:OBJ_STRING
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[repr(u8)]
pub enum ObjType {
    String = 0,
    List = 1,
    Set = 2,
    Zset = 3,
    Hash = 4,
}
impl ObjType {
    fn from_bits(bits: u64) -> Self {
        match bits & TYPE_MASK {
            0 => Self::String,
            1 => Self::List,
            2 => Self::Set,
            3 => Self::Zset,
            4 => Self::Hash,
            other => panic!("unknown object type {other} in an entry header"),
        }
    }
}

/// The Valkey `OBJ_ENCODING_*` numbering in header bits 4-7.
// port of valkey-9.1.2 server.h:OBJ_ENCODING_RAW
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[repr(u8)]
pub enum Encoding {
    Raw = 0,
    Int = 1,
    Hashtable = 2,
    Intset = 6,
    Skiplist = 7,
    Embstr = 8,
    Quicklist = 9,
    Listpack = 11,
}
impl Encoding {
    fn from_bits(bits: u64) -> Self {
        match (bits >> ENC_SHIFT) & ENC_MASK {
            0 => Self::Raw,
            1 => Self::Int,
            2 => Self::Hashtable,
            6 => Self::Intset,
            7 => Self::Skiplist,
            8 => Self::Embstr,
            9 => Self::Quicklist,
            11 => Self::Listpack,
            other => panic!("unknown object encoding {other} in an entry header"),
        }
    }
    /// The name `OBJECT ENCODING` reports.
    // port of valkey-9.1.2 object.c:strEncoding
    pub fn name(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Int => "int",
            Self::Hashtable => "hashtable",
            Self::Intset => "intset",
            Self::Skiplist => "skiplist",
            Self::Embstr => "embstr",
            Self::Quicklist => "quicklist",
            Self::Listpack => "listpack",
        }
    }
    fn bits(self) -> u64 {
        (self as u64) << ENC_SHIFT
    }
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

/// Bytes of the SDS state word after a raw-string entry (not part of the modelled object
/// size). Only raw strings carry one: it records the SDS type and size class the value was
/// grown to. Every other entry is exactly Valkey's `kvobj` size, so it lands in the same
/// allocator size class (a word on every entry pushed a 29-byte list entry from the 32-byte
/// class into the 48-byte one: +16 B per small-list key, P1-1e).
const STATE_BYTES: usize = 4;
thread_local! { static LRU_CLOCK: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
/// The cached LRU clock (seconds, 24 bits) of the executor thread, used to initialise new
/// objects.
pub fn lru_clock() -> u32 {
    LRU_CLOCK.with(std::cell::Cell::get)
}
thread_local! { static NO_TOUCH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
/// Whether the running command comes from a `CLIENT NO-TOUCH` client: lookups then leave the
/// LRU/LFU word alone.
pub fn no_touch() -> bool {
    NO_TOUCH.with(std::cell::Cell::get)
}
/// port of valkey-9.1.2 db.c:lookupKey (`current_client->flag.no_touch` forces LOOKUP_NOTOUCH)
pub fn set_no_touch(on: bool) {
    NO_TOUCH.with(|c| c.set(on));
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

/// Outcome of [`EntryPtr::try_claim`].
#[cfg(any(test, feature = "snapshot-thread"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Claim {
    /// This thread now owns serialisation of the value.
    Won,
    /// Another thread owns it; its version mark is still to come.
    Busy,
    /// The value is already in the snapshot.
    Visited,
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
        // A raw string also carries the 4-byte state word, which shares that slack.
        let state = if enc == Encoding::Raw { STATE_BYTES } else { 0 };
        if !has_expire && size_class(min + state) >= min + state + 8 {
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
        let layout = Layout::from_size_align(size + state, 8).expect("entry layout");
        // SAFETY: valid nonzero layout; failure is handled before dereference.
        let raw = unsafe { alloc(layout) };
        if raw.is_null() {
            handle_alloc_error(layout);
        }
        let p = Self(NonNull::new(raw).expect("allocator returned non-null"));
        let flags = enc.bits()
            | if has_expire { EXPIRE } else { 0 }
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
            if enc == Encoding::Raw {
                ptr::write_unaligned(
                    raw.add(size).cast::<u32>(),
                    spec.sds.map_or(0, SdsState::encode) as u32,
                );
            }
        }
        p
    }
    /// Builds the entry of a non-string value: the header, the value pointer at offset 8
    /// (the raw type object, no wrapper), an optional expire slot and the embedded key.
    /// The entry owns `value` from here on.
    // port of valkey-9.1.2 object.c:createObject (the kvobj layout of the other types)
    #[allow(clippy::too_many_arguments)]
    pub fn create_object(
        key: &[u8],
        ty: ObjType,
        enc: Encoding,
        value: NonNull<u8>,
        expire: Option<i64>,
        version: u32,
        lru: Option<u32>,
        reserve_slot: bool,
    ) -> Self {
        assert!(
            ty != ObjType::String,
            "create_object builds non-string entries"
        );
        // The encoding must be one the type's ops know, or the entry could not be freed.
        let _ = crate::value::ops_for(ty, enc);
        let expire = normalize_expire(expire);
        let mut has_expire = expire.is_some() || key.len() >= 128 || reserve_slot;
        let min = 16 + usize::from(has_expire) * 8 + 1 + sds_size(key.len(), true);
        // The allocator's slack is free space for an expire field (object.c creation functions).
        if !has_expire && size_class(min) >= min + 8 {
            has_expire = true;
        }
        let size = 16 + usize::from(has_expire) * 8 + 1 + sds_size(key.len(), true);
        let layout = Layout::from_size_align(size, 8).expect("entry layout");
        // SAFETY: valid nonzero layout; failure is handled before dereference.
        let raw = unsafe { alloc(layout) };
        if raw.is_null() {
            handle_alloc_error(layout);
        }
        let flags = (ty as u64)
            | enc.bits()
            | if has_expire { EXPIRE } else { 0 }
            | ((u64::from(lru.unwrap_or_else(lru_clock)) & LRU_MASK) << LRU_SHIFT)
            | ((u64::from(version) & VERSION_MASK) << VERSION_SHIFT);
        // SAFETY: all offsets below are within the new allocation of `size` bytes.
        unsafe {
            ptr::write(raw.cast::<AtomicU64>(), AtomicU64::new(flags));
            ptr::write_unaligned(raw.add(8).cast::<*mut u8>(), value.as_ptr());
            let mut tail = raw.add(16);
            if has_expire {
                ptr::write_unaligned(tail.cast::<i64>(), expire.unwrap_or(NO_EXPIRE));
                tail = tail.add(8);
            }
            *tail = sds_hdr(key.len(), true) as u8;
            write_sds(tail.add(1), key, true);
        }
        Self(NonNull::new(raw).expect("allocator returned non-null"))
    }
    /// The raw type object of a non-string entry.
    pub fn value_ptr(self) -> NonNull<u8> {
        debug_assert!(!self.is_string());
        // SAFETY: a non-string entry stores its value pointer in the word at offset 8.
        let p = unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>()) };
        NonNull::new(p).expect("non-string entry with a null value pointer")
    }
    /// As [`value_ptr`](Self::value_ptr), `None` for a detached shell.
    #[cfg(feature = "snapshot-thread")]
    pub fn value_ptr_opt(self) -> Option<NonNull<u8>> {
        debug_assert!(!self.is_string());
        // SAFETY: a non-string entry stores its value pointer in the word at offset 8.
        NonNull::new(unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>()) })
    }
    /// Takes the value object out of a non-string entry, leaving a null pointer, so that the
    /// entry shell can be rebuilt around it (adding an expire slot) and the old shell freed or
    /// retired without freeing the value. The detached shell must not be read as an object.
    pub fn detach_value(self) -> NonNull<u8> {
        let value = self.value_ptr();
        // SAFETY: the word at offset 8 belongs to this live entry; the caller is the executor
        // and the value is writable (not frozen), so no reader looks at it.
        unsafe {
            ptr::write_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>(), ptr::null_mut());
        }
        value
    }
    /// Replaces the value pointer (a type's exact realloc moved the object). The caller must
    /// be the executor and the value must not be frozen: nothing else reads offset 8 of an
    /// entry whose version is at least the snapshot epoch.
    pub fn set_value_ptr(self, value: NonNull<u8>) {
        debug_assert!(!self.is_string());
        // SAFETY: the word at offset 8 belongs to this live entry.
        unsafe {
            ptr::write_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>(), value.as_ptr());
        }
    }
    /// A read handle on the value object.
    ///
    /// # Safety
    /// The entry must stay live and its value must not be written or freed for all of `'a`.
    pub unsafe fn object<'a>(self) -> crate::value::ObjRef<'a> {
        // SAFETY: forwarded from the caller; the registered ops match the header's
        // (type, encoding).
        unsafe { crate::value::ObjRef::new(self.obj_type(), self.encoding(), self.value_ptr()) }
    }
    /// Changes the encoding bits of a non-string entry whose value is writable (the executor
    /// owns it; the snapshot reader never touches a visited entry's value).
    pub fn set_encoding(self, enc: Encoding) {
        let header = self.header();
        let mut old = header.load(Ordering::Acquire);
        loop {
            let new = (old & !(ENC_MASK << ENC_SHIFT)) | enc.bits();
            match header.compare_exchange_weak(old, new, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(now) => old = now,
            }
        }
    }
    /// Claims the right to serialise an unvisited value (ADR-0007 section 3): one CAS of
    /// SNAP_CLAIM while `version < epoch`.
    #[cfg(any(test, feature = "snapshot-thread"))]
    pub fn try_claim(self, epoch: u32) -> Claim {
        let header = self.header();
        let mut old = header.load(Ordering::Acquire);
        loop {
            if ((old >> VERSION_SHIFT) & VERSION_MASK) as u32 >= epoch {
                return Claim::Visited;
            }
            if old & SNAP_CLAIM != 0 {
                return Claim::Busy;
            }
            match header.compare_exchange_weak(
                old,
                old | SNAP_CLAIM,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Claim::Won,
                Err(now) => old = now,
            }
        }
    }
    /// Marks the claimed value serialised: version := epoch and the claim cleared in one
    /// release CAS, so whoever observes the version also observes the finished serialisation.
    #[cfg(any(test, feature = "snapshot-thread"))]
    pub fn finish_claim(self, epoch: u32) {
        let header = self.header();
        let mut old = header.load(Ordering::Acquire);
        loop {
            debug_assert!(old & SNAP_CLAIM != 0, "finish_claim without a claim");
            let new = (old & !(SNAP_CLAIM | (VERSION_MASK << VERSION_SHIFT)))
                | ((u64::from(epoch) & VERSION_MASK) << VERSION_SHIFT);
            match header.compare_exchange_weak(old, new, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(now) => old = now,
            }
        }
    }
    /// Drops a claim without marking the value (the sink failed, or the claimant unwound).
    #[cfg(any(test, feature = "snapshot-thread"))]
    pub fn release_claim(self) {
        self.header().fetch_and(!SNAP_CLAIM, Ordering::AcqRel);
    }
    #[cfg(any(test, feature = "snapshot-thread"))]
    pub fn is_claimed(self) -> bool {
        self.bits() & SNAP_CLAIM != 0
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
    /// Bytes of the trailing state word: 4 for a raw string, none for any other entry.
    fn state_bytes(self) -> usize {
        if self.is_string() && self.encoding() == Encoding::Raw {
            STATE_BYTES
        } else {
            0
        }
    }
    /// The SDS type and allocation size a raw value was grown to, when it is not the fresh
    /// `sdsnewlen()` default.
    pub fn sds_state(self) -> Option<SdsState> {
        if self.state_bytes() != 0 {
            // SAFETY: a raw-string entry carries an initialized trailing state word at `size()`.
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
    /// The Valkey encoding in header bits 4-7; an unknown value is a corrupt header and
    /// panics rather than defaulting to Raw.
    pub fn encoding(self) -> Encoding {
        Encoding::from_bits(self.bits())
    }
    /// The object type in header bits 0-3 (strings are 0).
    pub fn obj_type(self) -> ObjType {
        ObjType::from_bits(self.bits())
    }
    pub fn is_string(self) -> bool {
        self.bits() & TYPE_MASK == 0
    }
    pub fn version(self) -> u32 {
        ((self.bits() >> VERSION_SHIFT) & VERSION_MASK) as u32
    }
    /// Not atomic with respect to a concurrent claim or LRU CAS: the Relaxed load and store
    /// would erase a claim set between them. Callers run it only between snapshots (no
    /// reader can hold a claim then).
    pub fn set_version(self, version: u32) {
        debug_assert!(
            self.bits() & SNAP_CLAIM == 0,
            "set_version on an entry with a live SNAP_CLAIM would erase it"
        );
        let bits = (self.bits() & !(VERSION_MASK << VERSION_SHIFT))
            | (((version as u64) & VERSION_MASK) << VERSION_SHIFT);
        self.header().store(bits, Ordering::Relaxed);
    }
    /// Test-only: mark the entry the way the old in-lock reader did, without losing a
    /// concurrent LRU CAS. The reader now marks through [`EntryPtr::finish_claim`].
    #[cfg(test)]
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
            enc => panic!("string value read of a {enc:?} entry"),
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
            enc => panic!("string value read of a {enc:?} entry"),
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
            _ => {
                // SAFETY: the caller guarantees the entry stays live and its value is
                // neither written nor freed for `'a`.
                ValueRef::Object(unsafe { self.object() })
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
            // SAFETY: the entry is live for this call; the byte counter is only read.
            _ if !self.is_string() => unsafe { self.object() }.alloc_bytes(),
            // SAFETY: the entry is live for this call and the borrowed bytes are only measured.
            _ => unsafe { self.value_bytes() }.map_or(0, <[u8]>::len),
        }
    }
    /// Bytes of every allocation of the entry, in O(1): the entry itself with its trailing
    /// state word, the separate SDS of a raw string, or the byte counter of a value object.
    pub fn allocation_bytes(self) -> usize {
        let mut bytes = alloc_acct::usable_size(
            Layout::from_size_align(self.size() + self.state_bytes(), 8).expect("entry layout"),
        );
        if !self.is_string() {
            // A detached shell (see `detach_value`) has no value left to count.
            // SAFETY: the word at offset 8 belongs to this live entry.
            let p = unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>()) };
            if !p.is_null() {
                // SAFETY: `self` is live during this call and only the byte counter is read.
                bytes += unsafe { self.object() }.alloc_bytes();
            }
        } else if self.encoding() == Encoding::Raw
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
        #[cfg(any(test, feature = "test-hooks"))]
        if !crate::lazyfree::on_bio_thread() {
            crate::lazyfree::note_sync_free();
        }
        let layout =
            Layout::from_size_align(self.size() + self.state_bytes(), 8).expect("entry layout");
        if !self.is_string() {
            let (ty, enc) = (self.obj_type(), self.encoding());
            // SAFETY: the word at offset 8 belongs to this entry.
            let p = unsafe { ptr::read_unaligned(self.0.as_ptr().add(8).cast::<*mut u8>()) };
            if let Some(value) = NonNull::new(p) {
                // SAFETY: the entry owns its value object, which the registered ops free once.
                unsafe { crate::value::ops_for(ty, enc).free(value) };
            }
        } else if self.encoding() == Encoding::Raw {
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

    /// A list entry is Valkey's `kvobj` size and nothing more: 16-byte header, the key's SDS and
    /// no trailing word, so a 10-byte key (29 bytes) sits in the 32-byte class like Valkey's.
    /// Raw strings alone keep the 4-byte SDS state word. (P1-1e: the word on every entry made
    /// this entry 33 bytes, the 48-byte class, +16 B per small-list key.)
    #[test]
    fn small_list_entries_have_no_state_word_and_match_valkeys_size_class() {
        let key = b"k:00000001";
        let (ty, enc, value) = crate::list::new_list_object().into_parts();
        let e = EntryPtr::create_object(key, ty, enc, value, None, 0, None, false);
        assert!(!e.has_expire_slot());
        assert_eq!(e.size(), 16 + 1 + sds_size(key.len(), true));
        assert_eq!(e.size(), 29);
        assert_eq!(e.state_bytes(), 0);
        let shell = alloc_acct::usable_size(Layout::from_size_align(e.size(), 8).unwrap());
        if cfg!(any(feature = "jemalloc", feature = "mimalloc")) {
            assert_eq!(shell, size_class(29));
        }
        // The entry's share of allocation_bytes is that class; the rest is the listpack.
        assert_eq!(e.allocation_bytes() - shell, {
            // SAFETY: e is live and its value is not written.
            unsafe { e.object() }.alloc_bytes()
        });
        // SAFETY: e is not referenced elsewhere.
        unsafe { e.destroy() };
        // A raw string keeps its state word; an embstr and an int do not.
        let raw = EntryPtr::new(b"k", &[b'x'; 300], None, 0);
        assert_eq!(raw.state_bytes(), 4);
        let emb = EntryPtr::new(b"k", b"value", None, 0);
        assert_eq!(emb.state_bytes(), 0);
        // SAFETY: neither entry is referenced elsewhere.
        unsafe {
            raw.destroy();
            emb.destroy();
        }
    }

    /// Raw-string entries keep a 4-byte state word, which must share the allocator's slack with
    /// the embedded expire field. For min sizes 60..90 the entry lands in Valkey's size class
    /// whenever the word fits in that class, and never more than the word's own bytes above it.
    #[test]
    fn raw_string_entries_stay_in_valkeys_size_class_when_the_state_word_fits() {
        let mut seen = 0;
        for klen in 0..100usize {
            let min = 16 + 1 + sds_size(klen, true);
            if !(60..=90).contains(&min) {
                continue;
            }
            seen += 1;
            // Valkey: the slack of the allocation holds the expire field (object.c).
            let vsize = if size_class(min) >= min + 8 {
                min + 8
            } else {
                min
            };
            let valkey = size_class(vsize);
            let key = vec![b'k'; klen];
            let spec = StringSpec {
                kind: StrKind::Raw,
                ..StringSpec::default()
            };
            let e = EntryPtr::create(&key, b"value", None, 0, spec);
            let ours = size_class(e.size() + e.state_bytes());
            if vsize + STATE_BYTES <= valkey {
                assert_eq!(ours, valkey, "min {min}: the state word fits, same class");
            } else {
                assert!(ours <= size_class(vsize + STATE_BYTES), "min {min}");
                assert!(ours >= valkey, "min {min}");
            }
            if cfg!(any(feature = "jemalloc", feature = "mimalloc")) {
                let real = alloc_acct::usable_size(
                    Layout::from_size_align(e.size() + e.state_bytes(), 8).unwrap(),
                );
                assert_eq!(real, ours, "min {min}");
            }
            // SAFETY: e is not referenced elsewhere.
            unsafe { e.destroy() };
        }
        assert!(seen >= 25);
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
