//! Allocation model of Valkey's SDS strings, used to report `MEMORY USAGE` of raw strings.
//! Only the header type and the usable size of the allocation matter, so the bytes
//! themselves are not modelled here.
use keyspace::{SdsState, size_class};

const TYPE_5: u8 = 0;
const TYPE_8: u8 = 1;
const SDS_MAX_PREALLOC: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Sds {
    pub(super) sds_type: u8,
    pub(super) bufsize: usize,
    pub(super) len: usize,
}

fn hdr_size(sds_type: u8) -> usize {
    [1, 3, 5, 9, 17][usize::from(sds_type)]
}

// port of valkey-9.1.2 sds.h:sdsTypeMaxSize
fn type_max_size(sds_type: u8) -> usize {
    match sds_type {
        TYPE_5 => 31,
        TYPE_8 => 255,
        2 => 65_535,
        3 => u32::MAX as usize,
        _ => usize::MAX,
    }
}

// port of valkey-9.1.2 sds.c:sdsReqType
pub(super) fn req_type(len: usize) -> u8 {
    if len < 1 << 5 {
        TYPE_5
    } else if len < (1 << 8) - 3 {
        TYPE_8
    } else if len < (1 << 16) - 5 {
        2
    } else if (len as u64) < (1u64 << 32) - 9 {
        3
    } else {
        4
    }
}

// port of valkey-9.1.2 sds.c:adjustTypeIfNeeded
fn adjust_type_if_needed(sds_type: &mut u8, bufsize: usize) {
    let usable = bufsize - hdr_size(*sds_type) - 1;
    if *sds_type != TYPE_5 && usable > type_max_size(*sds_type) {
        *sds_type = req_type(usable);
    }
}

impl Sds {
    // port of valkey-9.1.2 sds.c:_sdsnewlen
    pub(super) fn new_len(len: usize) -> Self {
        let mut sds_type = req_type(len);
        if sds_type == TYPE_5 && len == 0 {
            sds_type = TYPE_8;
        }
        let bufsize = size_class(hdr_size(sds_type) + len + 1);
        adjust_type_if_needed(&mut sds_type, bufsize);
        Self {
            sds_type,
            bufsize,
            len,
        }
    }

    pub(super) fn from_state(state: SdsState, len: usize) -> Self {
        Self {
            sds_type: state.sds_type,
            bufsize: state.bufsize,
            len,
        }
    }

    pub(super) fn state(self) -> SdsState {
        SdsState {
            sds_type: self.sds_type,
            bufsize: self.bufsize,
        }
    }

    // port of valkey-9.1.2 sds.h:sdsalloc (type 5 headers carry no allocation size)
    fn alloc(self) -> usize {
        if self.sds_type == TYPE_5 {
            self.len
        } else {
            self.bufsize - hdr_size(self.sds_type) - 1
        }
    }

    // port of valkey-9.1.2 sds.c:_sdsMakeRoomFor
    fn make_room_for(self, addlen: usize, greedy: bool) -> Self {
        if self.alloc() - self.len >= addlen {
            return self;
        }
        let mut newlen = self.len + addlen;
        if greedy {
            if newlen < SDS_MAX_PREALLOC {
                newlen *= 2;
            } else {
                newlen += SDS_MAX_PREALLOC;
            }
        }
        let mut sds_type = req_type(newlen);
        if sds_type == TYPE_5 {
            sds_type = TYPE_8;
        }
        let bufsize = size_class(hdr_size(sds_type) + newlen + 1);
        adjust_type_if_needed(&mut sds_type, bufsize);
        Self {
            sds_type,
            bufsize,
            len: self.len,
        }
    }

    // port of valkey-9.1.2 sds.c:sdscatlen
    pub(super) fn cat_len(self, addlen: usize) -> Self {
        let mut sds = self.make_room_for(addlen, true);
        sds.len += addlen;
        sds
    }

    // port of valkey-9.1.2 sds.c:sdsgrowzero
    pub(super) fn grow_zero(self, len: usize) -> Self {
        if len <= self.len {
            return self;
        }
        let mut sds = self.make_room_for(len - self.len, true);
        sds.len = len;
        sds
    }

    // port of valkey-9.1.2 sds.c:sdsResize (sdsRemoveFreeSpace)
    pub(super) fn remove_free_space(self, would_regrow: bool) -> Self {
        let size = self.len;
        if self.alloc() == size {
            return self;
        }
        let mut sds_type = req_type(size);
        if would_regrow && sds_type == TYPE_5 {
            sds_type = TYPE_8;
        }
        let old_type = self.sds_type;
        let use_realloc = old_type == sds_type || (sds_type < old_type && sds_type > TYPE_8);
        if use_realloc {
            let newlen = hdr_size(old_type) + size + 1;
            let mut bufsize = self.bufsize;
            if size_class(newlen) != bufsize {
                bufsize = size_class(newlen);
            }
            let mut kept = old_type;
            adjust_type_if_needed(&mut kept, bufsize);
            Self {
                sds_type: kept,
                bufsize,
                len: size,
            }
        } else {
            let bufsize = size_class(hdr_size(sds_type) + size + 1);
            adjust_type_if_needed(&mut sds_type, bufsize);
            Self {
                sds_type,
                bufsize,
                len: size,
            }
        }
    }
}

// The SDS of a command argument of `len` bytes that is at least PROTO_MBULK_BIG_ARG long: the
// query buffer is grown to exactly `len + 2` bytes, becomes the argument and is trimmed again by
// object.c:trimStringObjectIfNeeded.
// port of valkey-9.1.2 networking.c:parseMultibulkBuffer
// port of valkey-9.1.2 object.c:trimStringObjectIfNeeded
pub(super) fn argv_value_state(len: usize) -> Option<SdsState> {
    const PROTO_MBULK_BIG_ARG: usize = 32 * 1024;
    if len < PROTO_MBULK_BIG_ARG {
        return None;
    }
    let mut sds = Sds::new_len(len + 2);
    sds.len = len;
    if sds.alloc() - sds.len > len / 10 {
        sds = sds.remove_free_space(false);
    }
    Some(sds.state())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_growth_follows_sdsmakeroomfor() {
        // "aa" + "b": 3 bytes needed, doubled to 6 -> type 8, 3 + 6 + 1 = 10 -> class 16.
        let sds = Sds::new_len(2).cat_len(1);
        assert_eq!(sds.len, 3);
        assert_eq!((sds.sds_type, sds.bufsize), (TYPE_8, 16));
        // The remaining space absorbs further appends without reallocating.
        assert_eq!(sds.cat_len(5), Sds { len: 8, ..sds });
    }

    #[test]
    fn fresh_strings_use_type_five_below_32_bytes() {
        let sds = Sds::new_len(10);
        assert_eq!((sds.sds_type, sds.bufsize), (TYPE_5, 16));
        assert_eq!(Sds::new_len(0).sds_type, TYPE_8);
        assert_eq!(Sds::new_len(300).sds_type, 2);
    }

    #[test]
    fn large_argument_keeps_the_query_buffer_type() {
        // 65529 bytes: the buffer for len + 2 needs a 32-bit header and an 80 KiB block.
        let state = argv_value_state(65_529).expect("large argument");
        assert_eq!(state.bufsize, 81_920);
        assert_eq!(argv_value_state(1000), None);
    }

    #[test]
    fn grow_zero_only_grows() {
        let sds = Sds::new_len(100);
        assert_eq!(sds.grow_zero(50), sds);
        assert_eq!(sds.grow_zero(101).len, 101);
    }
}
