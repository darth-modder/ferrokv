//! SHA-1 for `DEBUG DIGEST`, a port of Steve Reid's public-domain sha1.c that Valkey ships.
// port of valkey-9.1.2 sha1.c:SHA1Transform
// port of valkey-9.1.2 sha1.c:SHA1Update
// port of valkey-9.1.2 sha1.c:SHA1Final

pub(super) struct Sha1 {
    state: [u32; 5],
    count: u64,
    buffer: [u8; 64],
}

// port of valkey-9.1.2 sha1.c:SHA1Transform
fn transform(state: &mut [u32; 5], block: &[u8; 64]) {
    let mut w = [0u32; 16];
    for (i, word) in w.iter_mut().enumerate() {
        *word = u32::from_be_bytes([
            block[4 * i],
            block[4 * i + 1],
            block[4 * i + 2],
            block[4 * i + 3],
        ]);
    }
    let [mut a, mut b, mut c, mut d, mut e] = *state;
    for i in 0..80 {
        if i >= 16 {
            w[i & 15] =
                (w[(i + 13) & 15] ^ w[(i + 8) & 15] ^ w[(i + 2) & 15] ^ w[i & 15]).rotate_left(1);
        }
        let (f, k) = match i {
            0..=19 => (((c ^ d) & b) ^ d, 0x5A82_7999),
            20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
            40..=59 => (((b | c) & d) | (b & c), 0x8F1B_BCDC),
            _ => (b ^ c ^ d, 0xCA62_C1D6),
        };
        let temp = a
            .rotate_left(5)
            .wrapping_add(f)
            .wrapping_add(e)
            .wrapping_add(w[i & 15])
            .wrapping_add(k);
        e = d;
        d = c;
        c = b.rotate_left(30);
        b = a;
        a = temp;
    }
    state[0] = state[0].wrapping_add(a);
    state[1] = state[1].wrapping_add(b);
    state[2] = state[2].wrapping_add(c);
    state[3] = state[3].wrapping_add(d);
    state[4] = state[4].wrapping_add(e);
}

impl Sha1 {
    // port of valkey-9.1.2 sha1.c:SHA1Init
    pub(super) fn new() -> Self {
        Self {
            state: [
                0x6745_2301,
                0xEFCD_AB89,
                0x98BA_DCFE,
                0x1032_5476,
                0xC3D2_E1F0,
            ],
            count: 0,
            buffer: [0; 64],
        }
    }
    // port of valkey-9.1.2 sha1.c:SHA1Update
    pub(super) fn update(&mut self, mut data: &[u8]) {
        let mut filled = (self.count % 64) as usize;
        self.count += data.len() as u64;
        if filled > 0 {
            let take = (64 - filled).min(data.len());
            self.buffer[filled..filled + take].copy_from_slice(&data[..take]);
            data = &data[take..];
            filled += take;
            if filled < 64 {
                return;
            }
            let block = self.buffer;
            transform(&mut self.state, &block);
        }
        let (blocks, rest) = data.as_chunks::<64>();
        for block in blocks {
            transform(&mut self.state, block);
        }
        self.buffer[..rest.len()].copy_from_slice(rest);
    }
    // port of valkey-9.1.2 sha1.c:SHA1Final
    pub(super) fn finish(mut self) -> [u8; 20] {
        let bits = self.count.wrapping_mul(8);
        self.update(&[0x80]);
        while self.count % 64 != 56 {
            self.update(&[0]);
        }
        self.update(&bits.to_be_bytes());
        let mut out = [0u8; 20];
        for (i, word) in self.state.iter().enumerate() {
            out[4 * i..4 * i + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }
}

pub(super) fn sha1(data: &[u8]) -> [u8; 20] {
    let mut ctx = Sha1::new();
    ctx.update(data);
    ctx.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(d: [u8; 20]) -> String {
        d.iter().map(|b| format!("{b:02x}")).collect()
    }

    // The FIPS PUB 180-1 vectors quoted at the top of valkey-9.1.2 sha1.c.
    #[test]
    fn matches_the_fips_test_vectors() {
        assert_eq!(
            hex(sha1(b"abc")),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(
            hex(sha1(
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
            )),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
        assert_eq!(hex(sha1(b"")), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        let mut ctx = Sha1::new();
        let chunk = [b'a'; 1000];
        for _ in 0..1000 {
            ctx.update(&chunk);
        }
        assert_eq!(
            hex(ctx.finish()),
            "34aa973cd4c4daa4f61eeb2bdbad27316534016f"
        );
    }

    #[test]
    fn incremental_updates_equal_one_shot() {
        let data: Vec<u8> = (0..300u32).map(|i| (i * 7) as u8).collect();
        for split in [0, 1, 55, 56, 63, 64, 65, 128, 299] {
            let mut ctx = Sha1::new();
            ctx.update(&data[..split]);
            ctx.update(&data[split..]);
            assert_eq!(ctx.finish(), sha1(&data), "split {split}");
        }
    }
}
