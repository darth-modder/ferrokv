//! Informational micro-benchmark: Rust listpack port vs Valkey's C listpack (the test oracle).
//! `cargo run --release -p encodings-oracle --example lp_bench`
#[cfg(windows)]
fn main() {
    println!("the C oracle is not built on Windows");
}

// Link the crate that carries the compiled C oracle even though no item of it is used here.
#[cfg(not(windows))]
extern crate encodings_oracle;

#[cfg(not(windows))]
mod bench {
    use encodings::listpack as rs;
    use std::ffi::{c_long, c_longlong};
    use std::hint::black_box;
    use std::time::Instant;

    unsafe extern "C" {
        fn lpNew(cap: usize) -> *mut u8;
        fn lpFree(lp: *mut u8);
        fn lpDup(lp: *mut u8) -> *mut u8;
        fn lpAppend(lp: *mut u8, s: *const u8, slen: u32) -> *mut u8;
        fn lpAppendInteger(lp: *mut u8, v: c_longlong) -> *mut u8;
        fn lpInsertString(
            lp: *mut u8,
            s: *const u8,
            slen: u32,
            p: *mut u8,
            w: i32,
            newp: *mut *mut u8,
        ) -> *mut u8;
        fn lpSeek(lp: *mut u8, i: c_long) -> *mut u8;
        fn lpFirst(lp: *mut u8) -> *mut u8;
        fn lpNext(lp: *mut u8, p: *mut u8) -> *mut u8;
        fn lpGet(p: *mut u8, c: *mut i64, b: *mut u8) -> *mut u8;
    }

    fn best<F: FnMut()>(mut f: F) -> f64 {
        (0..7)
            .map(|_| {
                let t = Instant::now();
                f();
                t.elapsed().as_secs_f64()
            })
            .fold(f64::MAX, f64::min)
    }

    fn row(name: &str, n: usize, rust: f64, c: f64) {
        println!(
            "{name:<34} rust {:>8.1} ns/op   C {:>8.1} ns/op   rust/C time {:.2}",
            rust * 1e9 / n as f64,
            c * 1e9 / n as f64,
            rust / c
        );
    }

    pub fn main() {
        const N: usize = 200_000;
        let s = b"a-typical-list-element-of-24".as_slice();
        // SAFETY: owned listpacks on each side; entry pointers used before the next mutation.
        unsafe {
            let r = best(|| {
                let mut lp = rs::lp_new(0);
                for i in 0..N {
                    lp = rs::lp_append_integer(lp, i as i64);
                }
                black_box(lp);
                rs::lp_free(lp);
            });
            let c = best(|| {
                let mut lp = lpNew(0);
                for i in 0..N {
                    lp = lpAppendInteger(lp, i as i64);
                }
                black_box(lp);
                lpFree(lp);
            });
            row("lpAppend int (200k)", N, r, c);
            let r = best(|| {
                let mut lp = rs::lp_new(0);
                for _ in 0..N / 4 {
                    lp = rs::lp_append(lp, s);
                }
                black_box(lp);
                rs::lp_free(lp);
            });
            let c = best(|| {
                let mut lp = lpNew(0);
                for _ in 0..N / 4 {
                    lp = lpAppend(lp, s.as_ptr(), s.len() as u32);
                }
                black_box(lp);
                lpFree(lp);
            });
            row("lpAppend str (50k)", N / 4, r, c);

            // Middle insert into a ~2000-element listpack (exact realloc + memmove each time).
            let mut base_r = rs::lp_new(0);
            let mut base_c = lpNew(0);
            for _ in 0..2000 {
                base_r = rs::lp_append(base_r, s);
                base_c = lpAppend(base_c, s.as_ptr(), s.len() as u32);
            }
            const M: usize = 2000;
            let r = best(|| {
                let mut lp = rs::lp_dup(base_r);
                for _ in 0..M {
                    let p = rs::lp_seek(lp, 1000);
                    lp = rs::lp_insert_string(lp, s, p, rs::Where::Before, std::ptr::null_mut());
                }
                black_box(lp);
                rs::lp_free(lp);
            });
            let c = best(|| {
                let mut lp = lpDup(base_c);
                for _ in 0..M {
                    let p = lpSeek(lp, 1000);
                    lp = lpInsertString(lp, s.as_ptr(), s.len() as u32, p, 0, std::ptr::null_mut());
                }
                black_box(lp);
                lpFree(lp);
            });
            row("lpInsert middle (2k, incl. seek)", M, r, c);

            let r = best(|| {
                for k in 0..M as i64 {
                    black_box(rs::lp_seek(base_r, 700 + k % 600));
                }
            });
            let c = best(|| {
                for k in 0..M as i64 {
                    black_box(lpSeek(base_c, (700 + k % 600) as c_long));
                }
            });
            row("lpSeek middle (2k list)", M, r, c);

            let r = best(|| {
                let mut p = rs::lp_first(base_r);
                let mut sum = 0i64;
                while !p.is_null() {
                    let mut n = 0;
                    black_box(rs::lp_get(p, &mut n, std::ptr::null_mut()));
                    sum += n;
                    p = rs::lp_next(base_r, p);
                }
                black_box(sum);
            });
            let c = best(|| {
                let mut p = lpFirst(base_c);
                let mut sum = 0i64;
                while !p.is_null() {
                    let mut n = 0;
                    black_box(lpGet(p, &mut n, std::ptr::null_mut()));
                    sum += n;
                    p = lpNext(base_c, p);
                }
                black_box(sum);
            });
            row("iteration lpFirst/lpNext/lpGet (2k)", 2000, r, c);
            rs::lp_free(base_r);
            lpFree(base_c);
        }
    }
}

#[cfg(not(windows))]
fn main() {
    bench::main();
}

// Size-class allocators: the listpack queries the block's size class, so AccountedAllocator
// must be the global allocator.
#[cfg(any(feature = "jemalloc", feature = "mimalloc"))]
#[global_allocator]
static ALLOC: alloc_acct::AccountedAllocator = alloc_acct::AccountedAllocator;
