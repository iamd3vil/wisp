//! Inline small-copy helpers that avoid libc `memcpy` for short variable-length
//! copies on the hot path.
//!
//! musl's x86_64 `memcpy` aligns the destination byte-by-byte and runs `rep movsq`
//! even for tiny lengths, adding a high fixed cost per call. Wisp's hot path does
//! many short copies per message (control lines, `MSG` headers, decimal sizes,
//! and payloads under 512 B). Fixed-size overlapping unaligned loads/stores up to
//! [`SMALL_COPY_BOUND`] avoid calling libc `memcpy` while falling back to standard
//! `copy_nonoverlapping` above it where `rep movsq` amortizes its startup cost.

use bytes::{Bytes, BytesMut};
use std::ptr;

/// Upper bound (inclusive) for inline fixed-size chunk copies. Above this size,
/// copies fall back to `ptr::copy_nonoverlapping`.
pub const SMALL_COPY_BOUND: usize = 512;

#[inline(always)]
unsafe fn copy_fixed<const N: usize>(src: *const u8, dst: *mut u8) {
    // SAFETY: Caller guarantees `src` is valid for reads of `N` bytes, `dst` is
    // valid for writes of `N` bytes, and the ranges do not overlap.
    unsafe {
        ptr::copy_nonoverlapping(src, dst, N);
    }
}

/// Copy `65..=SMALL_COPY_BOUND` non-overlapping bytes using straight-line
/// 64-byte chunks (no loop, so LLVM does not fold it back into libc `memcpy`).
///
/// # Safety
/// - `65 <= len <= SMALL_COPY_BOUND`
/// - `src` is valid for reads of `len` bytes
/// - `dst` is valid for writes of `len` bytes
/// - `[src, src + len)` and `[dst, dst + len)` do not overlap
#[inline(never)]
unsafe fn copy_medium_nonoverlapping(src: *const u8, dst: *mut u8, len: usize) {
    debug_assert!((65..=SMALL_COPY_BOUND).contains(&len));
    // SAFETY: Preconditions guarantee all offsets below stay strictly within `0..len`
    // and `src`/`dst` do not overlap.
    unsafe {
        if len <= 128 {
            copy_fixed::<64>(src, dst);
            copy_fixed::<64>(src.add(len - 64), dst.add(len - 64));
            return;
        }
        let mut off = 0usize;
        if len > 256 {
            copy_fixed::<64>(src, dst);
            copy_fixed::<64>(src.add(64), dst.add(64));
            copy_fixed::<64>(src.add(128), dst.add(128));
            copy_fixed::<64>(src.add(192), dst.add(192));
            off = 256;
        }
        if len - off > 128 {
            copy_fixed::<64>(src.add(off), dst.add(off));
            copy_fixed::<64>(src.add(off + 64), dst.add(off + 64));
            off += 128;
        }
        if len - off > 64 {
            copy_fixed::<64>(src.add(off), dst.add(off));
        }
        copy_fixed::<64>(src.add(len - 64), dst.add(len - 64));
    }
}

/// Copy `len` non-overlapping bytes from `src` to `dst`, using inline fixed-size
/// (possibly overlapping) unaligned loads/stores for `len <= SMALL_COPY_BOUND`
/// and `ptr::copy_nonoverlapping` above it.
///
/// # Safety
/// Same preconditions as [`ptr::copy_nonoverlapping`]: `src` must be valid for
/// reads of `len` bytes, `dst` must be valid for writes of `len` bytes, and the
/// two `len`-byte regions must not overlap.
#[inline]
pub unsafe fn copy_nonoverlapping_small(src: *const u8, dst: *mut u8, len: usize) {
    // SAFETY: Every branch only reads from `src..src+len` and writes to
    // `dst..dst+len`; because the two regions do not overlap, writing overlapping
    // head/tail windows into `dst` reads only unmodified bytes from `src`.
    unsafe {
        if len <= 64 {
            if len >= 32 {
                copy_fixed::<32>(src, dst);
                copy_fixed::<32>(src.add(len - 32), dst.add(len - 32));
            } else if len >= 16 {
                copy_fixed::<16>(src, dst);
                copy_fixed::<16>(src.add(len - 16), dst.add(len - 16));
            } else if len >= 8 {
                copy_fixed::<8>(src, dst);
                copy_fixed::<8>(src.add(len - 8), dst.add(len - 8));
            } else if len >= 4 {
                copy_fixed::<4>(src, dst);
                copy_fixed::<4>(src.add(len - 4), dst.add(len - 4));
            } else if len >= 2 {
                copy_fixed::<2>(src, dst);
                copy_fixed::<2>(src.add(len - 2), dst.add(len - 2));
            } else if len == 1 {
                *dst = *src;
            }
            return;
        }
        if len <= SMALL_COPY_BOUND {
            copy_medium_nonoverlapping(src, dst, len);
        } else {
            ptr::copy_nonoverlapping(src, dst, len);
        }
    }
}

/// Byte buffer supporting single-reservation writes into spare capacity.
pub trait ByteBuf {
    /// Ensure at least `additional` bytes of spare capacity are available.
    fn ensure_spare(&mut self, additional: usize);

    /// Current spare capacity in bytes.
    fn spare_len(&self) -> usize;

    /// Pointer to the first uninitialized spare byte (at offset `buf_len()`).
    fn spare_ptr(&mut self) -> *mut u8;

    /// Advance the initialized length by `n` bytes.
    ///
    /// # Safety
    /// Caller must have initialized `n` bytes starting at `spare_ptr()`, and
    /// `n <= spare_len()`.
    unsafe fn advance_len(&mut self, n: usize);
}

impl ByteBuf for Vec<u8> {
    #[inline]
    fn ensure_spare(&mut self, additional: usize) {
        if self.capacity() - self.len() < additional {
            self.reserve(additional);
        }
    }

    #[inline]
    fn spare_len(&self) -> usize {
        self.capacity() - self.len()
    }

    #[inline]
    fn spare_ptr(&mut self) -> *mut u8 {
        self.spare_capacity_mut().as_mut_ptr().cast::<u8>()
    }

    #[inline]
    unsafe fn advance_len(&mut self, n: usize) {
        let new_len = self.len() + n;
        debug_assert!(new_len <= self.capacity());
        // SAFETY: Caller guarantees the `n` bytes in spare capacity were initialized.
        unsafe {
            self.set_len(new_len);
        }
    }
}

impl ByteBuf for BytesMut {
    #[inline]
    fn ensure_spare(&mut self, additional: usize) {
        if self.capacity() - self.len() < additional {
            self.reserve(additional);
        }
    }

    #[inline]
    fn spare_len(&self) -> usize {
        self.capacity() - self.len()
    }

    #[inline]
    fn spare_ptr(&mut self) -> *mut u8 {
        self.spare_capacity_mut().as_mut_ptr().cast::<u8>()
    }

    #[inline]
    unsafe fn advance_len(&mut self, n: usize) {
        let new_len = self.len() + n;
        debug_assert!(new_len <= self.capacity());
        // SAFETY: Caller guarantees the `n` bytes in spare capacity were initialized.
        unsafe {
            self.set_len(new_len);
        }
    }
}

/// Append `src` to `buf`, using inline small copies up to [`SMALL_COPY_BOUND`].
#[inline]
pub fn extend_small<B: ByteBuf>(buf: &mut B, src: &[u8]) {
    let len = src.len();
    if len == 0 {
        return;
    }
    buf.ensure_spare(len);
    let dst = buf.spare_ptr();
    // SAFETY: `ensure_spare(len)` guaranteed at least `len` writable bytes at `dst`,
    // and `src` is an immutable borrow distinct from `&mut B`'s spare capacity.
    unsafe {
        copy_nonoverlapping_small(src.as_ptr(), dst, len);
        buf.advance_len(len);
    }
}

/// Copy `src` into a fresh exact-sized [`Bytes`], avoiding libc `memcpy` for
/// slices up to [`SMALL_COPY_BOUND`].
#[inline]
pub fn copy_to_bytes_small(src: &[u8]) -> Bytes {
    if src.is_empty() {
        return Bytes::new();
    }
    if src.len() <= SMALL_COPY_BOUND {
        let mut out = Vec::with_capacity(src.len());
        // SAFETY: `out` has capacity >= `src.len()` and does not alias `src`.
        unsafe {
            copy_nonoverlapping_small(src.as_ptr(), out.as_mut_ptr(), src.len());
            out.set_len(src.len());
        }
        Bytes::from(out)
    } else {
        Bytes::copy_from_slice(src)
    }
}

/// Cursor writing directly into a [`ByteBuf`]'s pre-reserved spare capacity,
/// updating the buffer's length once on [`SpareWriter::finish`].
///
/// Every write is bounds-checked against the reserved capacity, so an
/// undersized reservation panics instead of writing past the buffer.
pub struct SpareWriter<'a, B: ByteBuf> {
    buf: &'a mut B,
    dst: *mut u8,
    pos: usize,
    cap: usize,
}

impl<'a, B: ByteBuf> SpareWriter<'a, B> {
    /// Reserve at least `needed` bytes of spare capacity in `buf` and return a
    /// cursor over that region.
    #[inline]
    pub fn new(buf: &'a mut B, needed: usize) -> Self {
        buf.ensure_spare(needed);
        let cap = buf.spare_len();
        debug_assert!(cap >= needed);
        let dst = buf.spare_ptr();
        Self {
            buf,
            dst,
            pos: 0,
            cap,
        }
    }

    #[inline(always)]
    fn reserve_bytes(&self, len: usize) {
        assert!(
            len <= self.cap - self.pos,
            "SpareWriter reservation too small"
        );
    }

    #[inline(always)]
    pub fn put_u8(&mut self, b: u8) {
        self.reserve_bytes(1);
        // SAFETY: `reserve_bytes` checked the write fits in the reserved capacity.
        unsafe {
            *self.dst.add(self.pos) = b;
        }
        self.pos += 1;
    }

    #[inline(always)]
    pub fn put_crlf(&mut self) {
        self.reserve_bytes(2);
        // SAFETY: `reserve_bytes` checked the write fits in the reserved capacity.
        unsafe {
            *self.dst.add(self.pos) = b'\r';
            *self.dst.add(self.pos + 1) = b'\n';
        }
        self.pos += 2;
    }

    #[inline]
    pub fn put_slice(&mut self, src: &[u8]) {
        let len = src.len();
        self.reserve_bytes(len);
        // SAFETY: `reserve_bytes` checked `len` bytes fit at `self.pos`, and `src`
        // cannot alias `self.dst`.
        unsafe {
            copy_nonoverlapping_small(src.as_ptr(), self.dst.add(self.pos), len);
        }
        self.pos += len;
    }

    /// Write `n` as ASCII decimal digits (at most 20 bytes).
    #[inline(always)]
    pub fn put_usize(&mut self, n: usize) {
        if n < 10 {
            self.put_u8(b'0' + n as u8);
        } else if n < 100 {
            self.reserve_bytes(2);
            // SAFETY: `reserve_bytes` checked the write fits in the reserved capacity.
            unsafe {
                *self.dst.add(self.pos) = b'0' + (n / 10) as u8;
                *self.dst.add(self.pos + 1) = b'0' + (n % 10) as u8;
            }
            self.pos += 2;
        } else if n < 1000 {
            self.reserve_bytes(3);
            let q = n / 10;
            // SAFETY: `reserve_bytes` checked the write fits in the reserved capacity.
            unsafe {
                *self.dst.add(self.pos) = b'0' + (q / 10) as u8;
                *self.dst.add(self.pos + 1) = b'0' + (q % 10) as u8;
                *self.dst.add(self.pos + 2) = b'0' + (n % 10) as u8;
            }
            self.pos += 3;
        } else {
            self.put_usize_large(n);
        }
    }

    #[inline(never)]
    fn put_usize_large(&mut self, n: usize) {
        let mut size_buf = itoa::Buffer::new();
        self.put_slice(size_buf.format(n).as_bytes());
    }

    /// Commit the written bytes to the underlying buffer and return the number
    /// of bytes written.
    #[inline]
    pub fn finish(self) -> usize {
        let written = self.pos;
        debug_assert!(written <= self.cap);
        // SAFETY: All `0..written` bytes at `self.dst` were initialized above.
        unsafe {
            self.buf.advance_len(written);
        }
        written
    }
}

/// Fast equality check for short strings/byte slices (e.g. NATS subjects) that
/// avoids musl's byte-by-byte `memcmp` on the hot path.
#[inline]
pub fn bytes_eq_small(a: &[u8], b: &[u8]) -> bool {
    let len = a.len();
    if len != b.len() {
        return false;
    }
    let pa = a.as_ptr();
    let pb = b.as_ptr();
    // SAFETY: Both `a` and `b` have length `len`, so every branch reads only
    // within `0..len` via unaligned integer loads.
    unsafe {
        if len >= 8 {
            if len <= 16 {
                return ptr::read_unaligned(pa.cast::<u64>())
                    == ptr::read_unaligned(pb.cast::<u64>())
                    && ptr::read_unaligned(pa.add(len - 8).cast::<u64>())
                        == ptr::read_unaligned(pb.add(len - 8).cast::<u64>());
            }
            if len <= 32 {
                return ptr::read_unaligned(pa.cast::<u128>())
                    == ptr::read_unaligned(pb.cast::<u128>())
                    && ptr::read_unaligned(pa.add(len - 16).cast::<u128>())
                        == ptr::read_unaligned(pb.add(len - 16).cast::<u128>());
            }
            return a == b;
        }
        if len >= 4 {
            return ptr::read_unaligned(pa.cast::<u32>()) == ptr::read_unaligned(pb.cast::<u32>())
                && ptr::read_unaligned(pa.add(len - 4).cast::<u32>())
                    == ptr::read_unaligned(pb.add(len - 4).cast::<u32>());
        }
        if len >= 2 {
            return ptr::read_unaligned(pa.cast::<u16>()) == ptr::read_unaligned(pb.cast::<u16>())
                && ptr::read_unaligned(pa.add(len - 2).cast::<u16>())
                    == ptr::read_unaligned(pb.add(len - 2).cast::<u16>());
        }
        len == 0 || *pa == *pb
    }
}

#[inline]
pub fn str_eq_small(a: &str, b: &str) -> bool {
    bytes_eq_small(a.as_bytes(), b.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[should_panic(expected = "SpareWriter reservation too small")]
    fn spare_writer_panics_instead_of_overrunning_its_reservation() {
        let mut buf: Vec<u8> = Vec::new();
        let mut w = SpareWriter::new(&mut buf, 4);
        // The reservation may round up; write well past whatever was granted.
        let cap = w.cap;
        w.put_slice(&vec![b'x'; cap + 1]);
    }

    fn pattern(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|i| seed.wrapping_add((i.wrapping_mul(31) ^ (i >> 3)) as u8))
            .collect()
    }

    #[test]
    fn copy_nonoverlapping_small_covers_all_lengths_and_unaligned_offsets() {
        let max_len = SMALL_COPY_BOUND + 32;
        let sentinel = 0xA5u8;

        // Every length 0..=SMALL_COPY_BOUND+32 with aligned buffers plus canary guards.
        for len in 0..=max_len {
            let src = pattern(len, 0x13);
            let mut dst = vec![sentinel; len + 16];
            // SAFETY: `src` has `len` bytes, `dst[8..8+len]` has `len` bytes, disjoint.
            unsafe {
                copy_nonoverlapping_small(src.as_ptr(), dst.as_mut_ptr().add(8), len);
            }
            assert!(
                dst[..8].iter().all(|&b| b == sentinel),
                "underflow at {len}"
            );
            assert_eq!(&dst[8..8 + len], &src[..], "mismatch at len {len}");
            assert!(
                dst[8 + len..].iter().all(|&b| b == sentinel),
                "overflow at {len}"
            );
        }

        // Unaligned src/dst combinations across all chunk boundaries.
        let boundary_lens = [
            0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 96, 127, 128, 129, 191,
            192, 193, 255, 256, 257, 319, 320, 321, 383, 384, 385, 447, 448, 449, 511, 512, 513,
            528,
        ];
        let src_backing = pattern(max_len + 32, 0x5B);
        for &len in &boundary_lens {
            for src_off in 0..16 {
                for dst_off in 0..16 {
                    let mut dst_backing = vec![sentinel; len + 32];
                    let src_slice = &src_backing[src_off..src_off + len];
                    // SAFETY: `src_slice` and `dst_backing[dst_off..dst_off+len]` are
                    // disjoint and in-bounds.
                    unsafe {
                        copy_nonoverlapping_small(
                            src_slice.as_ptr(),
                            dst_backing.as_mut_ptr().add(dst_off),
                            len,
                        );
                    }
                    assert!(
                        dst_backing[..dst_off].iter().all(|&b| b == sentinel),
                        "underflow len={len} src_off={src_off} dst_off={dst_off}"
                    );
                    assert_eq!(
                        &dst_backing[dst_off..dst_off + len],
                        src_slice,
                        "mismatch len={len} src_off={src_off} dst_off={dst_off}"
                    );
                    assert!(
                        dst_backing[dst_off + len..].iter().all(|&b| b == sentinel),
                        "overflow len={len} src_off={src_off} dst_off={dst_off}"
                    );
                }
            }
        }
    }

    #[test]
    fn extend_small_and_copy_to_bytes_small_match_standard_copies() {
        for len in 0..=(SMALL_COPY_BOUND + 16) {
            let src = pattern(len, 0x77);
            let mut vec = vec![0xFFu8; 3];
            extend_small(&mut vec, &src);
            assert_eq!(&vec[..3], &[0xFF; 3]);
            assert_eq!(&vec[3..], &src[..]);

            let mut bm = BytesMut::from(&b"hdr"[..]);
            extend_small(&mut bm, &src);
            assert_eq!(&bm[..3], b"hdr");
            assert_eq!(&bm[3..], &src[..]);

            let bytes = copy_to_bytes_small(&src);
            assert_eq!(&bytes[..], &src[..]);
        }
    }

    #[test]
    fn spare_writer_formats_usize_and_slices() {
        let samples = [
            0usize,
            1,
            9,
            10,
            64,
            99,
            100,
            128,
            511,
            999,
            1000,
            1024,
            65535,
            1_048_576,
            usize::MAX,
        ];
        for &n in &samples {
            let mut vec = Vec::new();
            let mut w = SpareWriter::new(&mut vec, 64);
            w.put_slice(b"MSG a 1 ");
            w.put_usize(n);
            w.put_crlf();
            let written = w.finish();
            let expected = format!("MSG a 1 {n}\r\n");
            assert_eq!(written, expected.len());
            assert_eq!(vec, expected.as_bytes());
        }
    }

    #[test]
    fn bytes_eq_small_covers_all_lengths_positions_and_alignments() {
        for len in 0..=48 {
            let a = pattern(len, 0x29);
            let b = a.clone();
            assert!(bytes_eq_small(&a, &b), "equal len={len}");
            for flip in 0..len {
                let mut diff = a.clone();
                diff[flip] ^= 1;
                assert!(
                    !bytes_eq_small(&a, &diff),
                    "mismatch missed len={len} flip={flip}"
                );
            }
            if len > 0 {
                assert!(!bytes_eq_small(&a, &a[..len - 1]));
            }
        }
        // Unaligned offsets
        let backing = pattern(64, 0x91);
        for len in [0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33] {
            for off_a in 0..8 {
                for off_b in 0..8 {
                    let mut copy = vec![0u8; off_b + len + 8];
                    copy[off_b..off_b + len].copy_from_slice(&backing[off_a..off_a + len]);
                    assert!(bytes_eq_small(
                        &backing[off_a..off_a + len],
                        &copy[off_b..off_b + len]
                    ));
                    if len > 0 {
                        copy[off_b + len - 1] ^= 0x80;
                        assert!(!bytes_eq_small(
                            &backing[off_a..off_a + len],
                            &copy[off_b..off_b + len]
                        ));
                    }
                }
            }
        }
    }
}
