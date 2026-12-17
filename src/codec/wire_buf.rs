#![allow(unsafe_code)]
//! Audited unsafe hot-path #4: CAF-style in-place `BytesMut` frame header
//! reservation (`skip_header` / `backpatch_header`) and single-reserve direct
//! uninitialized-tail binary read/write primitives.
//!
//! # Safety Contract
//!
//! - Every write primitive reserves exact capacity (`dst.reserve(n)`) before
//!   writing fully initialized bytes to the spare tail and only advances
//!   `dst.set_len(old_len + n)` once all `n` bytes are initialized.
//! - `backpatch_header` strictly asserts bounds before copying over the
//!   previously reserved header window.
//! - Every read primitive bounds-checks `src.len() >= n` before slicing or
//!   copying, returning `Err(ErrorCode::SerializationFailed)` on truncated input
//!   with zero panics and zero UB.

use std::marker::PhantomData;
use std::ptr;

use bytes::BytesMut;

use crate::error::{ActorError, ErrorCode};

/// Bookkeeping token returned by [`skip_header`] so [`backpatch_header`] can
/// overwrite the reserved header span in place after payload encoding finishes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FrameReservation {
    start: usize,
    header_len: usize,
}

impl FrameReservation {
    /// Byte offset where the reserved header starts inside `dst`.
    #[inline]
    pub const fn start(self) -> usize {
        self.start
    }

    /// Length of the reserved header in bytes.
    #[inline]
    pub const fn header_len(self) -> usize {
        self.header_len
    }

    /// Returns the number of payload bytes written into `dst` immediately after
    /// this reserved header.
    #[inline]
    pub fn payload_len(self, dst: &BytesMut) -> usize {
        dst.len()
            .saturating_sub(self.start.saturating_add(self.header_len))
    }
}

/// Reserves and zero-initializes `header_len` bytes at the tail of `dst` in a
/// single `reserve` without allocating an intermediate header buffer.
#[inline]
pub fn skip_header(dst: &mut BytesMut, header_len: usize) -> FrameReservation {
    let start = dst.len();
    dst.reserve(header_len);
    let spare = dst.spare_capacity_mut();
    debug_assert!(spare.len() >= header_len);
    // SAFETY: `dst.reserve(header_len)` guarantees `spare.len() >= header_len`,
    // and `spare.as_mut_ptr()` carries valid mutable provenance over the entire
    // uninitialized spare tail `[start..dst.capacity()]`. Zeroing `header_len`
    // bytes fully initializes `[start..start + header_len]` before `set_len`.
    unsafe {
        ptr::write_bytes(spare.as_mut_ptr().cast::<u8>(), 0u8, header_len);
        dst.set_len(start + header_len);
    }
    FrameReservation { start, header_len }
}

/// Overwrites a previously reserved header window in place inside `dst`.
///
/// # Panics
///
/// Panics if `header_bytes.len() != res.header_len()` or if `dst` was
/// truncated below `res.start() + res.header_len()`.
#[inline]
pub fn backpatch_header(dst: &mut BytesMut, res: FrameReservation, header_bytes: &[u8]) {
    assert_eq!(
        header_bytes.len(),
        res.header_len,
        "backpatch_header length mismatch"
    );
    let end = res.start + res.header_len;
    assert!(
        end <= dst.len(),
        "backpatch_header target buffer was truncated"
    );
    // SAFETY: `end <= dst.len()` was verified above; `header_bytes` cannot
    // overlap `&mut dst` due to Rust's aliasing rules.
    unsafe {
        ptr::copy_nonoverlapping(
            header_bytes.as_ptr(),
            dst.as_mut_ptr().add(res.start),
            res.header_len,
        );
    }
}

/// Appends a fixed-size byte array `[u8; N]` directly into `dst`'s uninitialized
/// tail with a single `reserve(N)`.
#[inline]
pub fn put_fixed<const N: usize>(dst: &mut BytesMut, bytes: &[u8; N]) {
    dst.reserve(N);
    let old_len = dst.len();
    let spare = dst.spare_capacity_mut();
    debug_assert!(spare.len() >= N);
    // SAFETY: `dst.reserve(N)` guarantees `spare.len() >= N` with valid mutable
    // provenance over the spare tail; `bytes` is disjoint from `dst`, so copying
    // `N` initialized bytes and advancing `len` by `N` leaves `[0..old_len + N]`
    // completely initialized.
    unsafe {
        ptr::copy_nonoverlapping(bytes.as_ptr(), spare.as_mut_ptr().cast::<u8>(), N);
        dst.set_len(old_len + N);
    }
}

/// Appends an arbitrary byte slice directly into `dst`'s uninitialized tail
/// with a single `reserve(bytes.len())`.
#[inline]
pub fn put_bytes(dst: &mut BytesMut, bytes: &[u8]) {
    let n = bytes.len();
    if n == 0 {
        return;
    }
    dst.reserve(n);
    let old_len = dst.len();
    let spare = dst.spare_capacity_mut();
    debug_assert!(spare.len() >= n);
    // SAFETY: `dst.reserve(n)` guarantees `spare.len() >= n` with valid mutable
    // provenance over the spare tail, and `bytes` is disjoint from `dst`. All `n`
    // bytes are initialized before `dst.set_len(old_len + n)`.
    unsafe {
        ptr::copy_nonoverlapping(bytes.as_ptr(), spare.as_mut_ptr().cast::<u8>(), n);
        dst.set_len(old_len + n);
    }
}

#[inline]
pub fn put_u8(dst: &mut BytesMut, v: u8) {
    put_fixed(dst, &[v]);
}

#[inline]
pub fn put_u16_le(dst: &mut BytesMut, v: u16) {
    put_fixed(dst, &v.to_le_bytes());
}

#[inline]
pub fn put_u32_le(dst: &mut BytesMut, v: u32) {
    put_fixed(dst, &v.to_le_bytes());
}

#[inline]
pub fn put_u64_le(dst: &mut BytesMut, v: u64) {
    put_fixed(dst, &v.to_le_bytes());
}

#[inline]
pub fn put_u128_le(dst: &mut BytesMut, v: u128) {
    put_fixed(dst, &v.to_le_bytes());
}

#[inline]
pub fn put_i8(dst: &mut BytesMut, v: i8) {
    put_u8(dst, v as u8);
}

#[inline]
pub fn put_i16_le(dst: &mut BytesMut, v: i16) {
    put_fixed(dst, &v.to_le_bytes());
}

#[inline]
pub fn put_i32_le(dst: &mut BytesMut, v: i32) {
    put_fixed(dst, &v.to_le_bytes());
}

#[inline]
pub fn put_i64_le(dst: &mut BytesMut, v: i64) {
    put_fixed(dst, &v.to_le_bytes());
}

#[inline]
pub fn put_i128_le(dst: &mut BytesMut, v: i128) {
    put_fixed(dst, &v.to_le_bytes());
}

#[inline]
pub fn put_f32_le(dst: &mut BytesMut, v: f32) {
    put_fixed(dst, &v.to_le_bytes());
}

#[inline]
pub fn put_f64_le(dst: &mut BytesMut, v: f64) {
    put_fixed(dst, &v.to_le_bytes());
}

// ── Single-Reserve Fixed-Layout Direct Write/Read Cursors ────────────────────

/// Compile-time helper summing two optional fixed wire byte lengths.
///
/// Returns `None` when combining two zero-sized fixed elements (`Some(0)` +
/// `Some(0)`) so nested ZST tuples/structs (`(((), ()), ...)`) route through
/// `wire_decode` and enforce decode-wide ZST DoS budgets per leaf.
#[inline]
pub const fn add_fixed_size(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(0), Some(0)) => None,
        (Some(x), Some(y)) => x.checked_add(y),
        _ => None,
    }
}

/// Compile-time helper summing two optional fixed wire byte lengths without
/// discarding order-independent zero-sized marker fields (`PhantomData<T>`, `()`).
///
/// Unlike [`add_fixed_size`], combining `Some(0)` + `Some(0)` preserves `Some(0)`
/// so trailing non-zero fields (e.g. `(PhantomData<u8>, PhantomData<u16>, u64)`)
/// still fold to `Some(8)` regardless of field declaration order, while pure-ZST
/// aggregates (`Some(0)`) enforce exact `ZST_WORK_UNITS` / `ENCODE_ZST_WORK_UNITS`
/// budgets (`G17-BUG-11`).
#[inline]
pub const fn sum_fixed_size(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(x), Some(y)) => x.checked_add(y),
        _ => None,
    }
}

/// Compile-time helper multiplying an optional fixed element size by a constant array length.
///
/// Returns `None` for non-empty arrays of zero-sized wire elements (`Some(0)` with `count > 0`)
/// so `[(); N]` continues to enforce decode-wide ZST DoS budgets.
#[inline]
pub const fn mul_fixed_size(a: Option<usize>, count: usize) -> Option<usize> {
    match a {
        Some(0) if count > 0 => None,
        Some(x) => x.checked_mul(count),
        None => None,
    }
}

/// Compile-time helper computing the maximum fixed nesting depth of two fields.
#[inline]
pub const fn max_depth(a: u8, b: u8) -> u8 {
    if a > b { a } else { b }
}

/// Compile-time helper incrementing fixed nesting depth by 1 (saturating at `u8::MAX`).
#[inline]
pub const fn inc_depth(d: u8) -> u8 {
    d.saturating_add(1)
}

/// Direct uninitialized-tail cursor over a pre-reserved `BytesMut` spare span.
///
/// Eliminates per-field `BytesMut::reserve`, `BytesMut::set_len`, and `Result`
/// branches when encoding fixed-layout structs, arrays, headers, or `Vec<Fixed>`.
/// Created exclusively through [`write_fixed_with`] or [`write_fixed_slice`] so
/// `dst.set_len` advances only after the closure returns normally (panic-safe).
pub struct FixedBufWriter<'a> {
    ptr: *mut u8,
    offset: usize,
    limit: usize,
    _marker: PhantomData<&'a mut [std::mem::MaybeUninit<u8>]>,
}

impl FixedBufWriter<'_> {
    /// Returns the number of bytes written to this cursor so far.
    #[inline(always)]
    pub const fn written(&self) -> usize {
        self.offset
    }

    /// Writes a fixed-size byte array `[u8; N]` directly into the reserved spare span.
    ///
    /// # Panics
    ///
    /// Panics if `self.written() + N` exceeds the reserved `limit`.
    #[inline(always)]
    pub fn put_fixed<const N: usize>(&mut self, bytes: &[u8; N]) {
        assert!(
            self.limit - self.offset >= N,
            "FixedBufWriter capacity exceeded"
        );
        // SAFETY: `self.ptr` has valid mutable provenance over `self.limit`
        // bytes of `dst`'s spare capacity, `self.offset + N <= self.limit` was
        // verified above, and `bytes` is disjoint from `dst`.
        unsafe {
            ptr::copy_nonoverlapping(bytes.as_ptr(), self.ptr.add(self.offset), N);
        }
        self.offset += N;
    }

    /// Writes an arbitrary byte slice directly into the reserved spare span.
    ///
    /// # Panics
    ///
    /// Panics if `self.written() + bytes.len()` exceeds the reserved `limit`.
    #[inline(always)]
    pub fn put_bytes(&mut self, bytes: &[u8]) {
        let n = bytes.len();
        if n == 0 {
            return;
        }
        assert!(
            self.limit - self.offset >= n,
            "FixedBufWriter capacity exceeded"
        );
        // SAFETY: `self.ptr` has valid mutable provenance over `self.limit`
        // bytes of `dst`'s spare capacity, `self.offset + n <= self.limit` was
        // verified above, and `bytes` is disjoint from `dst`.
        unsafe {
            ptr::copy_nonoverlapping(bytes.as_ptr(), self.ptr.add(self.offset), n);
        }
        self.offset += n;
    }

    #[inline(always)]
    pub fn put_u8(&mut self, v: u8) {
        self.put_fixed(&[v]);
    }

    #[inline(always)]
    pub fn put_u16_le(&mut self, v: u16) {
        self.put_fixed(&v.to_le_bytes());
    }

    #[inline(always)]
    pub fn put_u32_le(&mut self, v: u32) {
        self.put_fixed(&v.to_le_bytes());
    }

    #[inline(always)]
    pub fn put_u64_le(&mut self, v: u64) {
        self.put_fixed(&v.to_le_bytes());
    }

    #[inline(always)]
    pub fn put_u128_le(&mut self, v: u128) {
        self.put_fixed(&v.to_le_bytes());
    }

    #[inline(always)]
    pub fn put_i8(&mut self, v: i8) {
        self.put_u8(v as u8);
    }

    #[inline(always)]
    pub fn put_i16_le(&mut self, v: i16) {
        self.put_fixed(&v.to_le_bytes());
    }

    #[inline(always)]
    pub fn put_i32_le(&mut self, v: i32) {
        self.put_fixed(&v.to_le_bytes());
    }

    #[inline(always)]
    pub fn put_i64_le(&mut self, v: i64) {
        self.put_fixed(&v.to_le_bytes());
    }

    #[inline(always)]
    pub fn put_i128_le(&mut self, v: i128) {
        self.put_fixed(&v.to_le_bytes());
    }

    #[inline(always)]
    pub fn put_f32_le(&mut self, v: f32) {
        self.put_fixed(&v.to_le_bytes());
    }

    #[inline(always)]
    pub fn put_f64_le(&mut self, v: f64) {
        self.put_fixed(&v.to_le_bytes());
    }
}

/// Reserves `max_len` bytes in `dst` once, invokes `f` with a direct
/// [`FixedBufWriter`] over the spare tail, and advances `dst.len()` once by the
/// exact number of initialized bytes written.
///
/// Panic-safe: if `f` panics, `dst.len()` remains unchanged and zero
/// uninitialized bytes are ever exposed.
#[inline]
pub fn write_fixed_with<R>(
    dst: &mut BytesMut,
    max_len: usize,
    f: impl FnOnce(&mut FixedBufWriter<'_>) -> R,
) -> R {
    if max_len > 0 {
        dst.reserve(max_len);
    }
    let old_len = dst.len();
    let spare = dst.spare_capacity_mut();
    debug_assert!(spare.len() >= max_len);
    let mut writer = FixedBufWriter {
        ptr: spare.as_mut_ptr().cast::<u8>(),
        offset: 0,
        limit: max_len,
        _marker: PhantomData,
    };
    let out = f(&mut writer);
    let written = writer.offset;
    debug_assert!(written <= max_len);
    // SAFETY: `writer` wrote `written <= max_len <= spare.len()` fully
    // initialized bytes starting at `old_len`, and `writer` is never used again
    // before or after `dst.set_len`.
    unsafe {
        dst.set_len(old_len + written);
    }
    out
}

/// Encodes every element of `slice` into `dst` with a single `reserve` and a
/// single `set_len`, passing each element a fresh `elem_size`-bounded
/// [`FixedBufWriter`] so LLVM constant-folds all per-field bounds checks.
///
/// # Panics
///
/// Panics if `slice.len() * elem_size` overflows or if `encode_elem` writes a
/// byte count different from `elem_size`.
#[inline]
pub fn write_fixed_slice<T>(
    dst: &mut BytesMut,
    slice: &[T],
    elem_size: usize,
    mut encode_elem: impl FnMut(&T, &mut FixedBufWriter<'_>),
) {
    if slice.is_empty() || elem_size == 0 {
        return;
    }
    let total_bytes = slice
        .len()
        .checked_mul(elem_size)
        .expect("write_fixed_slice byte length overflow");
    dst.reserve(total_bytes);
    let old_len = dst.len();
    let base_ptr = dst.spare_capacity_mut().as_mut_ptr().cast::<u8>();
    let mut written_total = 0usize;
    for item in slice {
        // SAFETY: `written_total + elem_size <= total_bytes <= spare.len()`, so
        // `base_ptr.add(written_total)` stays strictly inside the reserved spare
        // span with valid mutable provenance derived from `spare_capacity_mut()`.
        let elem_ptr = unsafe { base_ptr.add(written_total) };
        let mut writer = FixedBufWriter {
            ptr: elem_ptr,
            offset: 0,
            limit: elem_size,
            _marker: PhantomData,
        };
        encode_elem(item, &mut writer);
        assert_eq!(
            writer.offset, elem_size,
            "write_fixed_slice element did not write exact fixed byte count"
        );
        written_total += elem_size;
    }
    // SAFETY: All `total_bytes` bytes in `[old_len..old_len + total_bytes]` were
    // initialized sequentially by `encode_elem`, and no `FixedBufWriter` survives.
    unsafe {
        dst.set_len(old_len + total_bytes);
    }
}

/// Pre-bounds-checked zero-copy reader over a fixed-length byte window.
///
/// Eliminates per-field EOF branches and error-path cold blocks when decoding
/// fixed-layout structs, headers, or `Vec<Fixed>`.
pub struct FixedBufReader<'a> {
    buf: &'a [u8],
}

impl<'a> FixedBufReader<'a> {
    /// Checks `src.len() >= exact_len` once, advances `src` by `exact_len`, and
    /// returns a [`FixedBufReader`] over the consumed window.
    #[inline]
    pub fn take(src: &mut &'a [u8], exact_len: usize) -> Result<Self, ActorError> {
        let head = take_slice(src, exact_len)?;
        Ok(Self { buf: head })
    }

    /// Wraps an already-bounded byte slice (e.g., from `chunks_exact(elem_size)`).
    #[inline(always)]
    pub const fn from_slice(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    /// Returns remaining unread bytes in this fixed window.
    #[inline(always)]
    pub const fn remaining(&self) -> usize {
        self.buf.len()
    }

    /// Reads an exact `[u8; N]` from the front of this window and advances it.
    ///
    /// # Panics
    ///
    /// Panics if `self.remaining() < N`.
    #[inline(always)]
    pub fn take_fixed<const N: usize>(&mut self) -> [u8; N] {
        assert!(self.buf.len() >= N, "FixedBufReader underflow");
        let mut out = [0u8; N];
        // SAFETY: `self.buf.len() >= N` verified above; `out` is stack-local and
        // disjoint from `self.buf`.
        unsafe {
            ptr::copy_nonoverlapping(self.buf.as_ptr(), out.as_mut_ptr(), N);
        }
        self.buf = &self.buf[N..];
        out
    }

    #[inline(always)]
    pub fn get_u8(&mut self) -> u8 {
        self.take_fixed::<1>()[0]
    }

    #[inline(always)]
    pub fn get_u16_le(&mut self) -> u16 {
        u16::from_le_bytes(self.take_fixed::<2>())
    }

    #[inline(always)]
    pub fn get_u32_le(&mut self) -> u32 {
        u32::from_le_bytes(self.take_fixed::<4>())
    }

    #[inline(always)]
    pub fn get_u64_le(&mut self) -> u64 {
        u64::from_le_bytes(self.take_fixed::<8>())
    }

    #[inline(always)]
    pub fn get_u128_le(&mut self) -> u128 {
        u128::from_le_bytes(self.take_fixed::<16>())
    }

    #[inline(always)]
    pub fn get_i8(&mut self) -> i8 {
        self.get_u8() as i8
    }

    #[inline(always)]
    pub fn get_i16_le(&mut self) -> i16 {
        i16::from_le_bytes(self.take_fixed::<2>())
    }

    #[inline(always)]
    pub fn get_i32_le(&mut self) -> i32 {
        i32::from_le_bytes(self.take_fixed::<4>())
    }

    #[inline(always)]
    pub fn get_i64_le(&mut self) -> i64 {
        i64::from_le_bytes(self.take_fixed::<8>())
    }

    #[inline(always)]
    pub fn get_i128_le(&mut self) -> i128 {
        i128::from_le_bytes(self.take_fixed::<16>())
    }

    #[inline(always)]
    pub fn get_f32_le(&mut self) -> f32 {
        f32::from_le_bytes(self.take_fixed::<4>())
    }

    #[inline(always)]
    pub fn get_f64_le(&mut self) -> f64 {
        f64::from_le_bytes(self.take_fixed::<8>())
    }
}

// ── Zero-Copy Bounds-Checked Slice Readers ───────────────────────────────────

#[inline]
fn eof_error(needed: usize, available: usize) -> ActorError {
    ActorError::with_message(
        ErrorCode::SerializationFailed,
        format!("unexpected EOF while decoding wire bytes: needed {needed}, remaining {available}"),
    )
}

/// Zero-copy advances `src` by `len` bytes and returns the borrowed slice.
#[inline]
pub fn take_slice<'a>(src: &mut &'a [u8], len: usize) -> Result<&'a [u8], ActorError> {
    if src.len() < len {
        return Err(eof_error(len, src.len()));
    }
    let (head, tail) = src.split_at(len);
    *src = tail;
    Ok(head)
}

/// Maximum in-memory byte size permitted for inline stack-allocated `[T; N]`
/// wire encoding/decoding (`256 KiB`, `GLM-BUG-14`).
///
/// Larger payloads must use heap-backed `Vec<T>` or `Bytes` so a 4 MiB `[T; N]`
/// message type can never blow a 2 MiB worker thread stack inside the reader loop.
pub const MAX_INLINE_ARRAY_STACK_BYTES: usize = 256 * 1024;

/// Byte-size threshold above which `try_build_array` fills elements into a
/// separate heap-backed `Vec<T>` helper frame before converting into `[T; N]`,
/// avoiding an extra `[MaybeUninit<T>; N]` guard buffer on the caller's stack.
pub const DIRECT_STACK_ARRAY_THRESHOLD: usize = 16 * 1024;

/// Rejects `[T; N]` wire codecs whose inline stack footprint exceeds
/// [`MAX_INLINE_ARRAY_STACK_BYTES`] (`256 KiB`) before allocating `[MaybeUninit<T>; N]`.
#[inline]
pub(crate) fn check_inline_array_stack_bytes<T, const N: usize>() -> Result<(), ActorError> {
    let stack_bytes = N.saturating_mul(std::mem::size_of::<T>());
    if stack_bytes > MAX_INLINE_ARRAY_STACK_BYTES {
        return Err(ActorError::with_message(
            ErrorCode::CollectionTooLarge,
            format!(
                "inline array [T; {N}] occupies {stack_bytes} stack bytes (limit {MAX_INLINE_ARRAY_STACK_BYTES}); use Vec<T> or Bytes instead"
            ),
        ));
    }
    Ok(())
}

#[inline(never)]
fn try_build_array_via_heap<T, E, const N: usize>(
    mut init: impl FnMut(usize) -> Result<T, E>,
) -> Result<[T; N], E> {
    let mut heap_vec = Vec::with_capacity(N);
    for i in 0..N {
        heap_vec.push(init(i)?);
    }
    Ok(heap_vec
        .try_into()
        .unwrap_or_else(|_| unreachable!("heap_vec pushed exact N elements")))
}

/// Constructs a fixed-length `[T; N]` array element-by-element without
/// `[Option<T>; N]` tag bloat or a secondary `array::map` copy.
///
/// For medium arrays (`> DIRECT_STACK_ARRAY_THRESHOLD`), delegates to an
/// out-of-line heap builder so intermediate `PartialArrayGuard` never shares
/// stack frame space with `Vec<T>` (`GLM-BUG-14`).
/// Panic- and error-safe: if `init` returns `Err(e)` or unwinds after initializing
/// `k < N` elements, every initialized element `0..k` is dropped in order.
#[inline]
pub(crate) fn try_build_array<T, E, const N: usize>(
    mut init: impl FnMut(usize) -> Result<T, E>,
) -> Result<[T; N], E> {
    if N.saturating_mul(std::mem::size_of::<T>()) > DIRECT_STACK_ARRAY_THRESHOLD {
        return try_build_array_via_heap(init);
    }
    struct PartialArrayGuard<T, const N: usize> {
        slots: [std::mem::MaybeUninit<T>; N],
        initialized: usize,
    }

    impl<T, const N: usize> Drop for PartialArrayGuard<T, N> {
        fn drop(&mut self) {
            for i in 0..self.initialized {
                // SAFETY: Indices `0..self.initialized` were initialized via `write`.
                unsafe {
                    self.slots[i].assume_init_drop();
                }
            }
        }
    }

    let mut guard = PartialArrayGuard::<T, N> {
        slots: [const { std::mem::MaybeUninit::uninit() }; N],
        initialized: 0,
    };

    for i in 0..N {
        let val = init(i)?;
        guard.slots[i].write(val);
        guard.initialized += 1;
    }

    // All `N` elements are initialized: prevent `PartialArrayGuard::drop` from
    // dropping them and move out the fully-initialized `[T; N]` bitwise.
    guard.initialized = 0;
    // SAFETY: Every element in `guard.slots` (`0..N`) is initialized, `guard.initialized`
    // was reset to `0` so `Drop` will not touch any slot, and `[MaybeUninit<T>; N]` has
    // identical size and alignment to `[T; N]`.
    let array: [T; N] = unsafe { ptr::read(guard.slots.as_ptr().cast::<[T; N]>()) };
    Ok(array)
}

/// Copies a fixed-size `[u8; N]` array from the front of `src` and advances `src`.
#[inline]
pub fn take_fixed<const N: usize>(src: &mut &[u8]) -> Result<[u8; N], ActorError> {
    if src.len() < N {
        return Err(eof_error(N, src.len()));
    }
    let mut out = [0u8; N];
    // SAFETY: `src.len() >= N` verified immediately above; `out` is stack-local
    // and disjoint from `src`.
    unsafe {
        ptr::copy_nonoverlapping(src.as_ptr(), out.as_mut_ptr(), N);
    }
    *src = &src[N..];
    Ok(out)
}

/// Sealed marker trait for fixed-width numeric primitives with zero padding
/// bytes where every bit pattern is valid and little-endian representation
/// matches native memory layout on little-endian CPUs.
pub(crate) trait SealedLePrimitive: Copy + 'static {}

impl SealedLePrimitive for u8 {}
impl SealedLePrimitive for u16 {}
impl SealedLePrimitive for u32 {}
impl SealedLePrimitive for u64 {}
impl SealedLePrimitive for u128 {}
impl SealedLePrimitive for i8 {}
impl SealedLePrimitive for i16 {}
impl SealedLePrimitive for i32 {}
impl SealedLePrimitive for i64 {}
impl SealedLePrimitive for i128 {}
impl SealedLePrimitive for f32 {}
impl SealedLePrimitive for f64 {}

/// Bulk-copies a contiguous slice of little-endian primitives directly into
/// `dst`'s uninitialized spare tail with a single `reserve(byte_len)`.
#[cfg(target_endian = "little")]
#[inline]
pub(crate) fn put_le_slice<T: SealedLePrimitive>(dst: &mut BytesMut, slice: &[T]) {
    let byte_len = std::mem::size_of_val(slice);
    if byte_len == 0 {
        return;
    }
    dst.reserve(byte_len);
    let old_len = dst.len();
    let spare = dst.spare_capacity_mut();
    debug_assert!(spare.len() >= byte_len);
    // SAFETY:
    // - `T: SealedLePrimitive` is restricted to fixed-width primitives (`u8`..`f64`)
    //   which contain zero uninitialized padding bytes.
    // - `target_endian = "little"` guarantees native memory layout equals LE wire format.
    // - `dst.reserve(byte_len)` guarantees `spare.len() >= byte_len` with valid
    //   mutable provenance over the spare tail.
    // - `slice` and `dst` are disjoint by Rust aliasing rules.
    unsafe {
        ptr::copy_nonoverlapping(
            slice.as_ptr().cast::<u8>(),
            spare.as_mut_ptr().cast::<u8>(),
            byte_len,
        );
        dst.set_len(old_len + byte_len);
    }
}

/// Bulk-decodes `count` little-endian primitives from `src` in a single
/// allocation and single `memcpy`, advancing `src` by `count * size_of::<T>()`.
#[cfg(target_endian = "little")]
#[inline]
pub(crate) fn get_le_vec<T: SealedLePrimitive>(
    src: &mut &[u8],
    count: usize,
) -> Result<Vec<T>, ActorError> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let elem_size = std::mem::size_of::<T>();
    let byte_len = count.checked_mul(elem_size).ok_or_else(|| {
        ActorError::with_message(
            ErrorCode::CollectionTooLarge,
            "bulk primitive decode byte length overflow",
        )
    })?;
    if src.len() < byte_len {
        return Err(eof_error(byte_len, src.len()));
    }
    let mut out = Vec::<T>::with_capacity(count);
    // SAFETY:
    // - `T: SealedLePrimitive` is restricted to fixed-width numeric primitives
    //   where every bit pattern is valid and `target_endian = "little"` matches wire order.
    // - `src.len() >= byte_len` was verified above; `out` has capacity for `count` `T`s
    //   (`byte_len` bytes) and is disjoint from `src`.
    // - Copying byte-wise via `cast::<u8>()` has alignment 1 on both sides, so
    //   arbitrary `src` alignment is sound; all `count` elements are fully initialized
    //   before `out.set_len(count)`.
    unsafe {
        ptr::copy_nonoverlapping(src.as_ptr(), out.as_mut_ptr().cast::<u8>(), byte_len);
        out.set_len(count);
    }
    *src = &src[byte_len..];
    Ok(out)
}

#[inline]
pub fn get_u8(src: &mut &[u8]) -> Result<u8, ActorError> {
    Ok(take_fixed::<1>(src)?[0])
}

#[inline]
pub fn get_u16_le(src: &mut &[u8]) -> Result<u16, ActorError> {
    Ok(u16::from_le_bytes(take_fixed::<2>(src)?))
}

#[inline]
pub fn get_u32_le(src: &mut &[u8]) -> Result<u32, ActorError> {
    Ok(u32::from_le_bytes(take_fixed::<4>(src)?))
}

#[inline]
pub fn get_u64_le(src: &mut &[u8]) -> Result<u64, ActorError> {
    Ok(u64::from_le_bytes(take_fixed::<8>(src)?))
}

#[inline]
pub fn get_u128_le(src: &mut &[u8]) -> Result<u128, ActorError> {
    Ok(u128::from_le_bytes(take_fixed::<16>(src)?))
}

#[inline]
pub fn get_i8(src: &mut &[u8]) -> Result<i8, ActorError> {
    Ok(get_u8(src)? as i8)
}

#[inline]
pub fn get_i16_le(src: &mut &[u8]) -> Result<i16, ActorError> {
    Ok(i16::from_le_bytes(take_fixed::<2>(src)?))
}

#[inline]
pub fn get_i32_le(src: &mut &[u8]) -> Result<i32, ActorError> {
    Ok(i32::from_le_bytes(take_fixed::<4>(src)?))
}

#[inline]
pub fn get_i64_le(src: &mut &[u8]) -> Result<i64, ActorError> {
    Ok(i64::from_le_bytes(take_fixed::<8>(src)?))
}

#[inline]
pub fn get_i128_le(src: &mut &[u8]) -> Result<i128, ActorError> {
    Ok(i128::from_le_bytes(take_fixed::<16>(src)?))
}

#[inline]
pub fn get_f32_le(src: &mut &[u8]) -> Result<f32, ActorError> {
    Ok(f32::from_le_bytes(take_fixed::<4>(src)?))
}

#[inline]
pub fn get_f64_le(src: &mut &[u8]) -> Result<f64, ActorError> {
    Ok(f64::from_le_bytes(take_fixed::<8>(src)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pure synchronous Miri-compatible test covering every `unsafe` primitive
    /// in `wire_buf` (`skip_header`, `backpatch_header`, `put_fixed`, `put_bytes`,
    /// `take_fixed`, `put_le_slice`, and unaligned `get_le_vec` + EOF bounds).
    #[test]
    fn wire_buf_all_unsafe_primitives_sync_miri_check() {
        let mut buf = BytesMut::new();
        let hdr = skip_header(&mut buf, 8);
        assert_eq!(buf.len(), 8);

        put_u8(&mut buf, 0x5A); // shift to unaligned byte offset 9
        put_u16_le(&mut buf, 0xBEEF);
        put_u32_le(&mut buf, 0xDEAD_BEEF);
        put_u64_le(&mut buf, 0x0102_0304_0506_0708);
        put_u128_le(&mut buf, 0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00);
        put_i64_le(&mut buf, -987_654_321);
        put_f64_le(&mut buf, std::f64::consts::E);
        put_bytes(&mut buf, b"raf-wire");

        #[cfg(target_endian = "little")]
        {
            put_le_slice(&mut buf, &[10u64, 20, 30, u64::MAX]);
            put_le_slice(&mut buf, &[-1.25f64, 0.0, 42.5]);
            put_le_slice(&mut buf, &[1u8, 2, 3, 4, 5]);
        }

        let plen = hdr.payload_len(&buf) as u32;
        let mut header_bytes = [0u8; 8];
        header_bytes[..4].copy_from_slice(&0xAF01_0001u32.to_le_bytes());
        header_bytes[4..8].copy_from_slice(&plen.to_le_bytes());
        backpatch_header(&mut buf, hdr, &header_bytes);

        let mut rd: &[u8] = &buf;
        assert_eq!(get_u32_le(&mut rd).unwrap(), 0xAF01_0001);
        assert_eq!(get_u32_le(&mut rd).unwrap(), plen);
        assert_eq!(get_u8(&mut rd).unwrap(), 0x5A);
        assert_eq!(get_u16_le(&mut rd).unwrap(), 0xBEEF);
        assert_eq!(get_u32_le(&mut rd).unwrap(), 0xDEAD_BEEF);
        assert_eq!(get_u64_le(&mut rd).unwrap(), 0x0102_0304_0506_0708);
        assert_eq!(
            get_u128_le(&mut rd).unwrap(),
            0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00
        );
        assert_eq!(get_i64_le(&mut rd).unwrap(), -987_654_321);
        assert_eq!(get_f64_le(&mut rd).unwrap(), std::f64::consts::E);
        assert_eq!(take_slice(&mut rd, 8).unwrap(), b"raf-wire");

        #[cfg(target_endian = "little")]
        {
            assert_eq!(
                get_le_vec::<u64>(&mut rd, 4).unwrap(),
                vec![10, 20, 30, u64::MAX]
            );
            assert_eq!(
                get_le_vec::<f64>(&mut rd, 3).unwrap(),
                vec![-1.25, 0.0, 42.5]
            );
            assert_eq!(get_le_vec::<u8>(&mut rd, 5).unwrap(), vec![1, 2, 3, 4, 5]);

            // Overflow & EOF checks
            let mut short: &[u8] = &[1, 2, 3];
            assert_eq!(
                get_le_vec::<u64>(&mut short, 1).unwrap_err().code,
                ErrorCode::SerializationFailed
            );
            assert_eq!(
                get_le_vec::<u64>(&mut short, usize::MAX).unwrap_err().code,
                ErrorCode::CollectionTooLarge
            );
        }

        assert!(rd.is_empty());
        assert_eq!(
            get_u8(&mut rd).unwrap_err().code,
            ErrorCode::SerializationFailed
        );
    }

    #[test]
    fn wire_buf_signed_narrow_and_f32_roundtrip_and_eof_errors() {
        let mut buf = BytesMut::new();
        let hdr = skip_header(&mut buf, 12);
        assert_eq!(hdr.header_len(), 12);

        put_i8(&mut buf, i8::MIN);
        put_i8(&mut buf, 127);
        put_i16_le(&mut buf, i16::MIN);
        put_i16_le(&mut buf, 0x1234);
        put_i32_le(&mut buf, i32::MIN);
        put_i32_le(&mut buf, 987_654_321);
        put_i128_le(&mut buf, i128::MIN);
        put_i128_le(&mut buf, i128::MAX);
        put_f32_le(&mut buf, -3.5f32);
        put_f32_le(&mut buf, f32::MIN_POSITIVE);

        let plen = hdr.payload_len(&buf);
        let mut header_bytes = [0u8; 12];
        header_bytes[..4].copy_from_slice(&(plen as u32).to_le_bytes());
        backpatch_header(&mut buf, hdr, &header_bytes);

        let mut rd: &[u8] = &buf;
        assert_eq!(get_u32_le(&mut rd).unwrap() as usize, plen);
        assert_eq!(take_slice(&mut rd, 8).unwrap(), &[0u8; 8]);
        assert_eq!(get_i8(&mut rd).unwrap(), i8::MIN);
        assert_eq!(get_i8(&mut rd).unwrap(), 127);
        assert_eq!(get_i16_le(&mut rd).unwrap(), i16::MIN);
        assert_eq!(get_i16_le(&mut rd).unwrap(), 0x1234);
        assert_eq!(get_i32_le(&mut rd).unwrap(), i32::MIN);
        assert_eq!(get_i32_le(&mut rd).unwrap(), 987_654_321);
        assert_eq!(get_i128_le(&mut rd).unwrap(), i128::MIN);
        assert_eq!(get_i128_le(&mut rd).unwrap(), i128::MAX);
        assert_eq!(get_f32_le(&mut rd).unwrap(), -3.5f32);
        assert_eq!(get_f32_le(&mut rd).unwrap(), f32::MIN_POSITIVE);
        assert!(rd.is_empty());

        // Truncated EOF checks for every narrow/signed getter
        let mut empty: &[u8] = &[];
        assert_eq!(
            get_i8(&mut empty).unwrap_err().code,
            ErrorCode::SerializationFailed
        );
        let mut one: &[u8] = &[1];
        assert_eq!(
            get_i16_le(&mut one).unwrap_err().code,
            ErrorCode::SerializationFailed
        );
        let mut three: &[u8] = &[1, 2, 3];
        assert_eq!(
            get_i32_le(&mut three).unwrap_err().code,
            ErrorCode::SerializationFailed
        );
        assert_eq!(
            get_f32_le(&mut three).unwrap_err().code,
            ErrorCode::SerializationFailed
        );
        let mut fifteen: &[u8] = &[0u8; 15];
        assert_eq!(
            get_i128_le(&mut fifteen).unwrap_err().code,
            ErrorCode::SerializationFailed
        );
    }

    /// Miri-verified test for `FixedBufWriter`, `write_fixed_with`,
    /// `write_fixed_slice`, `FixedBufReader`, and panic-safety on unwind.
    #[test]
    fn wire_buf_fixed_cursor_roundtrip_slice_and_panic_safety_miri_check() {
        let mut buf = BytesMut::new();
        write_fixed_with(&mut buf, 54, |w| {
            w.put_u8(0xAA);
            w.put_i8(-7);
            w.put_u16_le(0x1234);
            w.put_i16_le(-32000);
            w.put_u32_le(0xDEAD_BEEF);
            w.put_i32_le(-123_456);
            w.put_u64_le(0x0102_0304_0506_0708);
            w.put_i64_le(-9_876_543_210);
            w.put_f32_le(1.5);
            w.put_f64_le(-42.25);
            w.put_bytes(b"abcd");
            assert_eq!(w.written(), 46);
        });
        assert_eq!(buf.len(), 46);

        let items = [(10u64, 20u32), (30u64, 40u32), (50u64, 60u32)];
        write_fixed_slice(&mut buf, &items, 12, |&(a, b), w| {
            w.put_u64_le(a);
            w.put_u32_le(b);
        });
        assert_eq!(buf.len(), 46 + 36);

        let mut rd: &[u8] = &buf;
        let mut fr = FixedBufReader::take(&mut rd, 46).unwrap();
        assert_eq!(fr.get_u8(), 0xAA);
        assert_eq!(fr.get_i8(), -7);
        assert_eq!(fr.get_u16_le(), 0x1234);
        assert_eq!(fr.get_i16_le(), -32000);
        assert_eq!(fr.get_u32_le(), 0xDEAD_BEEF);
        assert_eq!(fr.get_i32_le(), -123_456);
        assert_eq!(fr.get_u64_le(), 0x0102_0304_0506_0708);
        assert_eq!(fr.get_i64_le(), -9_876_543_210);
        assert_eq!(fr.get_f32_le(), 1.5);
        assert_eq!(fr.get_f64_le(), -42.25);
        assert_eq!(fr.take_fixed::<4>(), *b"abcd");
        assert_eq!(fr.remaining(), 0);

        for expected in items {
            let mut er = FixedBufReader::take(&mut rd, 12).unwrap();
            assert_eq!((er.get_u64_le(), er.get_u32_le()), expected);
        }
        assert!(rd.is_empty());

        // EOF error check
        let mut tiny: &[u8] = &[1, 2, 3];
        assert_eq!(
            FixedBufReader::take(&mut tiny, 4).err().unwrap().code,
            ErrorCode::SerializationFailed
        );

        // Panic safety: unwinding mid-write must leave `buf.len()` unchanged
        let len_before = buf.len();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            write_fixed_with(&mut buf, 16, |w| {
                w.put_u64_le(0xCAFE);
                panic!("simulated mid-write panic");
            });
        }));
        assert!(res.is_err());
        assert_eq!(buf.len(), len_before);
    }

    /// Miri-verified test for `try_build_array` covering ok completion,
    /// mid-array error cleanup, mid-array panic unwind cleanup, and `N == 0`.
    #[test]
    fn wire_buf_try_build_array_ok_err_and_panic_drop_miri_check() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct DropTracker {
            idx: usize,
            drops: Arc<AtomicUsize>,
        }

        impl Drop for DropTracker {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::Relaxed);
            }
        }

        // 1. N == 0
        let empty: [DropTracker; 0] =
            try_build_array::<DropTracker, (), 0>(|_| unreachable!()).unwrap();
        assert_eq!(empty.len(), 0);

        // 2. Full success: all 8 initialized and dropped cleanly at scope exit
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let arr: [DropTracker; 8] = try_build_array(|i| {
                Ok::<_, ()>(DropTracker {
                    idx: i,
                    drops: Arc::clone(&drops),
                })
            })
            .unwrap();
            for (i, item) in arr.iter().enumerate() {
                assert_eq!(item.idx, i);
            }
            assert_eq!(drops.load(Ordering::Relaxed), 0);
        }
        assert_eq!(drops.load(Ordering::Relaxed), 8);

        // 3. Error at index 3: drops exactly elements 0..3
        let drops_err = Arc::new(AtomicUsize::new(0));
        let err_res: Result<[DropTracker; 8], &'static str> = try_build_array(|i| {
            if i == 3 {
                Err("boom")
            } else {
                Ok(DropTracker {
                    idx: i,
                    drops: Arc::clone(&drops_err),
                })
            }
        });
        assert_eq!(err_res.unwrap_err(), "boom");
        assert_eq!(drops_err.load(Ordering::Relaxed), 3);

        // 4. Panic at index 4: unwind guard drops exactly elements 0..4
        let drops_panic = Arc::new(AtomicUsize::new(0));
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _: Result<[DropTracker; 8], ()> = try_build_array(|i| {
                if i == 4 {
                    panic!("simulated decode panic");
                }
                Ok(DropTracker {
                    idx: i,
                    drops: Arc::clone(&drops_panic),
                })
            });
        }));
        assert!(panic_res.is_err());
        assert_eq!(drops_panic.load(Ordering::Relaxed), 4);
    }
}
