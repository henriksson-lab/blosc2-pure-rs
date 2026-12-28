//! Kernels of the shuffle, bitshuffle and ByteDelta filters.
//!
//! Each one is written once for any [`Vector`], so that the tests on one kind of CPU also
//! cover the code for the others. All of them work on tiles of 16 elements for each 16
//! bytes of the vector, and plain loops do the elements after the last tile.

// Targets without vectors here only use the plain loops.
#![cfg_attr(
    not(any(
        target_arch = "x86",
        target_arch = "x86_64",
        all(target_arch = "aarch64", target_endian = "little")
    )),
    allow(dead_code)
)]

use super::trans_bit_8x8;

/// Move the bytes only.
const PLAIN: u8 = 0;
/// Also take the difference of every byte with that of the element before (ByteDelta).
const DELTA: u8 = 1;
/// Also transpose the 8x8 bits of every element of 8 bytes (bitshuffle).
const BITS: u8 = 2;

/// A vector of one or more lanes of 16 bytes. No address needs to be aligned.
///
/// # Safety
///
/// All functions need a CPU with the instructions of the type, and those with a pointer
/// that the bytes they read or write are valid.
trait Vector: Copy {
    const LANES: usize;
    unsafe fn zero() -> Self;
    unsafe fn load(ptr: *const u8) -> Self;
    unsafe fn store(self, ptr: *mut u8);
    /// Load the first lane from `ptr`, and each next one `stride` bytes further.
    unsafe fn load_lanes(ptr: *const u8, stride: usize) -> Self;
    unsafe fn store_lane(self, lane: usize, ptr: *mut u8);
    unsafe fn add(self, other: Self) -> Self;
    unsafe fn sub(self, other: Self) -> Self;
    /// In every lane, interleave the bytes of the first halves and of the second halves.
    unsafe fn zip(self, other: Self) -> (Self, Self);
    /// The inverse of [`Vector::zip`].
    unsafe fn unzip(self, other: Self) -> (Self, Self);
    /// [`Vector::zip`] with groups of four bytes.
    unsafe fn zip4(self, other: Self) -> (Self, Self);
    unsafe fn or(self, other: Self) -> Self;
    unsafe fn is_zero(self) -> bool;
    /// Move the bytes of every lane up by 1, 2, 4 or 8 places, and zeros in.
    unsafe fn shift_up(self, bytes: usize) -> Self;
    /// Fill every lane with its last 1, 2, 4 or 8 bytes.
    unsafe fn repeat_last(self, bytes: usize) -> Self;
    /// The sum of the lanes before each lane, and the sum of all lanes in every lane.
    unsafe fn sum_lanes(self) -> (Self, Self);
    /// The first halves of both, and the second halves of both.
    unsafe fn join_halves(self, other: Self) -> (Self, Self);
    /// [`trans_bit_8x8`] for every 8 bytes.
    unsafe fn transpose_bits(self) -> Self;
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
mod x86 {
    use super::Vector;
    #[cfg(target_arch = "x86")]
    use std::arch::x86::*;
    #[cfg(target_arch = "x86_64")]
    use std::arch::x86_64::*;

    macro_rules! transpose_bits {
        ($x:expr, $set1:ident, $and:ident, $xor:ident, $srl:ident, $sll:ident) => {{
            let mut x = $x;
            let mut t = $and($xor(x, $srl::<7>(x)), $set1(0x00AA_00AA_00AA_00AA));
            x = $xor($xor(x, t), $sll::<7>(t));
            t = $and($xor(x, $srl::<14>(x)), $set1(0x0000_CCCC_0000_CCCC));
            x = $xor($xor(x, t), $sll::<14>(t));
            t = $and($xor(x, $srl::<28>(x)), $set1(0x0000_0000_F0F0_F0F0));
            $xor($xor(x, t), $sll::<28>(t))
        }};
    }

    #[derive(Clone, Copy)]
    pub(super) struct Sse2(__m128i);

    impl Vector for Sse2 {
        const LANES: usize = 1;
        #[inline(always)]
        unsafe fn zero() -> Self {
            Self(_mm_setzero_si128())
        }
        #[inline(always)]
        unsafe fn load(ptr: *const u8) -> Self {
            Self(_mm_loadu_si128(ptr.cast()))
        }
        #[inline(always)]
        unsafe fn store(self, ptr: *mut u8) {
            _mm_storeu_si128(ptr.cast(), self.0);
        }
        #[inline(always)]
        unsafe fn load_lanes(ptr: *const u8, _stride: usize) -> Self {
            Self::load(ptr)
        }
        #[inline(always)]
        unsafe fn store_lane(self, _lane: usize, ptr: *mut u8) {
            self.store(ptr);
        }
        #[inline(always)]
        unsafe fn add(self, other: Self) -> Self {
            Self(_mm_add_epi8(self.0, other.0))
        }
        #[inline(always)]
        unsafe fn sub(self, other: Self) -> Self {
            Self(_mm_sub_epi8(self.0, other.0))
        }
        #[inline(always)]
        unsafe fn zip(self, other: Self) -> (Self, Self) {
            (
                Self(_mm_unpacklo_epi8(self.0, other.0)),
                Self(_mm_unpackhi_epi8(self.0, other.0)),
            )
        }
        #[inline(always)]
        unsafe fn unzip(self, other: Self) -> (Self, Self) {
            let low = _mm_set1_epi16(0xFF);
            (
                Self(_mm_packus_epi16(
                    _mm_and_si128(self.0, low),
                    _mm_and_si128(other.0, low),
                )),
                Self(_mm_packus_epi16(
                    _mm_srli_epi16::<8>(self.0),
                    _mm_srli_epi16::<8>(other.0),
                )),
            )
        }
        #[inline(always)]
        unsafe fn zip4(self, other: Self) -> (Self, Self) {
            (
                Self(_mm_unpacklo_epi32(self.0, other.0)),
                Self(_mm_unpackhi_epi32(self.0, other.0)),
            )
        }
        #[inline(always)]
        unsafe fn or(self, other: Self) -> Self {
            Self(_mm_or_si128(self.0, other.0))
        }
        #[inline(always)]
        unsafe fn is_zero(self) -> bool {
            _mm_movemask_epi8(_mm_cmpeq_epi8(self.0, _mm_setzero_si128())) == 0xFFFF
        }
        #[inline(always)]
        unsafe fn shift_up(self, bytes: usize) -> Self {
            Self(match bytes {
                1 => _mm_slli_si128::<1>(self.0),
                2 => _mm_slli_si128::<2>(self.0),
                4 => _mm_slli_si128::<4>(self.0),
                _ => _mm_slli_si128::<8>(self.0),
            })
        }
        #[inline(always)]
        unsafe fn repeat_last(self, bytes: usize) -> Self {
            let x = self.0;
            Self(match bytes {
                1 => {
                    let words = _mm_shufflehi_epi16::<0xFF>(_mm_unpackhi_epi8(x, x));
                    _mm_shuffle_epi32::<0xFF>(words)
                }
                2 => _mm_shuffle_epi32::<0xFF>(_mm_shufflehi_epi16::<0xFF>(x)),
                4 => _mm_shuffle_epi32::<0xFF>(x),
                _ => _mm_unpackhi_epi64(x, x),
            })
        }
        #[inline(always)]
        unsafe fn sum_lanes(self) -> (Self, Self) {
            (Self::zero(), self)
        }
        #[inline(always)]
        unsafe fn join_halves(self, other: Self) -> (Self, Self) {
            // Never used: with one lane the tiles are in order already.
            (self, other)
        }
        #[inline(always)]
        unsafe fn transpose_bits(self) -> Self {
            Self(transpose_bits!(
                self.0,
                _mm_set1_epi64x,
                _mm_and_si128,
                _mm_xor_si128,
                _mm_srli_epi64,
                _mm_slli_epi64
            ))
        }
    }

    #[derive(Clone, Copy)]
    pub(super) struct Avx2(__m256i);

    impl Vector for Avx2 {
        const LANES: usize = 2;
        #[inline(always)]
        unsafe fn zero() -> Self {
            Self(_mm256_setzero_si256())
        }
        #[inline(always)]
        unsafe fn load(ptr: *const u8) -> Self {
            Self(_mm256_loadu_si256(ptr.cast()))
        }
        #[inline(always)]
        unsafe fn store(self, ptr: *mut u8) {
            _mm256_storeu_si256(ptr.cast(), self.0);
        }
        #[inline(always)]
        unsafe fn load_lanes(ptr: *const u8, stride: usize) -> Self {
            Self(_mm256_loadu2_m128i(ptr.add(stride).cast(), ptr.cast()))
        }
        #[inline(always)]
        unsafe fn store_lane(self, lane: usize, ptr: *mut u8) {
            let half = if lane == 0 {
                _mm256_castsi256_si128(self.0)
            } else {
                _mm256_extracti128_si256::<1>(self.0)
            };
            _mm_storeu_si128(ptr.cast(), half);
        }
        #[inline(always)]
        unsafe fn add(self, other: Self) -> Self {
            Self(_mm256_add_epi8(self.0, other.0))
        }
        #[inline(always)]
        unsafe fn sub(self, other: Self) -> Self {
            Self(_mm256_sub_epi8(self.0, other.0))
        }
        #[inline(always)]
        unsafe fn zip(self, other: Self) -> (Self, Self) {
            (
                Self(_mm256_unpacklo_epi8(self.0, other.0)),
                Self(_mm256_unpackhi_epi8(self.0, other.0)),
            )
        }
        #[inline(always)]
        unsafe fn unzip(self, other: Self) -> (Self, Self) {
            let low = _mm256_set1_epi16(0xFF);
            (
                Self(_mm256_packus_epi16(
                    _mm256_and_si256(self.0, low),
                    _mm256_and_si256(other.0, low),
                )),
                Self(_mm256_packus_epi16(
                    _mm256_srli_epi16::<8>(self.0),
                    _mm256_srli_epi16::<8>(other.0),
                )),
            )
        }
        #[inline(always)]
        unsafe fn zip4(self, other: Self) -> (Self, Self) {
            (
                Self(_mm256_unpacklo_epi32(self.0, other.0)),
                Self(_mm256_unpackhi_epi32(self.0, other.0)),
            )
        }
        #[inline(always)]
        unsafe fn or(self, other: Self) -> Self {
            Self(_mm256_or_si256(self.0, other.0))
        }
        #[inline(always)]
        unsafe fn is_zero(self) -> bool {
            _mm256_testz_si256(self.0, self.0) == 1
        }
        #[inline(always)]
        unsafe fn shift_up(self, bytes: usize) -> Self {
            Self(match bytes {
                1 => _mm256_slli_si256::<1>(self.0),
                2 => _mm256_slli_si256::<2>(self.0),
                4 => _mm256_slli_si256::<4>(self.0),
                _ => _mm256_slli_si256::<8>(self.0),
            })
        }
        #[inline(always)]
        unsafe fn repeat_last(self, bytes: usize) -> Self {
            let x = self.0;
            Self(match bytes {
                1 => _mm256_shuffle_epi8(x, _mm256_set1_epi8(15)),
                2 => _mm256_shuffle_epi8(x, _mm256_set1_epi16(0x0F0E)),
                4 => _mm256_shuffle_epi32::<0xFF>(x),
                _ => _mm256_unpackhi_epi64(x, x),
            })
        }
        #[inline(always)]
        unsafe fn sum_lanes(self) -> (Self, Self) {
            let before = _mm256_permute2x128_si256::<0x08>(self.0, self.0);
            let swapped = _mm256_permute2x128_si256::<0x01>(self.0, self.0);
            (Self(before), self.add(Self(swapped)))
        }
        #[inline(always)]
        unsafe fn join_halves(self, other: Self) -> (Self, Self) {
            (
                Self(_mm256_permute2x128_si256::<0x20>(self.0, other.0)),
                Self(_mm256_permute2x128_si256::<0x31>(self.0, other.0)),
            )
        }
        #[inline(always)]
        unsafe fn transpose_bits(self) -> Self {
            Self(transpose_bits!(
                self.0,
                _mm256_set1_epi64x,
                _mm256_and_si256,
                _mm256_xor_si256,
                _mm256_srli_epi64,
                _mm256_slli_epi64
            ))
        }
    }

    /// The first part of [`super::undo_byte_delta`], for AVX2. Returns how many bytes it did.
    /// Faster than the general code, which uses the slower shifts of whole lanes.
    ///
    /// # Safety
    ///
    /// AVX2 must be available.
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn undo_byte_delta_avx2(src: &[u8], dest: &mut [u8]) -> usize {
        let last_of_low = _mm256_set1_epi64x(0x0707_0707_0707_0707);
        // Nothing in the low halves, and in the high halves the last byte of the low ones.
        let spread = _mm256_unpacklo_epi64(_mm256_set1_epi8(-1), last_of_low);
        let last = _mm256_set1_epi8(15);
        let mut sum = _mm256_setzero_si256();
        let (inputs, _) = src.as_chunks::<32>();
        let (outputs, _) = dest.as_chunks_mut::<32>();
        for (input, output) in inputs.iter().zip(outputs) {
            // SAFETY: `input` has 32 bytes, which need not be aligned.
            let mut x = unsafe { _mm256_loadu_si256(input.as_ptr().cast()) };
            x = _mm256_add_epi8(x, _mm256_slli_epi64::<8>(x));
            x = _mm256_add_epi8(x, _mm256_slli_epi64::<16>(x));
            x = _mm256_add_epi8(x, _mm256_slli_epi64::<32>(x));
            x = _mm256_add_epi8(x, _mm256_shuffle_epi8(x, spread));
            // The sum of each half. Only one addition per round depends on the round before.
            let sums = _mm256_shuffle_epi8(x, last);
            x = _mm256_add_epi8(x, _mm256_permute2x128_si256::<0x08>(sums, sums));
            x = _mm256_add_epi8(x, sum);
            // SAFETY: `output` has 32 bytes, which need not be aligned.
            unsafe { _mm256_storeu_si256(output.as_mut_ptr().cast(), x) };
            let total = _mm256_add_epi8(sums, _mm256_permute2x128_si256::<0x01>(sums, sums));
            sum = _mm256_add_epi8(sum, total);
        }
        src.len().min(dest.len()) / 32 * 32
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
mod neon {
    use super::Vector;
    use std::arch::aarch64::*;

    #[derive(Clone, Copy)]
    pub(super) struct Neon(uint8x16_t);

    impl Vector for Neon {
        const LANES: usize = 1;
        #[inline(always)]
        unsafe fn zero() -> Self {
            Self(vdupq_n_u8(0))
        }
        #[inline(always)]
        unsafe fn load(ptr: *const u8) -> Self {
            Self(vld1q_u8(ptr))
        }
        #[inline(always)]
        unsafe fn store(self, ptr: *mut u8) {
            vst1q_u8(ptr, self.0);
        }
        #[inline(always)]
        unsafe fn load_lanes(ptr: *const u8, _stride: usize) -> Self {
            Self::load(ptr)
        }
        #[inline(always)]
        unsafe fn store_lane(self, _lane: usize, ptr: *mut u8) {
            self.store(ptr);
        }
        #[inline(always)]
        unsafe fn add(self, other: Self) -> Self {
            Self(vaddq_u8(self.0, other.0))
        }
        #[inline(always)]
        unsafe fn sub(self, other: Self) -> Self {
            Self(vsubq_u8(self.0, other.0))
        }
        #[inline(always)]
        unsafe fn zip(self, other: Self) -> (Self, Self) {
            (
                Self(vzip1q_u8(self.0, other.0)),
                Self(vzip2q_u8(self.0, other.0)),
            )
        }
        #[inline(always)]
        unsafe fn unzip(self, other: Self) -> (Self, Self) {
            (
                Self(vuzp1q_u8(self.0, other.0)),
                Self(vuzp2q_u8(self.0, other.0)),
            )
        }
        #[inline(always)]
        unsafe fn zip4(self, other: Self) -> (Self, Self) {
            let (a, b) = (vreinterpretq_u32_u8(self.0), vreinterpretq_u32_u8(other.0));
            (
                Self(vreinterpretq_u8_u32(vzip1q_u32(a, b))),
                Self(vreinterpretq_u8_u32(vzip2q_u32(a, b))),
            )
        }
        #[inline(always)]
        unsafe fn or(self, other: Self) -> Self {
            Self(vorrq_u8(self.0, other.0))
        }
        #[inline(always)]
        unsafe fn is_zero(self) -> bool {
            vmaxvq_u32(vreinterpretq_u32_u8(self.0)) == 0
        }
        #[inline(always)]
        unsafe fn shift_up(self, bytes: usize) -> Self {
            let zero = vdupq_n_u8(0);
            Self(match bytes {
                1 => vextq_u8::<15>(zero, self.0),
                2 => vextq_u8::<14>(zero, self.0),
                4 => vextq_u8::<12>(zero, self.0),
                _ => vextq_u8::<8>(zero, self.0),
            })
        }
        #[inline(always)]
        unsafe fn repeat_last(self, bytes: usize) -> Self {
            let x = self.0;
            Self(match bytes {
                1 => vdupq_laneq_u8::<15>(x),
                2 => vreinterpretq_u8_u16(vdupq_laneq_u16::<7>(vreinterpretq_u16_u8(x))),
                4 => vreinterpretq_u8_u32(vdupq_laneq_u32::<3>(vreinterpretq_u32_u8(x))),
                _ => vreinterpretq_u8_u64(vdupq_laneq_u64::<1>(vreinterpretq_u64_u8(x))),
            })
        }
        #[inline(always)]
        unsafe fn sum_lanes(self) -> (Self, Self) {
            (Self::zero(), self)
        }
        #[inline(always)]
        unsafe fn join_halves(self, other: Self) -> (Self, Self) {
            // Never used: with one lane the tiles are in order already.
            (self, other)
        }
        #[inline(always)]
        unsafe fn transpose_bits(self) -> Self {
            let mut x = vreinterpretq_u64_u8(self.0);
            let mask = vdupq_n_u64(0x00AA_00AA_00AA_00AA);
            let mut t = vandq_u64(veorq_u64(x, vshrq_n_u64::<7>(x)), mask);
            x = veorq_u64(veorq_u64(x, t), vshlq_n_u64::<7>(t));
            let mask = vdupq_n_u64(0x0000_CCCC_0000_CCCC);
            t = vandq_u64(veorq_u64(x, vshrq_n_u64::<14>(x)), mask);
            x = veorq_u64(veorq_u64(x, t), vshlq_n_u64::<14>(t));
            let mask = vdupq_n_u64(0x0000_0000_F0F0_F0F0);
            t = vandq_u64(veorq_u64(x, vshrq_n_u64::<28>(x)), mask);
            x = veorq_u64(veorq_u64(x, t), vshlq_n_u64::<28>(t));
            Self(vreinterpretq_u8_u64(x))
        }
    }
}

/// The vector of 16 bytes that every CPU of the target has.
#[cfg(all(
    any(target_arch = "x86", target_arch = "x86_64"),
    target_feature = "sse2"
))]
type Baseline = x86::Sse2;
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
type Baseline = neon::Neon;

/// Write the bytes of elements of `N` bytes as `N` planes, from element `start` on.
/// Returns the first element that is not done.
///
/// # Safety
///
/// The CPU must have the instructions of `V`. `src` and `dest` have the same length.
#[inline(always)]
unsafe fn to_planes<V: Vector, const N: usize, const MODE: u8>(
    src: &[u8],
    dest: &mut [u8],
    start: usize,
) -> usize {
    debug_assert_eq!(src.len(), dest.len());
    let count = src.len() / N;
    let tile = 16 * V::LANES;
    // The first tile with zeros before it, as there is no element before the first one.
    let mut first = [0u8; 8 + 256];
    if MODE == DELTA && start == 0 && count >= tile {
        first[N..][..tile * N].copy_from_slice(&src[..tile * N]);
    }
    let dest = dest.as_mut_ptr();
    let mut element = start;
    while element + tile <= count {
        let input = if MODE == DELTA && element == 0 {
            first.as_ptr().add(N)
        } else {
            src.as_ptr().add(element * N)
        };
        let mut x = [V::zero(); N];
        for (k, x) in x.iter_mut().enumerate() {
            // The tile has `N` vectors. The element before is inside `src` or `first` too.
            *x = V::load(input.add(k * 16 * V::LANES));
            if MODE == DELTA {
                *x = x.sub(V::load(input.add(k * 16 * V::LANES).sub(N)));
            }
            if MODE == BITS {
                *x = x.transpose_bits();
            }
        }
        if V::LANES == 2 {
            // Give each lane 16 elements of its own.
            let prev = x;
            for k in 0..N / 2 {
                (x[2 * k], x[2 * k + 1]) = prev[k].join_halves(prev[k + N / 2]);
            }
        }
        // Each round separates the bytes at even and at odd places.
        for _ in 0..N.ilog2() {
            let prev = x;
            for k in 0..N / 2 {
                (x[k], x[k + N / 2]) = prev[2 * k].unzip(prev[2 * k + 1]);
            }
        }
        for (plane, x) in x.iter().enumerate() {
            // `element + tile <= count`, so this ends inside the plane.
            x.store(dest.add(plane * count + element));
        }
        element += tile;
    }
    element
}

/// Make elements of the planes in `x`, 16 of them in each lane.
///
/// # Safety
///
/// The CPU must have the instructions of `V`.
#[inline(always)]
unsafe fn zip_planes<V: Vector>(x: &mut [V]) {
    let half = x.len() / 2;
    for _ in 0..x.len().ilog2() {
        let mut prev = [V::zero(); 8];
        prev[..2 * half].copy_from_slice(x);
        for k in 0..half {
            (x[2 * k], x[2 * k + 1]) = prev[k].zip(prev[k + half]);
        }
    }
}

/// Undo ByteDelta for a tile of elements of `x.len()` bytes, after the element `last`,
/// which is repeated in all of the vector. Returns the new last element in the same way.
///
/// # Safety
///
/// The CPU must have the instructions of `V`.
#[inline(always)]
unsafe fn running_sums<V: Vector>(x: &mut [V], last: V) -> V {
    // First in each vector, then in each lane of the tile, and then over the lanes.
    let size = x.len();
    for x in x.iter_mut() {
        let mut bytes = size;
        while bytes < 16 {
            *x = x.add(x.shift_up(bytes));
            bytes *= 2;
        }
    }
    for k in 1..size {
        x[k] = x[k].add(x[k - 1].repeat_last(size));
    }
    let (before, total) = x[size - 1].repeat_last(size).sum_lanes();
    let before = last.add(before);
    for x in x.iter_mut() {
        *x = x.add(before);
    }
    last.add(total)
}

/// The inverse of [`to_planes`].
///
/// # Safety
///
/// As for [`to_planes`].
#[inline(always)]
unsafe fn from_planes<V: Vector, const N: usize, const MODE: u8>(
    src: &[u8],
    dest: &mut [u8],
    start: usize,
) -> usize {
    debug_assert_eq!(src.len(), dest.len());
    let count = src.len() / N;
    let tile = 16 * V::LANES;
    // The last element that is done, in every place of the vector.
    let mut last = V::zero();
    if MODE == DELTA && start > 0 {
        let element = &dest[(start - 1) * N..][..N];
        let repeated: [u8; 16] = std::array::from_fn(|i| element[i % N]);
        last = V::load_lanes(repeated.as_ptr(), 0);
    }
    let dest = dest.as_mut_ptr();
    let mut element = start;
    while element + tile <= count {
        let mut x = [V::zero(); N];
        for (plane, x) in x.iter_mut().enumerate() {
            // `element + tile <= count`, so this ends inside the plane.
            *x = V::load(src.as_ptr().add(plane * count + element));
        }
        let high = x[N / 2..].iter().fold(V::zero(), |all, x| all.or(*x));
        if MODE == DELTA && N == 8 && high.is_zero() {
            // Often the high bytes do not change. Sum up the low halves of the elements.
            zip_planes(&mut x[..N / 2]);
            let last_high = last.repeat_last(4);
            let last_low = last.shift_up(4).repeat_last(4);
            let last_low = running_sums(&mut x[..N / 2], last_low);
            for k in (0..N / 2).rev() {
                (x[2 * k], x[2 * k + 1]) = x[k].zip4(last_high);
            }
            last = last_low.zip4(last_high).0;
        } else {
            zip_planes(&mut x);
            if MODE == DELTA {
                last = running_sums(&mut x, last);
            }
        }
        if MODE == BITS {
            for x in &mut x {
                *x = x.transpose_bits();
            }
        }
        if V::LANES == 2 {
            // Each lane has 16 elements of its own. Put them in order.
            let prev = x;
            for k in 0..N / 2 {
                (x[k], x[k + N / 2]) = prev[2 * k].join_halves(prev[2 * k + 1]);
            }
        }
        for (k, x) in x.iter().enumerate() {
            // The tile has `N` vectors.
            x.store(dest.add(element * N + k * 16 * V::LANES));
        }
        element += tile;
    }
    element
}

/// Shuffle (or unshuffle, if `UNDO`) elements of any size, from element `start` on, 16
/// bytes of each at a time. As in C, the last 16 bytes of an element can overlap the ones
/// before. For smaller elements the tile holds bytes of the next ones too. These are left
/// out of the planes, and when undoing they are written again with their own element.
/// Returns the first element that is not done.
///
/// # Safety
///
/// As for [`to_planes`], and `typesize > 0`.
#[inline(always)]
unsafe fn shuffle_any<V: Vector, const UNDO: bool>(
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
    start: usize,
) -> usize {
    debug_assert_eq!(src.len(), dest.len());
    let count = src.len() / typesize;
    let tile = 16 * V::LANES;
    // Only tiles for which 16 bytes from the start of the last element are inside the
    // elements. For 16 bytes and more, that is all of them.
    let limit = count.min((count * typesize + typesize).saturating_sub(16) / typesize);
    if start + tile > limit {
        return start;
    }
    let end = start + (limit - start) / tile * tile;
    let nplanes = typesize.min(16);
    let (src, dest) = (src.as_ptr(), dest.as_mut_ptr());

    #[inline(always)]
    unsafe fn transpose<V: Vector, const UNDO: bool>(
        (src, dest): (*const u8, *mut u8),
        (typesize, count, nplanes): (usize, usize, usize),
        element: usize,
        byte_idx: usize,
    ) {
        // For `k < tile`, 16 bytes from `in_element` are inside the elements: by `limit` if
        // `byte_idx` is 0, and else because `byte_idx + 16 <= typesize`. For `k < nplanes`,
        // a vector from `in_plane` is inside its plane, as `element + tile <= count`.
        let in_element = |k: usize| (element + k) * typesize + byte_idx;
        let in_plane = |k: usize| (byte_idx + k) * count + element;
        let mut x = [V::zero(); 16];
        if UNDO {
            for (k, x) in x.iter_mut().enumerate().take(nplanes) {
                *x = V::load(src.add(in_plane(k)));
            }
        } else {
            for (k, x) in x.iter_mut().enumerate() {
                *x = V::load_lanes(src.add(in_element(k)), 16 * typesize);
            }
        }
        for _ in 0..4 {
            let prev = x;
            for k in 0..8 {
                (x[2 * k], x[2 * k + 1]) = prev[k].zip(prev[k + 8]);
            }
        }
        if UNDO {
            // In the order of the elements, because of those smaller than 16 bytes.
            for lane in 0..V::LANES {
                for (k, x) in x.iter().enumerate() {
                    x.store_lane(lane, dest.add(in_element(lane * 16 + k)));
                }
            }
        } else {
            for (k, x) in x.iter().enumerate().take(nplanes) {
                x.store(dest.add(in_plane(k)));
            }
        }
    }
    let transpose = |element: usize, byte_idx: usize| {
        // Several calls, because the code for a constant number of planes is much faster.
        // Of the small sizes only 12 is common, for points with three coordinates.
        let buffers = (src, dest);
        match typesize {
            16 => transpose::<V, UNDO>(buffers, (16, count, 16), element, 0),
            12 => transpose::<V, UNDO>(buffers, (12, count, 12), element, 0),
            17.. => transpose::<V, UNDO>(buffers, (typesize, count, 16), element, byte_idx),
            _ => transpose::<V, UNDO>(buffers, (typesize, count, nplanes), element, 0),
        }
    };

    if UNDO {
        // As in C, 16 planes from start to end, to read from fewer places at a time.
        let mut byte_idx = 0;
        loop {
            for element in (start..end).step_by(tile) {
                transpose(element, byte_idx);
            }
            if byte_idx + 16 >= typesize {
                break;
            }
            byte_idx = (byte_idx + 16).min(typesize - 16);
        }
    } else {
        for element in (start..end).step_by(tile) {
            let mut byte_idx = 0;
            loop {
                transpose(element, byte_idx);
                if byte_idx + 16 >= typesize {
                    break;
                }
                byte_idx = (byte_idx + 16).min(typesize - 16);
            }
        }
    }
    end
}

/// Make a function that runs a kernel with the best vectors of the CPU. The kernel for
/// AVX2 leaves up to 31 elements, of which the one for 16 bytes can do 16 more.
macro_rules! run_kernel {
    ($name:ident, $kernel:ident, <$(const $param:ident: $kind:ty),+>, ($($arg:ident: $type:ty),*)) => {
        /// Returns the first element that is not done.
        fn $name<$(const $param: $kind),+>($($arg: $type,)* src: &[u8], dest: &mut [u8]) -> usize {
            #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
            #[target_feature(enable = "avx2")]
            unsafe fn with_avx2<$(const $param: $kind),+>(
                $($arg: $type,)* src: &[u8], dest: &mut [u8]
            ) -> usize {
                $kernel::<x86::Avx2, $($param),+>($($arg,)* src, dest, 0)
            }

            assert_eq!(src.len(), dest.len());
            $(let _ = $arg;)* // Not used on targets without vectors.
            #[allow(unused_mut)]
            let mut done = 0;
            #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
            if std::arch::is_x86_feature_detected!("avx2") {
                // SAFETY: AVX2 is there, and the lengths are the same.
                done = unsafe { with_avx2::<$($param),+>($($arg,)* src, dest) };
            }
            #[cfg(any(
                all(any(target_arch = "x86", target_arch = "x86_64"), target_feature = "sse2"),
                all(target_arch = "aarch64", target_endian = "little")
            ))]
            {
                // SAFETY: all CPUs of the target have these, and the lengths are the same.
                done = unsafe { $kernel::<Baseline, $($param),+>($($arg,)* src, dest, done) };
            }
            done
        }
    };
}

run_kernel!(run_to_planes, to_planes, <const N: usize, const MODE: u8>, ());
run_kernel!(run_from_planes, from_planes, <const N: usize, const MODE: u8>, ());
run_kernel!(run_shuffle_any, shuffle_any, <const UNDO: bool>, (typesize: usize));

fn all_to_planes<const N: usize, const MODE: u8>(src: &[u8], dest: &mut [u8]) {
    let count = src.len() / N;
    let done = run_to_planes::<N, MODE>(src, dest);
    let mut last = [0u8; N];
    if done > 0 {
        last.copy_from_slice(&src[(done - 1) * N..][..N]);
    }
    let (elements, rest) = src.as_chunks::<N>();
    for (i, element) in elements.iter().enumerate().skip(done) {
        for plane in 0..N {
            dest[plane * count + i] = match MODE {
                DELTA => element[plane].wrapping_sub(last[plane]),
                _ => element[plane],
            };
        }
        last = *element;
    }
    dest[count * N..].copy_from_slice(rest);
}

fn all_from_planes<const N: usize, const MODE: u8>(src: &[u8], dest: &mut [u8]) {
    let count = src.len() / N;
    let done = run_from_planes::<N, MODE>(src, dest);
    let (elements, rest) = dest.as_chunks_mut::<N>();
    let mut last = match done {
        0 => [0u8; N],
        _ => elements[done - 1],
    };
    for (i, element) in elements.iter_mut().enumerate().skip(done) {
        for plane in 0..N {
            let byte = src[plane * count + i];
            element[plane] = match MODE {
                DELTA => byte.wrapping_add(last[plane]),
                _ => byte,
            };
        }
        last = *element;
    }
    rest.copy_from_slice(&src[count * N..]);
}

/// Write the running sums of the bytes of `src` to `dest`, from byte `start` on, up to the
/// last whole vector. Returns the first byte that is not done.
///
/// # Safety
///
/// As for [`to_planes`].
#[inline(always)]
unsafe fn running_byte_sums<V: Vector>(src: &[u8], dest: &mut [u8], start: usize) -> usize {
    debug_assert_eq!(src.len(), dest.len());
    let width = 16 * V::LANES;
    let mut last = V::zero();
    if start > 0 {
        last = V::load_lanes([dest[start - 1]; 16].as_ptr(), 0);
    }
    let mut pos = start;
    while pos + width <= src.len() {
        let mut x = [V::load(src.as_ptr().add(pos))];
        last = running_sums(&mut x, last);
        x[0].store(dest.as_mut_ptr().add(pos));
        pos += width;
    }
    pos
}

/// Undo ByteDelta for one plane: write the running sums of the bytes of `src` to `dest`,
/// which has the same length.
pub(super) fn undo_byte_delta(src: &[u8], dest: &mut [u8]) {
    assert_eq!(src.len(), dest.len());
    #[allow(unused_mut)]
    let mut done = 0;
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: AVX2 is there, and the lengths are the same.
        done = unsafe { x86::undo_byte_delta_avx2(src, dest) };
    }
    #[cfg(any(
        all(
            any(target_arch = "x86", target_arch = "x86_64"),
            target_feature = "sse2"
        ),
        all(target_arch = "aarch64", target_endian = "little")
    ))]
    {
        // SAFETY: all CPUs of the target have these, and the lengths are the same.
        done = unsafe { running_byte_sums::<Baseline>(src, dest, done) };
    }
    let mut previous = dest[..done].last().copied().unwrap_or(0);
    for (input, output) in src[done..].iter().zip(&mut dest[done..]) {
        previous = previous.wrapping_add(*input);
        *output = previous;
    }
}

/// Shuffle, for `typesize > 0` and slices of the same length.
pub(super) fn shuffle(typesize: usize, src: &[u8], dest: &mut [u8]) {
    match typesize {
        1 => dest.copy_from_slice(src),
        2 => all_to_planes::<2, PLAIN>(src, dest),
        4 => all_to_planes::<4, PLAIN>(src, dest),
        8 => all_to_planes::<8, PLAIN>(src, dest),
        _ => {
            let count = src.len() / typesize;
            let done = run_shuffle_any::<false>(typesize, src, dest);
            for (i, element) in src.chunks_exact(typesize).enumerate().skip(done) {
                for (plane, byte) in element.iter().enumerate() {
                    dest[plane * count + i] = *byte;
                }
            }
            dest[count * typesize..].copy_from_slice(&src[count * typesize..]);
        }
    }
}

/// The inverse of [`shuffle`].
pub(super) fn unshuffle(typesize: usize, src: &[u8], dest: &mut [u8]) {
    match typesize {
        1 => dest.copy_from_slice(src),
        2 => all_from_planes::<2, PLAIN>(src, dest),
        4 => all_from_planes::<4, PLAIN>(src, dest),
        8 => all_from_planes::<8, PLAIN>(src, dest),
        _ => {
            let count = src.len() / typesize;
            let done = run_shuffle_any::<true>(typesize, src, dest);
            for (i, element) in dest.chunks_exact_mut(typesize).enumerate().skip(done) {
                for (plane, byte) in element.iter_mut().enumerate() {
                    *byte = src[plane * count + i];
                }
            }
            dest[count * typesize..].copy_from_slice(&src[count * typesize..]);
        }
    }
}

/// Shuffle and ByteDelta in one pass. Returns `false` for sizes without such a pass.
pub(super) fn shuffle_bytedelta(typesize: usize, src: &[u8], dest: &mut [u8]) -> bool {
    match typesize {
        2 => all_to_planes::<2, DELTA>(src, dest),
        4 => all_to_planes::<4, DELTA>(src, dest),
        8 => all_to_planes::<8, DELTA>(src, dest),
        _ => return false,
    }
    true
}

/// The inverse of [`shuffle_bytedelta`].
pub(super) fn unshuffle_bytedelta(typesize: usize, src: &[u8], dest: &mut [u8]) -> bool {
    match typesize {
        2 => all_from_planes::<2, DELTA>(src, dest),
        4 => all_from_planes::<4, DELTA>(src, dest),
        8 => all_from_planes::<8, DELTA>(src, dest),
        _ => return false,
    }
    true
}

fn all_same(bytes: &[u8]) -> bool {
    let first = bytes[0];
    let (chunks, rest) = bytes.as_chunks::<64>();
    let same = |chunk: &[u8; 64]| chunk.iter().fold(0, |diff, byte| diff | (byte ^ first)) == 0;
    chunks.iter().all(same) && rest.iter().all(|byte| *byte == first)
}

/// Split a plane of bytes into eight rows with one bit of every byte. Both have the same
/// length, a multiple of 8.
pub(super) fn plane_to_bitrows(plane: &[u8], rows: &mut [u8]) {
    let nrow = plane.len() / 8;
    // High bytes are often the same in the whole plane. Planes that change somewhere in the
    // middle are not worth the search.
    if let Some((&first, rest)) = plane.split_first() {
        if plane[plane.len() / 2] == first && rest.last() == Some(&first) && all_same(plane) {
            for (row, bits) in rows.chunks_exact_mut(nrow).enumerate() {
                bits.fill(if first >> row & 1 == 1 { 0xFF } else { 0 });
            }
            return;
        }
    }
    let done = run_to_planes::<8, BITS>(plane, rows);
    for (i, bytes) in plane.as_chunks::<8>().0.iter().enumerate().skip(done) {
        let bits = trans_bit_8x8(u64::from_le_bytes(*bytes)).to_le_bytes();
        for (row, byte) in bits.into_iter().enumerate() {
            rows[row * nrow + i] = byte;
        }
    }
}

/// The inverse of [`plane_to_bitrows`].
pub(super) fn bitrows_to_plane(rows: &[u8], plane: &mut [u8]) {
    let nrow = rows.len() / 8;
    let done = run_from_planes::<8, BITS>(rows, plane);
    for (i, bytes) in plane
        .as_chunks_mut::<8>()
        .0
        .iter_mut()
        .enumerate()
        .skip(done)
    {
        let bits = std::array::from_fn(|row| rows[row * nrow + i]);
        *bytes = trans_bit_8x8(u64::from_le_bytes(bits)).to_le_bytes();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bytes with zeros in the second half of most elements of 8 bytes.
    fn test_data(len: usize) -> Vec<u8> {
        (0..len as u32)
            .map(|i| match i {
                _ if i / 1024 % 2 == 1 && i % 8 >= 4 => 0,
                _ => (i.wrapping_mul(2_654_435_761) >> 24) as u8,
            })
            .collect()
    }

    fn counts() -> impl Iterator<Item = usize> {
        let max = if cfg!(miri) { 40 } else { 400 };
        (0..max).step_by(if cfg!(miri) { 13 } else { 1 })
    }

    /// Planes made one byte at a time.
    fn plain_planes<const N: usize, const MODE: u8>(src: &[u8]) -> Vec<u8> {
        let count = src.len() / N;
        let mut planes = src.to_vec();
        for (i, element) in src.as_chunks::<N>().0.iter().enumerate() {
            for plane in 0..N {
                planes[plane * count + i] = match MODE {
                    DELTA if i > 0 => element[plane].wrapping_sub(src[(i - 1) * N + plane]),
                    BITS => (0..8).fold(0, |byte, k| byte | (element[k] >> plane & 1) << k),
                    _ => element[plane],
                };
            }
        }
        planes
    }

    /// Check that a kernel does all whole tiles from `start` on, right, and nothing else.
    fn check_planes<V: Vector, const N: usize, const MODE: u8>() {
        let data = test_data(400 * N + 3);
        for count in counts() {
            let len = count * N;
            let src = &data[count % 3..][..len];
            let planes = plain_planes::<N, MODE>(src);
            for start in [0, 5, 32] {
                let start = start.min(count);
                let tile = 16 * V::LANES;
                let end = start + (count - start) / tile * tile;

                let mut dest = vec![0xA5; len];
                // SAFETY: the callers check the CPU, and the lengths are the same.
                let done = unsafe { to_planes::<V, N, MODE>(src, &mut dest, start) };
                assert_eq!(done, end);
                for (i, &byte) in dest.iter().enumerate() {
                    let is_done = (start..end).contains(&(i % count));
                    assert_eq!(byte, if is_done { planes[i] } else { 0xA5 });
                }

                let mut dest = src.to_vec();
                dest[start * N..].fill(0xA5);
                // SAFETY: as above.
                let done = unsafe { from_planes::<V, N, MODE>(&planes, &mut dest, start) };
                assert_eq!(done, end);
                assert!(dest[..end * N] == src[..end * N]);
                assert!(dest[end * N..].iter().all(|&byte| byte == 0xA5));
            }
        }
    }

    fn check_any_size<V: Vector>(typesize: usize) {
        let data = test_data(100 * typesize);
        for count in [0, 15, 16, 17, 20, 31, 32, 33, 38, 65, 100] {
            for tail in [0, typesize - 1] {
                let Some(src) = data.get(..count * typesize + tail) else {
                    continue;
                };
                let mut planes = vec![0xA5; src.len()];
                for (i, byte) in src[..count * typesize].iter().enumerate() {
                    planes[i % typesize * count + i / typesize] = *byte;
                }
                let mut dest = vec![0xA5; src.len()];
                // SAFETY: the callers check the CPU, and the lengths are the same.
                let done = unsafe { shuffle_any::<V, false>(typesize, src, &mut dest, 0) };
                // A few elements smaller than 16 bytes can be left at the end.
                assert!(done + 16 * V::LANES + 16 / typesize > count);
                for (i, &byte) in dest.iter().enumerate() {
                    let is_done = i < count * typesize && i % count < done;
                    assert_eq!(byte, if is_done { planes[i] } else { 0xA5 });
                }
                let mut dest = vec![0xA5; src.len()];
                // SAFETY: as above.
                let undone = unsafe { shuffle_any::<V, true>(typesize, &planes, &mut dest, 0) };
                assert_eq!(undone, done);
                assert!(dest[..done * typesize] == src[..done * typesize]);
                // Elements after the tiles can be written, but no bytes after all elements.
                assert!(dest[count * typesize..].iter().all(|&byte| byte == 0xA5));
            }
        }
    }

    fn check_kernels<V: Vector>() {
        check_planes::<V, 2, PLAIN>();
        check_planes::<V, 4, PLAIN>();
        check_planes::<V, 8, PLAIN>();
        check_planes::<V, 2, DELTA>();
        check_planes::<V, 4, DELTA>();
        check_planes::<V, 8, DELTA>();
        check_planes::<V, 8, BITS>();
        let sizes: Vec<usize> = if cfg!(miri) {
            vec![3, 12, 21]
        } else {
            (1..=70).chain([127, 128, 255, 256, 300]).collect()
        };
        for typesize in sizes {
            check_any_size::<V>(typesize);
        }

        let data = test_data(500);
        for len in counts() {
            let src = &data[..len];
            for start in [0, 7] {
                let start = start.min(len);
                let mut sums = src.to_vec();
                for i in 1..len {
                    sums[i] = sums[i].wrapping_add(sums[i - 1]);
                }
                let mut dest = sums.clone();
                dest[start..].fill(0);
                // SAFETY: the callers check the CPU, and the lengths are the same.
                let done = unsafe { running_byte_sums::<V>(src, &mut dest, start) };
                assert!(done + 16 * V::LANES > len);
                assert!(dest[..done] == sums[..done]);
            }
        }
    }

    #[test]
    #[cfg(any(
        all(
            any(target_arch = "x86", target_arch = "x86_64"),
            target_feature = "sse2"
        ),
        all(target_arch = "aarch64", target_endian = "little")
    ))]
    fn test_kernels_for_every_cpu_of_the_target() {
        check_kernels::<Baseline>();
    }

    #[test]
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn test_kernels_for_avx2() {
        if std::arch::is_x86_feature_detected!("avx2") {
            check_kernels::<x86::Avx2>();
        }
    }
}
