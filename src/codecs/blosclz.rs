//! BloscLZ — a fast LZ-family codec tuned for binary and numerical data.
//!
//! BloscLZ is derived from FastLZ and is Blosc's default in-house codec.
//! It targets very high (de)compression bandwidth on the small block sizes
//! that Blosc uses, accepting a modest compression ratio in exchange.
//! This is a port of BloscLZ 2.7.2 and gives the same bytes as the C code.
//!
//! A stream is a series of tokens. The high 3 bits of the first byte tell the kind:
//!
//! - `0`: a run of 1 to 32 literals; the low 5 bits are the length minus one.
//! - `1..=6`: a match of 3 to 8 bytes. The low 5 bits and the next byte are the
//!   distance minus one.
//! - `7`: a longer match. Extension bytes with the rest of the length stand before
//!   the low byte of the distance; each 255 says that another one follows.
//!
//! If all 13 bits of the distance are set, 2 more bytes with a longer distance follow.
//! The first token is always a literal run, with a marker in bit 5.
//!
//! Blizz uses a variant with shorter codes for long runs, here with `EXTENDED` set:
//!
//! - `0` and `1`: a run of 1 to 63 literals. The value 64 means a longer run, and 1 or 3
//!   bytes with the rest of the length follow (see [`emit_literals`]).
//! - `7`: a match of 9 to 264 bytes, with one extension byte.
//! - `3`: a match from 265 bytes on. Extension words of 16 bits follow; each 65535 says that
//!   another one follows. Other matches have at least 6 bytes, so that this code is free.
//!
//! The marker in the first token is in bit 6, and a stream cannot end with a match.
//!
//! The encoder first compresses a small part of the data without writing anything (see
//! [`probe_ratio`]), and gives up if that part does not get smaller.
//!
//! The encoder and the decoder are each compiled a second time for AVX2. That changes the
//! speed only: the results never depend on the CPU.

/// Longest literal run of one token.
const MAX_COPY: usize = 32;
/// First control byte that does not mean literals, for the extended format.
const EXTENDED_COPY: usize = 64;
/// Shortest distance that needs the long form of a match, minus one.
const MAX_DISTANCE: u32 = 8191;
/// Limit for the distance of any match.
const MAX_FARDISTANCE: u32 = 65535 + MAX_DISTANCE - 1;
/// log2 of the number of hash table entries at the highest level.
const HASH_LOG: u32 = 14;
const HASH_SIZE: usize = 1 << HASH_LOG;

/// Match lengths are counted from one byte after the first difference minus this,
/// which makes them the real length minus two.
const MATCH_SHIFT: usize = 3;
/// Shortest match that is used, as such a length. It means the 6 bytes that get hashed.
const MIN_MATCH_LEN: usize = 4;
/// The bytes of a word that get hashed and must be equal in a match.
const PREFIX6_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;

/// Parts of the data that the probe looks at.
pub(super) const PROBE_HEAD: usize = 2048;
pub(super) const PROBE_TAIL: usize = 1024;
/// The table of the probe is kept small, so that clearing it is cheap.
const PROBE_HASH_LOG: u32 = 11;

/// What depends on the compression level.
struct Level {
    /// log2 of the number of hash table entries.
    hash_log: u32,
    /// The more positions without a match, the larger the steps. A higher value delays that.
    skip_shift: u32,
    /// Let the steps grow exponentially up to this one, or slowly without a limit if it is 0.
    max_step: usize,
    /// Give up if the probe finds a lower compression ratio.
    min_ratio: f64,
}

const fn level(hash_log: u32, skip_shift: u32, max_step: usize, min_ratio: f64) -> Level {
    Level {
        hash_log,
        skip_shift,
        max_step,
        min_ratio,
    }
}

/// For the levels from 1 on.
static LEVELS: [Level; 9] = [
    level(11, 4, 256, 1.3),
    level(11, 5, 256, 1.25),
    level(11, 5, 128, 1.2),
    level(11, 6, 0, 1.2),
    level(12, 6, 0, 1.2),
    level(13, 6, 0, 1.2),
    level(13, 6, 0, 1.15),
    level(13, 6, 0, 1.1),
    // There is no probe at this level.
    level(HASH_LOG, 6, 0, 1.0),
];

/// The hash table of the encoder.
///
/// Using one again for many independent blocks avoids clearing it for each of them. The
/// compressed bytes never depend on what it was used for before.
pub struct HashState {
    /// Entries below this are from earlier blocks. They count as position 0, like empty ones.
    base: u32,
    /// Raise `base` for the next block instead of clearing the table. This pays only for
    /// blocks that do not fail the probe, and is a guess based on the last block.
    tagged: bool,
    table: Box<[u32; HASH_SIZE]>,
}

impl HashState {
    pub fn new() -> Self {
        // Not on the stack first, and zeroed by the allocator.
        let table = vec![0; HASH_SIZE].into_boxed_slice();
        HashState {
            base: 0,
            tagged: false,
            table: table.try_into().expect("has this length"),
        }
    }

    /// Forget all entries, for a pass over `span` bytes that uses the first `1 << hash_log`
    /// entries. Returns what the pass must add to the positions that it stores.
    #[inline(always)]
    fn reset<const TAGGED: bool>(&mut self, hash_log: u32, span: usize) -> u32 {
        // The callers limit it to an `i32`.
        let span = span as u32;
        if !TAGGED {
            self.table[..1 << hash_log].fill(0);
            // The entries of this pass must look old to the next tagged one.
            self.base = self.base.max(span);
            return 0;
        }
        if self.base > u32::MAX - span {
            self.table.fill(0);
            self.base = 0;
        }
        let base = self.base;
        self.base += span;
        base
    }

    /// Give out the first half of the table as 16-bit entries, all zero.
    #[inline(always)]
    fn reset_to_u16(&mut self) -> &mut [u16; HASH_SIZE] {
        // The 16-bit pairs that stay behind mean nothing to other passes, so make the next
        // tagged one clear everything.
        self.tagged = false;
        self.base = u32::MAX;
        let half: &mut [u32; HASH_SIZE / 2] = self.table.first_chunk_mut().expect("is long enough");
        half.fill(0);
        // SAFETY: the same size in bytes, a lower alignment, and any bits are valid.
        unsafe { &mut *std::ptr::from_mut(half).cast() }
    }
}

impl Default for HashState {
    fn default() -> Self {
        Self::new()
    }
}

/// The position that a hash table entry stands for.
#[inline(always)]
fn entry_position<const TAGGED: bool>(entry: u32, base: u32) -> usize {
    if TAGGED {
        // No branch, as it would be hard to predict.
        let valid = u32::from(entry >= base).wrapping_neg();
        (entry.wrapping_sub(base) & valid) as usize
    } else {
        entry as usize
    }
}

/// Load the 8 bytes at `pos`, the first one into the lowest bits.
///
/// # Safety
///
/// `pos + 8 <= data.len()`.
#[inline(always)]
unsafe fn read_u64(data: &[u8], pos: usize) -> u64 {
    debug_assert!(pos + 8 <= data.len());
    // SAFETY: as the caller promises.
    u64::from_le(unsafe { data.as_ptr().add(pos).cast::<u64>().read_unaligned() })
}

/// Hash the first 6 bytes of a word to `hash_log` bits.
#[inline(always)]
fn hash6(word: u64, hash_log: u32) -> usize {
    let hash = (word & PREFIX6_MASK).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - hash_log);
    // Changes nothing, but shows the compiler that the index is good.
    hash as usize & (HASH_SIZE - 1)
}

/// What the encoder and the decoder do differently for some CPUs. The results are the same.
trait Simd: Copy {
    /// [`match_end`] for long matches. It is not inlined, to leave the registers to the
    /// caller.
    ///
    /// # Safety
    ///
    /// `refp <= ip <= bound <= data.len()`.
    unsafe fn match_end_long(self, data: &[u8], ip: usize, bound: usize, refp: usize) -> usize;

    /// A set of bits, one per byte. The lowest one that is set is the first byte that differs.
    fn differences(self, a: &[u8; 32], b: &[u8; 32]) -> u32;

    /// The bytes of `src` at `indexes`, which are below 16.
    fn pick(self, src: [u8; 16], indexes: &[u8; 16]) -> [u8; 16];
}

/// For any CPU that the crate was compiled for.
#[derive(Clone, Copy)]
struct Baseline;

impl Simd for Baseline {
    #[inline(never)]
    unsafe fn match_end_long(self, data: &[u8], ip: usize, bound: usize, refp: usize) -> usize {
        // SAFETY: as the caller promises.
        unsafe { match_end_long_impl(self, data, ip, bound, refp) }
    }

    #[cfg(target_arch = "x86_64")]
    #[inline(always)]
    fn differences(self, a: &[u8; 32], b: &[u8; 32]) -> u32 {
        use std::arch::x86_64::*;
        // SAFETY: SSE2 is there on every x86-64 CPU. Both halves are 16 bytes.
        unsafe {
            let (a, b) = (a.as_ptr().cast::<__m128i>(), b.as_ptr().cast::<__m128i>());
            let low = _mm_cmpeq_epi8(_mm_loadu_si128(a), _mm_loadu_si128(b));
            let high = _mm_cmpeq_epi8(_mm_loadu_si128(a.add(1)), _mm_loadu_si128(b.add(1)));
            !(_mm_movemask_epi8(low) as u32 | (_mm_movemask_epi8(high) as u32) << 16)
        }
    }

    #[cfg(not(target_arch = "x86_64"))]
    #[inline(always)]
    fn differences(self, a: &[u8; 32], b: &[u8; 32]) -> u32 {
        for (i, (a, b)) in a.chunks_exact(8).zip(b.chunks_exact(8)).enumerate() {
            let word = |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().expect("8 bytes"));
            let diff = word(a) ^ word(b);
            if diff != 0 {
                return 1 << (i * 8 + first_difference(diff));
            }
        }
        0
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    #[inline(always)]
    fn pick(self, src: [u8; 16], indexes: &[u8; 16]) -> [u8; 16] {
        use std::arch::aarch64::*;
        let mut out = [0; 16];
        // SAFETY: NEON is there at compile time. The pointers are to arrays of 16 bytes.
        unsafe {
            let src = vld1q_u8(src.as_ptr());
            let indexes = vld1q_u8(indexes.as_ptr());
            vst1q_u8(out.as_mut_ptr(), vqtbl1q_u8(src, indexes));
        }
        out
    }

    #[cfg(not(all(target_arch = "aarch64", target_feature = "neon")))]
    #[inline(always)]
    fn pick(self, src: [u8; 16], indexes: &[u8; 16]) -> [u8; 16] {
        indexes.map(|i| src[usize::from(i & 15)])
    }
}

/// Exists only if the CPU has AVX2, so all code that gets one may use that.
#[cfg(target_arch = "x86_64")]
#[derive(Clone, Copy)]
struct Avx2(());

#[cfg(target_arch = "x86_64")]
impl Avx2 {
    #[inline]
    fn detect() -> Option<Self> {
        use std::arch::is_x86_feature_detected as has;
        has!("avx2").then_some(Avx2(()))
    }
}

#[cfg(target_arch = "x86_64")]
impl Simd for Avx2 {
    #[inline(always)]
    unsafe fn match_end_long(self, data: &[u8], ip: usize, bound: usize, refp: usize) -> usize {
        #[target_feature(enable = "avx2")]
        #[inline(never)]
        unsafe fn with_avx2(
            simd: Avx2,
            data: &[u8],
            ip: usize,
            bound: usize,
            refp: usize,
        ) -> usize {
            // SAFETY: as the caller promises.
            unsafe { match_end_long_impl(simd, data, ip, bound, refp) }
        }
        // SAFETY: the CPU has the features. The rest is as the caller promises.
        unsafe { with_avx2(self, data, ip, bound, refp) }
    }

    #[inline(always)]
    fn differences(self, a: &[u8; 32], b: &[u8; 32]) -> u32 {
        use std::arch::x86_64::*;
        // SAFETY: the CPU has AVX2. The pointers are to arrays of 32 bytes.
        unsafe {
            let a = _mm256_loadu_si256(a.as_ptr().cast());
            let b = _mm256_loadu_si256(b.as_ptr().cast());
            !_mm256_movemask_epi8(_mm256_cmpeq_epi8(a, b)) as u32
        }
    }

    #[inline(always)]
    fn pick(self, src: [u8; 16], indexes: &[u8; 16]) -> [u8; 16] {
        use std::arch::x86_64::*;
        let mut out = [0; 16];
        // SAFETY: every CPU with AVX2 has SSSE3. The pointers are to arrays of 16 bytes.
        unsafe {
            let src = _mm_loadu_si128(src.as_ptr().cast());
            let indexes = _mm_loadu_si128(indexes.as_ptr().cast());
            _mm_storeu_si128(out.as_mut_ptr().cast(), _mm_shuffle_epi8(src, indexes));
        }
        out
    }
}

/// Compare the data at `ip` with the data at the earlier position `refp`. Returns the
/// position after the first different byte, but at most `bound`.
///
/// # Safety
///
/// `refp <= ip <= bound <= data.len()`.
#[inline(always)]
unsafe fn match_end(simd: impl Simd, data: &[u8], ip: usize, bound: usize, refp: usize) -> usize {
    debug_assert!(refp <= ip && ip <= bound && bound <= data.len());
    // Most matches are short.
    if bound - ip >= 8 {
        // SAFETY: both words end at `bound` or before.
        let diff = unsafe { read_u64(data, ip) ^ read_u64(data, refp) };
        if diff != 0 {
            return ip + first_difference(diff) + 1;
        }
    }
    // SAFETY: as the caller promises.
    unsafe { simd.match_end_long(data, ip, bound, refp) }
}

/// Index of the first byte that is not zero.
#[inline(always)]
fn first_difference(diff: u64) -> usize {
    (diff.trailing_zeros() / 8) as usize
}

/// The code of [`Simd::match_end_long`].
///
/// # Safety
///
/// `refp <= ip <= bound <= data.len()`.
#[inline(always)]
unsafe fn match_end_long_impl(
    simd: impl Simd,
    data: &[u8],
    mut ip: usize,
    bound: usize,
    mut refp: usize,
) -> usize {
    debug_assert!(refp <= ip && ip <= bound && bound <= data.len());
    // SAFETY of all reads: they end at `bound` or before, and those from `refp` end earlier.
    while bound - ip >= 32 {
        let mask = unsafe {
            let base = data.as_ptr();
            simd.differences(&*base.add(ip).cast(), &*base.add(refp).cast())
        };
        if mask != 0 {
            return ip + mask.trailing_zeros() as usize + 1;
        }
        ip += 32;
        refp += 32;
    }
    while bound - ip >= 8 {
        let diff = unsafe { read_u64(data, ip) ^ read_u64(data, refp) };
        if diff != 0 {
            return ip + first_difference(diff) + 1;
        }
        ip += 8;
        refp += 8;
    }
    while ip < bound {
        ip += 1;
        if data[ip - 1] != data[refp] {
            break;
        }
        refp += 1;
    }
    ip
}

/// Position after the match of `anchor` with `refp`, by the rule of [`match_end`]. `diff` is
/// the difference of the words there, which must be 0 in the first 6 bytes.
///
/// # Safety
///
/// `refp < anchor` and `anchor + 8 <= bound <= data.len()`.
#[inline(always)]
unsafe fn extend_match(
    simd: impl Simd,
    data: &[u8],
    anchor: usize,
    bound: usize,
    refp: usize,
    diff: u64,
) -> usize {
    if diff != 0 {
        anchor + first_difference(diff) + 1
    } else {
        // SAFETY: as the caller promises.
        unsafe { match_end(simd, data, anchor + 8, bound, refp + 8) }
    }
}

/// Compress `data` without output, and return the ratio that this would give. It stops
/// early if the data turns out to be compressible.
///
/// `table` must have been reset for this pass, which gave `base`.
#[inline(always)]
fn probe_ratio<const TAGGED: bool>(
    simd: impl Simd,
    data: &[u8],
    table: &mut [u32; HASH_SIZE],
    hash_log: u32,
    base: u32,
) -> f64 {
    if data.len() < 16 {
        return 0.0;
    }
    let data = &data[..data.len().min(1 << hash_log)];
    let bound = data.len() - 1;
    let ip_limit = data.len() - 12;
    let mut ip = 4;
    let mut lit_start = 0;
    let mut out_len = 0;

    while ip < ip_limit {
        let anchor = ip;
        // Unless a match is found.
        ip = anchor + 1;

        // SAFETY: `anchor < ip_limit`.
        let word = unsafe { read_u64(data, anchor) };
        let entry = &mut table[hash6(word, hash_log)];
        let refp = entry_position::<TAGGED>(*entry, base);
        *entry = anchor as u32 + base;
        let distance = anchor.wrapping_sub(refp);
        if distance == 0 || distance >= MAX_FARDISTANCE as usize {
            continue;
        }
        // SAFETY: `refp < anchor`, as a wrapped distance would have been too large.
        let diff = word ^ unsafe { read_u64(data, refp) };
        if diff & PREFIX6_MASK != 0 {
            continue;
        }

        // SAFETY: `refp < anchor < ip_limit`.
        let end = unsafe { extend_match(simd, data, anchor, bound, refp, diff) } - MATCH_SHIFT;
        let len = end - anchor;
        if len < MIN_MATCH_LEN {
            continue;
        }

        let literals = anchor - lit_start;
        out_len += literals + literals.div_ceil(MAX_COPY);
        if len >= 7 {
            out_len += (len - 7) / 255 + 1;
        }
        out_len += if distance <= MAX_DISTANCE as usize {
            2
        } else {
            4
        };

        if end + 8 <= data.len() {
            // SAFETY: just checked.
            let word = unsafe { read_u64(data, end) };
            table[hash6(word, hash_log)] = end as u32 + base;
        }
        ip = end + 2;
        lit_start = ip;
        // Clearly better than what any level asks for.
        if ip >= 256 && ip * 5 >= (out_len + 1) * 8 {
            break;
        }
    }

    // One more control byte, even if the last group of literals is full.
    let literals = ip - lit_start;
    out_len += literals + literals / MAX_COPY + 1;
    ip as f64 / out_len as f64
}

/// Append bytes to `out` at `*op`. Returns `None` if there is no room for them.
#[inline(always)]
fn emit<const N: usize>(out: &mut [u8], op: &mut usize, bytes: [u8; N]) -> Option<()> {
    *out.get_mut(*op..)?.first_chunk_mut()? = bytes;
    *op += N;
    Some(())
}

/// Append literals. Returns `None` if there is no room for them.
#[inline(always)]
fn emit_literals<const EXTENDED: bool>(
    out: &mut [u8],
    op: &mut usize,
    mut literals: &[u8],
) -> Option<()> {
    if EXTENDED {
        while literals.len() >= EXTENDED_COPY {
            let len = literals.len().min(EXTENDED_COPY + 255 + 65535);
            let (run, rest) = literals.split_at(len);
            literals = rest;
            let extra = len - EXTENDED_COPY;
            let control = EXTENDED_COPY as u8 - 1;
            if extra < 255 {
                emit(out, op, [control, extra as u8])?;
            } else {
                let [low, high] = ((extra - 255) as u16).to_le_bytes();
                emit(out, op, [control, 255, low, high])?;
            }
            out.get_mut(*op..*op + len)?.copy_from_slice(run);
            *op += len;
        }
        if !literals.is_empty() {
            let dest = out.get_mut(*op..*op + literals.len() + 1)?;
            dest[0] = literals.len() as u8 - 1;
            dest[1..].copy_from_slice(literals);
            *op += literals.len() + 1;
        }
        return Some(());
    }
    let (runs, rest) = literals.as_chunks::<MAX_COPY>();
    for run in runs {
        let dest = out.get_mut(*op..*op + MAX_COPY + 1)?;
        dest[0] = MAX_COPY as u8 - 1;
        dest[1..].copy_from_slice(run);
        *op += MAX_COPY + 1;
    }
    if !rest.is_empty() {
        let dest = out.get_mut(*op..*op + rest.len() + 1)?;
        dest[0] = rest.len() as u8 - 1;
        dest[1..].copy_from_slice(rest);
        *op += rest.len() + 1;
    }
    Some(())
}

/// Append a match. `len` is the length minus two, `distance` the distance minus one.
/// Returns `None` if there is no room for it.
#[inline(always)]
fn emit_match<const EXTENDED: bool>(
    out: &mut [u8],
    op: &mut usize,
    len: usize,
    distance: u32,
) -> Option<()> {
    let is_far = distance >= MAX_DISTANCE;
    let distance_high = if is_far { 31 } else { (distance >> 8) as u8 };
    let far = distance.wrapping_sub(MAX_DISTANCE);
    if len < 7 {
        let first = ((len as u8) << 5) + distance_high;
        return if is_far {
            emit(out, op, [first, 255, (far >> 8) as u8, far as u8])
        } else {
            emit(out, op, [first, distance as u8])
        };
    }
    let mut rest = len - 7;
    if EXTENDED && rest >= 256 {
        emit(out, op, [(3 << 5) + distance_high])?;
        rest -= 256;
        loop {
            let step = rest.min(65535);
            emit(out, op, (step as u16).to_le_bytes())?;
            rest -= step;
            if step != 65535 {
                break;
            }
        }
        return if is_far {
            emit(out, op, [255, (far >> 8) as u8, far as u8])
        } else {
            emit(out, op, [distance as u8])
        };
    }
    emit(out, op, [(7 << 5) + distance_high])?;
    while !EXTENDED && rest >= 255 {
        emit(out, op, [255])?;
        rest -= 255;
    }
    if is_far {
        emit(out, op, [rest as u8, 255, (far >> 8) as u8, far as u8])
    } else {
        emit(out, op, [rest as u8, distance as u8])
    }
}

/// How the main pass of the encoder looks up earlier positions.
trait Table {
    /// Store `pos` at `hash`. Returns the distance from `pos` to the position that was there
    /// before, or `None` if it is not usable. A distance is never larger than `pos`.
    ///
    /// # Safety
    ///
    /// `pos` must not be smaller than in any call before.
    unsafe fn replace(&mut self, hash: usize, pos: usize) -> Option<u32>;
}

struct Table32<'a, const TAGGED: bool> {
    entries: &'a mut [u32; HASH_SIZE],
    base: u32,
}

impl<const TAGGED: bool> Table for Table32<'_, TAGGED> {
    #[inline(always)]
    unsafe fn replace(&mut self, hash: usize, pos: usize) -> Option<u32> {
        let entry = &mut self.entries[hash];
        let refp = entry_position::<TAGGED>(*entry, self.base);
        *entry = pos as u32 + self.base;
        let distance = pos.wrapping_sub(refp);
        // A position after `pos` would give a wrapped, large distance.
        (distance != 0 && distance < MAX_FARDISTANCE as usize).then_some(distance as u32)
    }
}

/// Entries are the low 16 bits of positions, so distances above 65535 come out too small.
/// That does no harm, as the data is compared anyway.
struct Table16<'a> {
    entries: &'a mut [u16; HASH_SIZE],
}

impl Table for Table16<'_> {
    #[inline(always)]
    unsafe fn replace(&mut self, hash: usize, pos: usize) -> Option<u32> {
        let entry = &mut self.entries[hash];
        let distance = (pos as u32).wrapping_sub((*entry).into()) & 0xffff;
        *entry = pos as u16;
        // Only positions up to `pos` were stored. A check of this would slow down level 9.
        debug_assert!(distance as usize <= pos);
        (distance != 0).then_some(distance)
    }
}

/// The main pass of the encoder. Returns the length of the output, or `None` if there is
/// no room for it. `input` has at least 16 bytes, and `table` is empty.
#[inline(always)]
fn encode<const EXTENDED: bool>(
    simd: impl Simd,
    level: &Level,
    input: &[u8],
    out: &mut [u8],
    mut table: impl Table,
) -> Option<usize> {
    let hash_log = level.hash_log;
    let bound = input.len() - 1;
    let ip_limit = input.len() - 12;
    let mut ip = 4;
    let mut op = 0;
    let mut lit_start = 0;

    'matches: while ip < ip_limit {
        // Find the next match: its start, its length minus two and its distance minus one.
        let (anchor, len, distance) = 'found: {
            // Right after a match, first try the position after the last one that had the
            // same data as `ip - 1`.
            if lit_start > 0 {
                let anchor = ip;
                // SAFETY: `anchor < ip_limit`, and there was a match before it.
                let (word, previous) =
                    unsafe { (read_u64(input, anchor), read_u64(input, anchor - 1)) };
                // The same distance as from `anchor` to the position after it.
                // SAFETY: positions before the end of the match were stored so far.
                let mut preferred = unsafe { table.replace(hash6(previous, hash_log), anchor - 1) };
                if let Some(distance) = preferred {
                    // SAFETY: the distance is not larger than `anchor - 1`.
                    if unsafe { read_u64(input, anchor - distance as usize) } != word {
                        preferred = None;
                    }
                }
                // SAFETY: now `anchor - 1` is the last one.
                let candidate = unsafe { table.replace(hash6(word, hash_log), anchor) };
                if let Some(distance) = preferred.or(candidate) {
                    let refp = anchor - distance as usize;
                    // SAFETY: `refp < anchor < ip_limit`.
                    let diff = word ^ unsafe { read_u64(input, refp) };
                    if diff & PREFIX6_MASK == 0 {
                        // SAFETY: `anchor < ip_limit`, 12 bytes before the end.
                        let tail =
                            unsafe { read_u64(input, anchor + 4) ^ read_u64(input, refp + 4) };
                        let end = if tail != 0 {
                            anchor + 4 + first_difference(tail) + 1
                        } else {
                            // SAFETY: `refp < anchor < ip_limit`, 12 bytes before the end.
                            unsafe { match_end(simd, input, anchor + 12, bound, refp + 12) }
                        };
                        let len = end - MATCH_SHIFT - anchor;
                        // A short match at a long distance saves nothing.
                        if len >= MIN_MATCH_LEN && !(len <= 5 && distance > MAX_DISTANCE) {
                            break 'found (anchor, len, distance - 1);
                        }
                    }
                }
                ip = anchor + 1;
            }

            let mut misses = 1usize << level.skip_shift;
            // The first 4 bytes are always literals.
            let back_limit = if lit_start > 0 { lit_start } else { 4 };
            loop {
                if ip >= ip_limit {
                    break 'matches;
                }
                let anchor = ip;
                // SAFETY: `anchor < ip_limit`.
                let word = unsafe { read_u64(input, anchor) };
                // SAFETY: `ip` only grows.
                let distance = unsafe { table.replace(hash6(word, hash_log), anchor) };
                if let Some(distance) = distance {
                    let mut refp = anchor - distance as usize;
                    // SAFETY: `refp < anchor`.
                    let diff = word ^ unsafe { read_u64(input, refp) };
                    if diff & PREFIX6_MASK == 0 {
                        // SAFETY: `refp < anchor < ip_limit`.
                        let end = unsafe { extend_match(simd, input, anchor, bound, refp, diff) }
                            - MATCH_SHIFT;
                        // A large step may have landed inside a match.
                        let mut start = anchor;
                        while start > back_limit && refp > 0 && input[start - 1] == input[refp - 1]
                        {
                            start -= 1;
                            refp -= 1;
                        }
                        let len = end - start;
                        if len >= MIN_MATCH_LEN && !(len <= 5 && distance > MAX_DISTANCE) {
                            break 'found (start, len, distance - 1);
                        }
                        ip = anchor + 1;
                        continue;
                    }
                }

                let mut step = misses >> level.skip_shift;
                if level.max_step == 0 {
                    misses += 1;
                } else if step >= level.max_step {
                    step = level.max_step;
                } else {
                    misses += step;
                }
                ip = anchor + step;
            }
        };

        if anchor > lit_start {
            let literals = &input[lit_start..anchor];
            let source = input[lit_start..].first_chunk::<32>();
            let dest = out
                .get_mut(op..)
                .and_then(|out| out.first_chunk_mut::<33>());
            match (source, dest) {
                // Always copying 32 bytes is faster. What follows overwrites the excess.
                (Some(source), Some(dest)) if literals.len() < 32 => {
                    dest[0] = literals.len() as u8 - 1;
                    dest[1..].copy_from_slice(source);
                    op += literals.len() + 1;
                }
                _ => emit_literals::<EXTENDED>(out, &mut op, literals)?,
            }
        }
        emit_match::<EXTENDED>(out, &mut op, len, distance)?;

        ip = anchor + len + 2;
        lit_start = ip;
    }

    emit_literals::<EXTENDED>(out, &mut op, &input[lit_start..])?;
    out[0] |= if EXTENDED { EXTENDED_COPY } else { MAX_COPY } as u8;
    Some(op)
}

/// Whether the data looks compressible enough for this level.
#[inline(always)]
fn probe<const TAGGED: bool>(
    simd: impl Simd,
    level: &Level,
    input: &[u8],
    state: &mut HashState,
) -> bool {
    let mut ratio_of = |part: &[u8]| {
        let base = state.reset::<TAGGED>(PROBE_HASH_LOG, part.len());
        probe_ratio::<TAGGED>(simd, part, &mut state.table, PROBE_HASH_LOG, base)
    };
    let mut ratio = ratio_of(&input[..input.len().min(PROBE_HEAD)]);
    if ratio < level.min_ratio && input.len() > 4096 {
        // With BITSHUFFLE, the end can be compressible even if the start is not.
        ratio = ratio.max(ratio_of(&input[input.len() - PROBE_TAIL..]));
    }
    state.tagged = ratio >= level.min_ratio;
    state.tagged
}

/// The encoder for one of the two states of [`HashState`], or for level 9 with any state.
#[inline(always)]
fn compress_impl<const TAGGED: bool, const LEVEL_9: bool, const EXTENDED: bool>(
    simd: impl Simd,
    level: &Level,
    input: &[u8],
    out: &mut [u8],
    state: &mut HashState,
) -> Option<usize> {
    if LEVEL_9 {
        // Any data that gets smaller is welcome here, so there is no probe.
        let entries = state.reset_to_u16();
        return encode::<EXTENDED>(simd, &LEVELS[8], input, out, Table16 { entries });
    }
    if !probe::<TAGGED>(simd, level, input, state) {
        return None;
    }
    let base = state.reset::<TAGGED>(level.hash_log, input.len());
    let entries = &mut *state.table;
    encode::<EXTENDED>(simd, level, input, out, Table32::<TAGGED> { entries, base })
}

/// Not inlined, as the compiler makes better code for one variant at a time.
#[inline(never)]
fn compress_baseline<const TAGGED: bool, const LEVEL_9: bool, const EXTENDED: bool>(
    level: &Level,
    input: &[u8],
    out: &mut [u8],
    state: &mut HashState,
) -> Option<usize> {
    compress_impl::<TAGGED, LEVEL_9, EXTENDED>(Baseline, level, input, out, state)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline(never)]
fn compress_avx2<const TAGGED: bool, const LEVEL_9: bool, const EXTENDED: bool>(
    simd: Avx2,
    level: &Level,
    input: &[u8],
    out: &mut [u8],
    state: &mut HashState,
) -> Option<usize> {
    compress_impl::<TAGGED, LEVEL_9, EXTENDED>(simd, level, input, out, state)
}

/// Compress `input` into `output` using the BloscLZ codec, with a new hash table.
///
/// See [`compress_with_state`], which is faster for many blocks.
pub fn compress(clevel: i32, input: &[u8], output: &mut [u8]) -> i32 {
    compress_with_state(clevel, input, output, &mut HashState::new())
}

/// Compress `input` into `output` using the BloscLZ codec.
///
/// `clevel` is the Blosc compression level from 1 to 9; higher ones count as 9. The input
/// must be at least 16 bytes and the output buffer at least 66 bytes.
///
/// Returns the number of bytes written to `output`, or `0` if the input is
/// incompressible, the output buffer is too small or the level is not above 0.
/// `output` may have been changed even then.
pub fn compress_with_state(
    clevel: i32,
    input: &[u8],
    output: &mut [u8],
    state: &mut HashState,
) -> i32 {
    compress_dispatch::<false>(clevel, input, output, state)
}

/// [`compress_with_state`] for the extended format, which only Blizz uses.
pub(super) fn compress_extended(
    clevel: i32,
    input: &[u8],
    output: &mut [u8],
    state: &mut HashState,
) -> i32 {
    compress_dispatch::<true>(clevel, input, output, state)
}

/// Whether a small sample looks compressible enough for a level from 1 to 9.
pub(super) fn probe_passes(sample: &[u8], clevel: i32, state: &mut HashState) -> bool {
    let base = state.reset::<false>(PROBE_HASH_LOG, sample.len());
    let table = &mut state.table;
    let ratio = probe_ratio::<false>(Baseline, sample, table, PROBE_HASH_LOG, base);
    ratio >= LEVELS[clevel as usize - 1].min_ratio
}

fn compress_dispatch<const EXTENDED: bool>(
    clevel: i32,
    input: &[u8],
    output: &mut [u8],
    state: &mut HashState,
) -> i32 {
    // C takes and returns `int` sizes.
    const MAX_LEN: usize = i32::MAX as usize;
    let maxout = output.len().min(MAX_LEN);
    if clevel < 1 || input.len() < 16 || input.len() > MAX_LEN || maxout < 66 {
        return 0;
    }
    let out = &mut output[..maxout];
    let level = &LEVELS[clevel.min(9) as usize - 1];
    #[cfg(target_arch = "x86_64")]
    if let Some(simd) = Avx2::detect() {
        // SAFETY: the CPU has the features.
        let len = unsafe {
            match (clevel, state.tagged) {
                (9.., _) => compress_avx2::<false, true, EXTENDED>(simd, level, input, out, state),
                (_, true) => compress_avx2::<true, false, EXTENDED>(simd, level, input, out, state),
                (_, false) => {
                    compress_avx2::<false, false, EXTENDED>(simd, level, input, out, state)
                }
            }
        };
        return len.unwrap_or(0) as i32;
    }
    let len = match (clevel, state.tagged) {
        (9.., _) => compress_baseline::<false, true, EXTENDED>(level, input, out, state),
        (_, true) => compress_baseline::<true, false, EXTENDED>(level, input, out, state),
        (_, false) => compress_baseline::<false, false, EXTENDED>(level, input, out, state),
    };
    len.unwrap_or(0) as i32
}

/// Copy `N` bytes at once, through a register if there is one of that size.
///
/// # Safety
///
/// `src` must be readable and `dest` writable for `N` bytes. They may overlap: everything is
/// read before anything is written.
#[inline(always)]
unsafe fn copy_block<const N: usize>(src: *const u8, dest: *mut u8) {
    // SAFETY: as the caller promises, and byte arrays need no alignment.
    unsafe { dest.cast::<[u8; N]>().write(src.cast::<[u8; N]>().read()) }
}

/// Row `d` has the indexes that repeat the last `d` bytes of a vector, for 32 bytes.
static REPEAT: [[[u8; 16]; 2]; 16] = {
    let mut table = [[[0; 16]; 2]; 16];
    let mut row = 1;
    while row < 16 {
        let mut i = 0;
        while i < 32 {
            table[row][i / 16][i % 16] = (16 - row + i % row) as u8;
            i += 1;
        }
        row += 1;
    }
    table
};

/// Write `N` times 16 bytes to `dest` that repeat the `distance` bytes before it, of which
/// there are less than 16. What is behind `dest` may not be initialized, so it is not read.
///
/// # Safety
///
/// `op >= distance > 0` bytes before `dest` must be readable, and `N * 16` after it writable.
#[inline(always)]
unsafe fn repeat_before<const N: usize>(
    simd: impl Simd,
    dest: *mut u8,
    op: usize,
    distance: usize,
) {
    const { assert!(N <= 2) };
    // SAFETY: as the caller promises. The loop reads only what was there or was just written.
    unsafe {
        if op >= 16 {
            let last = dest.sub(16).cast::<[u8; 16]>().read();
            for (i, indexes) in REPEAT[distance].iter().enumerate().take(N) {
                dest.add(16 * i)
                    .cast::<[u8; 16]>()
                    .write(simd.pick(last, indexes));
            }
        } else {
            for i in 0..16 * N {
                dest.add(i).write(dest.add(i).sub(distance).read());
            }
        }
    }
}

/// Copy a match of `len` bytes that starts `distance` bytes before `op`. It may overwrite
/// up to 32 bytes after the match, but nothing outside of `out`.
#[inline(always)]
fn copy_match(simd: impl Simd, out: &mut [u8], op: usize, distance: usize, len: usize) {
    assert!(distance != 0 && distance <= op && op <= out.len() && len <= out.len() - op);
    if out.len() - op < 32 {
        return copy_match_at_end(out, op, distance, len);
    }
    // SAFETY: there are `distance` bytes before `op` and at least 32 after it. Each step
    // reads only what is before the place that it writes to.
    unsafe {
        let dest = out.as_mut_ptr().add(op);
        let src = dest.sub(distance).cast_const();
        if distance >= 32 {
            copy_block::<32>(src, dest);
        } else if distance >= 16 {
            copy_block::<16>(src, dest);
            copy_block::<16>(src.add(16), dest.add(16));
        } else {
            repeat_before::<2>(simd, dest, op, distance);
        }
    }
    if len > 32 {
        copy_match_rest(out, op, distance, len);
    }
}

/// [`copy_match`] if there may be no room after the match.
#[cold]
#[inline(never)]
fn copy_match_at_end(out: &mut [u8], op: usize, distance: usize, len: usize) {
    if distance >= len {
        out.copy_within(op - distance..op - distance + len, op);
    } else {
        for i in op..op + len {
            out[i] = out[i - distance];
        }
    }
}

/// Copy all but the first 32 bytes of a match, which are there already.
#[inline(always)]
fn copy_match_rest(out: &mut [u8], op: usize, distance: usize, len: usize) {
    let end = op + len;
    let mut cur = op + 32;
    if distance == 1 {
        let value = out[op];
        out[cur..end].fill(value);
        return;
    }
    if len > 4096 && distance <= 128 {
        return copy_match_grow(out, op, op - distance, end);
    }

    // The match repeats itself after `distance` bytes, so also after a multiple of that. Take
    // the first one that lets blocks of 32 bytes not overlap. It is below `distance + 32`, so
    // it does not go back to before the source of the match.
    let repeats_in_block = distance < 32 && 32 % distance == 0;
    let distance = if distance < 32 {
        distance * 32usize.div_ceil(distance)
    } else {
        distance
    };
    assert!(cur <= end && end <= out.len() && distance <= cur);
    // SAFETY: the writes end at `end`, or after a check at `out.len()`. The reads end at the
    // place of the write or before, and start at `cur - distance >= 0`.
    unsafe {
        let base = out.as_mut_ptr();
        if repeats_in_block {
            // All blocks are the same, so there is no need to load what was just stored.
            let block = base.add(op).cast::<[u8; 32]>().read();
            while end - cur >= 32 {
                base.add(cur).cast::<[u8; 32]>().write(block);
                cur += 32;
            }
        }
        while end - cur >= 32 {
            copy_block::<32>(base.add(cur - distance), base.add(cur));
            cur += 32;
        }
        if out.len() - cur >= 32 {
            copy_block::<32>(base.add(cur - distance), base.add(cur));
        } else {
            std::ptr::copy_nonoverlapping(base.add(cur - distance), base.add(cur), end - cur);
        }
    }
}

/// Fill `cur..end` with repetitions of `start..cur`, in larger and larger steps. This does
/// not load again what was stored just before, which is slow.
#[cold]
#[inline(never)]
fn copy_match_grow(out: &mut [u8], mut cur: usize, mut start: usize, end: usize) {
    while cur < end {
        let available = (cur - start).min(end - cur);
        out.copy_within(start..start + available, cur);
        cur += available;
        // Large enough steps, and the source should stay in the cache.
        if available >= 2048 {
            start += available;
        }
    }
}

/// Read the extension bytes of a match length from `input` at `*ip`, and add them to `len`.
///
/// Returns `None` if the length gets larger than `max_len`, or if the input ends before the
/// byte that must follow.
#[inline(never)]
fn read_long_len(input: &[u8], ip: &mut usize, mut len: usize, max_len: usize) -> Option<usize> {
    loop {
        // No overflow, as `len` is checked after each step.
        if let Some([255, 255, 255, 255, 255, 255, 255, 255, _]) = input[*ip..].first_chunk() {
            len += 8 * 255;
            *ip += 8;
        } else {
            let &[code, _] = input[*ip..].first_chunk()?;
            len += usize::from(code);
            *ip += 1;
            if code != 255 {
                return (len <= max_len).then_some(len);
            }
        }
        if len > max_len {
            return None;
        }
    }
}

/// Read the length of a long match with the control byte `ctrl` in the extended format, or
/// `None` if the input ends too early or the length is above `max_len`.
#[inline(always)]
fn read_extended_len(input: &[u8], ip: &mut usize, ctrl: usize, max_len: usize) -> Option<usize> {
    if ctrl >> 5 == 7 {
        let len = 9 + usize::from(*input.get(*ip)?);
        *ip += 1;
        return Some(len);
    }
    let mut len = 9 + 256;
    loop {
        let step = u16::from_le_bytes(*input.get(*ip..)?.first_chunk()?);
        *ip += 2;
        // No overflow, as this is checked after each step.
        len += usize::from(step);
        if len > max_len {
            return None;
        }
        if step != u16::MAX {
            return Some(len);
        }
    }
}

/// Copy a run of 64 or more literals of the extended format.
fn copy_long_literals(input: &[u8], ip: &mut usize, out: &mut [u8], op: &mut usize) -> Option<()> {
    let mut extra = usize::from(*input.get(*ip)?);
    *ip += 1;
    if extra == 255 {
        extra += usize::from(u16::from_le_bytes(*input.get(*ip..)?.first_chunk()?));
        *ip += 2;
    }
    let len = EXTENDED_COPY + extra;
    let literals = input.get(*ip..*ip + len)?;
    out.get_mut(*op..*op + len)?.copy_from_slice(literals);
    *ip += len;
    *op += len;
    Some(())
}

/// Finish a stream from the token `ctrl` on, whose first byte has been read already.
/// This does not need any room after the data. Returns the length of the output.
#[inline(never)]
fn decode_tail<const EXTENDED: bool>(
    input: &[u8],
    mut ip: usize,
    out: &mut [u8],
    mut op: usize,
    mut ctrl: usize,
) -> Option<usize> {
    loop {
        if ctrl >= if EXTENDED { EXTENDED_COPY } else { MAX_COPY } {
            let mut len = (ctrl >> 5) + 2;
            if EXTENDED && ctrl & 0x60 == 0x60 {
                len = read_extended_len(input, &mut ip, ctrl, out.len() - op)?;
            } else if ctrl >> 5 == 7 {
                len = read_long_len(input, &mut ip, len, out.len() - op)?;
            } else if input.len() - ip < 2 {
                return None;
            }
            let mut distance = ((ctrl & 31) << 8) + usize::from(*input.get(ip)?);
            ip += 1;
            if distance == MAX_DISTANCE as usize {
                let far = input.get(ip..)?.first_chunk()?;
                distance += usize::from(u16::from_be_bytes(*far));
                ip += 2;
            }
            distance += 1;
            if len > out.len() - op || distance > op {
                return None;
            }
            // C ends here before the copy too. No encoder ends a stream with a match.
            let Some(&next) = input.get(ip) else {
                return (!EXTENDED).then_some(op);
            };
            ctrl = next.into();
            ip += 1;
            copy_match(Baseline, out, op, distance, len);
            op += len;
        } else if EXTENDED && ctrl == EXTENDED_COPY - 1 {
            copy_long_literals(input, &mut ip, out, &mut op)?;
            let Some(&next) = input.get(ip) else {
                return Some(op);
            };
            ctrl = next.into();
            ip += 1;
        } else {
            let len = ctrl + 1;
            let literals = input.get(ip..ip + len)?;
            out.get_mut(op..op + len)?.copy_from_slice(literals);
            op += len;
            ip += len;
            let Some(&next) = input.get(ip) else {
                return Some(op);
            };
            ctrl = next.into();
            ip += 1;
        }
    }
}

/// Decode a stream. Returns the length of the output, or `None` if the stream is bad.
#[inline(always)]
fn decode<const EXTENDED: bool>(simd: impl Simd, input: &[u8], out: &mut [u8]) -> Option<usize> {
    // Input and output that must be left for a round of the fast loop: a token with the
    // most literals and the next one, up to the first byte of the one after that.
    let max_copy = if EXTENDED { EXTENDED_COPY } else { MAX_COPY };
    let (fast_input, fast_output) = (max_copy + 6, max_copy + 32);

    let first = usize::from(*input.first()?);
    if EXTENDED && first & 0xc0 != EXTENDED_COPY {
        return None;
    }
    let mut ctrl = first & (max_copy - 1);
    let mut ip = 1;
    let mut op = 0;

    // What is left never gets below these inside of the loop, so it needs few checks.
    let ip_limit = input.len().saturating_sub(fast_input);
    let op_limit = out.len().saturating_sub(fast_output);
    while ip < ip_limit && op < op_limit {
        let src = input.as_ptr();
        let dest = out.as_mut_ptr();
        if ctrl < max_copy {
            if EXTENDED && ctrl == EXTENDED_COPY - 1 {
                copy_long_literals(input, &mut ip, out, &mut op)?;
                let Some(&next) = input.get(ip) else {
                    return Some(op);
                };
                ctrl = next.into();
                ip += 1;
                continue;
            }
            // SAFETY: more than `fast_input` and `fast_output` bytes are left, which is enough
            // for `max_copy` literals and the byte after them.
            unsafe {
                if EXTENDED {
                    copy_block::<EXTENDED_COPY>(src.add(ip), dest.add(op));
                } else {
                    copy_block::<MAX_COPY>(src.add(ip), dest.add(op));
                }
                op += ctrl + 1;
                ip += ctrl + 1;
                ctrl = usize::from(*src.add(ip));
            }
            ip += 1;
            if ctrl < max_copy {
                continue;
            }
        }

        // At least 6 bytes of input and 33 of output are left here.
        let is_short = if EXTENDED {
            ctrl & 0x60 != 0x60
        } else {
            ctrl < 7 << 5
        };
        if is_short {
            let len = (ctrl >> 5) + 2;
            // SAFETY: there are 6 more bytes, and this reads at most 4.
            let distance = unsafe {
                let mut distance = ((ctrl & 31) << 8) + usize::from(*src.add(ip));
                ip += 1;
                if distance == MAX_DISTANCE as usize {
                    let far = src.add(ip).cast::<[u8; 2]>().read();
                    distance += usize::from(u16::from_be_bytes(far));
                    ip += 2;
                }
                ctrl = usize::from(*src.add(ip));
                ip += 1;
                distance + 1
            };
            if distance > op {
                return None;
            }
            // SAFETY: there are `distance` bytes before `op`, and at least 33 after it. The
            // match has at most 8.
            unsafe {
                let dest = dest.add(op);
                let src = dest.sub(distance).cast_const();
                if distance >= 8 {
                    copy_block::<8>(src, dest);
                } else {
                    repeat_before::<1>(simd, dest, op, distance);
                }
            }
            op += len;
            continue;
        }

        let mut len = usize::from(input[ip]);
        if EXTENDED {
            len = read_extended_len(input, &mut ip, ctrl, out.len() - op)?;
        } else if len != 255 {
            len += 9;
            ip += 1;
        } else {
            len = read_long_len(input, &mut ip, 9, out.len() - op)?;
        }
        let mut distance = ((ctrl & 31) << 8) + usize::from(*input.get(ip)?);
        ip += 1;
        if distance == MAX_DISTANCE as usize {
            let far = input.get(ip..)?.first_chunk()?;
            distance += usize::from(u16::from_be_bytes(*far));
            ip += 2;
        }
        distance += 1;
        if len > out.len() - op || distance > op {
            return None;
        }
        // As in `decode_tail`.
        let Some(&next) = input.get(ip) else {
            return (!EXTENDED).then_some(op);
        };
        ctrl = next.into();
        ip += 1;
        copy_match(simd, out, op, distance, len);
        op += len;
    }
    decode_tail::<EXTENDED>(input, ip, out, op, ctrl)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
fn decompress_avx2<const EXTENDED: bool>(
    simd: Avx2,
    input: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    decode::<EXTENDED>(simd, input, out)
}

/// Decompress a BloscLZ stream into `output`.
///
/// Returns the number of decompressed bytes, or `0` if the stream is bad or does not fit.
/// `output` may have been changed anywhere even then.
pub fn decompress(input: &[u8], output: &mut [u8]) -> i32 {
    decompress_dispatch::<false>(input, output)
}

/// [`decompress`] for the extended format, which only Blizz uses.
pub(super) fn decompress_extended(input: &[u8], output: &mut [u8]) -> i32 {
    decompress_dispatch::<true>(input, output)
}

fn decompress_dispatch<const EXTENDED: bool>(input: &[u8], output: &mut [u8]) -> i32 {
    // C takes and returns `int` sizes.
    let maxout = output.len().min(i32::MAX as usize);
    let out = &mut output[..maxout];
    #[cfg(target_arch = "x86_64")]
    if let Some(simd) = Avx2::detect() {
        // SAFETY: the CPU has the features.
        return unsafe { decompress_avx2::<EXTENDED>(simd, input, out) }.unwrap_or(0) as i32;
    }
    decode::<EXTENDED>(Baseline, input, out).unwrap_or(0) as i32
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_roundtrip(data: &[u8], clevel: i32) {
        let mut compressed = vec![0u8; data.len() + 1000];
        let csize = compress(clevel, data, &mut compressed);
        assert!(csize > 0, "Compression failed");

        let mut decompressed = vec![0u8; data.len()];
        let dsize = decompress(&compressed[..csize as usize], &mut decompressed);
        assert_eq!(dsize as usize, data.len());
        assert_eq!(data, decompressed);
    }

    fn deterministic_data(len: usize) -> Vec<u8> {
        (0..len as u32)
            .map(|i| ((i.wrapping_mul(37).wrapping_add(11)) & 0xff) as u8)
            .collect()
    }

    fn distance_fixture(distance: usize, match_len: usize) -> Vec<u8> {
        assert!(match_len >= 16);
        let mut data = deterministic_data(distance + match_len + 128);
        let pattern: Vec<u8> = (0..match_len).map(|i| b'A' + (i % 26) as u8).collect();
        data[0..match_len].copy_from_slice(&pattern);
        data[distance..distance + match_len].copy_from_slice(&pattern);
        data
    }

    #[test]
    fn test_compress_decompress_roundtrip() {
        // Use highly compressible data (repeated pattern)
        let data: Vec<u8> = b"BloscLZ compression test with repeating data patterns! "
            .iter()
            .cycle()
            .take(40000)
            .copied()
            .collect();
        assert_roundtrip(&data, 5);
    }

    #[test]
    fn test_exact_max_short_distance_roundtrip() {
        let data = distance_fixture(MAX_DISTANCE as usize, 16);
        assert_roundtrip(&data, 9);
    }

    #[test]
    fn test_first_far_distance_roundtrip() {
        let data = distance_fixture(MAX_DISTANCE as usize + 1, 32);
        assert_roundtrip(&data, 9);
    }

    #[test]
    fn test_near_max_far_distance_roundtrip() {
        let data = distance_fixture(MAX_FARDISTANCE as usize - 1, 32);
        assert_roundtrip(&data, 9);
    }

    #[test]
    fn test_long_match_extension_roundtrip() {
        let data = distance_fixture(MAX_DISTANCE as usize + 1, 2048);
        assert_roundtrip(&data, 9);
    }

    #[test]
    fn test_overlapping_run_roundtrip() {
        let mut data = vec![0u8; 20_000];
        for (i, byte) in data.iter_mut().enumerate().take(128) {
            *byte = (i & 0xff) as u8;
        }
        data[128..].fill(b'Z');
        assert_roundtrip(&data, 9);
    }

    #[test]
    fn test_literal_run_encoding_roundtrip() {
        let literal_prefix = (MAX_COPY * 4) + 17;
        let mut data = deterministic_data(literal_prefix);
        data.extend(
            b"literal-run-boundary-tail"
                .iter()
                .cycle()
                .take(4096)
                .copied(),
        );
        assert_roundtrip(&data, 9);
    }

    #[test]
    fn test_incompressible() {
        // Random-looking data
        let data: Vec<u8> = (0..1000u32)
            .map(|i| ((i.wrapping_mul(7919).wrapping_add(104729)) & 0xFF) as u8)
            .collect();
        let mut compressed = vec![0u8; data.len() + 100];
        let _csize = compress(1, &data, &mut compressed);
        // May or may not compress; that's fine
    }

    #[test]
    fn copy_match_repeats_bytes_and_stays_in_the_output() {
        let lens: &[usize] = if cfg!(miri) {
            &[3, 16, 40, 70, 5000]
        } else {
            &[
                0, 1, 2, 3, 7, 8, 15, 16, 17, 31, 32, 33, 40, 64, 65, 100, 300, 4096, 4097, 20000,
            ]
        };
        for distance in (1..=40).chain([64, 100]) {
            for &len in lens {
                for room in [0usize, 1, 31, 32, 70] {
                    for before in [0usize, 5] {
                        let op = before + distance;
                        let mut output: Vec<u8> = (0..op).map(|i| (i * 37 + 1) as u8).collect();
                        let mut expected = output.clone();
                        for i in 0..len {
                            expected.push(expected[before + i]);
                        }
                        output.resize(op + len + room, 0xA5);
                        #[cfg(target_arch = "x86_64")]
                        if let Some(simd) = Avx2::detect() {
                            let mut output = output.clone();
                            copy_match(simd, &mut output, op, distance, len);
                            assert_eq!(output[..op + len], expected, "{distance} {len} {room}");
                        }
                        copy_match(Baseline, &mut output, op, distance, len);
                        assert_eq!(output[..op + len], expected, "{distance} {len} {room}");
                        // It does not write more than 32 bytes after the match.
                        assert!(output[op + len..].iter().skip(32).all(|&byte| byte == 0xA5));
                    }
                }
            }
        }
    }

    #[test]
    fn decompress_rejects_truncated_and_impossible_matches() {
        let cases: &[&[u8]] = &[
            &[0x00],
            &[0x00, b'a', 0x20, 0x10],
            &[2, b'a', b'b', b'c', 32, 2],
            &[0x00, b'a', 0xe0, 0x00],
            &[0x00, b'a', 0xff, 0xff, 0xff],
            &[0x00, b'a', 0xff, 0x00, 0xff, 0x00],
        ];

        for case in cases {
            let mut output = [0u8; 64];
            assert_eq!(
                decompress(case, &mut output),
                0,
                "malformed BloscLZ block should be rejected: {case:02x?}"
            );
        }
    }

    #[test]
    fn decompress_terminal_match_token_matches_c_break_before_copy() {
        let input = [0x00, b'a', 0xe0, 0x00, 0x00];
        let mut output = [0u8; 16];

        let written = decompress(&input, &mut output);

        assert_eq!(written, 1);
        assert_eq!(output[0], b'a');
    }

    #[test]
    fn decompress_rejects_long_match_length_extension_overflow() {
        let extension_count = ((i32::MAX as usize - 6) / 255) + 1;
        let mut input = Vec::with_capacity(1 + extension_count + 2);
        input.push(0xe0);
        input.resize(1 + extension_count, 255);
        input.extend_from_slice(&[0x00, 0x00]);

        let mut output = [0u8; 64];
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            decompress(&input, &mut output)
        }));

        assert!(
            result.is_ok(),
            "malformed long-match length extension must not panic"
        );
        assert_eq!(result.unwrap(), 0);
    }

    #[test]
    fn decompress_mutated_blocks_do_not_panic_or_overrun() {
        let data: Vec<u8> = b"mutation-robustness-blosclz-"
            .iter()
            .cycle()
            .take(4096)
            .copied()
            .collect();
        let mut compressed = vec![0u8; data.len() + 256];
        let csize = compress(9, &data, &mut compressed);
        assert!(csize > 0, "compression must succeed");
        compressed.truncate(csize as usize);

        let mut positions = vec![0, 1, 2, compressed.len() / 2, compressed.len() - 1];
        positions.extend((0..compressed.len()).step_by((compressed.len() / 17).max(1)));
        positions.sort_unstable();
        positions.dedup();

        for pos in positions {
            for mask in [0x01, 0x20, 0x80, 0xff] {
                let mut mutated = compressed.clone();
                mutated[pos] ^= mask;
                let mut output = vec![0u8; data.len()];
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    decompress(&mutated, &mut output)
                }));
                assert!(
                    result.is_ok(),
                    "decompress panicked for mutation at byte {pos} with mask {mask:#04x}"
                );
                let written = result.unwrap();
                assert!(
                    written >= 0 && written as usize <= data.len(),
                    "decoder returned unexpected size {written} for mutation at byte {pos}"
                );
            }
        }
    }

    fn checked_match_end(data: &[u8], ip: usize, bound: usize, refp: usize) -> usize {
        assert!(refp <= ip && ip <= bound && bound <= data.len());
        // SAFETY: just checked.
        let end = unsafe { match_end(Baseline, data, ip, bound, refp) };
        #[cfg(target_arch = "x86_64")]
        if let Some(simd) = Avx2::detect() {
            // SAFETY: as above.
            assert_eq!(unsafe { match_end(simd, data, ip, bound, refp) }, end);
        }
        end
    }

    #[test]
    fn match_end_is_after_the_first_difference_or_at_the_bound() {
        for (ip, refp) in [(40, 0), (40, 39), (140, 7)] {
            for bound in ip..ip + 210 {
                let mut data = vec![7u8; bound + 9];
                assert_eq!(checked_match_end(&data, ip, bound, refp), bound);
                for pos in ip..bound {
                    data[pos] = 8;
                    assert_eq!(checked_match_end(&data, ip, bound, refp), pos + 1);
                    data[pos] = 7;
                }
            }
        }
    }

    #[test]
    fn rust_blosclz_output_roundtrips_with_nontrivial_match_lengths() {
        // Build data with a known long match at a near distance so the
        // encoder must exercise the word-boundary mismatch path.
        let mut data = vec![0u8; 0];
        // First 200 bytes: pseudo-random.
        data.extend((0..200u32).map(|i| ((i.wrapping_mul(37)) & 0xFF) as u8));
        // Second region: copy of a chunk of the first, terminated by a differing byte.
        let copy_start = 20usize;
        let copy_len = 50usize;
        data.extend_from_slice(&data.clone()[copy_start..copy_start + copy_len]);
        data.push(0xAA); // forces the match to terminate mid-word
                         // Padding so the data is large enough for blosclz to consider.
        data.extend(vec![0x77u8; 200]);

        let mut compressed = vec![0u8; data.len() + 256];
        let csize = compress(9, &data, &mut compressed);
        assert!(csize > 0, "compression must succeed");

        let mut decompressed = vec![0u8; data.len()];
        let dsize = decompress(&compressed[..csize as usize], &mut decompressed);
        assert_eq!(dsize as usize, data.len());
        assert_eq!(data, decompressed);
    }

    /// The kinds of data of upstream's test_blosclz_state.c.
    fn pattern(kind: usize, len: usize) -> Vec<u8> {
        let mut random = 42 + len as u32;
        (0..len)
            .map(|i| {
                random ^= random << 13;
                random ^= random >> 17;
                random ^= random << 5;
                match kind {
                    0 => (i % 7) as u8,
                    1 => random as u8,
                    2 if i < 27 => i as u8,
                    2 if i < 335 => 0,
                    2 => 129,
                    3 => (random & 3) as u8,
                    _ => (i / 257) as u8,
                }
            })
            .collect()
    }

    fn check_state(state: &mut HashState, clevel: i32, input: &[u8], room: usize) {
        let mut expected = vec![0; room];
        let mut output = vec![0; room];
        let len = compress(clevel, input, &mut expected);
        assert_eq!(
            compress_with_state(clevel, input, &mut output, state),
            len,
            "level {clevel}, {} bytes, room for {room}",
            input.len()
        );
        let len = len as usize;
        assert_eq!(output[..len], expected[..len]);
        if len > 0 {
            let mut back = vec![0; input.len()];
            assert_eq!(decompress(&output[..len], &mut back), input.len() as i32);
            assert_eq!(back, input);
        }
    }

    // Upstream: test_blosclz_state.c
    #[test]
    fn output_does_not_depend_on_what_the_state_was_used_for() {
        let mut state = HashState::new();
        let sizes: &[usize] = if cfg!(miri) {
            &[16, 65, 1024]
        } else {
            &[16, 31, 63, 64, 65, 127, 1024, 16000, 65536, 131073]
        };
        for kind in 0..5 {
            for &size in sizes {
                let input = pattern(kind, size);
                for clevel in [1, 4, 2, 9, 3, 7, 5, 6, 8] {
                    check_state(&mut state, clevel, &input, size + size / 20 + 66);
                    check_state(&mut state, clevel, &input, 66);
                }
            }
        }
    }

    // Upstream: test_blosclz_state.c
    #[test]
    fn old_hash_entries_are_forgotten_when_the_base_wraps() {
        let input = [37; 16000];
        let mut state = HashState::new();
        // In the main pass, after the probe.
        state.base = u32::MAX - 8000;
        state.tagged = true;
        state.table[HASH_SIZE - 1] = state.base - 1;
        check_state(&mut state, 4, &input, input.len());
        assert_eq!(state.base, 16000);
        assert_eq!(state.table[HASH_SIZE - 1], 0);
        // In the probe.
        state.base = u32::MAX - 1;
        state.tagged = true;
        check_state(&mut state, 8, &input, input.len());
        assert_eq!(state.base, 2048 + 16000);
        // After a pass with plain positions, and after one with 16-bit entries.
        for first in [1, 9] {
            state = HashState::new();
            check_state(&mut state, first, &input, input.len());
            assert_eq!(state.tagged, first == 1);
            check_state(&mut state, 8, &input, input.len());
            assert!(state.tagged);
            check_state(&mut state, 8, &input, input.len());
        }
        check_state(&mut state, 5, &pattern(1, 16000), 16000);
        assert!(!state.tagged);
    }

    // Upstream: test_blosclz_bounds.c
    #[test]
    fn decompress_rejects_tokens_larger_than_the_output() {
        let mut input = vec![0xff; 100_000];
        input[..3].copy_from_slice(&[0, b'A', 0xe0]);
        input[99_998..].copy_from_slice(&[1, 0]);
        assert_eq!(decompress(&input, &mut vec![0; 65536]), 0);

        let mut input = [b'X'; 33];
        input[0] = 31;
        assert_eq!(decompress(&input, &mut [0; 10]), 0);
    }

    // Upstream: test_blizz.c, check_tokens
    #[test]
    fn extended_format_has_long_literals_and_matches() {
        const LEN: usize = 262_147;
        let mut state = HashState::new();
        let mut input = pattern(1, 70_000);
        input.resize(LEN, 42);
        let mut encoded = vec![0; LEN];
        let mut output = vec![0; LEN];
        let levels: &[i32] = if cfg!(miri) { &[9] } else { &[1, 3, 5, 7, 9] };
        for &level in levels {
            let len = compress_extended(level, &input, &mut encoded, &mut state) as usize;
            assert!(len > 0 && len < 71_000);
            assert_eq!(
                decompress_extended(&encoded[..len], &mut output),
                LEN as i32
            );
            assert!(output == input);
            assert_eq!(decompress_extended(&encoded[..len], &mut output[1..]), 0);
            let short = decompress_extended(&encoded[..len - 1], &mut output);
            assert_ne!(short, LEN as i32);
            let small = &mut encoded[..len - 1];
            assert_eq!(compress_extended(level, &input, small, &mut state), 0);
        }
        // Both limits of a single run of literals.
        for (len, extra) in [(31, 1), (32, 1), (63, 1), (64, 2), (318, 2), (319, 4)] {
            let size = compress_extended(9, &input[..len], &mut encoded, &mut state) as usize;
            assert_eq!(size, len + extra);
            let output = &mut output[..len];
            assert_eq!(decompress_extended(&encoded[..size], output), len as i32);
            assert_eq!(output, &input[..len]);
            assert_eq!(decompress_extended(&encoded[..size - 1], output), 0);
        }
        // The last length with one byte (264), and the first one with two (265).
        let boundary = [0x40, 42, 0xe0, 255, 0, 0x60, 0, 0, 0, 0, 43];
        assert_eq!(decompress_extended(&boundary, &mut output[..531]), 531);
        assert!(output[..530].iter().all(|&byte| byte == 42) && output[530] == 43);
        assert_eq!(decompress_extended(&boundary, &mut output[..529]), 0);
        assert_eq!(decompress_extended(&[0x7f, 255, 0], &mut output), 0);
        let endless = [0x40, 42, 0x60, 255, 255, 0];
        assert_eq!(decompress_extended(&endless, &mut output), 0);
    }
}
