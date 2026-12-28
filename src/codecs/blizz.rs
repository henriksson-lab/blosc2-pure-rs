//! Blizz: a codec that picks a layout and an encoding for every block.
//!
//! A block is byte shuffled (with or without byte deltas) or bitshuffled, and then stored as
//! BloscLZ with longer tokens, as gaps between nonzero bytes, as a palette, or as separately
//! coded byte planes. BF16 weights can also be packed directly, see [`nf12`]. The first byte
//! of a block says which. Port of `blosc/blizz.c`; the same input gives the same bytes.

mod huffman;
mod nf12;

use super::blosclz;
use crate::constants::{
    BLOSC2_ERROR_CODEC_SUPPORT, BLOSC2_ERROR_DATA, BLOSC_BITSHUFFLE, BLOSC_NOSHUFFLE, BLOSC_SHUFFLE,
};
use crate::filters;
use huffman::{load24, store24};
use std::cell::Cell;

/// The layout is in bits 0 and 1 of the tag, and the encoding from bit 3 on.
const LAYOUT_MASK: u8 = 3;
const DELTA_FLAG: u8 = 4;
const MODE_SHIFT: u8 = 3;
const RESERVED_MASK: u8 = 0xc0;

const MODE_LZ: u8 = 0;
const MODE_PALETTE: u8 = 1;
const MODE_SPARSE: u8 = 2;
const MODE_PLANES: u8 = 3;
const MODE_SEPARATED: u8 = 4;
const NF12_TAG: u8 = 5 << MODE_SHIFT;

/// Encodings of one byte plane in [`MODE_PLANES`]. 2 is reserved.
const PLANE_RAW: u8 = 0;
const PLANE_LZ: u8 = 1;
const PLANE_STEPS: u8 = 3;
const PLANE_HUFFMAN: u8 = 4;
const PLANE_PACKED_STEPS: u8 = 5;

/// Three 16-bit lengths: gap bytes, values, and gap bytes as stored.
const SEPARATED_HEADER: usize = 6;

/// Buffers above this size are freed after use instead of kept for the thread's lifetime.
const MAX_KEPT_BUFFER: usize = 16 << 20;

/// What a thread needs to encode and decode blocks.
#[derive(Default)]
struct Workspace {
    /// The shuffled block.
    shuffled: Vec<u8>,
    /// Byte deltas of the block, or scratch space.
    deltas: Vec<u8>,
    /// Encodings that are tried after one that is already in the output.
    trial: Vec<u8>,
    lz: blosclz::HashState,
}

thread_local! {
    static WORKSPACE: Cell<Option<Box<Workspace>>> = const { Cell::new(None) };
}

fn with_workspace<T>(f: impl FnOnce(&mut Workspace) -> T) -> T {
    let mut workspace = WORKSPACE.take().unwrap_or_default();
    let result = f(&mut workspace);
    let buffers = [&workspace.shuffled, &workspace.deltas, &workspace.trial];
    if buffers.iter().all(|buf| buf.capacity() <= MAX_KEPT_BUFFER) {
        WORKSPACE.set(Some(workspace));
    }
    result
}

fn grown(buf: &mut Vec<u8>, len: usize) -> &mut [u8] {
    if buf.len() < len {
        buf.resize(len, 0);
    }
    &mut buf[..len]
}

/// Choose the layout of a block from its first 64 elements.
fn choose_layout(src: &[u8], typesize: usize, clevel: u8) -> u8 {
    let plain = if typesize == 1 {
        BLOSC_NOSHUFFLE
    } else {
        BLOSC_SHUFFLE
    };
    let Some(sample) = src.get(..64 * typesize) else {
        return plain;
    };
    // Constant bytes are already cheap after a byte shuffle. Count the constant bits that
    // only a bitshuffle can isolate.
    let (mut stable, mut repeated, mut steps) = (0, 0, 0u8);
    let (mut keep_bits, mut extra_runs) = (false, false);
    for plane in 0..typesize {
        let mut previous = sample[plane];
        let mut varying = 0u8;
        let mut same = 0;
        for i in 1..64 {
            let byte = sample[i * typesize + plane];
            same += i32::from(byte == previous);
            varying |= byte ^ previous;
            steps |= byte.wrapping_sub(previous);
            previous = byte;
        }
        // With at most five changes there are long runs of zero deltas.
        let repetitive = same >= 58;
        repeated += usize::from(repetitive);
        extra_runs |= same == 63 || (!repetitive && same >= 8);
        // Stable bits in a busy plane count even if other planes are padding.
        keep_bits |= !repetitive && varying != 0xff;
        if varying != 0 {
            stable += varying.count_zeros() as usize;
        }
    }
    let quarters = if clevel <= 2 || extra_runs { 2 } else { 3 };
    if !keep_bits && 4 * repeated >= quarters * typesize {
        return plain;
    }
    // Small increments in all planes suit byte deltas.
    if steps > 3 && stable * 4 >= typesize {
        BLOSC_BITSHUFFLE
    } else {
        plain
    }
}

/// Collect the lowest bit of the first byte of every item, or the highest bit of the last
/// byte, as bitshuffle does for the whole block.
#[inline(always)]
fn pack_bit_plane<const TYPESIZE: usize>(src: &[u8], last: bool, dest: &mut [u8]) {
    let (offset, shift) = if last { (TYPESIZE - 1, 7) } else { (0, 0) };
    let (items, _) = src.as_chunks::<TYPESIZE>();
    for (dest, items) in dest.iter_mut().zip(items.as_chunks::<8>().0) {
        let word = u64::from_le_bytes(std::array::from_fn(|i| items[i][offset]));
        // Brings the lowest bits of all bytes together in the highest byte.
        let bits = (word >> shift & 0x0101_0101_0101_0101).wrapping_mul(0x0102_0408_1020_4080);
        *dest = (bits >> 56) as u8;
    }
}

/// Whether the first and the last bit plane look incompressible, so that a bitshuffle is not
/// worth its time.
fn skip_bitshuffle(
    src: &[u8],
    typesize: usize,
    clevel: u8,
    state: &mut blosclz::HashState,
) -> bool {
    match typesize {
        2 => skip_bitshuffle_with::<2>(src, clevel, state),
        4 => skip_bitshuffle_with::<4>(src, clevel, state),
        8 => skip_bitshuffle_with::<8>(src, clevel, state),
        _ => false,
    }
}

fn skip_bitshuffle_with<const TYPESIZE: usize>(
    src: &[u8],
    clevel: u8,
    state: &mut blosclz::HashState,
) -> bool {
    const HEAD: usize = blosclz::PROBE_HEAD;
    const TAIL: usize = blosclz::PROBE_TAIL;
    if clevel >= 9 || src.len() < 8 * HEAD * TYPESIZE || !src.len().is_multiple_of(8 * TYPESIZE) {
        return false;
    }
    // Do not probe what probably has matches: the outer bits have to change now and then.
    let changes = |items: &[u8], offset: usize, bit: u8| {
        let bytes = items.iter().skip(offset).step_by(TYPESIZE);
        let next = items.iter().skip(offset + TYPESIZE).step_by(TYPESIZE);
        bytes
            .zip(next)
            .filter(|(a, b)| (*a ^ *b) & bit != 0)
            .count()
    };
    let (head, tail) = (&src[..64 * TYPESIZE], &src[src.len() - 64 * TYPESIZE..]);
    if changes(head, 0, 1) < 8 || changes(tail, TYPESIZE - 1, 0x80) < 8 {
        return false;
    }
    let mut sample = [0; HEAD];
    pack_bit_plane::<TYPESIZE>(src, false, &mut sample);
    if blosclz::probe_passes(&sample, i32::from(clevel), state) {
        return false;
    }
    let tail = &src[src.len() - 8 * TAIL * TYPESIZE..];
    pack_bit_plane::<TYPESIZE>(tail, true, &mut sample[..TAIL]);
    !blosclz::probe_passes(&sample[..TAIL], i32::from(clevel), state)
}

/// Whether enough of the byte deltas are zero, from a sample of every plane. `src` is not
/// shuffled yet.
fn suits_delta(src: &[u8], typesize: usize, clevel: u8) -> bool {
    let budget = match clevel {
        0..=3 => 256,
        4..=5 => 512,
        _ => 1024,
    };
    let sample = src.len().min(budget) / typesize;
    if sample < 2 {
        return false;
    }
    // Two items fit in the budget.
    let mut previous = &[0; 512][..typesize];
    let mut zeros = 0;
    for item in src.chunks_exact(typesize).take(sample) {
        zeros += item.iter().zip(previous).filter(|(a, b)| a == b).count();
        previous = item;
    }
    zeros * 8 >= sample * typesize
}

/// Shuffle `src` and store the byte deltas of that in `deltas`. Returns whether `shuffled`
/// has the shuffled bytes then.
fn shuffle_to_deltas(typesize: usize, src: &[u8], shuffled: &mut [u8], deltas: &mut [u8]) -> bool {
    if filters::shuffle_bytedelta(typesize, src, deltas) {
        return false;
    }
    filters::shuffle(typesize, src, shuffled);
    filters::bytedelta_forward(typesize, shuffled, deltas);
    true
}

/// Counts from four windows of 64 bytes, so that one run does not decide for a whole plane.
struct Sample {
    symbols: usize,
    zeros: usize,
    repeats: usize,
}

impl Sample {
    fn new(src: &[u8]) -> Self {
        let mut seen = [false; 256];
        let (mut zeros, mut repeats) = (0, 0);
        for i in 0..4 {
            let window = &src[i * (src.len() / 4)..][..64];
            for &byte in window {
                seen[usize::from(byte)] = true;
                zeros += usize::from(byte == 0);
            }
            repeats += window
                .iter()
                .zip(&window[1..])
                .filter(|(a, b)| a == b)
                .count();
        }
        Sample {
            symbols: seen.iter().filter(|&&seen| seen).count(),
            zeros,
            repeats,
        }
    }
}

fn palette_bits(count: usize) -> usize {
    match count {
        0..=2 => 1,
        3..=4 => 2,
        _ => 4,
    }
}

/// Store up to 16 different bytes as a palette and indices. Returns 0 if it does not fit.
fn pack_palette(src: &[u8], out: &mut [u8]) -> usize {
    let mut map = [255u8; 256];
    let mut count = 0;
    for &byte in src {
        let index = &mut map[usize::from(byte)];
        if *index == 255 {
            if count == 16 || count + 2 > out.len() {
                return 0;
            }
            out[1 + count] = byte;
            *index = count as u8;
            count += 1;
        }
    }
    let bits = palette_bits(count);
    let per_byte = 8 / bits;
    let packed_len = src.len().div_ceil(per_byte);
    let Some(packed) = out[1 + count..].get_mut(..packed_len) else {
        return 0;
    };
    for (packed, bytes) in packed.iter_mut().zip(src.chunks(per_byte)) {
        *packed = (0..8)
            .step_by(bits)
            .zip(bytes)
            .fold(0, |all, (shift, &byte)| {
                all | map[usize::from(byte)] << shift
            });
    }
    out[0] = count as u8;
    1 + count + packed_len
}

fn unpack_palette(src: &[u8], out: &mut [u8]) -> Option<()> {
    let (&count, rest) = src.split_first()?;
    let count = usize::from(count);
    if !(1..=16).contains(&count) {
        return None;
    }
    let (symbols, indices) = rest.split_at_checked(count)?;
    let bits = palette_bits(count);
    let per_byte = 8 / bits;
    if indices.len() != out.len().div_ceil(per_byte) {
        return None;
    }
    let mask = (1u8 << bits) - 1;
    for (&packed, out) in indices.iter().zip(out.chunks_mut(per_byte)) {
        for (shift, out) in (0..8).step_by(bits).zip(out) {
            *out = *symbols.get(usize::from(packed >> shift & mask))?;
        }
    }
    Some(())
}

/// A mask with a bit for every byte that is not zero.
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn nonzero_mask(block: &[u8; 16]) -> u32 {
    use std::arch::x86_64::*;
    // SAFETY: SSE2 is there on every x86-64 CPU, and `block` has 16 bytes.
    unsafe {
        let block = _mm_loadu_si128(block.as_ptr().cast());
        !_mm_movemask_epi8(_mm_cmpeq_epi8(block, _mm_setzero_si128())) as u32 & 0xffff
    }
}

/// A mask with a bit for every byte that is not zero.
#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
fn nonzero_mask(block: &[u8; 16]) -> u32 {
    if u128::from_ne_bytes(*block) == 0 {
        return 0;
    }
    (0..16).fold(0, |mask, i| mask | u32::from(block[i] != 0) << i)
}

/// Call `f` with the position and value of every byte of `src` that is not zero, until it
/// returns `None`.
#[inline(always)]
fn for_each_nonzero(src: &[u8], mut f: impl FnMut(usize, u8) -> Option<()>) -> Option<()> {
    let (blocks, rest) = src.as_chunks::<16>();
    let mut offset = 0;
    for block in blocks {
        let mut found = nonzero_mask(block);
        while found != 0 {
            let pos = found.trailing_zeros() as usize;
            found &= found - 1;
            f(offset + pos, block[pos & 15])?;
        }
        offset += 16;
    }
    for (i, &byte) in rest.iter().enumerate() {
        if byte != 0 {
            f(offset + i, byte)?;
        }
    }
    Some(())
}

/// Append to a buffer that must not overflow.
struct Writer<'a> {
    out: &'a mut [u8],
    pos: usize,
}

impl Writer<'_> {
    #[inline(always)]
    fn push<const N: usize>(&mut self, bytes: [u8; N]) -> Option<()> {
        *self.out.get_mut(self.pos..)?.first_chunk_mut::<N>()? = bytes;
        self.pos += N;
        Some(())
    }
}

/// Store every nonzero byte as the number of zeros before it and its value. Returns 0 if
/// there is none, or if it does not fit.
fn pack_gaps(src: &[u8], out: &mut [u8]) -> usize {
    let mut out = Writer { out, pos: 0 };
    let mut start = 0;
    let fits = for_each_nonzero(src, |i, byte| {
        let mut gap = i - start;
        start = i + 1;
        while gap >= 255 {
            out.push([255])?;
            gap -= 255;
        }
        out.push([gap as u8, byte])
    });
    fits.map_or(0, |()| out.pos)
}

/// [`pack_gaps`] for signed steps: a gap and +1 or -1 share a byte, other values follow a
/// byte 255 and their gap.
fn pack_steps(src: &[u8], out: &mut [u8]) -> usize {
    let mut out = Writer { out, pos: 0 };
    let mut start = 0;
    let fits = for_each_nonzero(src, |i, byte| {
        let mut gap = i - start;
        start = i + 1;
        while gap >= 127 {
            out.push([0])?;
            gap -= 127;
        }
        match byte {
            1 => out.push([2 * gap as u8 + 1]),
            255 => out.push([2 * gap as u8 + 2]),
            _ => out.push([255, gap as u8, byte]),
        }
    });
    fits.map_or(0, |()| out.pos)
}

/// [`pack_gaps`] with the values in a buffer of their own. Returns the lengths of both, whose
/// sum is at most the length of either buffer.
fn separate_gaps(src: &[u8], gaps: &mut [u8], values: &mut [u8]) -> Option<(usize, usize)> {
    let mut gaps = Writer { out: gaps, pos: 0 };
    let mut nvalues = 0;
    let mut start = 0;
    for_each_nonzero(src, |i, byte| {
        let mut gap = i - start;
        start = i + 1;
        while gap >= 255 {
            if gaps.pos + nvalues >= values.len() {
                return None;
            }
            gaps.push([255])?;
            gap -= 255;
        }
        if gaps.pos + nvalues + 2 > values.len() {
            return None;
        }
        gaps.push([gap as u8])?;
        values[nvalues] = byte;
        nvalues += 1;
        Some(())
    })?;
    Some((gaps.pos, nvalues))
}

/// Store a stream as LZ if that is smaller, and else as it is.
fn store_stream(src: &[u8], out: &mut [u8], state: &mut blosclz::HashState) -> usize {
    if src.len() >= 16 {
        let n = blosclz::compress_extended(9, src, &mut out[..src.len() - 1], state);
        if n > 0 {
            return n as usize;
        }
    }
    out[..src.len()].copy_from_slice(src);
    src.len()
}

/// Store gaps and values as two streams. Repeated values can match there even if the gaps
/// differ.
///
/// `limit` is how many bytes gaps and values may have together. `workspace` needs twice that
/// room, and `out` the header more. With `early`, only a clear success counts, because other
/// encodings are then not tried. Returns 0 if this is not worth it.
fn pack_separated(
    src: &[u8],
    limit: usize,
    workspace: &mut [u8],
    out: &mut [u8],
    state: &mut blosclz::HashState,
    early: bool,
) -> usize {
    let (gaps, values) = workspace[..2 * limit].split_at_mut(limit);
    let Some((ngaps, nvalues)) = separate_gaps(src, gaps, values) else {
        return 0;
    };
    let raw = ngaps + nvalues;
    if nvalues == 0 || ngaps > usize::from(u16::MAX) || raw < 64 || (early && raw > src.len() / 6) {
        return 0;
    }
    let (header, payload) = out.split_at_mut(SEPARATED_HEADER);
    let stored = store_stream(&gaps[..ngaps], payload, state);
    let size =
        SEPARATED_HEADER + stored + store_stream(&values[..nvalues], &mut payload[stored..], state);
    if size >= raw || (early && size > raw - raw / 8) {
        return 0;
    }
    for (field, n) in header
        .as_chunks_mut::<2>()
        .0
        .iter_mut()
        .zip([ngaps, nvalues, stored])
    {
        *field = (n as u16).to_le_bytes();
    }
    size
}

/// The other direction of [`store_stream`]. `buf` has the length of the stream.
fn read_stream<'a>(src: &'a [u8], buf: &'a mut [u8]) -> Option<&'a [u8]> {
    if src.len() == buf.len() {
        return Some(src);
    }
    if src.len() > buf.len() || blosclz::decompress_extended(src, buf) != buf.len() as i32 {
        return None;
    }
    Some(buf)
}

fn unpack_separated(src: &[u8], out: &mut [u8], scratch: &mut [u8]) -> Option<()> {
    let (header, src) = src.split_first_chunk::<SEPARATED_HEADER>()?;
    let field = |i: usize| usize::from(u16::from_le_bytes([header[i], header[i + 1]]));
    let (ngaps, nvalues, stored) = (field(0), field(2), field(4));
    if nvalues == 0
        || nvalues > ngaps
        || ngaps + nvalues > out.len()
        || src.len() + SEPARATED_HEADER >= ngaps + nvalues
        || stored == 0
        || stored >= src.len()
    {
        return None;
    }
    let (gaps_src, values_src) = src.split_at(stored);
    let (gaps, values) = scratch.split_at_mut_checked(ngaps)?;
    let gaps = read_stream(gaps_src, gaps)?;
    let mut values = read_stream(values_src, values.get_mut(..nvalues)?)?.iter();

    out.fill(0);
    let mut rest = out;
    let mut gaps_left = gaps;
    while let Some((&[a, b, c, d], after)) = gaps_left.split_first_chunk::<4>() {
        // Four ordinary gaps need only one check of the output.
        if a != 255 && b != 255 && c != 255 && d != 255 {
            if let Some((&[va, vb, vc, vd], values_after)) =
                values.as_slice().split_first_chunk::<4>()
            {
                let a = usize::from(a);
                let b = a + 1 + usize::from(b);
                let c = b + 1 + usize::from(c);
                let d = c + 1 + usize::from(d);
                if d >= rest.len() || va == 0 || vb == 0 || vc == 0 || vd == 0 {
                    return None;
                }
                let (head, tail) = rest.split_at_mut(d + 1);
                head[a] = va;
                head[b] = vb;
                head[c] = vc;
                head[d] = vd;
                rest = tail;
                values = values_after.iter();
                gaps_left = after;
                continue;
            }
        }
        gaps_left = place_after_gap(gaps_left, &mut values, &mut rest)?;
    }
    while !gaps_left.is_empty() {
        gaps_left = place_after_gap(gaps_left, &mut values, &mut rest)?;
    }
    (values.len() == 0 && gaps.last() != Some(&255)).then_some(())
}

/// Read one byte of `gaps`, and the value after it if the gap ends there.
#[inline(always)]
fn place_after_gap<'a>(
    gaps: &'a [u8],
    values: &mut std::slice::Iter<u8>,
    rest: &mut &mut [u8],
) -> Option<&'a [u8]> {
    let (&gap, after) = gaps.split_first()?;
    let gap_len = usize::from(gap);
    if gap_len >= rest.len() {
        return None;
    }
    let mut used = gap_len;
    if gap != 255 {
        rest[gap_len] = *values.next().filter(|&&value| value != 0)?;
        used += 1;
    }
    *rest = &mut std::mem::take(rest)[used..];
    Some(after)
}

/// The other direction of [`pack_gaps`].
fn unpack_gaps(src: &[u8], out: &mut [u8]) -> Option<()> {
    out.fill(0);
    let mut src = src.iter();
    let mut pos = 0;
    while let Some(&first) = src.next() {
        let mut gap = first;
        loop {
            if usize::from(gap) >= out.len() - pos {
                return None;
            }
            pos += usize::from(gap);
            if gap != 255 {
                break;
            }
            gap = *src.next()?;
        }
        out[pos] = *src.next().filter(|&&value| value != 0)?;
        pos += 1;
    }
    Some(())
}

/// The other direction of [`pack_steps`].
fn unpack_steps(src: &[u8], out: &mut [u8]) -> Option<()> {
    out.fill(0);
    let mut src = src.iter();
    let mut pos = 0;
    while let Some(&code) = src.next() {
        let left = out.len() - pos;
        let (gap, value) = match code {
            0 => {
                if left <= 127 || src.len() == 0 {
                    return None;
                }
                pos += 127;
                continue;
            }
            255 => {
                let (&gap, &value) = (src.next()?, src.next()?);
                if gap >= 127 || value == 0 {
                    return None;
                }
                (usize::from(gap), value)
            }
            _ => {
                let value = if code & 1 == 1 { 1 } else { 255 };
                (usize::from(code - 1) >> 1, value)
            }
        };
        if gap >= left {
            return None;
        }
        pos += gap;
        out[pos] = value;
        pos += 1;
    }
    Some(())
}

/// Encode every byte plane of `src` on its own. A plane has a byte for its encoding and three
/// for its size. `trial` has room for a plane. Returns 0 if it does not fit.
fn pack_planes(
    src: &[u8],
    planes: usize,
    out: &mut [u8],
    state: &mut blosclz::HashState,
    trial: &mut [u8],
) -> usize {
    let mut pos = 0;
    for plane in src.chunks_exact(src.len() / planes) {
        let stride = plane.len();
        if out.len() - pos <= 4 {
            return 0;
        }
        let (header, payload) = out[pos..].split_at_mut(4);
        let space = payload.len().min(stride);
        let payload = &mut payload[..space];
        let sample = Sample::new(plane);
        // Huffman codes suit few symbols without long runs.
        let entropy = (2..135).contains(&sample.symbols) && sample.repeats < 220;
        let mut n = 0;
        let mut mode = PLANE_RAW;
        if entropy && sample.zeros * 3 >= 2 * 256 && space > 3 {
            // A Huffman code takes at least a bit, so first turn sparse changes into gaps.
            let steps = pack_steps(plane, &mut trial[..stride / 3]);
            if steps >= 256 {
                let limit = space.min(steps - 1);
                n = huffman::encode(&trial[..steps], &mut payload[3..limit]);
                if n > 0 {
                    store24(payload, steps);
                    n += 3;
                    mode = PLANE_PACKED_STEPS;
                }
            }
        }
        if n == 0 && entropy {
            n = huffman::encode(plane, payload);
            mode = PLANE_HUFFMAN;
        } else if n == 0 {
            n = blosclz::compress_extended(9, plane, payload, state).max(0) as usize;
            mode = PLANE_LZ;
        }
        if mode != PLANE_PACKED_STEPS
            && (224..256).contains(&sample.zeros)
            && (n == 0 || n > stride / 128)
        {
            let limit = if n > 0 { n - 1 } else { space };
            let steps = pack_steps(plane, &mut trial[..limit]);
            if steps > 0 {
                payload[..steps].copy_from_slice(&trial[..steps]);
                n = steps;
                mode = PLANE_STEPS;
            }
        }
        if n == 0 || n == stride {
            if space < stride {
                return 0;
            }
            payload.copy_from_slice(plane);
            n = stride;
            mode = PLANE_RAW;
        }
        header[0] = mode;
        store24(&mut header[1..], n);
        pos += 4 + n;
    }
    pos
}

fn unpack_planes(mut src: &[u8], out: &mut [u8], planes: usize, scratch: &mut [u8]) -> Option<()> {
    if !out.len().is_multiple_of(planes) {
        return None;
    }
    for plane in out.chunks_exact_mut(out.len() / planes) {
        let (header, rest) = src.split_first_chunk::<4>()?;
        let n = load24(&header[1..]);
        if n == 0 || n > plane.len() {
            return None;
        }
        let (payload, rest) = rest.split_at_checked(n)?;
        src = rest;
        match header[0] {
            PLANE_RAW if n == plane.len() => plane.copy_from_slice(payload),
            PLANE_LZ => {
                if blosclz::decompress_extended(payload, plane) != plane.len() as i32 {
                    return None;
                }
            }
            PLANE_STEPS => unpack_steps(payload, plane)?,
            PLANE_PACKED_STEPS => {
                let (steps, payload) = payload.split_first_chunk::<3>()?;
                let steps = load24(steps);
                if steps < 256 || steps > plane.len() {
                    return None;
                }
                let steps = scratch.get_mut(..steps)?;
                huffman::decode(payload, steps)?;
                unpack_steps(steps, plane)?;
            }
            PLANE_HUFFMAN => huffman::decode(payload, plane)?,
            _ => return None,
        }
    }
    src.is_empty().then_some(())
}

/// Whether most bytes are zero after a shuffle, and whether byte deltas make it better. An
/// isolated value gives two changes.
fn probe_sparse(src: &[u8], stride: usize, typesize: usize) -> (bool, bool) {
    const WINDOWS: usize = 4;
    const PAIRS: usize = 31;
    let (mut changes, mut nonzero) = (0, 0);
    for i in 0..WINDOWS {
        let window = &src[i * (stride / WINDOWS) * typesize..][..(PAIRS + 1) * typesize];
        for (&byte, &next) in window.iter().zip(&window[typesize..]) {
            changes += usize::from(byte != next);
            nonzero += usize::from(byte != 0);
        }
    }
    let delta = changes <= nonzero;
    let events = if delta { changes } else { nonzero };
    // Two bytes per event have to fit in about a quarter of the input.
    (events * 8 <= WINDOWS * PAIRS * typesize, delta)
}

/// Try [`pack_separated`]. `dest` is only changed if this succeeds or if `early` is set.
/// Returns the size with the tag, or 0.
fn try_separated(
    trial: &mut [u8],
    state: &mut blosclz::HashState,
    src: &[u8],
    dest: &mut [u8],
    budget: usize,
    tag: u8,
    early: bool,
) -> usize {
    // The gaps and values may take a quarter of the block, even if the result has to be smaller.
    let limit = src.len() / 4;
    let (workspace, trial) = trial.split_at_mut(src.len() / 2);
    let direct = early && budget >= limit + SEPARATED_HEADER;
    let out = if direct { &mut dest[1..] } else { &mut *trial };
    let n = pack_separated(src, limit, workspace, out, state, early);
    if n == 0 || n > budget {
        return 0;
    }
    dest[0] = MODE_SEPARATED << MODE_SHIFT | tag;
    if !direct {
        dest[1..=n].copy_from_slice(&trial[..n]);
    }
    n + 1
}

/// Whether to try byte planes before a bitshuffle: only if the low bytes are noise and the
/// last byte is predictable. Looking at both bits and steps leaves out counters, whose outer
/// bits look random but whose inner bit planes compress well.
fn prefers_direct_planes(src: &[u8], typesize: usize) -> bool {
    const SAMPLE: usize = 64;
    const HALF: usize = SAMPLE / 2;
    for plane in 0..typesize {
        let mut seen = [false; 256];
        let mut previous = src[plane];
        let (mut distinct, mut varying) = (0, 0u8);
        for i in 1..SAMPLE {
            let byte = src[i * typesize + plane];
            let step = usize::from(byte.wrapping_sub(previous));
            distinct += usize::from(!seen[step]);
            seen[step] = true;
            varying |= byte ^ previous;
            previous = byte;
        }
        if plane == typesize - 1 {
            return (2..HALF).contains(&distinct);
        }
        if varying != 0xff || distinct < HALF {
            return false;
        }
    }
    false
}

/// Whether [`nf12`] probably helps, from 64 words.
fn prefers_nf12(mut src: &[u8]) -> bool {
    // Skip padding at the start, and leave repeated rows to LZ.
    if src.len() >= 256 {
        let middle = &src[2 * (src.len() / 4)..];
        if src[..16] == middle[..16] {
            return false;
        }
        src = middle;
    }
    let mut high_bytes = src[..128].iter().skip(1).step_by(2).copied();
    let first = high_bytes.next().unwrap_or(0);
    let (mut previous, mut changes) = (first, 0);
    let (mut low, mut high) = (first & 127, first & 127);
    for byte in high_bytes {
        low = low.min(byte & 127);
        high = high.max(byte & 127);
        changes += (byte ^ previous) >> 7;
        previous = byte;
    }
    changes >= 8 && high - low >= 2 && prefers_direct_planes(src, 2)
}

/// Compress a block of items of `typesize` bytes.
///
/// Returns the compressed size, or 0 if the block does not get smaller or does not fit.
pub(crate) fn compress(clevel: u8, typesize: usize, src: &[u8], dest: &mut [u8]) -> i32 {
    if typesize == 0 || src.is_empty() || i32::try_from(src.len()).is_err() {
        return 0;
    }
    if dest.len() <= 1 || clevel == 0 {
        return 0;
    }
    with_workspace(|workspace| compress_in(workspace, clevel.min(9), typesize, src, dest)) as i32
}

fn compress_in(
    workspace: &mut Workspace,
    clevel: u8,
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
) -> usize {
    let len = src.len();
    // More room is of no use, and the buffers for trials have the size of the block.
    let cap = dest.len().min(len);
    let dest = &mut dest[..cap];
    if typesize == 2 && clevel <= 5 && len >= 128 && len.is_multiple_of(2) && prefers_nf12(src) {
        let n = nf12::encode(src, &mut dest[1..]);
        if n > 0 && n + 1 < len {
            dest[0] = NF12_TAG;
            return n + 1;
        }
    }
    // Level 3 rejects blocks as the lower levels do, but searches like the higher ones.
    let inner = if clevel <= 2 { 2 * clevel - 1 } else { 9 };
    let mut layout = choose_layout(src, typesize, clevel);
    if clevel <= 3
        && layout == BLOSC_BITSHUFFLE
        && skip_bitshuffle(src, typesize, 2 * clevel - 1, &mut workspace.lz)
    {
        return 0;
    }

    let stride = len / typesize;
    let whole_planes = stride >= 256 && len.is_multiple_of(typesize);
    let mut can_pack = clevel >= 6 && whole_planes && stride < 1 << 24;
    let shuffled = grown(&mut workspace.shuffled, len);
    let deltas = grown(&mut workspace.deltas, len);
    let trial = grown(&mut workspace.trial, len);
    let state = &mut workspace.lz;

    // If the outer bit planes are noise, planes of bytes can save a bitshuffle and an LZ pass.
    if can_pack
        && layout == BLOSC_BITSHUFFLE
        && prefers_direct_planes(src, typesize)
        && skip_bitshuffle(src, typesize, 1, state)
    {
        let delta = suits_delta(src, typesize, clevel);
        let (bytes, scratch) = if delta {
            shuffle_to_deltas(typesize, src, shuffled, deltas);
            (deltas, shuffled)
        } else {
            filters::shuffle(typesize, src, shuffled);
            (shuffled, deltas)
        };
        let n = pack_planes(bytes, typesize, &mut dest[1..], state, scratch);
        if n > 0 && n < len - 1 {
            dest[0] = tag(MODE_PLANES, BLOSC_SHUFFLE, delta);
            return n + 1;
        }
        can_pack = false;
    }

    let shuffled = &mut workspace.shuffled[..len];
    let deltas = &mut workspace.deltas[..len];
    let mut delta = layout != BLOSC_BITSHUFFLE && suits_delta(src, typesize, clevel);
    let mut is_shuffled = true;
    match layout {
        BLOSC_SHUFFLE if delta => {
            is_shuffled = shuffle_to_deltas(typesize, src, shuffled, deltas);
        }
        BLOSC_SHUFFLE => filters::shuffle(typesize, src, shuffled),
        BLOSC_BITSHUFFLE => {
            filters::bitshuffle_with_scratch(typesize, src, shuffled, Some(deltas));
        }
        _ if delta => filters::bytedelta_forward(typesize, src, deltas),
        _ => {}
    }

    // Sparse data can do without the LZ pass, if the layout it needs is there already.
    let sampled = clevel >= 5
        && whole_planes
        && if typesize == 1 {
            layout == BLOSC_NOSHUFFLE && delta
        } else {
            layout == BLOSC_SHUFFLE
        };
    let (mut sparse, mut sparse_delta) = if sampled {
        probe_sparse(src, stride, typesize)
    } else {
        (false, false)
    };
    if sparse && (if sparse_delta { delta } else { typesize > 1 }) {
        let (bytes, tag) = if sparse_delta {
            (&*deltas, tag(MODE_LZ, layout, true))
        } else {
            if !is_shuffled {
                filters::shuffle(typesize, src, shuffled);
                is_shuffled = true;
            }
            (&*shuffled, BLOSC_SHUFFLE)
        };
        let n = try_separated(trial, state, bytes, dest, cap - 1, tag, true);
        if n > 0 {
            return n;
        }
    }

    let filtered = if delta {
        &*deltas
    } else if layout == BLOSC_NOSHUFFLE {
        src
    } else {
        &*shuffled
    };
    // `best` is the size of the payload in `dest`. Later attempts have to be smaller.
    let n = blosclz::compress_extended(i32::from(inner), filtered, &mut dest[1..], state);
    let mut best = n.max(0) as usize;
    let with_tag = |best: usize| if best > 0 { best + 1 } else { 0 };
    dest[0] = tag(MODE_LZ, layout, delta);
    if clevel < 5 || !whole_planes {
        return with_tag(best);
    }

    let mut budget = if best > 0 { best - 1 } else { cap - 1 };
    if typesize == 1 {
        let filtered_is_shuffled = layout == BLOSC_BITSHUFFLE;
        let scratch = if filtered_is_shuffled {
            &mut workspace.deltas[..len]
        } else {
            &mut workspace.shuffled[..len]
        };
        let (mode, n) = pack_bytes(clevel, src, trial, scratch, budget, best > 0, state);
        if n > 0 {
            dest[0] = mode << MODE_SHIFT;
            dest[1..=n].copy_from_slice(&trial[..n]);
            if mode == MODE_SEPARATED {
                return n + 1;
            }
            best = n;
            budget = best - 1;
        } else if sparse && sparse_delta && best <= len / 4 {
            // Only sampled with the deltas in place.
            let tag = tag(MODE_LZ, layout, delta);
            let deltas = &workspace.deltas[..len];
            let n = try_separated(trial, state, deltas, dest, budget, tag, false);
            if n > 0 {
                return n;
            }
        }
    }

    // Planes are not tried below a quarter of the size, or if LZ perhaps did not fit.
    let small = if best > 0 { best <= len / 4 } else { cap < len };
    if typesize == 1 || !small {
        sparse = false;
    } else if !sampled {
        (sparse, sparse_delta) = probe_sparse(src, stride, typesize);
    }
    let planes =
        clevel >= 7 && can_pack && (best == 0 || best * 4 > len * usize::from(10 - clevel));
    if !sparse && !planes {
        return with_tag(best);
    }

    let shuffled = &mut workspace.shuffled[..len];
    let deltas = &mut workspace.deltas[..len];
    let needs_shuffled = layout == BLOSC_BITSHUFFLE || (sparse && !sparse_delta && !is_shuffled);
    if needs_shuffled && typesize > 1 {
        filters::shuffle(typesize, src, shuffled);
    }
    if sparse {
        let bytes = if sparse_delta {
            if !delta {
                filters::bytedelta_forward(typesize, shuffled, deltas);
            }
            &*deltas
        } else {
            &*shuffled
        };
        let tag_bits = tag(MODE_LZ, BLOSC_SHUFFLE, sparse_delta);
        let n = try_separated(trial, state, bytes, dest, budget, tag_bits, false);
        if n > 0 {
            return n;
        }
        let n = pack_gaps(bytes, &mut trial[..budget]);
        if n > 0 {
            dest[0] = tag(MODE_SPARSE, BLOSC_SHUFFLE, sparse_delta);
            dest[1..=n].copy_from_slice(&trial[..n]);
            return n + 1;
        }
    }
    if planes {
        if layout == BLOSC_BITSHUFFLE {
            layout = if typesize == 1 {
                BLOSC_NOSHUFFLE
            } else {
                BLOSC_SHUFFLE
            };
            let bytes = if typesize == 1 { src } else { &*shuffled };
            delta = suits_delta(src, typesize, 9);
            if delta {
                filters::bytedelta_forward(typesize, bytes, deltas);
            }
        }
        let (bytes, scratch) = if delta {
            (&*deltas, shuffled)
        } else if layout == BLOSC_NOSHUFFLE {
            (src, shuffled)
        } else {
            (&*shuffled, deltas)
        };
        let n = pack_planes(bytes, typesize, &mut trial[..budget], state, scratch);
        if n > 0 {
            dest[0] = tag(MODE_PLANES, layout, delta);
            dest[1..=n].copy_from_slice(&trial[..n]);
            best = n;
        }
    }
    with_tag(best)
}

fn tag(mode: u8, layout: u8, delta: bool) -> u8 {
    mode << MODE_SHIFT | if delta { DELTA_FLAG } else { 0 } | layout
}

/// Encodings for items of one byte, tried on the original bytes because deltas turn an
/// isolated value into a pair. Writes to `out`; returns the mode and the size or 0.
fn pack_bytes(
    clevel: u8,
    src: &[u8],
    out: &mut [u8],
    workspace: &mut [u8],
    budget: usize,
    have_best: bool,
    state: &mut blosclz::HashState,
) -> (u8, usize) {
    let sample = Sample::new(src);
    if sample.zeros >= 205 {
        let half = src.len() / 2;
        // If LZ did not fit, gaps and values may take more than the output has room for.
        let limit = if have_best { budget.min(half) } else { half };
        let n = pack_separated(src, limit, workspace, out, state, false);
        if n > 0 && n <= budget {
            return (MODE_SEPARATED, n);
        }
        return (MODE_SPARSE, pack_gaps(src, &mut out[..budget]));
    }
    if clevel >= 7 && sample.symbols <= 16 {
        return (MODE_PALETTE, pack_palette(src, &mut out[..budget]));
    }
    (MODE_LZ, 0)
}

/// Decode what follows the tag. The bytes in `out` are still shuffled. `scratch` has the
/// length of `out`.
fn decode_payload(
    tag: u8,
    src: &[u8],
    out: &mut [u8],
    typesize: usize,
    scratch: &mut [u8],
) -> Option<()> {
    if src.is_empty() || out.is_empty() {
        return None;
    }
    let layout = tag & LAYOUT_MASK;
    let byte_layout = if typesize == 1 {
        BLOSC_NOSHUFFLE
    } else {
        BLOSC_SHUFFLE
    };
    match tag >> MODE_SHIFT {
        MODE_LZ => (blosclz::decompress_extended(src, out) == out.len() as i32).then_some(()),
        MODE_PALETTE if typesize == 1 && tag & 7 == 0 => unpack_palette(src, out),
        MODE_SPARSE if layout == byte_layout && (typesize > 1 || tag & 7 == 0) => {
            unpack_gaps(src, out)
        }
        MODE_SEPARATED if layout == byte_layout => unpack_separated(src, out, scratch),
        MODE_PLANES if layout != BLOSC_BITSHUFFLE => unpack_planes(src, out, typesize, scratch),
        _ => None,
    }
}

/// Decompress a block of items of `typesize` bytes into all of `dest`.
///
/// Returns the size of `dest`, or an error code if `src` is damaged.
pub(crate) fn decompress(typesize: usize, src: &[u8], dest: &mut [u8]) -> i32 {
    let Ok(len) = i32::try_from(dest.len()) else {
        return BLOSC2_ERROR_CODEC_SUPPORT;
    };
    let decoded = with_workspace(|workspace| decompress_in(workspace, typesize, src, dest));
    decoded.map_or(BLOSC2_ERROR_DATA, |()| len)
}

fn decompress_in(
    workspace: &mut Workspace,
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
) -> Option<()> {
    let (&tag, src) = src.split_first()?;
    if src.is_empty() || typesize == 0 {
        return None;
    }
    if tag == NF12_TAG {
        return if typesize == 2 {
            nf12::decode(src, dest)
        } else {
            None
        };
    }
    let layout = tag & LAYOUT_MASK;
    let delta = tag & DELTA_FLAG != 0;
    let byte_layout = if typesize == 1 {
        BLOSC_NOSHUFFLE
    } else {
        BLOSC_SHUFFLE
    };
    if tag & RESERVED_MASK != 0
        || (layout != byte_layout && layout != BLOSC_BITSHUFFLE)
        || (layout == BLOSC_BITSHUFFLE && delta)
    {
        return None;
    }

    let shuffled = grown(&mut workspace.shuffled, dest.len());
    if layout == BLOSC_NOSHUFFLE {
        if delta {
            decode_payload(tag, src, shuffled, typesize, dest)?;
            filters::bytedelta_backward(typesize, shuffled, dest);
        } else {
            decode_payload(tag, src, dest, typesize, shuffled)?;
        }
        return Some(());
    }
    if delta {
        decode_payload(tag, src, shuffled, typesize, dest)?;
        if filters::unshuffle_bytedelta(typesize, shuffled, dest) {
            return Some(());
        }
        let deltas = grown(&mut workspace.deltas, dest.len());
        filters::bytedelta_backward(typesize, shuffled, deltas);
        filters::unshuffle(typesize, deltas, dest);
        return Some(());
    }
    decode_payload(tag, src, shuffled, typesize, dest)?;
    if layout == BLOSC_BITSHUFFLE {
        let scratch = grown(&mut workspace.deltas, dest.len());
        filters::bitunshuffle_with_scratch(typesize, shuffled, dest, Some(scratch));
    } else {
        filters::unshuffle(typesize, shuffled, dest);
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The random numbers of upstream's tests.
    struct Random(u32);

    impl Random {
        fn byte(&mut self) -> u8 {
            self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (self.0 >> 24) as u8
        }
    }

    /// Compress a block of items, check the way back and the exact size limit, and return
    /// the result.
    fn encode(clevel: u8, typesize: usize, src: &[u8]) -> Vec<u8> {
        let mut dest = vec![0; src.len()];
        let len = compress(clevel, typesize, src, &mut dest) as usize;
        dest.truncate(len);
        if len > 0 {
            let mut back = vec![1; src.len()];
            assert_eq!(decompress(typesize, &dest, &mut back), src.len() as i32);
            assert!(back == src);
        }
        dest
    }

    fn decode(tag: u8, src: &[u8], len: usize) -> Option<Vec<u8>> {
        let mut out = vec![0xa5; len];
        decode_payload(tag, src, &mut out, 1, &mut vec![0; len]).map(|()| out)
    }

    // Upstream: test_blizz.c, check_tag
    #[test]
    fn modes_for_single_bytes() {
        const LEN: usize = 32768;
        for (clevel, mode) in (1..=6)
            .map(|clevel| (clevel, MODE_LZ))
            .chain([(7, MODE_PALETTE), (7, MODE_SPARSE)])
            .chain((7..=9).map(|clevel| (clevel, MODE_PLANES)))
        {
            let mut random = Random(1234);
            let src: Vec<u8> = (0..LEN)
                .map(|i| match mode {
                    MODE_PALETTE => (random.byte() & 15).wrapping_mul(17),
                    MODE_SPARSE if random.byte() < 12 => random.byte() | 1,
                    MODE_SPARSE => 0,
                    MODE_PLANES => (random.byte() & 63).wrapping_mul(197),
                    _ => [0xaa, 0x55][i % 2],
                })
                .collect();
            let mut encoded = encode(clevel, 1, &src);
            assert_eq!(encoded[0] >> MODE_SHIFT, mode, "level {clevel}");
            if mode == MODE_LZ {
                assert_eq!(encoded[0], 0);
            }
            if mode == MODE_PLANES {
                assert_eq!(encoded[1], PLANE_HUFFMAN);
                for len in LEN - 3..=LEN {
                    let encoded = encode(clevel, 1, &src[..len]);
                    let mut dest = vec![0; encoded.len()];
                    let size = compress(clevel, 1, &src[..len], &mut dest);
                    assert_eq!(size as usize, encoded.len());
                    dest.pop();
                    assert_eq!(compress(clevel, 1, &src[..len], &mut dest), 0);
                }
                let mut out = vec![0; LEN];
                encoded[6] = 3; // Three codes of one bit cannot fit.
                assert!(decompress(1, &encoded, &mut out) < 0);
                encoded[1] = 255;
                assert!(decompress(1, &encoded, &mut out) < 0);
            }
            for bad in [3, 6, 5 << 3, 6 << 3, 7 << 3, 0x40, 0x80] {
                encoded[0] = bad;
                assert!(decompress(1, &encoded, &mut vec![0; LEN]) < 0);
            }
        }
    }

    // Upstream: test_blizz.c, check_repetitive_planes
    #[test]
    fn layouts_of_repetitive_planes() {
        const LEN: usize = 32768;
        let mut src = vec![0; LEN];
        for (i, item) in src.as_chunks_mut::<4>().0.iter_mut().enumerate() {
            // Two planes that vary completely, five changes in the first 63 pairs, and padding.
            item[0] = [0, 255][i % 2];
            item[1] = item[0];
            item[2] = (i / 12) as u8;
        }
        for clevel in [3, 4] {
            assert_eq!(choose_layout(&src, 4, clevel), BLOSC_SHUFFLE);
            assert_eq!(encode(clevel, 4, &src)[0] & 7, BLOSC_SHUFFLE | DELTA_FLAG);
        }
        // Without padding only the low levels favor deltas.
        for i in 0..64 {
            src[4 * i + 3] = (i / 12) as u8;
        }
        assert_eq!(choose_layout(&src, 4, 2), BLOSC_SHUFFLE);
        assert_eq!(choose_layout(&src, 4, 3), BLOSC_BITSHUFFLE);
        for i in 0..64 {
            src[4 * i + 3] = 0;
        }
        // A sixth change.
        src[4 * 63 + 2] += 1;
        assert_eq!(choose_layout(&src, 4, 3), BLOSC_BITSHUFFLE);
        src[4 * 63 + 2] -= 1;
        for i in 0..64 {
            src[4 * i + 1] = 0;
        }
        assert_eq!(choose_layout(&src, 4, 9), BLOSC_SHUFFLE);
        // Repetitive planes must not hide the unused bits of a busy one.
        for i in 0..64 {
            src[4 * i] &= 0x0f;
        }
        assert_eq!(choose_layout(&src, 4, 1), BLOSC_BITSHUFFLE);
    }

    // Upstream: test_blizz.c, check_bitshuffle_preview
    #[test]
    fn bitshuffle_is_skipped_only_for_noise() {
        const LEN: usize = 128 * 1024;
        let mut state = blosclz::HashState::new();
        for typesize in [2, 4, 8] {
            let mut random = Random(1234);
            let mut src: Vec<u8> = (0..3 * LEN).map(|_| random.byte()).collect();
            // Only the start of the second block and the end of the third are compressible.
            for item in src.chunks_exact_mut(typesize) {
                item[1] &= 0x8f;
            }
            for i in (0..LEN).step_by(typesize) {
                src[LEN + i] &= 0xfe;
                src[2 * LEN + i + typesize - 1] &= 0x7f;
            }
            for i in (0..16).step_by(2) {
                src[LEN + i * typesize] |= 1;
                src[3 * LEN - 1 - i * typesize] |= 0x80;
            }
            for (i, block) in src.as_chunks::<LEN>().0.iter().enumerate() {
                for clevel in 1..=8 {
                    assert_eq!(choose_layout(block, typesize, clevel), BLOSC_BITSHUFFLE);
                    let skipped = skip_bitshuffle(block, typesize, clevel, &mut state);
                    assert_eq!(skipped, i == 0);
                }
                assert_eq!(encode(3, typesize, block).is_empty(), i == 0);
            }
            for (len, clevel) in [(LEN, 9), (LEN - 1, 5), (8192, 5)] {
                assert!(!skip_bitshuffle(&src[..len], typesize, clevel, &mut state));
            }
        }
    }

    // Upstream: test_blizz.c, check_direct_planes
    #[test]
    fn noisy_low_bytes_get_planes() {
        const LEN: usize = 128 * 1024;
        for counter in [false, true] {
            let mut random = Random(123);
            let src: Vec<u8> = (0..LEN)
                .map(|i| match (i % 2, counter) {
                    (0, true) => i as u8 & 254 | random.byte() >> 7,
                    (0, false) => random.byte(),
                    _ => random.byte() & 0x87,
                })
                .collect();
            assert!(skip_bitshuffle(&src, 2, 1, &mut Default::default()));
            for clevel in 4..=9 {
                let encoded = encode(clevel, 2, &src);
                let mode = if counter || clevel < 6 {
                    MODE_LZ
                } else {
                    MODE_PLANES
                };
                assert_eq!(encoded[0] >> MODE_SHIFT, mode, "level {clevel}");
                assert_eq!(compress(clevel, 2, &src, &mut [0; 24]), 0);
            }
        }
    }

    // Upstream: test_blizz.c, check_nf12_blocks
    #[test]
    fn weights_are_packed_at_the_low_levels() {
        const LEN: usize = 32768;
        let mut seed = 42u32;
        let mut weights = vec![0; LEN];
        let mut counter = vec![0; LEN];
        for i in (0..LEN).step_by(2) {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            weights[i] = (seed >> 16) as u8;
            weights[i + 1] = 0x3c | ((seed >> 24) as u8 & 0x83);
            counter[i] = (i / 2) as u8;
            counter[i + 1] = (i >> 9) as u8;
        }
        let rows = weights[..512].repeat(LEN / 512);
        // Padding and an outlier.
        weights[..128].fill(0);
        weights[LEN / 2 + 1] = 0;
        for clevel in 1..=9 {
            let mut encoded = encode(clevel, 2, &weights);
            assert_eq!(encoded[0] == NF12_TAG, clevel <= 5);
            assert_ne!(encode(clevel, 2, &counter)[0], NF12_TAG);
            assert_ne!(encode(clevel, 2, &rows)[0], NF12_TAG);
            if clevel <= 5 {
                let mut out = vec![0; LEN];
                encoded[0] |= BLOSC_SHUFFLE;
                assert!(decompress(2, &encoded, &mut out) < 0);
                encoded[0] = NF12_TAG;
                assert!(decompress(4, &encoded, &mut out) < 0);
                encoded[1] = 0;
                assert!(decompress(2, &encoded, &mut out) < 0);
            }
        }
    }

    // Upstream: test_blizz.c, check_sparse_blocks and check_separated_bytes
    #[test]
    fn sparse_blocks_are_separated() {
        const LEN: usize = 65532;
        for delta in [false, true] {
            let mut random = Random(1234);
            let mut label = [0; 4];
            let mut wide = Vec::new();
            for i in (0..LEN).step_by(4) {
                for label in &mut label {
                    if i % 128 == 0 {
                        *label = random.byte() | 1;
                    }
                    wide.push(match (delta, i % 188) {
                        (true, _) => *label,
                        (false, 0) => random.byte(),
                        _ => 0,
                    });
                }
            }
            wide[LEN - 1] = 23;
            let narrow: Vec<u8> = (0..65536)
                .map(|i| match (delta, i % 32) {
                    (true, _) => (i / 48) as u8,
                    (false, 1) => random.byte() | 1,
                    _ => 0,
                })
                .collect();
            for clevel in 5..=9 {
                let encoded = encode(clevel, 4, &wide);
                assert_eq!(encoded[0], tag(MODE_SEPARATED, BLOSC_SHUFFLE, delta));
                let encoded = encode(clevel, 1, &narrow);
                assert_eq!(encoded[0], tag(MODE_SEPARATED, BLOSC_NOSHUFFLE, delta));
                let mut exact = vec![0; encoded.len()];
                let len = compress(clevel, 1, &narrow, &mut exact);
                assert_eq!(len as usize, encoded.len());
            }
        }
    }

    // Upstream: test_blizz.c, check_separated_payload
    #[test]
    fn damaged_separated_payloads() {
        const VALUES: usize = 129;
        const GAPS: usize = VALUES + 1;
        const LEN: usize = VALUES + 255;
        const TAG: u8 = MODE_SEPARATED << MODE_SHIFT;
        let mut payload = vec![GAPS as u8, 0, VALUES as u8, 0, GAPS as u8, 0];
        payload.push(255);
        payload.resize(6 + GAPS, 0);
        let mut values = [0; VALUES];
        let mut state = blosclz::HashState::new();
        let len = blosclz::compress_extended(9, &[42; VALUES], &mut values, &mut state);
        payload.extend(&values[..len as usize]);

        let out = decode(TAG, &payload, LEN).unwrap();
        assert!(out[..255].iter().all(|&byte| byte == 0));
        assert!(out[255..].iter().all(|&byte| byte == 42));
        assert!(decode(TAG, &payload, LEN - 1).is_none());
        assert!(decode(TAG, &payload[..payload.len() - 1], LEN).is_none());
        assert!(decode(TAG, &payload[..5], LEN).is_none());
        payload[7] = 255; // More continuations than the lengths allow.
        assert!(decode(TAG, &payload, LEN).is_none());
        payload[6..8].fill(0); // One gap too many.
        assert!(decode(TAG, &payload, LEN).is_none());
        payload[4] = 0;
        assert!(decode(TAG, &payload, LEN).is_none());
    }

    // Upstream: test_blizz.c, check_sparse_planes and check_tokens
    #[test]
    fn steps_in_planes() {
        const LEN: usize = 65536;
        let mut random = Random(1234);
        let mut high = 0u8;
        let mut src = Vec::new();
        for _ in 0..LEN / 4 {
            src.extend([(); 3].map(|()| random.byte()));
            let r = random.byte();
            if r < 8 {
                high = high.wrapping_add(if r & 1 == 1 { 1 } else { 255 });
            }
            src.push(high);
        }
        for clevel in [8, 9] {
            let encoded = encode(clevel, 4, &src);
            assert_eq!(encoded[0] >> MODE_SHIFT, MODE_PLANES);
            let mut pos = 1;
            for _ in 0..3 {
                pos += 4 + load24(&encoded[pos + 1..]);
            }
            assert_eq!(encoded[pos], PLANE_STEPS);
        }

        const TAG: u8 = MODE_PLANES << MODE_SHIFT;
        // A gap of 126, then one of 127, then another value.
        let mut plane = [PLANE_STEPS, 6, 0, 0, 253, 0, 2, 255, 0, 42];
        let out = decode(TAG, &plane, 256).unwrap();
        assert_eq!((out[126], out[254], out[255]), (1, 255, 42));
        assert!(decode(TAG, &plane, 255).is_none());
        plane[8] = 127;
        assert!(decode(TAG, &plane, 256).is_none());
        plane[1] = 4;
        assert!(decode(TAG, &plane[..8], 256).is_none());
        plane[1] = 2;
        assert!(decode(TAG, &plane[..6], 256).is_none());

        assert!(decode(MODE_PALETTE << MODE_SHIFT, &[3, 11, 12, 13, 3], 4).is_none());
        assert!(decode(MODE_SPARSE << MODE_SHIFT, &[255, 255], 262_147).is_none());
    }

    // Upstream: test_blizz.c, check_huffman_streams
    #[test]
    fn damaged_huffman_streams() {
        const TAG: u8 = MODE_PLANES << MODE_SHIFT;
        // Two codes of one bit, four streams, and one more bit in the last.
        let mut plane = vec![PLANE_HUFFMAN, 56, 0, 0, 7];
        plane.extend([2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 13, 42]);
        plane.extend([8, 0, 0, 8, 0, 0, 8, 0, 0]);
        plane.extend([0x55; 32]);
        plane.push(0);
        let out = decode(TAG, &plane, 258).unwrap();
        assert_eq!(out[0], 7);
        for (i, &byte) in out.iter().enumerate().skip(1) {
            assert_eq!(byte, [42, 13][i % 2]);
        }
        for len in 1..56 {
            plane[1] = len;
            assert!(decode(TAG, &plane[..usize::from(len) + 4], 258).is_none());
        }
        plane[1] = 56;
        let last = plane.len() - 1;
        for (pos, value) in [
            (last, 1), // Padding that is not zero.
            (18, 9),   // One more byte in the first stream.
            (17, 13),  // The same symbol again.
            (5, 1),    // Too few codes.
            (5, 3),    // Too many codes.
            (0, 2),    // A reserved encoding.
        ] {
            let mut damaged = plane.clone();
            damaged[pos] = value;
            assert!(decode(TAG, &damaged, 258).is_none(), "{pos} {value}");
        }
    }

    // Upstream: test_blizz.c, check_huffman_depths
    #[test]
    fn huffman_codes_are_cut_at_eleven_bits() {
        let mut src = Vec::new();
        let (mut count, mut next) = (1, 1);
        for symbol in 10..24 {
            src.resize(src.len() + count, symbol);
            (count, next) = (next, count + next);
        }
        for i in src.len()..4092 {
            src.push(if i % 2 == 1 { 1 } else { (i % 9) as u8 });
        }
        let mut random = 1234u32;
        for i in (1..src.len()).rev() {
            random = random.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            src.swap(i, (random % (i as u32 + 1)) as usize);
        }
        for len in 4092..4096 {
            src.resize(len, 0);
            src[len - 1] = 1;
            let encoded = encode(9, 1, &src);
            assert_eq!(encoded[0] >> MODE_SHIFT, MODE_PLANES);
            assert_eq!(encoded[1], PLANE_HUFFMAN);
            assert_ne!(encoded[16], 0); // The number of codes with 11 bits.
            let mut dest = vec![0; encoded.len()];
            assert_eq!(compress(9, 1, &src, &mut dest) as usize, encoded.len());
            dest.pop();
            assert_eq!(compress(9, 1, &src, &mut dest), 0);
        }
    }

    // Upstream: test_blizz.c, check_huffman_steps
    #[test]
    fn steps_with_huffman_codes() {
        const LEN: usize = 131_072;
        let mut random = Random(1234);
        let mut walks = [0u8; 2];
        let src: Vec<u8> = (0..LEN)
            .map(|i| {
                let r = random.byte();
                if r < 32 {
                    walks[i % 2] = walks[i % 2].wrapping_add(if r & 1 == 1 { 1 } else { 255 });
                }
                walks[i % 2]
            })
            .collect();
        let mut encoded = encode(9, 2, &src);
        assert!(encoded.len() < LEN / 10);
        assert_eq!(encoded[0] >> MODE_SHIFT, MODE_PLANES);
        assert_eq!(encoded[1], PLANE_PACKED_STEPS);
        for bad in [255, 0] {
            encoded[5..8].fill(bad);
            assert!(decompress(2, &encoded, &mut vec![0; LEN]) < 0);
        }
    }

    // Upstream: test_blizz.c, check_plane_budget
    #[test]
    fn planes_are_tried_later_at_level_seven() {
        let mut random = Random(1234);
        let src: Vec<u8> = (0..32768)
            .flat_map(|_| [(random.byte() & 63).wrapping_mul(197), 0])
            .collect();
        let encoded = [7, 8, 9].map(|clevel| encode(clevel, 2, &src));
        assert_eq!(encoded[0][0] >> MODE_SHIFT, MODE_LZ);
        assert_eq!(encoded[1][0] >> MODE_SHIFT, MODE_PLANES);
        assert!(encoded[1].len() < encoded[0].len());
        assert_eq!(encoded[2], encoded[1]);
    }

    #[test]
    fn damaged_blocks_are_safe() {
        let mut random = Random(99);
        let mut blocks = Vec::new();
        for (typesize, mask) in [(1, 7), (2, 255), (4, 1), (8, 63), (3, 15)] {
            let len = 24 * 128;
            let mut value = 0u8;
            let src: Vec<u8> = (0..len)
                .map(|i| {
                    if random.byte() < 40 {
                        value = value.wrapping_add(random.byte() & mask);
                    }
                    if i % typesize == 0 {
                        random.byte() & mask
                    } else {
                        value
                    }
                })
                .collect();
            for clevel in [1, 5, 7, 9] {
                let encoded = encode(clevel, typesize, &src);
                if !encoded.is_empty() {
                    blocks.push((typesize, len, encoded));
                }
            }
        }
        assert!(blocks.len() > 8);
        let rounds = if cfg!(miri) { 2 } else { 400 };
        for (typesize, len, block) in blocks {
            for _ in 0..rounds {
                let mut damaged = block.clone();
                for _ in 0..1 + random.byte() % 3 {
                    let pos = usize::from(random.byte()) << 8 | usize::from(random.byte());
                    // Mostly in the headers.
                    let end = if random.byte() < 128 {
                        40
                    } else {
                        damaged.len()
                    };
                    let end = end.min(damaged.len());
                    damaged[pos % end] = random.byte();
                }
                if random.byte() < 32 {
                    damaged.truncate(usize::from(random.byte()));
                }
                for (typesize, len) in [(typesize, len), (typesize, len - 5), (1, len), (2, len)] {
                    decompress(typesize, &damaged, &mut vec![0; len]);
                }
            }
        }
    }
}
