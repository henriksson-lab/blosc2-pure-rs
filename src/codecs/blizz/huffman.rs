//! Canonical Huffman coding of one byte plane in four streams that share a codebook.
//!
//! The first byte is stored as it is. Then follow the number of codes of each length from 1
//! to 11 bits, the symbols in code order, the sizes of the first three streams as 24-bit
//! numbers, and the streams, each for a quarter of the plane.

const MAX_BITS: usize = 11;
const SLOTS: usize = 1 << MAX_BITS;
/// Bytes of the code counts and the stream sizes.
const FIXED_HEADER: usize = MAX_BITS + 9;

/// Per 11 bits of input: the bits used (low six bits), the number of symbols (next two), and
/// up to three symbols above them.
type Table = [u32; SLOTS];

#[inline(always)]
pub(super) fn load24(src: &[u8]) -> usize {
    usize::from(src[0]) | usize::from(src[1]) << 8 | usize::from(src[2]) << 16
}

#[inline(always)]
pub(super) fn store24(dest: &mut [u8], n: usize) {
    dest[..3].copy_from_slice(&(n as u32).to_le_bytes()[..3]);
}

/// Sort the used symbols by weight, and count the codes of each length. Returns the number
/// of symbols, or 0 if there are fewer than two.
fn code_lengths(src: &[u8], symbols: &mut [u8; 256], counts: &mut [usize; MAX_BITS + 1]) -> usize {
    let mut hist = [[0u32; 256]; 4];
    let (quads, rest) = src.as_chunks::<4>();
    for quad in quads {
        for (hist, &byte) in hist.iter_mut().zip(quad) {
            hist[usize::from(byte)] += 1;
        }
    }
    for &byte in rest {
        hist[0][usize::from(byte)] += 1;
    }
    // Every used symbol takes at least one slot of the table.
    let min_weight = (src.len() / SLOTS) as u32;
    let mut weight = [0u32; 511];
    let mut n = 0;
    for byte in 0..256 {
        let count: u32 = hist.iter().map(|hist| hist[byte]).sum();
        if count == 0 {
            continue;
        }
        let count = count.max(min_weight);
        let mut i = n;
        n += 1;
        while i > 0 && count < weight[i - 1] {
            weight[i] = weight[i - 1];
            symbols[i] = symbols[i - 1];
            i -= 1;
        }
        weight[i] = count;
        symbols[i] = byte as u8;
    }
    if n < 2 {
        return 0;
    }
    // The merged subtrees come out in order of weight, so they are a second sorted queue.
    let mut parent = [0usize; 511];
    let (mut leaf, mut tree) = (0, n);
    for i in n..2 * n - 1 {
        for _ in 0..2 {
            let take_leaf = leaf < n && (tree == i || weight[leaf] <= weight[tree]);
            let next = if take_leaf { &mut leaf } else { &mut tree };
            let child = *next;
            *next += 1;
            parent[child] = i;
            weight[i] += weight[child];
        }
    }
    // Turn the links to parents into depths. Cutting long codes overfills the table.
    parent[2 * n - 2] = 0;
    let mut slots = 0;
    for i in (0..2 * n - 2).rev() {
        let depth = parent[parent[i]] + 1;
        parent[i] = depth;
        if i < n {
            let depth = depth.min(MAX_BITS);
            counts[depth] += 1;
            slots += SLOTS >> depth;
        }
    }
    // Split a shorter leaf and drop one of the longest, which frees one slot.
    while slots > SLOTS {
        let mut depth = MAX_BITS - 1;
        while counts[depth] == 0 {
            depth -= 1;
        }
        counts[depth] -= 1;
        counts[depth + 1] += 2;
        counts[MAX_BITS] -= 1;
        slots -= 1;
    }
    n
}

/// Write one stream. `codes` has the code above six bits with its length. Returns 0 if
/// `out` is too small.
#[inline(always)]
fn write_stream_core(src: &[u8], out: &mut [u8], codes: &[u32; 256]) -> usize {
    let mut bits = 0u64;
    let mut used = 0u32;
    let mut pos = 0;
    let (fives, _) = src.as_chunks::<5>();
    let mut done = 0;
    for five in fives {
        let Some(window) = out
            .get_mut(pos..)
            .and_then(|out| out.first_chunk_mut::<8>())
        else {
            break;
        };
        // Five codes have at most 55 bits, and at most 7 are left from before.
        let mut total = 0u32;
        let mut group = 0u64;
        for &byte in five.iter().rev() {
            let entry = codes[usize::from(byte)];
            group |= u64::from(entry >> 6) << (total & 63);
            total = total.wrapping_add(entry);
        }
        bits = (bits << (total & 63)) | group;
        used += total & 63;
        *window = (bits << (64u32.wrapping_sub(used) & 63)).to_be_bytes();
        pos += (used >> 3) as usize;
        used &= 7;
        done += 5;
    }
    for &byte in &src[done..] {
        let entry = codes[usize::from(byte)];
        bits = (bits << (entry & 63)) | u64::from(entry >> 6);
        used += entry & 63;
        while used >= 8 {
            let Some(out) = out.get_mut(pos) else {
                return 0;
            };
            used -= 8;
            *out = (bits >> used) as u8;
            pos += 1;
        }
    }
    if used > 0 {
        let Some(out) = out.get_mut(pos) else {
            return 0;
        };
        *out = (bits << (8 - used)) as u8;
        pos += 1;
    }
    pos
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "bmi2")]
fn write_stream_bmi2(src: &[u8], out: &mut [u8], codes: &[u32; 256]) -> usize {
    write_stream_core(src, out, codes)
}

fn write_stream(src: &[u8], out: &mut [u8], codes: &[u32; 256]) -> usize {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("bmi2") {
        // SAFETY: the CPU has BMI2.
        return unsafe { write_stream_bmi2(src, out, codes) };
    }
    write_stream_core(src, out, codes)
}

/// Encode `src` into `dest`. Returns 0 if it does not fit or cannot be encoded.
pub(super) fn encode(src: &[u8], dest: &mut [u8]) -> usize {
    if dest.len() <= 1 {
        return 0;
    }
    // The first byte of a delta plane is no delta, and could add a symbol.
    let (Some((&first, src)), Some((dest_first, out))) =
        (src.split_first(), dest.split_first_mut())
    else {
        return 0;
    };
    *dest_first = first;
    let mut counts = [0; MAX_BITS + 1];
    let mut symbols = [0; 256];
    let n = code_lengths(src, &mut symbols, &mut counts);
    // 256 codes of eight bits do not fit the count, and save nothing.
    if n == 0 || counts[8] == 256 || out.len() <= FIXED_HEADER + n {
        return 0;
    }
    let (header, mut out) = out.split_at_mut(FIXED_HEADER + n);
    let (code_counts, header) = header.split_at_mut(MAX_BITS);
    let (code_order, sizes) = header.split_at_mut(n);
    let mut codes = [0u32; 256];
    let mut code = 0u32;
    let mut k = 0;
    for bits in 1..=MAX_BITS {
        code_counts[bits - 1] = counts[bits] as u8;
        code <<= 1;
        for _ in 0..counts[bits] {
            let symbol = symbols[n - 1 - k];
            code_order[k] = symbol;
            codes[usize::from(symbol)] = code << 6 | bits as u32;
            code += 1;
            k += 1;
        }
    }
    let quarter = src.len() / 4;
    let mut len = 1 + FIXED_HEADER + n;
    for i in 0..4 {
        let end = if i == 3 { src.len() } else { (i + 1) * quarter };
        let bytes = write_stream(&src[i * quarter..end], out, &codes);
        if bytes == 0 {
            return 0;
        }
        if i < 3 {
            store24(&mut sizes[3 * i..], bytes);
        }
        out = &mut out[bytes..];
        len += bytes;
    }
    len
}

/// How the decoding loop handles table entries.
#[derive(Clone, Copy)]
enum Stride {
    /// Use one symbol of every entry.
    One,
    /// Every entry has two symbols.
    Two,
    Variable,
}

/// The codebook of a plane, for decoding.
struct Codebook {
    table: Table,
    /// Code length of each symbol, for the end of a stream.
    lengths: [u8; 256],
    stride: Stride,
    /// Bytes that the counts and symbols take.
    size: usize,
}

/// Read the codebook at the start of `src`. `len` is the length of the plane.
fn read_codebook(src: &[u8], len: usize) -> Option<Codebook> {
    let max_symbols = src.len().checked_sub(FIXED_HEADER)?.min(256);
    let (counts, symbols) = src.split_at(MAX_BITS);
    let mut lengths = [0u8; 256];
    let mut code_bits = [0u8; 256];
    let (mut n, mut slots, mut longest) = (0, 0, 0);
    for (bits, &count) in (1..).zip(counts) {
        let count = usize::from(count);
        if count > 0 {
            longest = bits;
        }
        if n + count > max_symbols {
            return None;
        }
        for &symbol in &symbols[n..n + count] {
            let length = &mut lengths[usize::from(symbol)];
            if *length != 0 {
                return None;
            }
            *length = bits as u8;
        }
        code_bits[n..n + count].fill(bits as u8);
        n += count;
        slots += count * (SLOTS >> bits);
    }
    if slots != SLOTS {
        return None;
    }

    // The average number of bits per symbol decides how much work the table is worth.
    let pairs = src.len() * 8 < len * 6;
    let fixed_pairs = longest <= MAX_BITS / 2;
    let triples = !fixed_pairs && src.len() * 16 < len * 7;
    let stride = match (pairs, fixed_pairs) {
        (false, _) => Stride::One,
        (true, true) => Stride::Two,
        (true, false) => Stride::Variable,
    };

    // Short codes come first. For each prefix, fill the slots of the longest sequences first.
    let symbols = &symbols[..n];
    let code_bits = &code_bits[..n];
    let mut table = [0; SLOTS];
    let mut pos = 0;
    let mut fill_to = |end: usize, entry: u32| {
        table[pos..end].fill(entry);
        pos = end;
    };
    let codes = || symbols.iter().zip(code_bits);
    let mut one_start = 0;
    for (&symbol, &bits) in codes() {
        let bits = usize::from(bits);
        let one = u32::from(symbol) << 8 | 1 << 6 | bits as u32;
        let mut two_start = one_start;
        for (&symbol, &bits2) in codes().take_while(|_| pairs) {
            let bits = bits + usize::from(bits2);
            if bits > MAX_BITS {
                break;
            }
            let two = (one + (1 << 6) + u32::from(bits2)) | u32::from(symbol) << 16;
            let mut three_start = two_start;
            for (&symbol, &bits3) in codes().take_while(|_| triples) {
                let bits = bits + usize::from(bits3);
                if bits > MAX_BITS {
                    break;
                }
                let three = (two + (1 << 6) + u32::from(bits3)) | u32::from(symbol) << 24;
                three_start += SLOTS >> bits;
                fill_to(three_start, three);
            }
            two_start += SLOTS >> bits;
            fill_to(two_start, two);
        }
        one_start += SLOTS >> bits;
        fill_to(one_start, one);
    }
    Some(Codebook {
        table,
        lengths,
        stride,
        size: MAX_BITS + n,
    })
}

/// One of the four streams while it is decoded.
struct Stream<'a> {
    src: &'a [u8],
    /// Position in `src` in bits.
    bit: usize,
    out: &'a mut [u8],
    /// Bytes written to `out`.
    done: usize,
}

/// The next bits of a stream, at least 57 of them, starting at the highest.
///
/// # Safety
///
/// `bit + 64 <= src.len() * 8`.
#[inline(always)]
unsafe fn load_bits(src: &[u8], bit: usize) -> u64 {
    debug_assert!(bit + 64 <= src.len() * 8);
    // SAFETY: as the caller promises. A check of every load makes decoding clearly slower.
    let bytes = unsafe { src.as_ptr().add(bit >> 3).cast::<[u8; 8]>().read() };
    u64::from_be_bytes(bytes) << (bit & 7)
}

/// Decode the streams together while no end is near. Every entry gives `STRIDE` symbols, so
/// all outputs advance alike.
#[inline(always)]
fn read_fixed_core<const STRIDE: usize>(streams: &mut [Stream; 4], table: &Table, quarter: usize) {
    let [s0, s1, s2, s3] = streams;
    let last_bits = |s: &Stream| (s.src.len() * 8).checked_sub(64);
    let (Some(e0), Some(e1), Some(e2), Some(e3)) =
        (last_bits(s0), last_bits(s1), last_bits(s2), last_bits(s3))
    else {
        return;
    };
    let (mut b0, mut b1, mut b2, mut b3) = (s0.bit, s1.bit, s2.bit, s3.bit);
    let step = 5 * STRIDE;
    let mut outs = s0.out[..quarter]
        .chunks_exact_mut(step)
        .zip(s1.out[..quarter].chunks_exact_mut(step))
        .zip(s2.out[..quarter].chunks_exact_mut(step))
        .zip(s3.out[..quarter].chunks_exact_mut(step));
    let mut done = 0;
    while b0 <= e0 && b1 <= e1 && b2 <= e2 && b3 <= e3 {
        let Some((((o0, o1), o2), o3)) = outs.next() else {
            break;
        };
        // Five entries use at most 55 bits.
        // SAFETY: the loop just checked all positions.
        let mut w0 = unsafe { load_bits(s0.src, b0) };
        let mut w1 = unsafe { load_bits(s1.src, b1) };
        let mut w2 = unsafe { load_bits(s2.src, b2) };
        let mut w3 = unsafe { load_bits(s3.src, b3) };
        for k in 0..5 {
            macro_rules! step {
                ($word:ident, $bit:ident, $out:ident) => {
                    let entry = table[($word >> (64 - MAX_BITS)) as usize];
                    let symbols = (entry >> 8).to_le_bytes();
                    $out[k * STRIDE..(k + 1) * STRIDE].copy_from_slice(&symbols[..STRIDE]);
                    $word <<= entry & 63;
                    $bit += (entry & 63) as usize;
                };
            }
            step!(w0, b0, o0);
            step!(w1, b1, o1);
            step!(w2, b2, o2);
            step!(w3, b3, o3);
        }
        done += step;
    }
    for (stream, bit) in [s0, s1, s2, s3].into_iter().zip([b0, b1, b2, b3]) {
        stream.bit = bit;
        stream.done = done;
    }
}

/// [`read_fixed_core`] for entries with one to three symbols.
#[inline(always)]
fn read_variable_core(streams: &mut [Stream; 4], table: &Table, quarter: usize) {
    let [s0, s1, s2, s3] = streams;
    let last_bits = |s: &Stream| (s.src.len() * 8).checked_sub(64);
    let (Some(e0), Some(e1), Some(e2), Some(e3), Some(limit)) = (
        last_bits(s0),
        last_bits(s1),
        last_bits(s2),
        last_bits(s3),
        quarter.checked_sub(16),
    ) else {
        return;
    };
    assert!([&s0, &s1, &s2, &s3].iter().all(|s| s.out.len() >= quarter));
    let (mut b0, mut b1, mut b2, mut b3) = (s0.bit, s1.bit, s2.bit, s3.bit);
    let (mut d0, mut d1, mut d2, mut d3) = (0, 0, 0, 0);
    while d0 <= limit
        && d1 <= limit
        && d2 <= limit
        && d3 <= limit
        && b0 <= e0
        && b1 <= e1
        && b2 <= e2
        && b3 <= e3
    {
        // SAFETY: the loop just checked all positions.
        let mut w0 = unsafe { load_bits(s0.src, b0) };
        let mut w1 = unsafe { load_bits(s1.src, b1) };
        let mut w2 = unsafe { load_bits(s2.src, b2) };
        let mut w3 = unsafe { load_bits(s3.src, b3) };
        for _ in 0..5 {
            macro_rules! step {
                ($word:ident, $bit:ident, $stream:ident, $pos:ident) => {
                    let entry = table[($word >> (64 - MAX_BITS)) as usize];
                    let symbols = (entry >> 8).to_le_bytes();
                    debug_assert!($pos + 4 <= $stream.out.len());
                    // SAFETY: the position was at most `quarter - 16` before these five
                    // steps, and each of them adds at most 3. So the last store ends at
                    // `quarter` or before, which is inside of `out`. Checks here would take
                    // a quarter of the time.
                    unsafe {
                        $stream
                            .out
                            .as_mut_ptr()
                            .add($pos)
                            .cast::<[u8; 4]>()
                            .write(symbols)
                    };
                    $pos += (entry >> 6 & 3) as usize;
                    $word <<= entry & 63;
                    $bit += (entry & 63) as usize;
                };
            }
            step!(w0, b0, s0, d0);
            step!(w1, b1, s1, d1);
            step!(w2, b2, s2, d2);
            step!(w3, b3, s3, d3);
        }
    }
    let ends = [(b0, d0), (b1, d1), (b2, d2), (b3, d3)];
    for (stream, (bit, done)) in [s0, s1, s2, s3].into_iter().zip(ends) {
        stream.bit = bit;
        stream.done = done;
    }
}

/// The three loops, not inlined, so that the compiler has all registers for each of them.
macro_rules! readers {
    ($(#[$attr:meta])* $fixed:ident, $variable:ident) => {
        $(#[$attr])*
        #[inline(never)]
        fn $fixed<const STRIDE: usize>(
            streams: &mut [Stream; 4],
            table: &Table,
            quarter: usize,
        ) {
            read_fixed_core::<STRIDE>(streams, table, quarter);
        }

        $(#[$attr])*
        #[inline(never)]
        fn $variable(streams: &mut [Stream; 4], table: &Table, quarter: usize) {
            read_variable_core(streams, table, quarter);
        }
    };
}
readers!(read_fixed, read_variable);
#[cfg(target_arch = "x86_64")]
readers!(
    #[target_feature(enable = "bmi2")]
    read_fixed_bmi2,
    read_variable_bmi2
);

fn read_together(streams: &mut [Stream; 4], codebook: &Codebook, quarter: usize) {
    let table = &codebook.table;
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("bmi2") {
        // SAFETY: the CPU has BMI2.
        return unsafe {
            match codebook.stride {
                Stride::One => read_fixed_bmi2::<1>(streams, table, quarter),
                Stride::Two => read_fixed_bmi2::<2>(streams, table, quarter),
                Stride::Variable => read_variable_bmi2(streams, table, quarter),
            }
        };
    }
    match codebook.stride {
        Stride::One => read_fixed::<1>(streams, table, quarter),
        Stride::Two => read_fixed::<2>(streams, table, quarter),
        Stride::Variable => read_variable(streams, table, quarter),
    }
}

/// Decode the rest of a stream. It has to end with its last symbol and up to seven zero bits.
fn finish(stream: &mut Stream, codebook: &Codebook) -> Option<()> {
    let src = stream.src;
    let end = src.len() * 8;
    let mut bit = stream.bit;
    let mut out = &mut stream.out[stream.done..];
    while !out.is_empty() {
        let mut next = src.get(bit >> 3..)?.iter().map(|&byte| u32::from(byte));
        let bits = next.next()? << 16 | next.next().unwrap_or(0) << 8 | next.next().unwrap_or(0);
        let entry = codebook.table[(bits << (bit & 7) >> (24 - MAX_BITS)) as usize & (SLOTS - 1)];
        let symbols = (entry >> 8).to_le_bytes();
        let count = if let Some(window) = out.first_chunk_mut::<4>() {
            *window = symbols;
            bit += (entry & 63) as usize;
            (entry >> 6 & 3) as usize
        } else {
            out[0] = symbols[0];
            bit += usize::from(codebook.lengths[usize::from(symbols[0])]);
            1
        };
        out = &mut out[count..];
    }
    let padding = end.checked_sub(bit).filter(|&padding| padding <= 7)?;
    (src.last()? & ((1 << padding) - 1) == 0).then_some(())
}

/// Decode `src` to all of `out`. `None` if `src` is damaged.
pub(super) fn decode(src: &[u8], out: &mut [u8]) -> Option<()> {
    if src.len() < FIXED_HEADER + 1
        || src.len() >= out.len()
        || out.len() < 256
        || out.len() >= 1 << 24
    {
        return None;
    }
    let (&first, src) = src.split_first()?;
    let (out_first, out) = out.split_first_mut()?;
    *out_first = first;
    let codebook = read_codebook(src, out.len())?;
    let (sizes, mut rest) = src[codebook.size..].split_at(9);
    let quarter = out.len() / 4;
    let (out0, out) = out.split_at_mut(quarter);
    let (out1, out) = out.split_at_mut(quarter);
    let (out2, out3) = out.split_at_mut(quarter);
    let mut next_stream = |size: Option<usize>, out| {
        let size = size.unwrap_or(rest.len());
        if size < quarter.div_ceil(8) {
            return None;
        }
        let (src, after) = rest.split_at_checked(size)?;
        rest = after;
        Some(Stream {
            src,
            bit: 0,
            out,
            done: 0,
        })
    };
    let mut streams = [
        next_stream(Some(load24(sizes)), out0)?,
        next_stream(Some(load24(&sizes[3..])), out1)?,
        next_stream(Some(load24(&sizes[6..])), out2)?,
        next_stream(None, out3)?,
    ];
    read_together(&mut streams, &codebook, quarter);
    streams
        .iter_mut()
        .try_for_each(|stream| finish(stream, &codebook))
}
