//! Lossless packing of BF16 weights: eight 16-bit words in 12 bytes.
//!
//! Version 1, little endian: a version byte, the exponent base, one 12-byte slot per eight
//! words, 16-byte copies of the groups that do not fit a slot, and the 0 to 7 last words.

const GROUP: usize = 16;
const SLOT: usize = 12;
const MAX_BASE: usize = 239;

/// The work on one group. The vector version gives the same results.
#[cfg_attr(target_arch = "x86_64", allow(dead_code))]
mod scalar {
    use super::*;

    #[inline(always)]
    fn load_words(group: &[u8; GROUP]) -> [u16; 8] {
        std::array::from_fn(|i| u16::from_le_bytes([group[2 * i], group[2 * i + 1]]))
    }

    /// The lowest and the highest exponent, and whether a sign bit is set.
    #[inline(always)]
    pub fn exponent_range(group: &[u8; GROUP]) -> (i32, i32, bool) {
        let (mut low, mut high, mut signs) = (255u16, 0u16, 0u16);
        for word in load_words(group) {
            let exponent = (word >> 7) & 255;
            low = low.min(exponent);
            high = high.max(exponent);
            signs |= word;
        }
        (i32::from(low), i32::from(high), signs >> 15 != 0)
    }

    /// Pack one group. `None` if an exponent is outside `base..base + 16`, or if the slot
    /// would look like the marker of an escaped group.
    #[inline(always)]
    pub fn pack(group: &[u8; GROUP], base: u8) -> Option<[u8; SLOT]> {
        let base = u16::from(base) << 7;
        let relative = load_words(group).map(|word| word.wrapping_sub(base));
        // The high four of the relative exponent bits catch exponents on both sides.
        if relative.iter().fold(0, |all, word| all | word) & 0x7800 != 0 {
            return None;
        }
        let mut slot = [0; SLOT];
        for i in 0..4 {
            let (even, odd) = (relative[2 * i] >> 8, relative[2 * i + 1] >> 8);
            slot[i] = ((even & 0x87) | ((odd & 7) << 3) | ((odd & 0x80) >> 1)) as u8;
        }
        for i in 0..8 {
            slot[4 + i] = relative[i] as u8;
        }
        (slot[..4] != [0; 4]).then_some(slot)
    }

    /// The other direction of [`pack`].
    #[inline(always)]
    pub fn unpack(slot: &[u8; SLOT], base: u8) -> [u8; GROUP] {
        let base = u16::from(base) << 7;
        let mut words = [0u16; 8];
        for i in 0..4 {
            let meta = u16::from(slot[i]);
            words[2 * i] = (meta & 0x87) << 8;
            words[2 * i + 1] = ((meta & 0x38) << 5) | ((meta & 0x40) << 9);
        }
        let mut group = [0; GROUP];
        for i in 0..8 {
            let word = (words[i] | u16::from(slot[4 + i])).wrapping_add(base);
            group[2 * i..2 * i + 2].copy_from_slice(&word.to_le_bytes());
        }
        group
    }
}

/// [`scalar`] with SSE2, which every x86-64 CPU has.
#[cfg(target_arch = "x86_64")]
mod sse2 {
    use super::*;
    use std::arch::x86_64::*;

    #[inline(always)]
    fn load(group: &[u8; GROUP]) -> __m128i {
        let word = u128::from_le_bytes(*group);
        // SAFETY: as for all of this module, SSE2 is there, and no pointers are used.
        unsafe { _mm_set_epi64x((word >> 64) as i64, word as i64) }
    }

    #[inline(always)]
    pub fn exponent_range(group: &[u8; GROUP]) -> (i32, i32, bool) {
        // SAFETY: SSE2 is there, and no pointers are used.
        unsafe {
            let words = load(group);
            let exponents = _mm_and_si128(_mm_srli_epi16::<7>(words), _mm_set1_epi16(255));
            // The maxima of the exponents and of their complements.
            let inverse = _mm_xor_si128(exponents, _mm_set1_epi16(255));
            let range = _mm_packus_epi16(exponents, inverse);
            let range = _mm_max_epu8(range, _mm_srli_epi64::<32>(range));
            let range = _mm_max_epu8(range, _mm_srli_epi64::<16>(range));
            let range = _mm_max_epu8(range, _mm_srli_epi64::<8>(range));
            let high = _mm_cvtsi128_si32(range) & 255;
            let low = 255 - (_mm_extract_epi16::<4>(range) & 255);
            (low, high, _mm_movemask_epi8(words) & 0xaaaa != 0)
        }
    }

    #[inline(always)]
    pub fn pack(group: &[u8; GROUP], base: u8) -> Option<[u8; SLOT]> {
        // SAFETY: SSE2 is there, and no pointers are used.
        unsafe {
            let relative = _mm_sub_epi16(load(group), _mm_set1_epi16(i16::from(base) << 7));
            let outside = _mm_and_si128(relative, _mm_set1_epi16(0x7800));
            if _mm_movemask_epi8(_mm_cmpeq_epi16(outside, _mm_setzero_si128())) != 0xffff {
                return None;
            }
            let high = _mm_srli_epi16::<8>(relative);
            let pairs = _mm_packus_epi16(high, high);
            let mask = |value, bits| _mm_and_si128(value, _mm_set1_epi16(bits));
            let meta = _mm_or_si128(
                mask(pairs, 0x87),
                _mm_or_si128(
                    mask(_mm_srli_epi16::<5>(pairs), 0x38),
                    mask(_mm_srli_epi16::<9>(pairs), 0x40),
                ),
            );
            let meta = _mm_cvtsi128_si32(_mm_packus_epi16(meta, meta));
            if meta == 0 {
                return None;
            }
            let low = mask(relative, 255);
            let low = _mm_cvtsi128_si64(_mm_packus_epi16(low, low));
            let mut slot = [0; SLOT];
            slot[..4].copy_from_slice(&meta.to_le_bytes());
            slot[4..].copy_from_slice(&low.to_le_bytes());
            Some(slot)
        }
    }

    #[inline(always)]
    pub fn unpack(slot: &[u8; SLOT], base: u8) -> [u8; GROUP] {
        // SAFETY: SSE2 is there, and no pointers are used.
        unsafe {
            let [m0, m1, m2, m3, low @ ..] = *slot;
            let meta = _mm_cvtsi32_si128(i32::from_le_bytes([m0, m1, m2, m3]));
            let mask = |value, bits: u8| _mm_and_si128(value, _mm_set1_epi8(bits as i8));
            let even = mask(meta, 0x87);
            let odd = _mm_or_si128(
                mask(_mm_srli_epi16::<3>(meta), 7),
                mask(_mm_slli_epi16::<1>(meta), 0x80),
            );
            let high = _mm_unpacklo_epi8(even, odd);
            let low = _mm_cvtsi64_si128(i64::from_le_bytes(low));
            let words = _mm_add_epi16(
                _mm_unpacklo_epi8(low, high),
                _mm_set1_epi16(i16::from(base) << 7),
            );
            let mut group = [0; GROUP];
            let halves = [words, _mm_unpackhi_epi64(words, words)];
            for (part, half) in group.as_chunks_mut::<8>().0.iter_mut().zip(halves) {
                *part = _mm_cvtsi128_si64(half).to_le_bytes();
            }
            group
        }
    }
}

#[cfg(not(target_arch = "x86_64"))]
use scalar as group;
#[cfg(target_arch = "x86_64")]
use sse2 as group;

/// Pack `src` into `dest`. Returns 0 if this saves nothing or does not fit.
pub(super) fn encode(src: &[u8], dest: &mut [u8]) -> usize {
    if !src.len().is_multiple_of(2) {
        return 0;
    }
    let (groups, tail) = src.as_chunks::<GROUP>();
    let mut misses = 0;
    // Each group votes for the range of bases that suits it: +1 at the start, -1 after the end.
    let mut votes = [0i32; MAX_BASE + 2];
    for group in groups {
        let (low, high, has_sign) = group::exponent_range(group);
        let first = (high - 15).max(1);
        let mut last = low.min(MAX_BASE as i32);
        // Positive groups with only relative exponents 0 and 1 would give the marker.
        if !has_sign {
            last = last.min(high - 2);
        }
        if first <= last {
            votes[first as usize] += 1;
            votes[last as usize + 1] -= 1;
        } else {
            misses += 1;
            // Every escape costs 16 bytes, what four groups save.
            if misses * 4 >= groups.len() {
                return 0;
            }
        }
    }
    let (mut best, mut base, mut count) = (0, 1u8, 0);
    for (i, vote) in votes.iter().enumerate().take(MAX_BASE + 1).skip(1) {
        count += vote;
        if count > best {
            best = count;
            base = i as u8;
        }
    }
    let nescapes = groups.len() - best as usize;
    let total = 2 + SLOT * groups.len() + GROUP * nescapes + tail.len();
    if total >= src.len() || total > dest.len() {
        return 0;
    }
    let (head, rest) = dest[..total].split_at_mut(2);
    head.copy_from_slice(&[1, base]);
    let (slots, rest) = rest.split_at_mut(SLOT * groups.len());
    let (escapes, end) = rest.split_at_mut(GROUP * nescapes);
    let mut escapes = escapes.as_chunks_mut::<GROUP>().0.iter_mut();
    let mut index = 0u32;
    for (group, slot) in groups.iter().zip(slots.as_chunks_mut::<SLOT>().0) {
        *slot = group::pack(group, base).unwrap_or_else(|| {
            if let Some(escape) = escapes.next() {
                *escape = *group;
            }
            let mut marker = [0; SLOT];
            marker[4..8].copy_from_slice(&index.to_le_bytes());
            index += 1;
            marker
        });
    }
    end.copy_from_slice(tail);
    total
}

/// Unpack `src` into all of `dest`. `None` if `src` is damaged.
pub(super) fn decode(src: &[u8], dest: &mut [u8]) -> Option<()> {
    if !dest.len().is_multiple_of(2) {
        return None;
    }
    let (&[version, base], rest) = src.split_first_chunk::<2>()?;
    if version != 1 || !(1..=MAX_BASE as u8).contains(&base) {
        return None;
    }
    let (groups, dest_tail) = dest.as_chunks_mut::<GROUP>();
    let (slots, rest) = rest.split_at_checked(SLOT * groups.len())?;
    let escapes_len = rest.len().checked_sub(dest_tail.len())?;
    let (escapes, tail) = rest.split_at(escapes_len);
    let (escapes, partial) = escapes.as_chunks::<GROUP>();
    if !partial.is_empty() || escapes.len() > groups.len() {
        return None;
    }
    for (slot, group) in slots.as_chunks::<SLOT>().0.iter().zip(groups) {
        if slot[..4] == [0; 4] {
            let index = u32::from_le_bytes([slot[4], slot[5], slot[6], slot[7]]);
            *group = *escapes.get(index as usize)?;
            continue;
        }
        *group = group::unpack(slot, base);
    }
    dest_tail.copy_from_slice(tail);
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Upstream: test_blizz_nf12.c
    #[test]
    fn known_bytes_for_equal_words() {
        let input: Vec<u8> = [0x80, 0x3f].repeat(8);
        let mut dest = [0; 330];
        let golden = [
            1, 112, 63, 63, 63, 63, 128, 128, 128, 128, 128, 128, 128, 128,
        ];
        assert_eq!(encode(&input, &mut dest), 14);
        assert_eq!(dest[..14], golden);
        assert_eq!(encode(&input, &mut dest[..13]), 0);
    }

    // Upstream: test_blizz_nf12.c
    #[test]
    fn all_words_survive() {
        let mut input: Vec<u8> = [0x80, 0x3f].repeat(165);
        let (mut encoded, mut decoded) = ([0; 330], [0; 330]);
        let step = if cfg!(miri) { 997 } else { 1 };
        let mut len = 0;
        for word in (0..=u16::MAX).rev().step_by(step) {
            input[..2].copy_from_slice(&word.to_le_bytes());
            input[328..].copy_from_slice(&word.to_le_bytes());
            len = encode(&input, &mut encoded);
            assert!(len > 0);
            decode(&encoded[..len], &mut decoded).unwrap();
            assert_eq!(decoded[..], input[..]);
        }
        // Word 0 made one escape. Now its index is bad.
        encoded[6..10].fill(255);
        assert!(decode(&encoded[..len], &mut decoded).is_none());
        encoded[6..10].fill(0);
        assert!(decode(&encoded[..len], &mut decoded).is_some());
        assert!(decode(&encoded[..len - 1], &mut decoded).is_none());
        encoded[0] = 255;
        assert!(decode(&encoded[..len], &mut decoded).is_none());

        assert_eq!(encode(&[0; 330], &mut encoded), 0);
    }

    // Upstream: test_blizz_nf12.c
    #[test]
    fn a_group_that_looks_like_the_marker_is_escaped() {
        let input: Vec<u8> = (0..165)
            .flat_map(|i| ((if i < 8 || i % 2 == 0 { 112u16 } else { 127 }) << 7).to_le_bytes())
            .collect();
        let (mut encoded, mut decoded) = ([0; 330], [0; 330]);
        let len = encode(&input, &mut encoded);
        assert_eq!(len, 2 + 20 * SLOT + GROUP + 10);
        assert_eq!(encoded[1], 112);
        assert_eq!(encoded[2..6], [0; 4]);
        decode(&encoded[..len], &mut decoded).unwrap();
        assert_eq!(decoded[..], input[..]);
    }

    /// Words with all combinations of signs, and exponents 112 to 127.
    const MIXED: [u8; 18] = [
        0x03, 0x38, 0x85, 0xb8, 0x0b, 0xb9, 0x8d, 0x39, 0x47, 0x3e, 0xce, 0x3e, 0x7e, 0xbf, 0xff,
        0xbf, 0x00, 0x80,
    ];

    // Upstream: test_blizz_nf12.c
    #[test]
    fn known_bytes_for_mixed_words() {
        let packed = [
            1, 112, 0x40, 0x89, 0x36, 0xff, 3, 0x85, 11, 0x8d, 0x47, 0xce, 0x7e, 0xff, 0, 0x80,
        ];
        let mut dest = [0; 16];
        assert_eq!(encode(&MIXED, &mut dest), 16);
        assert_eq!(dest, packed);
    }

    // Upstream: test_blizz_nf12.c
    #[test]
    fn two_escapes_pay_from_nine_groups_on() {
        for off in 0..8 {
            let mut input = MIXED[..16].repeat(10);
            input[16 * (off % 4) + 1] = 0;
            input[16 * 7 + 1] = 0;
            let (mut encoded, mut decoded) = ([0; 160], [0; 160]);
            assert_eq!(encode(&input[..128], &mut encoded), 0);
            let raw = 9 * 16 + 2 * off;
            assert_eq!(encode(&input[..raw], &mut encoded[..raw - 3]), 0);
            assert_eq!(encode(&input[..raw], &mut encoded[..raw - 2]), raw - 2);
            decode(&encoded[..raw - 2], &mut decoded[..raw]).unwrap();
            assert_eq!(decoded[..raw], input[..raw]);
            encoded[1] = 240;
            assert!(decode(&encoded[..raw - 2], &mut decoded[..raw]).is_none());
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn vector_code_gives_the_scalar_results() {
        let mut state = 1u64;
        for i in 0..200_000 {
            let mut next = || {
                state = state.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(1);
                (state >> 40) as u16
            };
            let mask = [0x83ff, 0x87ff, 0xffff, 0x01ff, 0x007f][i % 5];
            let base = (next() % 239) as u8 + 1;
            let mut group = [0; GROUP];
            for word in group.as_chunks_mut::<2>().0 {
                let value = (next() & mask).wrapping_add(u16::from(base) << 7);
                word.copy_from_slice(&value.to_le_bytes());
            }
            assert_eq!(sse2::exponent_range(&group), scalar::exponent_range(&group));
            let slot = scalar::pack(&group, base);
            assert_eq!(sse2::pack(&group, base), slot);
            if let Some(slot) = slot {
                assert_eq!(scalar::unpack(&slot, base), group);
                assert_eq!(sse2::unpack(&slot, base), group);
            }
        }
    }
}
