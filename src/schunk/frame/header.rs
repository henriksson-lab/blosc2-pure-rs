//! Header and trailer, with both kinds of metalayers.

use super::*;

// Frame format constants matching C code (frame.h)
pub(super) const FRAME_UDCODEC: usize = 77;
pub(super) const FRAME_CODEC_META: usize = 78;
pub(super) const FRAME_OTHER_FLAGS2: usize = 85;

/// Build the msgpack frame header. Layout matches the C reference
/// implementation byte for byte: 14-entry fixarray of `b2frame\0` magic,
/// sizes, codec flags, filter pipeline, and any metalayers.
pub(in crate::schunk) fn build_header(info: &FrameInfo<'_>, cbytes: i64) -> Vec<u8> {
    let &FrameInfo {
        nbytes,
        chunksize,
        vlblocks,
        ..
    } = info;
    // Start with 87-byte minimum header (zeroed)
    let mut h = vec![0u8; FRAME_HEADER_MIN_LEN];
    let mut pos = 0;

    // [0] fixarray(14)
    h[pos] = 0x9E;
    pos += 1;

    // [1-9] fixstr(8) + "b2frame\0"
    h[pos] = 0xA8;
    pos += 1;
    h[pos..pos + 8].copy_from_slice(FRAME_MAGIC);
    pos += 8;

    // [10-14] int32: header_size (placeholder, updated at end)
    h[pos] = MSGPACK_INT32;
    pos += 1;
    let header_size_pos = pos;
    pos += 4;

    // [15-23] uint64: frame_size (placeholder, updated after assembly)
    h[pos] = MSGPACK_UINT64;
    pos += 1;
    // frame_size at bytes 16-23 — filled later
    pos += 8;

    // [24-28] fixstr(4): flags
    h[pos] = MSGPACK_STR4;
    pos += 1;

    // [25] general_flags: version + 0x10 (64-bit offsets)
    h[pos] = 0x10
        | if chunksize == 0 && info.nchunks > 0 || vlblocks {
            BLOSC2_VERSION_FRAME_FORMAT
        } else {
            BLOSC2_VERSION_FRAME_FORMAT_RC1
        };
    if chunksize == 0 {
        h[pos] |= FRAME_VARIABLE_CHUNKS;
    }
    if vlblocks {
        h[pos] |= FRAME_VL_BLOCKS;
    }
    pos += 1;

    // [26] frame_type: 0 = contiguous
    h[pos] = 0;
    pos += 1;

    // [27] codec_flags: codec in bits 0-3, clevel in bits 4-7
    let codec_frame_id = if compcode_to_compformat(info.cparams.compcode) == BLOSC_UDCODEC_FORMAT {
        BLOSC_UDCODEC_FORMAT
    } else {
        info.cparams.compcode & 0x0F
    };
    h[pos] = codec_frame_id | ((info.cparams.clevel & 0x0F) << 4);
    pos += 1;

    // [28] other_flags: splitmode - 1 (C convention)
    h[pos] = (info.cparams.splitmode - 1) as u8;
    pos += 1;

    // [29-37] int64: uncompressed_size
    h[pos] = MSGPACK_INT64;
    pos += 1;
    h[pos..pos + 8].copy_from_slice(&nbytes.to_be_bytes());
    pos += 8;

    // [38-46] int64: compressed_size
    h[pos] = MSGPACK_INT64;
    pos += 1;
    h[pos..pos + 8].copy_from_slice(&cbytes.to_be_bytes());
    pos += 8;

    // [47-51] int32: typesize
    h[pos] = MSGPACK_INT32;
    pos += 1;
    h[pos..pos + 4].copy_from_slice(&info.cparams.typesize.to_be_bytes());
    pos += 4;

    // [52-56] int32: blocksize
    h[pos] = MSGPACK_INT32;
    pos += 1;
    h[pos..pos + 4].copy_from_slice(&info.cparams.blocksize.to_be_bytes());
    pos += 4;

    // [57-61] int32: chunksize
    h[pos] = MSGPACK_INT32;
    pos += 1;
    h[pos..pos + 4].copy_from_slice(&chunksize.to_be_bytes());
    pos += 4;

    // [62-64] int16: nthreads_comp
    h[pos] = MSGPACK_INT16;
    pos += 1;
    h[pos..pos + 2].copy_from_slice(&info.cparams.nthreads.to_be_bytes());
    pos += 2;

    // [65-67] int16: nthreads_decomp
    h[pos] = MSGPACK_INT16;
    pos += 1;
    h[pos..pos + 2].copy_from_slice(&info.dparams.nthreads.to_be_bytes());
    pos += 2;

    // [68] bool: has_vlmetalayers
    h[pos] = if info.vlmetalayers.is_empty() {
        MSGPACK_FALSE
    } else {
        MSGPACK_TRUE
    };
    pos += 1;

    // [69] fixext16 marker
    h[pos] = MSGPACK_FIXEXT16;
    pos += 1;

    // [70] nfilters
    h[pos] = BLOSC2_MAX_FILTERS as u8;
    let _ = pos; // pos tracking ends here; remaining fields use fixed offsets

    // [71-78] 8 bytes filter codes (6 filters + 2 padding)
    h[71..71 + BLOSC2_MAX_FILTERS].copy_from_slice(&info.cparams.filters);
    // [79-86] 8 bytes filter meta
    h[79..79 + BLOSC2_MAX_FILTERS].copy_from_slice(&info.cparams.filters_meta);

    // [77] udcodec (at fixed offset, overlaps with filter bytes — C stores it here)
    h[FRAME_UDCODEC] = info.cparams.compcode;
    // [78] codec_meta
    h[FRAME_CODEC_META] = info.cparams.compcode_meta;

    // [85] other_flags2: bit 0 = use_dict
    h[FRAME_OTHER_FLAGS2] = if info.cparams.use_dict { 1 } else { 0 };

    assert_eq!(h.len(), FRAME_HEADER_MIN_LEN);

    h.extend_from_slice(&encode_metalayers(info.metalayers));

    // Update header_size
    let header_size = h.len() as i32;
    h[header_size_pos..header_size_pos + 4].copy_from_slice(&header_size.to_be_bytes());

    h
}

/// Encode the metalayers section of the frame header: an index of
/// `(name, offset)` pairs followed by an array of msgpack `bin32` payloads.
fn encode_metalayers(metalayers: &[Metalayer]) -> Vec<u8> {
    let mut section = vec![0x93, MSGPACK_UINT16, 0, 0, MSGPACK_MAP16];
    section.extend_from_slice(&(metalayers.len() as u16).to_be_bytes());

    let mut offset_positions = Vec::with_capacity(metalayers.len());
    for layer in metalayers {
        encode_msgpack_str(&mut section, &layer.name);
        section.push(MSGPACK_INT32);
        offset_positions.push(section.len());
        section.extend_from_slice(&0i32.to_be_bytes());
    }

    let index_size =
        u16::try_from(section.len()).expect("metalayer index size is validated before insertion");
    section[2..4].copy_from_slice(&index_size.to_be_bytes());

    section.push(MSGPACK_ARRAY16);
    section.extend_from_slice(&(metalayers.len() as u16).to_be_bytes());
    for (layer, offset_pos) in metalayers.iter().zip(offset_positions) {
        let offset =
            i32::try_from(FRAME_HEADER_MIN_LEN + section.len()).expect("metalayer offset fits i32");
        section[offset_pos..offset_pos + 4].copy_from_slice(&offset.to_be_bytes());
        section.push(MSGPACK_BIN32);
        section.extend_from_slice(&(layer.content.len() as u32).to_be_bytes());
        section.extend_from_slice(&layer.content);
    }

    section
}

/// Append a msgpack string (`fixstr`, `str8` or `str16`) to `out`.
fn encode_msgpack_str(out: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    if bytes.len() <= 31 {
        out.push(0xA0 | bytes.len() as u8);
    } else if bytes.len() <= u8::MAX as usize {
        out.push(MSGPACK_STR8);
        out.push(bytes.len() as u8);
    } else {
        out.push(MSGPACK_STR16);
        out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    }
    out.extend_from_slice(bytes);
}

/// Build the frame trailer: the VL-metalayers index and compressed payload
/// cbuffers followed by the trailer length and 16-byte fingerprint placeholder.
pub(in crate::schunk) fn build_trailer(info: &FrameInfo<'_>) -> Vec<u8> {
    let vlmetalayers: Vec<_> = info
        .vlmetalayers
        .iter()
        .enumerate()
        .map(|(idx, layer)| {
            (
                layer.name.as_str(),
                encoded_vlmetalayer(info.vlmetalayers, info.vlmetalayer_encoded, idx).map_or_else(
                    || {
                        compress_vlmetalayer_content(&layer.content)
                            .expect("VL-metalayer content was validated before insertion")
                    },
                    |encoded| encoded.bytes.clone(),
                ),
            )
        })
        .collect();

    let mut t = vec![0x94, 0x01, 0x93, MSGPACK_UINT16];
    let map_size_pos = t.len();
    t.extend_from_slice(&0u16.to_be_bytes());
    let index_start = map_size_pos - 1;

    t.push(MSGPACK_MAP16);
    t.extend_from_slice(&(vlmetalayers.len() as u16).to_be_bytes());

    let mut offset_positions = Vec::with_capacity(vlmetalayers.len());
    for (name, _) in &vlmetalayers {
        encode_vlmeta_name(&mut t, name);
        t.push(MSGPACK_INT32);
        offset_positions.push(t.len());
        t.extend_from_slice(&0i32.to_be_bytes());
    }

    let map_size = u16::try_from(t.len() - index_start)
        .expect("VL-metalayer index size is validated when inserting");
    t[map_size_pos..map_size_pos + 2].copy_from_slice(&map_size.to_be_bytes());

    t.push(MSGPACK_ARRAY16);
    t.extend_from_slice(&(vlmetalayers.len() as u16).to_be_bytes());
    for ((_, content), offset_pos) in vlmetalayers.iter().zip(offset_positions) {
        let offset = i32::try_from(t.len()).expect("VL-metalayer trailer offset fits i32");
        t[offset_pos..offset_pos + 4].copy_from_slice(&offset.to_be_bytes());
        t.push(MSGPACK_BIN32);
        t.extend_from_slice(&(content.len() as u32).to_be_bytes());
        t.extend_from_slice(content);
    }

    let trailer_len_pos = t.len();
    t.push(MSGPACK_UINT32);
    t.extend_from_slice(&0u32.to_be_bytes());

    t.push(MSGPACK_FIXEXT16);
    t.push(0x00); // fingerprint type = none
    t.extend_from_slice(&[0u8; 16]);

    let trailer_len = t.len() as u32;
    t[trailer_len_pos + 1..trailer_len_pos + 5].copy_from_slice(&trailer_len.to_be_bytes());

    t
}

/// Append a VL-metalayer name as a msgpack `fixstr` (names are limited to
/// 31 bytes).
fn encode_vlmeta_name(out: &mut Vec<u8>, name: &str) {
    let bytes = name.as_bytes();
    debug_assert!(bytes.len() <= 31);
    out.push(0xA0 | bytes.len() as u8);
    out.extend_from_slice(bytes);
}

#[derive(Debug)]
pub(in crate::schunk) struct ParsedVlMetalayers {
    pub(in crate::schunk) layers: Vec<Metalayer>,
    pub(super) encoded: Vec<Option<EncodedVlMetalayer>>,
}

pub(super) fn decode_frame_splitmode(other_flags: u8) -> i32 {
    match (other_flags & 0x03) + 1 {
        1 => BLOSC_ALWAYS_SPLIT,
        2 => BLOSC_NEVER_SPLIT,
        3 => BLOSC_AUTO_SPLIT,
        _ => BLOSC_FORWARD_COMPAT_SPLIT,
    }
}

pub(super) fn validate_frame_codec_format(frame_compcode: u8) -> Result<(), String> {
    match frame_compcode {
        BLOSC_BLOSCLZ | BLOSC_LZ4 | BLOSC_LZ4HC | BLOSC_ZLIB | BLOSC_ZSTD
        | BLOSC_UDCODEC_FORMAT | BLOSC_CODEC_NDLZ => Ok(()),
        _ => Err("Invalid frame: unsupported codec".into()),
    }
}

pub(super) fn read_frame_filters(
    data: &[u8],
    filter_start: usize,
    meta_start: usize,
    nfilters: usize,
) -> ([u8; BLOSC2_MAX_FILTERS], [u8; BLOSC2_MAX_FILTERS]) {
    let mut filters = [0u8; BLOSC2_MAX_FILTERS];
    let mut filters_meta = [0u8; BLOSC2_MAX_FILTERS];
    filters[..nfilters].copy_from_slice(&data[filter_start..filter_start + nfilters]);
    filters_meta[..nfilters].copy_from_slice(&data[meta_start..meta_start + nfilters]);
    (filters, filters_meta)
}

/// Decode the metalayers section that may follow the 87-byte minimum
/// frame header.
pub(in crate::schunk) fn parse_metalayers(header: &[u8]) -> Result<Vec<Metalayer>, String> {
    if header.len() == FRAME_HEADER_MIN_LEN {
        return Ok(Vec::new());
    }

    let mut pos = FRAME_HEADER_MIN_LEN;
    if header.get(pos) != Some(&0x93) {
        return Err("Invalid frame: expected metalayers array".into());
    }
    pos += 1;

    if header.get(pos) != Some(&MSGPACK_UINT16) {
        return Err("Invalid frame: expected metalayers index size".into());
    }
    pos += 1;
    if pos + 2 > header.len() {
        return Err("Invalid frame: truncated metalayers index size".into());
    }
    let index_size = u16::from_be_bytes(header[pos..pos + 2].try_into().unwrap()) as usize;
    pos += 2;
    if index_size < 7 {
        return Err("Invalid frame: invalid metalayers index size".into());
    }
    let index_end = FRAME_HEADER_MIN_LEN
        .checked_add(index_size)
        .ok_or_else(|| "Invalid frame: metalayers index size overflow".to_string())?;
    if index_end > header.len() {
        return Err("Invalid frame: truncated metalayers index".into());
    }

    if header.get(pos) != Some(&MSGPACK_MAP16) {
        return Err("Invalid frame: expected metalayers index map".into());
    }
    pos += 1;
    if pos + 2 > index_end {
        return Err("Invalid frame: truncated metalayers index map".into());
    }
    let count = u16::from_be_bytes(header[pos..pos + 2].try_into().unwrap()) as usize;
    pos += 2;
    if count > BLOSC2_MAX_METALAYERS {
        return Err("Invalid frame: too many metalayers".into());
    }

    let mut index = Vec::with_capacity(count);
    for _ in 0..count {
        let name = decode_msgpack_str(header, &mut pos, index_end)?;
        validate_metalayer_name(&name).map_err(|err| format!("Invalid frame: {err}"))?;
        if header.get(pos) != Some(&MSGPACK_INT32) {
            return Err("Invalid frame: expected metalayer content offset".into());
        }
        pos += 1;
        if pos + 4 > index_end {
            return Err("Invalid frame: truncated metalayer content offset".into());
        }
        let offset = i32::from_be_bytes(header[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if offset < 0 {
            return Err("Invalid frame: invalid metalayer content offset".into());
        }
        let offset = usize::try_from(offset)
            .map_err(|_| "Invalid frame: invalid metalayer content offset".to_string())?;
        if offset >= header.len() {
            return Err("Invalid frame: metalayer content offset out of range".into());
        }
        index.push((name, offset));
    }

    if pos != index_end {
        return Err("Invalid frame: trailing bytes in metalayers index".into());
    }

    if header.get(pos) != Some(&MSGPACK_ARRAY16) {
        return Err("Invalid frame: expected metalayers value array".into());
    }
    pos += 1;
    if pos + 2 > header.len() {
        return Err("Invalid frame: truncated metalayers value array".into());
    }
    let _value_count = u16::from_be_bytes(header[pos..pos + 2].try_into().unwrap()) as usize;
    pos += 2;
    let values_start = pos;
    let values_end = header.len();

    let mut metalayers = Vec::with_capacity(count);
    let mut stored_left = values_end - values_start;
    for (name, offset) in index {
        if offset < values_start {
            return Err("Invalid frame: metalayer content offset before values".into());
        }
        if offset >= values_end {
            return Err("Invalid frame: invalid metalayer content offset".into());
        }
        let mut value_pos = offset;
        let content = decode_msgpack_bin(header, &mut value_pos, values_end)?;
        stored_left = stored_left
            .checked_sub(value_pos - offset)
            .ok_or_else(|| "Invalid frame: metalayers overlap".to_string())?;
        metalayers.push(Metalayer { name, content });
    }

    Ok(metalayers)
}

/// Decode the msgpack `fixstr` name form used by C frame metalayers.
fn decode_msgpack_str(data: &[u8], pos: &mut usize, limit: usize) -> Result<String, String> {
    let marker = *data
        .get(*pos)
        .ok_or_else(|| "Invalid frame: truncated metalayer name".to_string())?;
    *pos += 1;

    if marker & 0xE0 != 0xA0 {
        return Err("Invalid frame: expected metalayer name string".into());
    }
    let len = (marker & 0x1F) as usize;

    let end = (*pos)
        .checked_add(len)
        .ok_or_else(|| "Invalid frame: metalayer name size overflow".to_string())?;
    if end > limit {
        return Err("Invalid frame: truncated metalayer name".into());
    }
    let name = std::str::from_utf8(&data[*pos..end])
        .map_err(|_| "Invalid frame: metalayer name is not UTF-8".to_string())?
        .to_string();
    *pos = end;
    Ok(name)
}

/// Decode the msgpack `bin32` payload form used by C frame metalayers.
fn decode_msgpack_bin(data: &[u8], pos: &mut usize, limit: usize) -> Result<Vec<u8>, String> {
    let marker = *data
        .get(*pos)
        .ok_or_else(|| "Invalid frame: truncated metalayer content".to_string())?;
    *pos += 1;

    if marker != MSGPACK_BIN32 {
        return Err("Invalid frame: expected metalayer content bin".into());
    }
    if *pos + 4 > limit {
        return Err("Invalid frame: truncated metalayer content length".into());
    }
    let len = u32::from_be_bytes(data[*pos..*pos + 4].try_into().unwrap()) as usize;
    if len > i32::MAX as usize {
        return Err("Invalid frame: metalayer content length out of range".into());
    }
    *pos += 4;

    let end = (*pos)
        .checked_add(len)
        .ok_or_else(|| "Invalid frame: metalayer content size overflow".to_string())?;
    if end > limit {
        return Err("Invalid frame: truncated metalayer content".into());
    }
    let content = data[*pos..end].to_vec();
    *pos = end;
    Ok(content)
}

/// Whether the trailer directly follows the header, as in every frame that C
/// writes with zero `nbytes`. The header can still carry a stale `cbytes`
/// there. Chunks never start with the trailer's msgpack marker.
pub(super) fn is_chunkless_frame(nbytes: i64, after_header: Option<u8>) -> bool {
    nbytes == 0 && after_header == Some(0x94)
}

/// Decode the VL-metalayers stored in the frame trailer, decompressing
/// each payload to recover the original metalayer bytes.
pub(in crate::schunk) fn parse_vlmetalayers(
    trailer: &[u8],
    has_vlmetalayers: bool,
) -> Result<ParsedVlMetalayers, String> {
    if trailer.is_empty() && !has_vlmetalayers {
        return Ok(ParsedVlMetalayers {
            layers: Vec::new(),
            encoded: Vec::new(),
        });
    }
    if trailer.len() < 35 {
        return Err("Invalid frame: truncated trailer".into());
    }
    // Like C, find the trailer from its end. Other data may come before it, such as the list
    // of free space of [`crate::schunk::frame_file`].
    let len_at = trailer.len() - 22;
    let declared = u32::from_be_bytes(trailer[len_at..len_at + 4].try_into().unwrap()) as usize;
    let trailer = match declared {
        35.. if declared < trailer.len() => &trailer[trailer.len() - declared..],
        _ => trailer,
    };
    let mut pos = 0usize;
    if trailer.get(pos) != Some(&0x94) {
        return Err("Invalid frame: expected trailer array".into());
    }
    pos += 1;
    if trailer.get(pos) != Some(&0x01) {
        return Err("Invalid frame: unsupported trailer version".into());
    }
    pos += 1;
    if trailer.get(pos) != Some(&0x93) {
        return Err("Invalid frame: expected VL-metalayers array".into());
    }
    pos += 1;
    if trailer.get(pos) != Some(&MSGPACK_UINT16) {
        return Err("Invalid frame: expected VL-metalayer index size".into());
    }
    pos += 1;
    if pos + 2 > trailer.len() {
        return Err("Invalid frame: truncated VL-metalayer index size".into());
    }
    let index_size = u16::from_be_bytes(trailer[pos..pos + 2].try_into().unwrap()) as usize;
    pos += 2;
    let index_end = 3usize
        .checked_add(index_size)
        .ok_or_else(|| "Invalid frame: VL-metalayer index size overflow".to_string())?;
    if index_end > trailer.len() {
        return Err("Invalid frame: truncated VL-metalayer index".into());
    }

    if trailer.get(pos) != Some(&MSGPACK_MAP16) {
        return Err("Invalid frame: expected VL-metalayer index map".into());
    }
    pos += 1;
    if pos + 2 > index_end {
        return Err("Invalid frame: truncated VL-metalayer count".into());
    }
    let count = u16::from_be_bytes(trailer[pos..pos + 2].try_into().unwrap()) as usize;
    pos += 2;
    if count > BLOSC2_MAX_VLMETALAYERS {
        return Err("Invalid frame: too many VL-metalayers".into());
    }

    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let name = decode_msgpack_str(trailer, &mut pos, index_end)?;
        validate_vlmetalayer_name(&name)
            .map_err(|_| "Invalid frame: invalid VL-metalayer name".to_string())?;
        if trailer.get(pos) != Some(&MSGPACK_INT32) {
            return Err("Invalid frame: expected VL-metalayer offset".into());
        }
        pos += 1;
        if pos + 4 > index_end {
            return Err("Invalid frame: truncated VL-metalayer offset".into());
        }
        let offset = i32::from_be_bytes(trailer[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if offset < 0 || offset as usize >= trailer.len() {
            return Err("Invalid frame: invalid VL-metalayer offset".into());
        }
        entries.push((name, offset as usize));
    }
    if pos != index_end {
        return Err("Invalid frame: trailing bytes in VL-metalayer index".into());
    }

    if trailer.get(pos) != Some(&MSGPACK_ARRAY16) {
        return Err("Invalid frame: expected VL-metalayer value array".into());
    }
    pos += 1;
    if pos + 2 > trailer.len() {
        return Err("Invalid frame: truncated VL-metalayer value count".into());
    }
    let _value_count = u16::from_be_bytes(trailer[pos..pos + 2].try_into().unwrap()) as usize;
    pos += 2;
    let values_start = pos;
    if trailer.len() < 23 {
        return Err("Invalid frame: invalid trailer footer length".into());
    }
    let footer_start = trailer.len() - 23;
    if footer_start < values_start {
        return Err("Invalid frame: invalid trailer footer length".into());
    }
    let values_end = footer_start;
    if trailer.get(footer_start) != Some(&MSGPACK_UINT32) {
        return Err("Invalid frame: expected trailer length".into());
    }
    let declared_len = u32::from_be_bytes(
        trailer[footer_start + 1..footer_start + 5]
            .try_into()
            .unwrap(),
    ) as usize;
    if declared_len != trailer.len() {
        return Err("Invalid frame: trailer length mismatch".into());
    }
    if trailer.get(footer_start + 5) != Some(&MSGPACK_FIXEXT16) {
        return Err("Invalid frame: expected trailer fingerprint".into());
    }
    let _fingerprint_type = trailer[footer_start + 6];
    let _fingerprint = &trailer[footer_start + 7..footer_start + 23];

    let mut metalayers = Vec::with_capacity(count);
    let mut encoded = Vec::with_capacity(count);
    let mut stored = Vec::with_capacity(count);
    let mut stored_left = values_end - values_start;
    let mut expansion_left = MAX_OPEN_EXPANSION;
    for (name, offset) in entries {
        if offset < values_start || offset >= values_end {
            return Err("Invalid frame: invalid VL-metalayer offset".into());
        }
        let mut value_pos = offset;
        let stored_content = decode_msgpack_bin(trailer, &mut value_pos, values_end)?;
        stored_left = stored_left
            .checked_sub(value_pos - offset)
            .ok_or_else(|| "Invalid frame: VL-metalayers overlap".to_string())?;
        compress::validate_chunk(&stored_content)
            .map_err(|err| format!("Invalid frame: invalid VL-metalayer cbuffer: {err}"))?;
        let (content_len, _, _) = compress::chunk_sizes(&stored_content)
            .map_err(|err| format!("Invalid frame: invalid VL-metalayer cbuffer: {err}"))?;
        charge_open_expansion(&mut expansion_left, content_len)?;
        stored.push((name, stored_content));
    }
    // Nothing is expanded before the total size is known to be acceptable.
    for (name, stored_content) in stored {
        let content = compress::decompress_chunk(&stored_content)
            .map_err(|err| format!("Invalid frame: invalid VL-metalayer cbuffer: {err}"))?;
        encoded.push(Some(EncodedVlMetalayer::new(&content, stored_content)));
        metalayers.push(Metalayer { name, content });
    }

    Ok(ParsedVlMetalayers {
        layers: metalayers,
        encoded,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;

    fn xor_filter(meta: u8, _typesize: usize, _block_offset: usize, src: &[u8], dest: &mut [u8]) {
        for (out, inp) in dest.iter_mut().zip(src) {
            *out = *inp ^ meta;
        }
    }

    fn sequence_frame_codec_compress(_clevel: u8, meta: u8, src: &[u8], dest: &mut [u8]) -> i32 {
        if src.len() < 2 || dest.len() < 3 {
            return 0;
        }
        dest[0] = src[0];
        dest[1] = src[1].wrapping_sub(src[0]);
        dest[2] = meta;
        3
    }

    fn sequence_frame_codec_decompress(meta: u8, src: &[u8], dest: &mut [u8]) -> i32 {
        if src.len() != 3 || src[2] != meta {
            return -1;
        }
        for (idx, byte) in dest.iter_mut().enumerate() {
            *byte = src[0].wrapping_add(src[1].wrapping_mul(idx as u8));
        }
        dest.len() as i32
    }

    #[test]
    fn test_user_defined_filter_frame_roundtrip_and_metadata() {
        const FILTER_ID: u8 = 201;
        crate::filters::register_filter(FILTER_ID, xor_filter, xor_filter).unwrap();

        let data: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut filters = [0; BLOSC2_MAX_FILTERS];
        let mut filters_meta = [0; BLOSC2_MAX_FILTERS];
        filters[BLOSC2_MAX_FILTERS - 1] = FILTER_ID;
        filters_meta[BLOSC2_MAX_FILTERS - 1] = 0x5a;

        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 1024,
            splitmode: BLOSC_NEVER_SPLIT,
            filters,
            filters_meta,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.cparams.filters, filters);
        assert_eq!(restored.cparams.filters_meta, filters_meta);
        assert_eq!(restored.decompress_all().unwrap(), data);
    }

    #[test]
    fn test_plugin_codec_frame_roundtrip_and_metadata() {
        const CODEC_ID: u8 = 204;
        codecs::register_codec(
            CODEC_ID,
            sequence_frame_codec_compress,
            sequence_frame_codec_decompress,
        )
        .unwrap();

        let data: Vec<u8> = (0..200u8).collect();
        let cparams = CParams {
            compcode: CODEC_ID,
            compcode_meta: 19,
            clevel: 5,
            typesize: 1,
            blocksize: 200,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        assert_eq!(frame[27] & 0x0f, BLOSC_UDCODEC_FORMAT);
        assert_eq!(frame[77], CODEC_ID);
        assert_eq!(frame[78], 19);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.cparams.compcode, CODEC_ID);
        assert_eq!(restored.cparams.compcode_meta, 19);
        assert_eq!(restored.decompress_all().unwrap(), data);
    }

    #[test]
    fn test_frame_stores_builtin_codec_metadata_byte() {
        let cparams = CParams {
            compcode: BLOSC_LZ4HC,
            compcode_meta: 7,
            clevel: 5,
            typesize: 1,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk
            .append_buffer(b"builtin codec frame metadata")
            .unwrap();

        let frame = schunk.to_contiguous_frame().unwrap();
        assert_eq!(frame[27] & 0x0f, BLOSC_LZ4HC);
        assert_eq!(frame[77], BLOSC_LZ4HC);
        assert_eq!(frame[78], 7);
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.cparams.compcode, BLOSC_LZ4HC);
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"builtin codec frame metadata"
        );
    }

    #[test]
    fn test_unregistered_frame_udcodec_allowed_until_codec_needed() {
        let data = b"frame memcpy payload".repeat(32);
        let mut memcpy_schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 0,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        );
        memcpy_schunk.append_buffer(&data).unwrap();
        let mut memcpy_frame = memcpy_schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(memcpy_frame[11..15].try_into().unwrap()) as usize;
        memcpy_frame[27] = (memcpy_frame[27] & 0xf0) | BLOSC_UDCODEC_FORMAT;
        memcpy_frame[77] = 160;
        memcpy_frame[85] |= 0x01;
        memcpy_frame[71 + BLOSC2_MAX_FILTERS - 1] = 99;
        memcpy_frame[header_size + BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        assert_eq!(
            Schunk::from_contiguous_frame(&memcpy_frame)
                .unwrap()
                .decompress_all()
                .unwrap(),
            data
        );

        let mut special_schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        );
        special_schunk.append_buffer(&[0u8; 128]).unwrap();
        let mut special_frame = special_schunk.to_contiguous_frame().unwrap();
        special_frame[27] = (special_frame[27] & 0xf0) | BLOSC_UDCODEC_FORMAT;
        special_frame[77] = 160;
        special_frame[85] |= 0x01;
        special_frame[71 + BLOSC2_MAX_FILTERS - 1] = 99;
        assert_eq!(
            Schunk::from_contiguous_frame(&special_frame)
                .unwrap()
                .decompress_all()
                .unwrap(),
            vec![0u8; 128]
        );

        let mut regular_schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        );
        regular_schunk.append_buffer(&data).unwrap();
        let mut regular_frame = regular_schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(regular_frame[11..15].try_into().unwrap()) as usize;
        regular_frame[27] = (regular_frame[27] & 0xf0) | BLOSC_UDCODEC_FORMAT;
        regular_frame[77] = 160;
        regular_frame[header_size + BLOSC2_CHUNK_FLAGS] =
            (regular_frame[header_size + BLOSC2_CHUNK_FLAGS] & !0xe0) | (BLOSC_UDCODEC_FORMAT << 5);
        regular_frame[header_size + BLOSC2_CHUNK_UDCOMPCODE] = 160;
        assert!(Schunk::from_contiguous_frame(&regular_frame).is_err());

        let mut bad_regular_filter = regular_schunk.to_contiguous_frame().unwrap();
        let header_size =
            i32::from_be_bytes(bad_regular_filter[11..15].try_into().unwrap()) as usize;
        bad_regular_filter[71 + BLOSC2_MAX_FILTERS - 1] = 99;
        bad_regular_filter[header_size + BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        assert!(Schunk::from_contiguous_frame(&bad_regular_filter).is_err());
    }

    #[test]
    fn test_vlmetalayers_cannot_expand_without_bound() {
        // Two payloads of 2 GiB each, in 32 bytes per payload.
        let bomb = compress::special_chunk_with_cparams_no_env(
            BLOSC2_SPECIAL_ZERO,
            BLOSC2_MAX_BUFFERSIZE as usize,
            &CParams {
                typesize: 1,
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let small = compress::compress_chunk(b"small", &CParams::default()).unwrap();
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"data").unwrap();
        // Pretend that the empty layers were compressed to these chunks.
        let encoded = |bytes: &Vec<u8>| Some(EncodedVlMetalayer::new(&[], bytes.clone()));
        for (name, bytes) in [("a", &bomb), ("b", &bomb)] {
            schunk.vlmetalayers.push(Metalayer {
                name: name.to_string(),
                content: Vec::new(),
            });
            schunk.vlmetalayer_encoded.push(encoded(bytes));
        }
        let trailer = frame::build_trailer(&schunk.frame_info());
        assert_eq!(
            frame::parse_vlmetalayers(&trailer, true).err(),
            Some("Frame expands to too much memory".to_string())
        );

        // Names sharing one payload would multiply it.
        schunk.vlmetalayer_encoded = vec![encoded(&small), encoded(&small)];
        let mut trailer = frame::build_trailer(&schunk.frame_info());
        assert!(frame::parse_vlmetalayers(&trailer, true).is_ok());
        let first = trailer.windows(2).position(|w| w == b"a\xd2").unwrap() + 2;
        let second = trailer.windows(2).position(|w| w == b"b\xd2").unwrap() + 2;
        trailer.copy_within(first..first + 4, second);
        assert!(frame::parse_vlmetalayers(&trailer, true).is_ok());
        let long = compress::compress_chunk(&(0..=255).collect::<Vec<u8>>(), &CParams::default());
        schunk.vlmetalayer_encoded[0] = encoded(&long.unwrap());
        let mut trailer = frame::build_trailer(&schunk.frame_info());
        trailer.copy_within(first..first + 4, second);
        assert_eq!(
            frame::parse_vlmetalayers(&trailer, true).err(),
            Some("Invalid frame: VL-metalayers overlap".to_string())
        );
    }

    #[test]
    fn test_zstd_dictionary_frame_roundtrip_preserves_flag() {
        let cparams = CParams {
            compcode: BLOSC_ZSTD,
            clevel: 5,
            typesize: 4,
            blocksize: 4096,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            use_dict: true,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| (i % 4096).to_le_bytes())
            .collect();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        assert_eq!(frame[85] & 0x01, 0x01);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!(restored.cparams.use_dict);
        assert_eq!(restored.decompress_chunk(0).unwrap(), data);

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("dict-fallback.b2frame");
        schunk.to_file(frame_path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
        assert!(lazy.cparams.use_dict);
        assert_eq!(lazy.decompress_chunk(0).unwrap(), data);

        let sframe_path = dir.path().join("dict-fallback-sframe.b2frame");
        schunk.write_sparse_frame_dir(&sframe_path).unwrap();
        let eager_sframe = Schunk::open_sparse_frame(&sframe_path).unwrap();
        assert!(eager_sframe.cparams.use_dict);
        assert_eq!(eager_sframe.decompress_chunk(0).unwrap(), data);
        let lazy_sframe = Schunk::open_lazy_sparse_frame(&sframe_path).unwrap();
        assert!(lazy_sframe.cparams.use_dict);
        assert_eq!(lazy_sframe.decompress_chunk(0).unwrap(), data);
    }

    #[test]
    fn test_lz4_dictionary_frame_roundtrip_preserves_flag() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 4096,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            use_dict: true,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| (i % 4096).to_le_bytes())
            .collect();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        assert_eq!(frame[85] & 0x01, 0x01);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!(restored.cparams.use_dict);
        assert_eq!(restored.decompress_chunk(0).unwrap(), data);
    }

    #[test]
    fn test_dictionary_frame_accepts_per_chunk_fallback() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 64,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            use_dict: true,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data = b"small non-special payload".to_vec();

        schunk.append_buffer(&data).unwrap();
        let chunk_header = schunk.chunk_header(0).unwrap();
        assert_eq!(chunk_header.special_type(), BLOSC2_NO_SPECIAL);
        assert!(!chunk_header.use_dict());

        let frame = schunk.to_contiguous_frame().unwrap();
        assert_eq!(frame[85] & 0x01, 0x01);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!(restored.cparams.use_dict);
        assert_eq!(restored.decompress_chunk(0).unwrap(), data);
    }

    #[test]
    fn test_frame_accepts_chunk_dictionary_without_frame_flag() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 4096,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            use_dict: true,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| (i % 4096).to_le_bytes())
            .collect();
        schunk.append_buffer(&data).unwrap();
        assert!(schunk.chunk_header(0).unwrap().use_dict());

        let mut frame = schunk.to_contiguous_frame().unwrap();
        frame[85] &= !0x01;
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!(!restored.cparams.use_dict);
        assert_eq!(restored.decompress_chunk(0).unwrap(), data);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chunk-dict-no-frame-flag.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert!(!lazy.cparams.use_dict);
        assert_eq!(lazy.decompress_chunk(0).unwrap(), data);
    }

    #[test]
    fn test_frame_roundtrip_preserves_splitmode() {
        for splitmode in [
            BLOSC_ALWAYS_SPLIT,
            BLOSC_NEVER_SPLIT,
            BLOSC_AUTO_SPLIT,
            BLOSC_FORWARD_COMPAT_SPLIT,
        ] {
            let cparams = CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                splitmode,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            };
            let mut schunk = Schunk::new(cparams, DParams::default());
            schunk.append_buffer(b"splitmode payload").unwrap();

            let frame = schunk.to_contiguous_frame().unwrap();
            let restored = Schunk::from_contiguous_frame(&frame).unwrap();
            assert_eq!(restored.cparams.splitmode, splitmode);

            let dir = tempfile::tempdir().unwrap();
            let frame_path = dir.path().join("splitmode.b2frame");
            std::fs::write(&frame_path, &frame).unwrap();
            let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
            assert_eq!(lazy.cparams.splitmode, splitmode);

            let sframe_path = dir.path().join("splitmode-sframe.b2frame");
            schunk.write_sparse_frame_dir(&sframe_path).unwrap();
            let restored = Schunk::open_sparse_frame(&sframe_path).unwrap();
            assert_eq!(restored.cparams.splitmode, splitmode);
            let lazy = Schunk::open_lazy_sparse_frame(&sframe_path).unwrap();
            assert_eq!(lazy.cparams.splitmode, splitmode);
        }
    }

    #[test]
    fn test_frame_rejects_malformed_metalayers() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        schunk.add_metalayer("name", b"value").unwrap();
        let mut too_many = vec![0u8; frame::FRAME_HEADER_MIN_LEN + 7];
        too_many[frame::FRAME_HEADER_MIN_LEN] = 0x93;
        too_many[frame::FRAME_HEADER_MIN_LEN + 1] = 0xcd;
        too_many[frame::FRAME_HEADER_MIN_LEN + 2..frame::FRAME_HEADER_MIN_LEN + 4]
            .copy_from_slice(&7u16.to_be_bytes());
        too_many[frame::FRAME_HEADER_MIN_LEN + 4] = 0xde;
        too_many[frame::FRAME_HEADER_MIN_LEN + 5..frame::FRAME_HEADER_MIN_LEN + 7]
            .copy_from_slice(&((BLOSC2_MAX_METALAYERS as u16) + 1).to_be_bytes());
        assert_eq!(
            frame::parse_metalayers(&too_many),
            Err("Invalid frame: too many metalayers".to_string())
        );

        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let index_size = u16::from_be_bytes(
            frame[frame::FRAME_HEADER_MIN_LEN + 2..frame::FRAME_HEADER_MIN_LEN + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let value_count_pos = frame::FRAME_HEADER_MIN_LEN + index_size + 1;

        let mut bad_marker = frame.clone();
        bad_marker[frame::FRAME_HEADER_MIN_LEN] = 0x90;
        assert!(Schunk::from_contiguous_frame(&bad_marker).is_err());

        let mut bad_size = frame.clone();
        bad_size[frame::FRAME_HEADER_MIN_LEN + 2..frame::FRAME_HEADER_MIN_LEN + 4]
            .copy_from_slice(&u16::MAX.to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_size).is_err());

        let mut bad_name = frame.clone();
        let name_marker_pos = frame::FRAME_HEADER_MIN_LEN + 7;
        bad_name[name_marker_pos] = 0xC1;
        assert!(Schunk::from_contiguous_frame(&bad_name).is_err());

        let mut str8_name = frame.clone();
        str8_name[name_marker_pos] = 0xD9;
        assert!(Schunk::from_contiguous_frame(&str8_name).is_err());

        let mut mismatched_value_count = frame.clone();
        mismatched_value_count[value_count_pos..value_count_pos + 2]
            .copy_from_slice(&0u16.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&mismatched_value_count).unwrap();
        assert_eq!(restored.metalayer("name"), Some(&b"value"[..]));

        let mut bin8_content = frame.clone();
        let content_marker_pos = frame
            .windows(b"value".len())
            .position(|window| window == b"value")
            .unwrap()
            - 5;
        bin8_content[content_marker_pos] = 0xC4;
        assert!(Schunk::from_contiguous_frame(&bin8_content).is_err());

        let mut extra = frame.clone();
        extra.insert(header_size, 0);
        let new_header_size = (header_size + 1) as i32;
        extra[11..15].copy_from_slice(&new_header_size.to_be_bytes());
        let new_frame_size = extra.len() as u64;
        extra[16..24].copy_from_slice(&new_frame_size.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&extra).unwrap();
        assert_eq!(restored.metalayer("name"), Some(&b"value"[..]));
    }

    #[test]
    fn test_frame_rejects_malformed_vlmetalayers() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        schunk.add_vlmetalayer("vlmeta", b"content").unwrap();
        let mut too_many = vec![0u8; 35];
        too_many[0] = 0x94;
        too_many[1] = 0x01;
        too_many[2] = 0x93;
        too_many[3] = 0xcd;
        too_many[4..6].copy_from_slice(&6u16.to_be_bytes());
        too_many[6] = 0xde;
        too_many[7..9].copy_from_slice(&((BLOSC2_MAX_VLMETALAYERS as u16) + 1).to_be_bytes());
        assert_eq!(
            frame::parse_vlmetalayers(&too_many, true).unwrap_err(),
            "Invalid frame: too many VL-metalayers"
        );

        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let data_end = header_size + schunk.cbytes as usize;
        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let trailer_start = data_end + offsets_header.cbytes as usize;
        let index_size = u16::from_be_bytes(
            frame[trailer_start + 4..trailer_start + 6]
                .try_into()
                .unwrap(),
        ) as usize;
        let value_count_pos = trailer_start + 3 + index_size + 1;
        let content_marker_pos = trailer_start + 3 + index_size + 3;
        let content_len = u32::from_be_bytes(
            frame[content_marker_pos + 1..content_marker_pos + 5]
                .try_into()
                .unwrap(),
        ) as usize;
        let stored_content = &frame[content_marker_pos + 5..content_marker_pos + 5 + content_len];
        assert_ne!(stored_content, b"content");
        assert_eq!(
            compress::decompress_chunk(stored_content).unwrap(),
            b"content"
        );

        let mut bad_trailer_marker = frame.clone();
        bad_trailer_marker[trailer_start] = 0x90;
        assert!(Schunk::from_contiguous_frame(&bad_trailer_marker).is_err());

        let mut bad_index_size = frame.clone();
        bad_index_size[trailer_start + 4..trailer_start + 6]
            .copy_from_slice(&u16::MAX.to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_index_size).is_err());

        let mut bad_offset = frame.clone();
        let offset_pos = trailer_start + 6 + 3 + 1 + "vlmeta".len() + 1;
        bad_offset[offset_pos..offset_pos + 4].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_offset).is_err());

        let mut str8_name = frame.clone();
        let name_marker_pos = trailer_start + 6 + 3;
        str8_name[name_marker_pos] = 0xD9;
        assert!(Schunk::from_contiguous_frame(&str8_name).is_err());

        let mut bin8_content = frame.clone();
        bin8_content[content_marker_pos] = 0xC4;
        assert!(Schunk::from_contiguous_frame(&bin8_content).is_err());

        let mut mismatched_value_count = frame.clone();
        mismatched_value_count[value_count_pos..value_count_pos + 2]
            .copy_from_slice(&0u16.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&mismatched_value_count).unwrap();
        assert_eq!(restored.vlmetalayer("vlmeta"), Some(&b"content"[..]));

        let mut raw_content = frame.clone();
        raw_content[content_marker_pos + 5..content_marker_pos + 5 + content_len].fill(0xaa);
        assert!(Schunk::from_contiguous_frame(&raw_content).is_err());

        let mut flag_mismatch = frame.clone();
        flag_mismatch[68] = 0xC2;
        let restored = Schunk::from_contiguous_frame(&flag_mismatch).unwrap();
        assert_eq!(restored.vlmetalayer("vlmeta"), Some(&b"content"[..]));

        let footer_start = frame.len() - 23;
        let mut nonzero_fingerprint = frame.clone();
        nonzero_fingerprint[footer_start + 6] = 17;
        nonzero_fingerprint[footer_start + 7] = 0xA5;
        let restored = Schunk::from_contiguous_frame(&nonzero_fingerprint).unwrap();
        assert_eq!(restored.vlmetalayer("vlmeta"), Some(&b"content"[..]));

        let mut extra = frame.clone();
        let footer_start = frame.len() - 23;
        extra.insert(footer_start, 0);
        let new_frame_size = extra.len() as u64;
        extra[16..24].copy_from_slice(&new_frame_size.to_be_bytes());
        let new_trailer_len = (frame.len() - trailer_start + 1) as u32;
        let new_footer_start = footer_start + 1;
        extra[new_footer_start + 1..new_footer_start + 5]
            .copy_from_slice(&new_trailer_len.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&extra).unwrap();
        assert_eq!(restored.vlmetalayer("vlmeta"), Some(&b"content"[..]));
    }

    #[test]
    fn test_frame_without_vlmetalayers_accepts_absent_trailer() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let data_end = header_size + schunk.cbytes as usize;
        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let trailer_start = data_end + offsets_header.cbytes as usize;

        let mut no_trailer = frame[..trailer_start].to_vec();
        let new_frame_size = no_trailer.len() as u64;
        no_trailer[16..24].copy_from_slice(&new_frame_size.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&no_trailer).unwrap();
        assert!(restored.vlmetalayers.is_empty());
        assert_eq!(restored.decompress_all().unwrap(), b"payload");
    }

    #[test]
    fn test_frame_rejects_invalid_signed_sizes() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..1000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();

        let mut bad_header_size = frame.clone();
        bad_header_size[11..15].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_header_size).is_err());

        let mut bad_nbytes = frame.clone();
        bad_nbytes[30..38].copy_from_slice(&(-1i64).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_nbytes).is_err());

        let mut bad_cbytes = frame.clone();
        bad_cbytes[39..47].copy_from_slice(&(-1i64).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_cbytes).is_err());

        let mut bad_typesize = frame.clone();
        bad_typesize[48..52].copy_from_slice(&0i32.to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_typesize).is_err());

        let mut bad_chunksize = frame.clone();
        bad_chunksize[58..62].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_chunksize).is_err());

        let mut bad_blocksize = frame.clone();
        bad_blocksize[53..57].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_blocksize).is_err());
    }

    #[test]
    fn test_frame_rejects_invalid_codec_level_and_size() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..1000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();

        let mut bad_codec = frame.clone();
        bad_codec[27] = 0x07 | (5 << 4);
        assert!(Schunk::from_contiguous_frame(&bad_codec).is_err());

        let mut bad_frame_type = frame.clone();
        bad_frame_type[26] = 1;
        assert!(Schunk::from_contiguous_frame(&bad_frame_type).is_err());

        let mut bad_clevel = frame.clone();
        bad_clevel[27] = BLOSC_LZ4 | (10 << 4);
        assert_eq!(
            Schunk::from_contiguous_frame(&bad_clevel)
                .unwrap()
                .decompress_all()
                .unwrap(),
            data
        );

        let mut bad_filter_count = frame.clone();
        bad_filter_count[70] = BLOSC2_MAX_FILTERS as u8 + 1;
        assert!(Schunk::from_contiguous_frame(&bad_filter_count).is_err());

        let mut too_large_frame_size = frame.clone();
        too_large_frame_size[16..24].copy_from_slice(&((frame.len() as u64) + 1).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&too_large_frame_size).is_err());

        let mut too_small_frame_size = frame.clone();
        too_small_frame_size[16..24].copy_from_slice(&87u64.to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&too_small_frame_size).is_err());
    }

    #[test]
    fn test_frame_accepts_any_thread_counts() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"thread defaults").unwrap();
        let mut frame = schunk.to_contiguous_frame().unwrap();
        frame[66..68].copy_from_slice(&i16::MAX.to_be_bytes());
        frame[63..65].copy_from_slice(&(-1i16).to_be_bytes());

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!((1..=64).contains(&restored.cparams.nthreads));
        assert!((1..=64).contains(&restored.dparams.nthreads));
        assert_eq!(restored.decompress_all().unwrap(), b"thread defaults");

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("zero-threads.b2frame");
        std::fs::write(&frame_path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
        assert!((1..=64).contains(&lazy.cparams.nthreads));
        assert!((1..=64).contains(&lazy.dparams.nthreads));
        assert_eq!(lazy.decompress_all().unwrap(), b"thread defaults");
    }

    #[test]
    fn test_sparse_frame_accepts_any_thread_counts() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"sparse thread defaults").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("zero-thread-sframe");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let index_path = path.join("chunks.b2frame");
        let mut index = std::fs::read(&index_path).unwrap();
        index[66..68].copy_from_slice(&i16::MAX.to_be_bytes());
        index[63..65].copy_from_slice(&(-1i16).to_be_bytes());
        std::fs::write(&index_path, index).unwrap();

        let restored = Schunk::open_sparse_frame(&path).unwrap();
        assert!((1..=64).contains(&restored.cparams.nthreads));
        assert!((1..=64).contains(&restored.dparams.nthreads));
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"sparse thread defaults"
        );
        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        assert!((1..=64).contains(&lazy.cparams.nthreads));
        assert!((1..=64).contains(&lazy.dparams.nthreads));
        assert_eq!(lazy.decompress_all().unwrap(), b"sparse thread defaults");
    }

    #[test]
    fn test_frame_without_data_has_trailer_after_header_like_c() {
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&[]).unwrap();
        schunk.add_vlmetalayer("vl", b"kept").unwrap();
        let mut frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        assert_eq!(frame[header_size], 0x94);

        // C leaves the size of dropped chunks in the header.
        frame[39..47].copy_from_slice(&32i64.to_be_bytes());
        frame[58..62].copy_from_slice(&4000i32.to_be_bytes());
        let path = dir.path().join("empty.b2frame");
        std::fs::write(&path, &frame).unwrap();
        assert_eq!(chunks_on_disk(&path), Vec::<Vec<u8>>::new());
        let opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(opened.vlmetalayer("vl"), Some(&b"kept"[..]));

        let sparse = dir.path().join("empty-sparse");
        schunk.write_sparse_frame_dir(&sparse).unwrap();
        let index_path = sparse.join("chunks.b2frame");
        let mut index = std::fs::read(&index_path).unwrap();
        index[39..47].copy_from_slice(&32i64.to_be_bytes());
        index[58..62].copy_from_slice(&4000i32.to_be_bytes());
        std::fs::write(&index_path, index).unwrap();
        assert_eq!(chunks_on_disk(&sparse), Vec::<Vec<u8>>::new());
    }

    #[test]
    fn test_overlapping_metalayers_are_rejected() {
        let mut schunk = schunk_with_typesize(1);
        schunk.add_metalayer("a", &[1; 200]).unwrap();
        schunk.add_metalayer("b", &[2; 10]).unwrap();
        schunk.append_buffer(&mixed_data(64)).unwrap();
        let mut frame = schunk.to_contiguous_frame().unwrap();
        // The index has a string of 2 bytes, a marker and the offset per layer.
        let first = 87 + 7;
        let offset: [u8; 4] = frame[first + 3..first + 7].try_into().unwrap();
        frame[first + 10..first + 14].copy_from_slice(&offset);
        let err = Schunk::from_contiguous_frame(&frame).err().unwrap();
        assert_eq!(err, "Invalid frame: metalayers overlap");
        assert_eq!(open_lazy_bytes(&frame).err().unwrap(), err);
    }
}
