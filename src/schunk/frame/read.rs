//! Reading contiguous frames as a whole, and checks of their chunks.

use super::*;

/// Check that chunks do not partially overlap. Unreferenced bytes are fine:
/// C leaves them behind when chunks are deleted or updated in place.
pub(super) fn validate_frame_data_intervals(
    intervals: &mut [(usize, usize)],
) -> Result<(), String> {
    intervals.sort_unstable_by_key(|&(start, end)| (start, end));
    let mut last: Option<(usize, usize)> = None;
    for &(start, end) in intervals.iter() {
        if end < start {
            return Err("Invalid frame: invalid chunk interval".into());
        }
        if last.is_some_and(|prev| prev != (start, end) && start < prev.1) {
            return Err("Invalid frame: chunk offsets partially overlap".into());
        }
        last = Some((start, end));
    }
    Ok(())
}

pub(super) fn validate_frame_vlblocks_flag(
    frame_vlblocks: bool,
    variable_chunks: bool,
    actual_vlblocks: bool,
    actual_regular_chunks: bool,
) -> Result<(), String> {
    if actual_vlblocks && actual_regular_chunks {
        return Err("Invalid frame: VL-block flag mismatch".into());
    }
    if actual_vlblocks && !frame_vlblocks {
        return Err("Invalid frame: VL-block flag mismatch".into());
    }
    if frame_vlblocks && actual_regular_chunks && !variable_chunks {
        return Err("Invalid frame: VL-block flag mismatch".into());
    }
    if frame_vlblocks && !actual_regular_chunks && !actual_vlblocks {
        return Err("Invalid frame: VL-block flag mismatch".into());
    }
    Ok(())
}

/// Read the header of a chunk in a frame.
///
/// C can store a repeated value of size 0, although it refuses to decompress it.
/// Only here such a chunk gives a header, see [`is_empty_repeat_chunk`].
pub(in crate::schunk) fn read_frame_chunk_header(data: &[u8]) -> Result<ChunkHeader, &'static str> {
    ChunkHeader::read(data).or_else(|err| {
        let mut plain = [0u8; BLOSC_EXTENDED_HEADER_LENGTH];
        plain.copy_from_slice(data.get(..BLOSC_EXTENDED_HEADER_LENGTH).ok_or(err)?);
        let blosc2_flags = plain[BLOSC2_CHUNK_BLOSC2_FLAGS];
        plain[BLOSC2_CHUNK_BLOSC2_FLAGS] &= !(BLOSC2_SPECIAL_MASK << 4);
        let mut header = ChunkHeader::read(&plain)?;
        header.blosc2_flags = blosc2_flags;
        let value_size = header.cbytes as usize - header.header_len();
        let is_valid = (1..=BLOSC2_MAXTYPESIZE).contains(&value_size);
        // C neither writes nor reads special chunks with VL-blocks.
        (is_valid && is_empty_repeat_chunk(&header) && !header.vl_blocks())
            .then_some(header)
            .ok_or(err)
    })
}

/// Whether this is a repeated value of size 0. Readers replace it by an empty
/// chunk that can be decompressed.
pub(in crate::schunk) fn is_empty_repeat_chunk(ch: &ChunkHeader) -> bool {
    ch.is_extended() && ch.special_type() == BLOSC2_SPECIAL_VALUE && ch.nbytes == 0
}

/// What is used in its place, as nobody can decompress it.
pub(in crate::schunk) fn empty_chunk() -> Result<Vec<u8>, &'static str> {
    let cparams = Default::default();
    compress::special_chunk_with_cparams_no_env(BLOSC2_SPECIAL_ZERO, 0, &cparams, None)
}

pub(in crate::schunk) fn usable_header(header: ChunkHeader) -> Result<ChunkHeader, &'static str> {
    match is_empty_repeat_chunk(&header) {
        true => ChunkHeader::read(&empty_chunk()?),
        false => Ok(header),
    }
}

/// Check a chunk that was read from a file.
pub(in crate::schunk) fn checked_chunk(chunk: Vec<u8>) -> Result<ChunkBytes, &'static str> {
    if is_empty_repeat_chunk(&read_frame_chunk_header(&chunk)?) {
        return empty_chunk().map(ChunkBytes::from);
    }
    compress::validate_chunk(&chunk)?;
    Ok(chunk.into())
}

/// Check that this build can decode a chunk with a valid header. The lazy reader
/// leaves this to the decompression, so that the other chunks can be read.
fn validate_chunk_codec_support(ch: &ChunkHeader) -> Result<(), String> {
    if ch.special_type() != BLOSC2_NO_SPECIAL || ch.memcpyed() {
        return Ok(());
    }
    let unsupported = |what: &str| {
        Err(format!(
            "Invalid frame: unsupported chunk {what}; the other chunks can be read with LazySchunk"
        ))
    };
    if !matches!(
        ch.compcode(),
        BLOSC_BLOSCLZ
            | BLOSC_LZ4
            | BLOSC_LZ4HC
            | BLOSC_ZLIB
            | BLOSC_ZSTD
            | BLOSC_BLIZZ
            | BLOSC_CODEC_NDLZ
    ) && !codecs::is_registered_codec(ch.compcode())
    {
        return unsupported("codec");
    }
    for &filter in &ch.filters {
        if !matches!(
            filter,
            BLOSC_NOFILTER | BLOSC_SHUFFLE | BLOSC_BITSHUFFLE | BLOSC_DELTA | BLOSC_TRUNC_PREC
        ) && !crate::filters::is_registered_filter(filter)
        {
            return unsupported("filter");
        }
    }
    Ok(())
}

/// Check that an embedded chunk header is well-formed. C-Blosc2 can store
/// materialized chunks whose header parameters differ from the frame
/// header, so this validates the chunk itself instead of requiring frame
/// parameter equality.
pub(in crate::schunk) fn validate_embedded_chunk_header(
    ch: &ChunkHeader,
    _spec: &FrameChunkSpec,
) -> Result<(), String> {
    if is_empty_repeat_chunk(ch) {
        return Ok(());
    }
    if ch.version > BLOSC2_VERSION_FORMAT && (ch.blosc2_flags2 & !BLOSC2_VL_BLOCKS) != 0 {
        return Err("Invalid frame: unsupported chunk flags".into());
    }
    if ch.cbytes <= 0 {
        return Err("Invalid frame: invalid chunk compressed size".into());
    }
    if ch.nbytes < 0 {
        return Err("Invalid frame: invalid chunk uncompressed size".into());
    }
    if ch.cbytes < ch.header_len() as i32 {
        return Err("Invalid frame: chunk cbytes smaller than header".into());
    }
    if ch.memcpyed() {
        let expected = ch
            .header_len()
            .checked_add(ch.nbytes as usize)
            .ok_or_else(|| "Invalid frame: invalid memcpyed chunk size".to_string())?;
        if ch.cbytes as usize != expected {
            return Err("Invalid frame: invalid memcpyed chunk size".into());
        }
    }
    // Also for memcpyed VL-block chunks: the block count sizes allocations.
    if ch.vl_blocks() && ch.nblocks() > (ch.cbytes as usize - ch.header_len()) / 4 {
        return Err("Invalid frame: chunk too small for block table".into());
    }
    if ch.typesize == 0 || ch.typesize as usize > BLOSC_MAX_TYPESIZE {
        return Err("Invalid frame: invalid chunk typesize".into());
    }
    if ch.blocksize <= 0 || ch.blocksize as usize > BLOSC2_MAXBLOCKSIZE {
        return Err("Invalid frame: invalid chunk blocksize".into());
    }
    if ch.special_type() == BLOSC2_NO_SPECIAL
        && ch.blosc2_flags & (BLOSC2_INSTR_CODEC | BLOSC2_LAZY_CHUNK) != 0
    {
        return Err("Invalid frame: unsupported chunk flags".into());
    }
    match ch.special_type() {
        BLOSC2_SPECIAL_VALUE => {
            if ch.use_dict() {
                return Ok(());
            }
            let value_size = (ch.cbytes as usize)
                .checked_sub(ch.header_len())
                .ok_or_else(|| "Invalid frame: invalid special value size".to_string())?;
            if value_size == 0 || value_size > BLOSC2_MAXTYPESIZE || value_size > ch.nbytes as usize
            {
                return Err("Invalid frame: invalid special value size".into());
            }
            if !(ch.nbytes as usize).is_multiple_of(value_size) {
                return Err("Invalid frame: invalid special value nbytes".into());
            }
        }
        BLOSC2_SPECIAL_NAN | BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_UNINIT => {
            if !ch.use_dict() && ch.cbytes as usize != ch.header_len() {
                return Err("Invalid frame: invalid special chunk size".into());
            }
            if ch.special_type() == BLOSC2_SPECIAL_NAN
                && !(ch.nbytes as usize).is_multiple_of(ch.typesize as usize)
            {
                return Err("Invalid frame: invalid special value nbytes".into());
            }
        }
        BLOSC2_NO_SPECIAL => {}
        _ => return Err("Invalid frame: unknown special value type".into()),
    }
    if ch.special_type() == BLOSC2_NO_SPECIAL && !ch.memcpyed() {
        if !matches!(
            ch.compformat(),
            BLOSC_BLOSCLZ_FORMAT
                | BLOSC_LZ4_FORMAT
                | BLOSC_ZLIB_FORMAT
                | BLOSC_ZSTD_FORMAT
                | BLOSC_BLIZZ_FORMAT
                | BLOSC_UDCODEC_FORMAT
        ) {
            return Err("Invalid frame: unsupported chunk codec format".into());
        }
        if ch.use_dict() && !codecs::codec_supports_dict(ch.compcode()) {
            return Err(
                "Invalid frame: dictionary compression is only supported for Zstd, LZ4, and LZ4HC"
                    .into(),
            );
        }
        if !ch.vl_blocks() {
            let nblocks = (ch.nbytes as usize).div_ceil(ch.blocksize as usize);
            let min_block_table_len = nblocks
                .checked_mul(4)
                .and_then(|len| ch.header_len().checked_add(len))
                .ok_or_else(|| "Invalid frame: invalid block table size".to_string())?;
            if (ch.cbytes as usize) < min_block_table_len {
                return Err("Invalid frame: chunk too small for block table".into());
            }
        }
    }

    Ok(())
}

/// Validate a chunk of a frame and copy it.
fn copy_frame_chunk(
    chunk: &[u8],
    header: &ChunkHeader,
    blocksize: i32,
    spec: &FrameChunkSpec,
) -> Result<Vec<u8>, String> {
    if is_empty_repeat_chunk(header) {
        return synthetic_special_chunk_with_spec(BLOSC2_SPECIAL_ZERO, 0, blocksize, spec);
    }
    compress::validate_chunk(chunk).map_err(|err| format!("Invalid frame: {err}"))?;
    copy_fallible(chunk)
}

/// What the first [`FRAME_HEADER_MIN_LEN`] bytes of a frame say, except for its length.
struct FrameFields {
    cparams: CParams,
    nbytes: i64,
    cbytes: i64,
    chunksize: usize,
    frame_vlblocks: bool,
    variable_chunks: bool,
    has_vlmeta: bool,
}

fn parse_frame_fields(data: &[u8]) -> Result<FrameFields, String> {
    // [24-28] flags string
    if data[24] != MSGPACK_STR4 {
        return Err("Expected fixstr(4) for flags".into());
    }
    let general_flags = data[25];
    let frame_version = general_flags & 0x0F;
    if frame_version > BLOSC2_VERSION_FRAME_FORMAT {
        return Err("Invalid frame: unsupported frame version".into());
    }
    let frame_vlblocks = general_flags & FRAME_VL_BLOCKS != 0;
    let variable_chunks = general_flags & FRAME_VARIABLE_CHUNKS != 0;
    let frame_type = data[26];
    let codec_flags = data[27];
    let other_flags = data[28];
    if frame_type != 0 {
        return Err("Invalid frame: unsupported frame type".into());
    }

    let frame_compcode = codec_flags & 0x0F;
    validate_frame_codec_format(frame_compcode)?;
    let compcode = if frame_compcode == BLOSC_UDCODEC_FORMAT {
        data[FRAME_UDCODEC]
    } else {
        frame_compcode
    };
    let compcode_meta = data[FRAME_CODEC_META];
    let clevel = (codec_flags >> 4) & 0x0F;
    let splitmode = decode_frame_splitmode(other_flags);

    // [29-37] uncompressed_size
    if data[29] != MSGPACK_INT64 {
        return Err("Expected int64 for nbytes".into());
    }
    let nbytes = i64::from_be_bytes(data[30..38].try_into().unwrap());
    if nbytes < 0 {
        return Err("Invalid frame: negative nbytes".into());
    }

    // [38-46] compressed_size
    if data[38] != MSGPACK_INT64 {
        return Err("Expected int64 for cbytes".into());
    }
    let cbytes = i64::from_be_bytes(data[39..47].try_into().unwrap());

    // [47-51] typesize
    if data[47] != MSGPACK_INT32 {
        return Err("Expected int32 for typesize".into());
    }
    let typesize = i32::from_be_bytes(data[48..52].try_into().unwrap());
    if !(1..=BLOSC2_MAXTYPESIZE as i32).contains(&typesize) {
        return Err("Invalid frame: invalid typesize".into());
    }

    // [52-56] blocksize
    if data[52] != MSGPACK_INT32 {
        return Err("Expected int32 for blocksize".into());
    }
    let blocksize = i32::from_be_bytes(data[53..57].try_into().unwrap());
    if blocksize < 0 {
        return Err("Invalid frame: negative blocksize".into());
    }

    // [57-61] chunksize
    if data[57] != MSGPACK_INT32 {
        return Err("Expected int32 for chunksize".into());
    }
    let chunksize_i32 = i32::from_be_bytes(data[58..62].try_into().unwrap());
    if chunksize_i32 < -1 || (chunksize_i32 == -1 && (nbytes != 0 || cbytes != 0)) {
        return Err("Invalid frame: negative chunksize".into());
    }
    let chunksize = chunksize_i32.max(0) as usize;
    if variable_chunks && chunksize != 0 {
        return Err("Invalid frame: variable chunk flag with nonzero chunksize".into());
    }

    // [62-64] nthreads_comp
    if data[62] != MSGPACK_INT16 {
        return Err("Expected int16 for nthreads_comp".into());
    }

    // [65-67] nthreads_decomp
    if data[65] != MSGPACK_INT16 {
        return Err("Expected int16 for nthreads_decomp".into());
    }

    // [68] has_vlmetalayers
    let has_vlmeta = match data[68] {
        MSGPACK_TRUE => true,
        MSGPACK_FALSE => false,
        _ => return Err("Invalid frame: invalid VL-metalayer flag".into()),
    };

    // [69-86] filter info: fixext16
    if data[69] != MSGPACK_FIXEXT16 {
        return Err("Expected fixext16 for filters".into());
    }
    let nfilters = data[70];
    if nfilters as usize > BLOSC2_MAX_FILTERS {
        return Err("Invalid frame: too many filters".into());
    }
    let nfilters = nfilters as usize;
    let (filters, filters_meta) = read_frame_filters(data, 71, 79, nfilters);
    let use_dict = data[FRAME_OTHER_FLAGS2] & 0x01 != 0;
    let cparams = CParams {
        compcode,
        clevel,
        typesize,
        blocksize,
        splitmode,
        filters,
        filters_meta,
        compcode_meta,
        use_dict,
        // C ignores the thread counts in the header.
        nthreads: compress::blosc2_get_nthreads(),
        ..Default::default()
    };
    Ok(FrameFields {
        cparams,
        nbytes,
        cbytes,
        chunksize,
        frame_vlblocks,
        variable_chunks,
        has_vlmeta,
    })
}

/// A schunk with everything that header and trailer of a frame tell, but without chunks.
/// The length of the header must be right.
pub(in crate::schunk) fn schunk_from_header(
    header: &[u8],
    trailer: &[u8],
) -> Result<Schunk, String> {
    if header.len() < FRAME_HEADER_MIN_LEN {
        return Err("Frame too small".into());
    }
    let metalayers = parse_metalayers(header)?;
    let fields = parse_frame_fields(header)?;
    let parsed_vlmetalayers = parse_vlmetalayers(trailer, fields.has_vlmeta)?;
    let dparams = DParams {
        nthreads: compress::blosc2_get_nthreads(),
        ..Default::default()
    };
    let mut schunk = Schunk::new(fields.cparams, dparams);
    schunk.chunksize = fields.chunksize;
    schunk.variable_chunks = fields.variable_chunks;
    schunk.metalayers = metalayers;
    schunk.vlmetalayers = parsed_vlmetalayers.layers;
    schunk.vlmetalayer_encoded = parsed_vlmetalayers.encoded;
    Ok(schunk)
}

/// Read a frame and return a Schunk.
pub fn read_frame(data: &[u8]) -> Result<Schunk, String> {
    if data.len() < FRAME_HEADER_MIN_LEN {
        return Err("Frame too small".into());
    }

    // Parse header
    // [0] fixarray marker
    if data[0] != MSGPACK_FIXARRAY_14 {
        return Err(format!("Invalid frame marker: 0x{:02X}", data[0]));
    }

    // [1-9] magic
    if data[1] != MSGPACK_STR8 || &data[2..10] != FRAME_MAGIC {
        return Err("Invalid frame magic".into());
    }

    // [10-14] header_size
    if data[10] != MSGPACK_INT32 {
        return Err("Expected int32 for header_size".into());
    }
    let header_size_i32 = i32::from_be_bytes(data[11..15].try_into().unwrap());
    if header_size_i32 < FRAME_HEADER_MIN_LEN as i32 {
        return Err("Invalid frame header size".into());
    }
    let header_size = header_size_i32 as usize;
    if header_size > data.len() {
        return Err("Frame truncated before data section".into());
    }
    let metalayers = parse_metalayers(&data[..header_size])?;

    // [15-23] frame_size
    if data[15] != MSGPACK_UINT64 {
        return Err("Expected uint64 for frame_size".into());
    }
    let frame_size = u64::from_be_bytes(data[16..24].try_into().unwrap());
    if frame_size < header_size as u64 || frame_size > data.len() as u64 {
        return Err("Invalid frame size".into());
    }
    if frame_size != data.len() as u64 {
        return Err("Invalid frame size".into());
    }

    let FrameFields {
        cparams,
        nbytes,
        cbytes,
        chunksize,
        frame_vlblocks,
        variable_chunks,
        has_vlmeta,
    } = parse_frame_fields(data)?;
    let (typesize, blocksize) = (cparams.typesize, cparams.blocksize);
    // Now we need to find and read the chunks
    // The offset index is after the data chunks
    // First, find data start (= header_size) and read the offset index

    // Read chunks from the frame
    let data_start = header_size;
    let cbytes = if is_chunkless_frame(nbytes, data.get(header_size).copied()) {
        0
    } else {
        cbytes
    };

    // The offsets chunk is after all data chunks
    // We need to scan forward from data_start, reading chunk headers to find all chunks
    // We know the total cbytes, so data region ends at data_start + cbytes
    if cbytes < 0 {
        return Err("Invalid frame: negative cbytes".into());
    }
    let data_end = data_start
        .checked_add(cbytes as usize)
        .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
    if data_end > data.len() {
        return Err("Invalid frame: truncated data section".into());
    }
    if frame_size < data_end as u64 {
        return Err("Invalid frame: frame size smaller than data section".into());
    }

    let mut total_nbytes = 0i64;
    let mut total_cbytes = 0i64;
    let mut actual_vlblocks = false;
    let mut actual_regular_chunks = false;
    let chunk_spec = FrameChunkSpec { typesize };
    let offsets_len = if cbytes == 0 && nbytes == 0 {
        0
    } else {
        offsets_chunk_len(data, data_end, frame_size as usize)?
    };
    let mut chunks = Vec::new();
    let mut frame_offsets = Vec::new();
    if offsets_len > 0 {
        let offsets_end = data_end
            .checked_add(offsets_len)
            .ok_or_else(|| "Invalid frame: offsets chunk overflow".to_string())?;
        let offsets_payload = decompress_offsets(
            &data[data_end..offsets_end],
            cbytes as usize / BLOSC_MIN_HEADER_LENGTH,
        )?;
        if offsets_payload.len() % 8 != 0 {
            return Err("Invalid frame: offsets payload has invalid length".into());
        }
        let physical_nchunks = offsets_payload.len() / 8;
        let terminal_empty_idx = terminal_empty_offset_index(physical_nchunks, nbytes, chunksize)?;
        let logical_nchunks = terminal_empty_idx.unwrap_or(physical_nchunks);
        chunks
            .try_reserve_exact(physical_nchunks)
            .map_err(|_| "Failed to allocate frame chunks".to_string())?;
        let mut intervals = Vec::new();
        let mut seen_offsets = std::collections::HashSet::new();
        let mut unique_cbytes = 0usize;
        let mut expansion_left = MAX_OPEN_EXPANSION;
        for (logical_idx, bytes) in offsets_payload.chunks_exact(8).enumerate() {
            let offset = u64::from_le_bytes(bytes.try_into().unwrap());
            let terminal_empty = terminal_empty_idx.is_some_and(|first| logical_idx >= first);
            if special_type_from_offset(offset).is_some() {
                if terminal_empty {
                    continue;
                }
                frame_offsets.push(offset);
                let chunk = special_chunk_from_offset(
                    offset,
                    logical_idx,
                    logical_nchunks,
                    nbytes,
                    chunksize,
                    blocksize,
                    &chunk_spec,
                )?;
                let ch = ChunkHeader::read(&chunk)
                    .map_err(|_| "Invalid frame: invalid special chunk header".to_string())?;
                validate_embedded_chunk_header(&ch, &chunk_spec)?;
                actual_regular_chunks = true;
                total_nbytes = total_nbytes
                    .checked_add(ch.nbytes as i64)
                    .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                charge_open_expansion(&mut expansion_left, CHUNK_EXPANSION_COST)?;
                chunks.push(chunk);
                continue;
            }
            if offset & (1u64 << 63) != 0 {
                return Err("Invalid frame: invalid special chunk offset".into());
            }

            if !terminal_empty || terminal_empty_idx == Some(physical_nchunks - 1) {
                frame_offsets.push(offset);
            }
            let offset = usize::try_from(offset)
                .map_err(|_| "Invalid frame: chunk offset overflow".to_string())?;
            let pos = data_start
                .checked_add(offset)
                .ok_or_else(|| "Invalid frame: chunk offset overflow".to_string())?;
            let min_header_end = pos
                .checked_add(BLOSC_MIN_HEADER_LENGTH)
                .ok_or_else(|| "Invalid frame: chunk offset overflow".to_string())?;
            if min_header_end > data_end {
                return Err("Invalid frame: chunk offset outside data section".into());
            }
            let ch = read_frame_chunk_header(&data[pos..data_end])
                .map_err(|_| "Invalid frame: invalid chunk header".to_string())?;
            validate_embedded_chunk_header(&ch, &chunk_spec)?;
            validate_chunk_codec_support(&ch)?;
            if terminal_empty {
                if ch.nbytes != 0 {
                    return Err("Invalid frame: terminal empty chunk has nonzero size".into());
                }
                if !seen_offsets.insert(offset) {
                    continue;
                }
                let chunk_cbytes = ch.cbytes as usize;
                let chunk_end = pos
                    .checked_add(chunk_cbytes)
                    .ok_or_else(|| "Invalid frame: chunk size overflow".to_string())?;
                if chunk_end > data_end {
                    return Err("Invalid frame: chunk extends past data section".into());
                }
                intervals.push((pos - data_start, chunk_end - data_start));
                total_cbytes = total_cbytes
                    .checked_add(ch.cbytes as i64)
                    .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
                if terminal_empty_idx == Some(physical_nchunks - 1) {
                    let chunk = &data[pos..chunk_end];
                    chunks.push(copy_frame_chunk(chunk, &ch, blocksize, &chunk_spec)?);
                }
                continue;
            }
            if ch.vl_blocks() {
                actual_vlblocks = true;
            } else {
                actual_regular_chunks = true;
            }
            let chunk_cbytes = ch.cbytes as usize;
            let chunk_end = pos
                .checked_add(chunk_cbytes)
                .ok_or_else(|| "Invalid frame: chunk size overflow".to_string())?;
            if chunk_end > data_end {
                return Err("Invalid frame: chunk extends past data section".into());
            }
            if seen_offsets.insert(offset) {
                // Check this before copying: nested chunks could otherwise take
                // memory that grows with the square of the frame size.
                unique_cbytes = unique_cbytes.saturating_add(chunk_cbytes);
                if unique_cbytes > cbytes as usize {
                    return Err("Invalid frame: chunk offsets partially overlap".into());
                }
                intervals.push((pos - data_start, chunk_end - data_start));
            } else {
                charge_open_expansion(
                    &mut expansion_left,
                    chunk_cbytes.saturating_add(CHUNK_EXPANSION_COST),
                )?;
            }
            total_nbytes = total_nbytes
                .checked_add(ch.nbytes as i64)
                .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
            total_cbytes = total_cbytes
                .checked_add(ch.cbytes as i64)
                .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
            let chunk = &data[pos..chunk_end];
            chunks.push(copy_frame_chunk(chunk, &ch, blocksize, &chunk_spec)?);
        }
        validate_frame_data_intervals(&mut intervals)?;
    } else {
        let mut pos = data_start;
        while pos < data_end {
            if pos + BLOSC_MIN_HEADER_LENGTH > data_end {
                return Err("Invalid frame: data section ends inside chunk header".into());
            }

            let ch = read_frame_chunk_header(&data[pos..data_end])
                .map_err(|_| "Invalid frame: invalid chunk header".to_string())?;
            validate_embedded_chunk_header(&ch, &chunk_spec)?;
            validate_chunk_codec_support(&ch)?;
            if ch.vl_blocks() {
                actual_vlblocks = true;
            } else {
                actual_regular_chunks = true;
            }

            let chunk_cbytes = ch.cbytes as usize;
            let chunk_end = pos
                .checked_add(chunk_cbytes)
                .ok_or_else(|| "Invalid frame: chunk size overflow".to_string())?;
            if chunk_end > data_end {
                return Err("Invalid frame: chunk extends past data section".into());
            }
            total_nbytes = total_nbytes
                .checked_add(ch.nbytes as i64)
                .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
            total_cbytes = total_cbytes
                .checked_add(ch.cbytes as i64)
                .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
            let chunk = &data[pos..chunk_end];
            chunks.push(copy_frame_chunk(chunk, &ch, blocksize, &chunk_spec)?);
            pos = chunk_end;
        }
    }

    if offsets_len == 0 && total_cbytes != cbytes {
        return Err("Invalid frame: chunk cbytes total does not match frame".into());
    }
    // C keeps the flag when all chunks of a VL-block frame are deleted.
    validate_frame_vlblocks_flag(
        frame_vlblocks && !chunks.is_empty(),
        variable_chunks,
        actual_vlblocks,
        actual_regular_chunks,
    )?;
    let nbytes = checked_frame_nbytes(nbytes, total_nbytes, chunksize)?;
    let trailer_start = data_end
        .checked_add(offsets_len)
        .ok_or_else(|| "Invalid frame: trailer offset overflow".to_string())?;
    if trailer_start > frame_size as usize {
        return Err("Invalid frame: trailer starts past frame".into());
    }
    let parsed_vlmetalayers =
        parse_vlmetalayers(&data[trailer_start..frame_size as usize], has_vlmeta)?;
    let dparams = DParams {
        nthreads: compress::blosc2_get_nthreads(),
        ..Default::default()
    };

    let chunks = chunks.into_iter().map(ChunkBytes::from).collect();
    let contents = Contents::new(chunks).map_err(|err| format!("Invalid frame: {err}"))?;
    let mut schunk = Schunk::new(cparams, dparams);
    schunk.backing = Backing::new(Arc::new(contents), None);
    schunk.chunksize = chunksize;
    schunk.variable_chunks = variable_chunks;
    // C also counts the bytes of deleted chunks.
    (schunk.nbytes, schunk.cbytes) = (nbytes, cbytes);
    schunk.metalayers = metalayers;
    schunk.vlmetalayers = parsed_vlmetalayers.layers;
    schunk.vlmetalayer_encoded = parsed_vlmetalayers.encoded;
    schunk.read_from = Some(Arc::new(ReadFrame {
        offsets: frame_offsets,
        frame_len: Some(frame_size),
    }));
    Ok(schunk)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;

    #[test]
    fn test_indexed_frame_accepts_and_mutates_data_section_gaps() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"first chunk").unwrap();
        schunk.append_buffer(b"short").unwrap();
        schunk.append_buffer(b"secondchunk").unwrap();

        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let data_end = header_size + cbytes;
        assert!(frame::offsets_chunk_len(&frame, data_end, frame.len()).unwrap() > 0);

        let gap = b"gap";
        let mut gapped = Vec::with_capacity(frame.len() + gap.len());
        gapped.extend_from_slice(&frame[..data_end]);
        gapped.extend_from_slice(gap);
        gapped.extend_from_slice(&frame[data_end..]);
        let new_frame_size = gapped.len() as u64;
        let new_cbytes = (cbytes + gap.len()) as i64;
        gapped[16..24].copy_from_slice(&new_frame_size.to_be_bytes());
        gapped[39..47].copy_from_slice(&new_cbytes.to_be_bytes());

        // C leaves such bytes behind when it updates a chunk in place.
        let expected = b"first chunkshortsecondchunk";
        let restored = Schunk::from_contiguous_frame(&gapped).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), expected);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gapped.b2frame");
        std::fs::write(&path, &gapped).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.decompress_all().unwrap(), expected);

        let path = path.to_str().unwrap();
        let reopened = |want: &[u8]| {
            let schunk = Schunk::open(path).unwrap();
            assert_eq!(schunk.decompress_all().unwrap(), want);
            schunk
        };
        reopened(expected).delete_chunk(1).unwrap();
        let mut schunk = reopened(b"first chunksecondchunk");
        schunk.append_buffer(b"more").unwrap();
        schunk.delete_chunk(0).unwrap();
        reopened(b"secondchunkmore");

        std::fs::write(path, &gapped).unwrap();
        let mut schunk = reopened(expected);
        schunk.add_vlmetalayer("vl", b"value").unwrap();
        schunk.delete_chunk(0).unwrap();
        schunk.update_chunk(0, b"SHORT").unwrap();
        let schunk = reopened(b"SHORTsecondchunk");
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"value"[..]));
    }

    #[test]
    fn test_small_frames_cannot_expand_without_bound() {
        // Opened frames get the global number of threads, which other tests change.
        let _lock = lock_recovering(&compress::tests::BLOSC_ENV_LOCK);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("expanding.b2frame");
        let too_much = Some("Frame expands to too much memory".to_string());

        // More repeated chunks than any frame of this size may ask for.
        let chunk = compress::compress_chunk(&[7u8; 64], &CParams::default()).unwrap();
        let nchunks = 1 << 26;
        let frame = frame_with_repeated_offset(&chunk, 0, nchunks, 64, 64 * nchunks as i64);
        std::fs::write(&path, &frame).unwrap();
        assert_eq!(Schunk::from_contiguous_frame(&frame).err(), too_much);
        assert_eq!(Schunk::open_lazy_frame(&path).err(), too_much);

        // A moderate number of repeated chunks still works.
        let frame = frame_with_repeated_offset(&chunk, 0, 1000, 64, 64_000);
        std::fs::write(&path, &frame).unwrap();
        let expected = vec![7u8; 64_000];
        let eager = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(eager.decompress_all().unwrap(), expected);
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.decompress_all().unwrap(), expected);

        // Opening 1 PiB of zeros is fine, but decompressing it must not abort.
        let zero = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO);
        let frame = frame_with_repeated_offset(&[], zero, 1 << 20, 1 << 30, 1 << 50);
        std::fs::write(&path, &frame).unwrap();
        let eager = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(eager.decompress_all(), Err("Output allocation failed"));
        assert!(eager.get_slice(0, 1 << 50).is_err());
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert!(lazy.decompress_all().is_err());
        assert!(lazy.get_slice(0, 1 << 50).is_err());
    }

    #[test]
    fn test_indexed_frame_rejects_huge_chunk_offsets_without_panic() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let data_end = header_size + cbytes;
        let offsets_len = frame::offsets_chunk_len(&frame, data_end, frame.len()).unwrap();
        let trailer = &frame[data_end + offsets_len..];

        let offsets_payload = (u64::MAX >> 1).to_le_bytes();
        let offsets_chunk = frame::build_offsets_chunk(&offsets_payload);
        let mut malformed = frame[..data_end].to_vec();
        malformed.extend_from_slice(&offsets_chunk);
        malformed.extend_from_slice(trailer);
        let malformed_len = malformed.len() as u64;
        malformed[16..24].copy_from_slice(&malformed_len.to_be_bytes());

        let err = match Schunk::from_contiguous_frame(&malformed) {
            Ok(_) => panic!("huge chunk offset should be rejected"),
            Err(err) => err,
        };
        assert!(
            err.contains("chunk offset overflow")
                || err.contains("chunk offset outside data section"),
            "{err}"
        );
    }

    #[test]
    fn test_frame_rejects_vlblocks_flag_mismatch() {
        let mut regular = Schunk::new(CParams::default(), DParams::default());
        regular.append_buffer(b"regular payload").unwrap();
        let mut regular_frame = regular.to_contiguous_frame().unwrap();
        regular_frame[25] |= FRAME_VL_BLOCKS;
        assert_eq!(
            Schunk::from_contiguous_frame(&regular_frame).err(),
            Some("Invalid frame: VL-block flag mismatch".to_string())
        );

        let dir = tempfile::tempdir().unwrap();
        let regular_path = dir.path().join("regular-bad-vlflag.b2frame");
        std::fs::write(&regular_path, &regular_frame).unwrap();
        assert_eq!(
            Schunk::open_lazy_frame(&regular_path).err(),
            Some("Invalid frame: VL-block flag mismatch".to_string())
        );

        let mut variable_regular = Schunk::new(CParams::default(), DParams::default());
        variable_regular.append_buffer(b"short").unwrap();
        variable_regular
            .append_buffer(b"longer regular payload")
            .unwrap();
        let mut variable_regular_frame = variable_regular.to_contiguous_frame().unwrap();
        assert_ne!(variable_regular_frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        variable_regular_frame[25] |= FRAME_VL_BLOCKS;
        let restored = Schunk::from_contiguous_frame(&variable_regular_frame).unwrap();
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"shortlonger regular payload"
        );
        assert_eq!(
            restored.decompress_vlblock(0, 0),
            Err("Schunk does not contain VL-block chunks")
        );
        let variable_regular_path = dir.path().join("variable-regular-c-vlflag.b2frame");
        std::fs::write(&variable_regular_path, &variable_regular_frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&variable_regular_path).unwrap();
        assert_eq!(
            lazy.decompress_all().unwrap(),
            b"shortlonger regular payload"
        );
        assert_eq!(
            lazy.decompress_vlblock(0, 0),
            Err("Schunk does not contain VL-block chunks".into())
        );
        let variable_regular_sframe = dir.path().join("variable-regular-c-vlflag.sframe");
        variable_regular
            .write_sparse_frame_dir(&variable_regular_sframe)
            .unwrap();
        let variable_regular_index = variable_regular_sframe.join("chunks.b2frame");
        let mut index = std::fs::read(&variable_regular_index).unwrap();
        index[25] |= FRAME_VL_BLOCKS;
        std::fs::write(&variable_regular_index, index).unwrap();
        let restored_sparse = Schunk::open_sparse_frame(&variable_regular_sframe).unwrap();
        assert_eq!(
            restored_sparse.decompress_all().unwrap(),
            b"shortlonger regular payload"
        );
        let lazy_sparse = Schunk::open_lazy_sparse_frame(&variable_regular_sframe).unwrap();
        assert_eq!(
            lazy_sparse.decompress_all().unwrap(),
            b"shortlonger regular payload"
        );

        let mut vlblocks = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        vlblocks
            .append_vlblocks(&[b"red\0".as_slice(), b"green\0".as_slice()])
            .unwrap();
        let mut vl_frame = vlblocks.to_contiguous_frame().unwrap();
        vl_frame[25] &= !FRAME_VL_BLOCKS;
        assert_eq!(
            Schunk::from_contiguous_frame(&vl_frame).err(),
            Some("Invalid frame: VL-block flag mismatch".to_string())
        );

        let vl_path = dir.path().join("vl-bad-vlflag.b2frame");
        std::fs::write(&vl_path, &vl_frame).unwrap();
        assert_eq!(
            Schunk::open_lazy_frame(&vl_path).err(),
            Some("Invalid frame: VL-block flag mismatch".to_string())
        );
    }

    #[test]
    fn test_frame_accepts_materialized_chunk_typesize_mismatch() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..128u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();

        let mut frame = schunk.to_contiguous_frame().unwrap();
        frame[48..52].copy_from_slice(&1i32.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.cparams.typesize, 1);
        assert_eq!(restored.decompress_all().unwrap(), data);

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("materialized-typesize-mismatch.b2frame");
        std::fs::write(&frame_path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
        assert_eq!(lazy.cparams.typesize, 1);
        assert_eq!(lazy.decompress_all().unwrap(), data);

        let sparse_path = dir.path().join("materialized-typesize-mismatch.sframe");
        schunk.write_sparse_frame_dir(&sparse_path).unwrap();
        let index_path = sparse_path.join("chunks.b2frame");
        let mut index = std::fs::read(&index_path).unwrap();
        index[48..52].copy_from_slice(&1i32.to_be_bytes());
        std::fs::write(&index_path, index).unwrap();
        let restored_sparse = Schunk::open_sparse_frame(&sparse_path).unwrap();
        assert_eq!(restored_sparse.cparams.typesize, 1);
        assert_eq!(restored_sparse.decompress_all().unwrap(), data);
        let lazy_sparse = Schunk::open_lazy_sparse_frame(&sparse_path).unwrap();
        assert_eq!(lazy_sparse.cparams.typesize, 1);
        assert_eq!(lazy_sparse.decompress_all().unwrap(), data);
    }

    #[test]
    fn test_variable_frame_written_by_c_with_stale_nbytes() {
        // Written by C: append 40 zeros as a special chunk and 40 bytes, insert
        // 7 bytes at 1, update chunk 0. The header says 127 bytes instead of 87.
        const FRAME: &str = concat!(
            "9ea862326672616d6500d200000061cf00000000000001a3a453005003d3000000000000007fd300",
            "000000000000e7d200000001d200000000d200000000d10001d10001c2d806000000000001000000",
            "0000000000000093cd0007de0000dc00000501070128000000280000004800000000000000000100",
            "0000000000000000006162636465666768696a6b6c6d6e6f707172737475767778797a3031323334",
            "35363738394142434405010701070000000700000027000000000000000001000000000000000000",
            "00616263646566670501150128000000070000007800000000000000000100000000000000000000",
            "38000000430000004e00000059000000640000006f000000070000006368756e6b20740700000068",
            "617420726570070000006c616365732074070000006865207a65726f07000000732c203430206205",
            "000000797465732e0501070818000000180000003800000000000000000100000000000000000000",
            "6f0000000000000048000000000000000000000000000000940193cd0006de0000dc0000ce000000",
            "23d80000000000000000000000000000000000",
        );
        let mut frame: Vec<u8> = (0..FRAME.len())
            .step_by(2)
            .map(|pos| u8::from_str_radix(&FRAME[pos..pos + 2], 16).unwrap())
            .collect();
        let expected: &[u8] = b"chunk that replaces the zeros, 40 bytes.abcdefg\
            abcdefghijklmnopqrstuvwxyz0123456789ABCD";

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stale.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let eager = Schunk::open(path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        // Opening does not look at the chunks, so this is what the file says, as in C.
        assert_eq!((eager.nbytes, lazy.nbytes), (127, 87));
        assert_eq!(eager.get_slice(80, 7).unwrap(), &expected[80..]);
        assert!(eager.get_slice(80, 8).is_err());
        assert_eq!(eager.decompress_all().unwrap(), expected);
        assert_eq!(lazy.decompress_all().unwrap(), expected);

        // C never leaves a total that is too small.
        frame[30..38].copy_from_slice(&86i64.to_be_bytes());
        std::fs::write(&path, &frame).unwrap();
        assert!(Schunk::from_contiguous_frame(&frame).is_err());
        assert!(Schunk::open_lazy_frame(&path).is_err());
    }

    #[test]
    fn test_frame_rejects_memcpyed_vlblock_chunk_with_huge_block_count() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk
            .append_vlblocks(&[&[1u8; 40][..], &[2u8; 50][..]])
            .unwrap();
        let mut frame = schunk.to_contiguous_frame().unwrap();
        let pos = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let nbytes = schunk.cbytes as i32 - BLOSC_EXTENDED_HEADER_LENGTH as i32;
        frame[pos + BLOSC2_CHUNK_FLAGS] |= BLOSC_MEMCPYED;
        frame[pos + 4..pos + 8].copy_from_slice(&nbytes.to_le_bytes());
        frame[pos + 8..pos + 12].copy_from_slice(&268_000_000i32.to_le_bytes());
        frame[25] |= FRAME_VARIABLE_CHUNKS;
        frame[30..38].copy_from_slice(&i64::from(nbytes).to_be_bytes());
        frame[58..62].copy_from_slice(&0i32.to_be_bytes());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("huge-block-count.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let expected = Some("Invalid frame: invalid chunk header".to_string());
        assert_eq!(Schunk::open_lazy_frame(&path).err(), expected);
        assert_eq!(Schunk::from_contiguous_frame(&frame).err(), expected);
    }

    #[test]
    fn test_frame_rejects_inconsistent_chunk_totals() {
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

        let mut bad_total_nbytes = frame.clone();
        bad_total_nbytes[30..38].copy_from_slice(&(schunk.nbytes + 1).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_total_nbytes).is_err());

        let mut bad_total_cbytes = frame.clone();
        bad_total_cbytes[39..47].copy_from_slice(&(schunk.cbytes - 1).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_total_cbytes).is_err());
    }

    #[test]
    fn test_frame_rejects_invalid_embedded_chunk_headers() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        let data: Vec<u8> = (0..1000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;

        let mut bad_typesize = frame.clone();
        bad_typesize[header_size + BLOSC2_CHUNK_TYPESIZE] = 0;
        assert!(Schunk::from_contiguous_frame(&bad_typesize).is_err());

        let mut bad_filter = frame.clone();
        bad_filter[header_size + BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        assert!(Schunk::from_contiguous_frame(&bad_filter).is_err());

        let mut reserved_compformat = frame.clone();
        reserved_compformat[header_size + BLOSC2_CHUNK_FLAGS] =
            (reserved_compformat[header_size + BLOSC2_CHUNK_FLAGS] & !0xe0) | (2 << 5);
        assert!(Schunk::from_contiguous_frame(&reserved_compformat).is_err());

        let mut memcpy_schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 0,
                typesize: 4,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        );
        memcpy_schunk.append_buffer(&data).unwrap();
        let mut memcpy_frame = memcpy_schunk.to_contiguous_frame().unwrap();
        let memcpy_header_size =
            i32::from_be_bytes(memcpy_frame[11..15].try_into().unwrap()) as usize;
        memcpy_frame[memcpy_header_size + BLOSC2_CHUNK_FLAGS] =
            (memcpy_frame[memcpy_header_size + BLOSC2_CHUNK_FLAGS] & !0xe0)
                | (BLOSC_UDCODEC_FORMAT << 5);
        assert_eq!(
            Schunk::from_contiguous_frame(&memcpy_frame)
                .unwrap()
                .decompress_chunk(0)
                .unwrap(),
            data
        );

        let mut special_schunk = Schunk::new(cparams, DParams::default());
        special_schunk.append_buffer(b"alpha").unwrap();
        special_schunk.append_buffer(&[0u8; 8]).unwrap();
        special_schunk.append_buffer(b"charlie-charlie").unwrap();
        let mut special_frame = special_schunk.to_contiguous_frame().unwrap();
        let special_header_size =
            i32::from_be_bytes(special_frame[11..15].try_into().unwrap()) as usize;
        let special_pos = special_header_size + special_schunk.stored_chunks()[0].len();
        special_frame[special_pos + BLOSC2_CHUNK_FLAGS] =
            (special_frame[special_pos + BLOSC2_CHUNK_FLAGS] & !0xe0) | (BLOSC_UDCODEC_FORMAT << 5);
        assert_eq!(
            Schunk::from_contiguous_frame(&special_frame)
                .unwrap()
                .decompress_chunk(1)
                .unwrap(),
            vec![0u8; 8]
        );

        let mut bad_flags = frame.clone();
        bad_flags[header_size + BLOSC2_CHUNK_BLOSC2_FLAGS2] = BLOSC2_VL_BLOCKS;
        assert!(Schunk::from_contiguous_frame(&bad_flags).is_err());

        let mut mismatched_codec = frame.clone();
        mismatched_codec[27] = BLOSC_BLOSCLZ | (5 << 4);
        assert_eq!(
            Schunk::from_contiguous_frame(&mismatched_codec)
                .unwrap()
                .decompress_chunk(0)
                .unwrap(),
            data
        );

        let mut mismatched_filter = frame.clone();
        mismatched_filter[71 + BLOSC2_MAX_FILTERS - 1] = BLOSC_NOFILTER;
        assert_eq!(
            Schunk::from_contiguous_frame(&mismatched_filter)
                .unwrap()
                .decompress_chunk(0)
                .unwrap(),
            data
        );

        let mut ignored_filter_slots = frame.clone();
        ignored_filter_slots[70] = 1;
        ignored_filter_slots[71] = BLOSC_NOFILTER;
        ignored_filter_slots[79] = 0;
        ignored_filter_slots[72..77].fill(99);
        ignored_filter_slots[80..85].fill(99);
        assert_eq!(
            Schunk::from_contiguous_frame(&ignored_filter_slots)
                .unwrap()
                .decompress_chunk(0)
                .unwrap(),
            data
        );
    }

    #[test]
    fn test_frame_accepts_heterogeneous_raw_chunk_parameters() {
        let first_data: Vec<u8> = (0..512u32).flat_map(|i| i.to_le_bytes()).collect();
        let second_data: Vec<u8> = (512..1024u32).flat_map(|i| i.to_le_bytes()).collect();
        let first = compress::compress_chunk(
            &first_data,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 4,
                splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            },
        )
        .unwrap();
        let second = compress::compress_chunk(
            &second_data,
            &CParams {
                compcode: BLOSC_ZSTD,
                clevel: 5,
                typesize: 4,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0; BLOSC2_MAX_FILTERS],
                compcode_meta: 7,
                ..Default::default()
            },
        )
        .unwrap();
        let mut schunk = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_chunk(&first).unwrap();
        schunk.append_chunk(&second).unwrap();
        let restored =
            Schunk::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
        assert_eq!(restored.chunk(0).unwrap(), first.as_slice());
        assert_eq!(restored.chunk(1).unwrap(), second.as_slice());
        assert_eq!(restored.decompress_chunk(0).unwrap(), first_data);
        assert_eq!(restored.decompress_chunk(1).unwrap(), second_data);
    }

    #[test]
    fn test_frame_rejects_malformed_materialized_chunks_and_offsets() {
        let data = b"abcdefgh".repeat(16);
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
        let frame = memcpy_schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let old_cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let chunk_cbytes = i32::from_le_bytes(
            frame[header_size + 12..header_size + 16]
                .try_into()
                .unwrap(),
        );

        let mut bad_memcpy = frame.clone();
        bad_memcpy[header_size + 12..header_size + 16]
            .copy_from_slice(&(chunk_cbytes - 1).to_le_bytes());
        bad_memcpy.remove(header_size + old_cbytes - 1);
        bad_memcpy[39..47].copy_from_slice(&((old_cbytes - 1) as i64).to_be_bytes());
        let bad_memcpy_len = bad_memcpy.len() as u64;
        bad_memcpy[16..24].copy_from_slice(&bad_memcpy_len.to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_memcpy).is_err());

        let mut bad_blocksize = frame.clone();
        bad_blocksize
            [header_size + BLOSC2_CHUNK_BLOCKSIZE..header_size + BLOSC2_CHUNK_BLOCKSIZE + 4]
            .copy_from_slice(&((BLOSC2_MAXBLOCKSIZE as i32).wrapping_add(1)).to_le_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_blocksize).is_err());
        let dir = tempfile::tempdir().unwrap();
        let bad_blocksize_path = dir.path().join("bad-blocksize.b2frame");
        std::fs::write(&bad_blocksize_path, &bad_blocksize).unwrap();
        assert!(Schunk::open_lazy_frame(&bad_blocksize_path).is_err());
    }

    #[test]
    fn test_eager_frame_read_rejects_declared_size_beyond_file() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"small").unwrap();
        let mut frame = schunk.to_contiguous_frame().unwrap();
        frame[16..24].copy_from_slice(&(1u64 << 40).to_be_bytes());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("huge-declared.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let err = Schunk::open(path.to_str().unwrap()).err().unwrap();
        assert_eq!(err, "Invalid frame: invalid header or cut off");
    }

    #[test]
    fn test_frame_accepts_future_chunk_versions_and_rejects_unknown_flags() {
        let chunk = compress::compress_chunk(b"future-version", &CParams::default()).unwrap();
        let mut future_chunk = chunk.clone();
        future_chunk[BLOSC2_CHUNK_VERSION] = BLOSC2_VERSION_FORMAT.wrapping_add(1);
        assert_eq!(
            compress::decompress_chunk(&future_chunk).unwrap(),
            b"future-version"
        );

        let mut future_unknown_flags_chunk = future_chunk.clone();
        future_unknown_flags_chunk[BLOSC2_CHUNK_BLOSC2_FLAGS2] = 0x80;
        assert!(compress::decompress_chunk(&future_unknown_flags_chunk).is_err());

        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"future-version").unwrap();
        let mut frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        frame[header_size + BLOSC2_CHUNK_VERSION] = BLOSC2_VERSION_FORMAT.wrapping_add(1);
        assert_eq!(
            Schunk::from_contiguous_frame(&frame)
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"future-version"
        );

        frame[header_size + BLOSC2_CHUNK_BLOSC2_FLAGS2] = 0x80;
        assert!(Schunk::from_contiguous_frame(&frame).is_err());

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("future-version.b2frame");
        std::fs::write(&frame_path, &frame).unwrap();
        assert!(Schunk::open_lazy_frame(&frame_path).is_err());
    }

    #[test]
    fn test_empty_offsets_chunk_is_rejected() {
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(100)).unwrap();
        schunk.append_buffer(&mixed_data(300)).unwrap();
        let mut frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let offsets_start = header_size + schunk.cbytes as usize;
        frame[offsets_start + 4..offsets_start + 8].fill(0);
        for err in [
            Schunk::from_contiguous_frame(&frame).err(),
            open_lazy_bytes(&frame).err(),
        ] {
            assert_eq!(err.unwrap(), "Invalid frame: empty offsets chunk");
        }
    }

    #[test]
    fn test_empty_chunks_written_by_c_are_accepted() {
        let data = mixed_data(64);
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&data).unwrap();
        schunk.append_buffer(&data).unwrap();
        let second = schunk.stored_chunks()[0].len() as u64;
        let end = schunk.cbytes as u64;
        let zeros = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO);
        // What `blosc2_chunk_repeatval` makes for zero bytes.
        let mut repeat = vec![0u8; 33];
        ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: 1,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
            typesize: 1,
            nbytes: 0,
            blocksize: 1,
            cbytes: 33,
            blosc2_flags: BLOSC2_SPECIAL_VALUE << 4,
            ..Default::default()
        }
        .try_write(&mut repeat)
        .unwrap();
        for (offsets, nchunks) in [
            (vec![0, second, zeros], 2),
            (vec![0, second, end], 3),
            (vec![0, second, zeros, end, end], 2),
        ] {
            let frame = frame_with_offsets(&schunk, &repeat, &offsets);
            let (dir, lazy) = open_lazy_bytes(&frame).unwrap();
            assert_eq!(lazy.nchunks(), nchunks);
            assert_eq!(lazy.decompress_all().unwrap(), data.repeat(2));
            let path = dir.path().join("frame.b2frame");
            let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(opened.nchunks(), nchunks);
            assert_eq!(opened.decompress_all().unwrap(), data.repeat(2));
            assert_eq!(opened.frame_get_offsets().unwrap().len(), nchunks as usize);
            opened.append_buffer(&data).unwrap();
            let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(reopened.nchunks(), nchunks + 1);
            assert_eq!(reopened.decompress_all().unwrap(), data.repeat(3));
        }
        // An empty offset must really be empty.
        assert!(Schunk::from_contiguous_frame(&frame_with_offsets(
            &schunk,
            &repeat,
            &[0, second, 0]
        ))
        .is_err());
    }

    #[test]
    fn test_repeated_empty_chunks_are_read_once() {
        let data = mixed_data(64);
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&data).unwrap();
        schunk.append_buffer(&[]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        for (name, empty) in [
            ("contiguous", schunk.stored_chunks()[0].len() as u64),
            ("sparse", 1),
        ] {
            let path = dir.path().join(name);
            let mut offsets = vec![empty; 300_000];
            offsets[0] = 0;
            if name == "contiguous" {
                std::fs::write(&path, frame_with_offsets(&schunk, &[], &offsets)).unwrap();
            } else {
                schunk.write_sparse_frame_dir(&path).unwrap();
                let index_path = path.join("chunks.b2frame");
                let index = std::fs::read(&index_path).unwrap();
                let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
                let offsets_len =
                    frame::offsets_chunk_len(&index, header_size, index.len()).unwrap();
                let mut repeated = index[..header_size].to_vec();
                repeated.extend(frame::build_offsets_chunk(&frame::offsets_bytes(&offsets)));
                repeated.extend_from_slice(&index[header_size + offsets_len..]);
                let len = repeated.len() as u64;
                repeated[16..24].copy_from_slice(&len.to_be_bytes());
                std::fs::write(&index_path, repeated).unwrap();
            }

            // Two chunks, and the offsets chunk of the contiguous frame.
            frame::HEADER_READS.set(0);
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            let reads = frame::HEADER_READS.get();
            assert!((2..=3).contains(&reads), "{name}: {reads} header reads");
            assert_eq!(lazy.nchunks(), 1);
            assert_eq!(lazy.decompress_all().unwrap(), data);

            let mut eager = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!((eager.nchunks(), eager.cbytes), (1, lazy.cbytes));
            eager.append_buffer(&data).unwrap();
            let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(reopened.decompress_all().unwrap(), data.repeat(2));
        }
    }
}
