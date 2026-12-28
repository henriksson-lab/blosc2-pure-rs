//! Opening contiguous frames without reading the chunks.

use super::*;
use frame_file::FrameFile;

/// Seek to `offset` and fill `buf` from the file. `context` is used as a
/// prefix in error messages.
pub(super) fn read_exact_at(
    file: &mut std::fs::File,
    offset: u64,
    buf: &mut [u8],
    context: &str,
) -> Result<(), String> {
    #[cfg(unix)]
    return std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
        .map_err(|e| format!("{context}: read failed: {e}"));

    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};

        file.seek(SeekFrom::Start(offset))
            .map_err(|e| format!("{context}: seek failed: {e}"))?;
        file.read_exact(buf)
            .map_err(|e| format!("{context}: read failed: {e}"))
    }
}

#[cfg(test)]
thread_local! {
    /// Calls of [`read_chunk_header_at`] by this thread.
    pub(in crate::schunk) static HEADER_READS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

/// Read either a 16-byte or 32-byte chunk header from a frame file
/// starting at `pos`, depending on whether the chunk uses the extended
/// header format.
pub(super) fn read_chunk_header_at(
    file: &mut std::fs::File,
    pos: u64,
    data_end: u64,
) -> Result<ChunkHeader, String> {
    #[cfg(test)]
    HEADER_READS.set(HEADER_READS.get() + 1);
    if pos
        .checked_add(BLOSC_MIN_HEADER_LENGTH as u64)
        .is_none_or(|end| end > data_end)
    {
        return Err("Invalid frame: data section ends inside chunk header".into());
    }

    // Both sizes at once, since a frame can have very many chunks.
    let mut header = [0u8; BLOSC_EXTENDED_HEADER_LENGTH];
    let len = (data_end - pos).min(BLOSC_EXTENDED_HEADER_LENGTH as u64) as usize;
    read_exact_at(file, pos, &mut header[..len], "Failed to read chunk header")?;
    let extended = (header[BLOSC2_CHUNK_FLAGS] & BLOSC_DOSHUFFLE != 0)
        && (header[BLOSC2_CHUNK_FLAGS] & BLOSC_DOBITSHUFFLE != 0);
    if extended && len < BLOSC_EXTENDED_HEADER_LENGTH {
        return Err("Invalid frame: data section ends inside extended chunk header".into());
    }
    let len = match extended {
        true => BLOSC_EXTENDED_HEADER_LENGTH,
        false => BLOSC_MIN_HEADER_LENGTH,
    };
    read_frame_chunk_header(&header[..len])
        .map_err(|_| "Invalid frame: invalid chunk header".to_string())
}

/// Check the header of the chunk at `pos` like when a frame is opened, for a frame of
/// regular chunks of `nbytes` bytes. Returns the compressed size.
pub(in crate::schunk) fn check_regular_chunk_at(
    file: &mut std::fs::File,
    pos: u64,
    data_end: u64,
    nbytes: usize,
) -> Result<usize, String> {
    let header = read_chunk_header_at(file, pos, data_end)?;
    validate_embedded_chunk_header(
        &header,
        &FrameChunkSpec {
            typesize: header.typesize as i32,
        },
    )?;
    if header.vl_blocks() {
        return Err("Invalid frame: VL-block flag mismatch".into());
    }
    if usize::try_from(header.nbytes) != Ok(nbytes) {
        return Err("Invalid frame: chunk size does not fit the frame".into());
    }
    Ok(header.cbytes as usize)
}

/// Chunks that need not be looked at before they are used, because the frame header
/// tells their sizes. `None` if they do not, or if anything about the offsets is
/// unusual: then the caller has to look at all chunks, and finds what is wrong.
///
/// `data` is the absolute start and end of the data section of a contiguous frame;
/// without it, `open` gives the file of a chunk of a sparse one.
pub(super) fn chunks_on_use(
    offsets: &[u64],
    nbytes: i64,
    chunksize: usize,
    spec: &FrameChunkSpec,
    blocksize: i32,
    data: Option<(u64, u64)>,
    open: impl FnOnce(u64) -> Option<std::fs::File>,
) -> Result<Option<LazyChunksOnUse>, String> {
    let count = offsets.len();
    let expected = expected_nchunks_from_frame(nbytes, chunksize)?;
    let Some(&last) = offsets.last().filter(|_| expected == Some(count)) else {
        return Ok(None);
    };
    let last_nbytes = nbytes as usize - (count - 1) * chunksize;

    let mut specials = [false; 8];
    let mut stored: Vec<u64> = Vec::new();
    stored
        .try_reserve_exact(count)
        .map_err(|_| "Failed to allocate frame chunks".to_string())?;
    for &offset in offsets {
        match special_type_from_offset(offset) {
            Some(special) if usize::from(special) < specials.len() => {
                specials[usize::from(special)] = true;
            }
            None if offset & (1u64 << 63) == 0 => stored.push(offset),
            _ => return Ok(None),
        }
    }
    // The size of a special chunk is not stored, so nothing tells whether the
    // smaller chunk is still the last one.
    let last_is_special = special_type_from_offset(last).is_some();
    if last_is_special && last_nbytes != chunksize {
        return Ok(None);
    }
    for special in (0u8..).zip(specials).filter(|s| s.1).map(|s| s.0) {
        let chunk = synthetic_special_chunk_with_spec(special, chunksize, blocksize, spec)?;
        let header = ChunkHeader::read(&chunk)
            .map_err(|_| "Invalid frame: invalid special chunk header".to_string())?;
        validate_embedded_chunk_header(&header, spec)?;
    }

    let is_ascending = stored.windows(2).all(|pair| pair[0] < pair[1]);
    if !is_ascending {
        stored.sort_unstable();
    }
    // Room for the header of every chunk. Smaller ones have no extended header.
    let room = match data {
        Some(_) => BLOSC_EXTENDED_HEADER_LENGTH as u64,
        None => 1,
    };
    if stored.windows(2).any(|pair| pair[1] - pair[0] < room) {
        return Ok(None);
    }
    if let (Some((start, end)), Some(&last)) = (data, stored.last()) {
        if last.checked_add(room).is_none_or(|len| len > end - start) {
            return Ok(None);
        }
    }

    let mut cbytes = Vec::new();
    cbytes
        .try_reserve_exact(count)
        .map_err(|_| "Failed to allocate frame chunks".to_string())?;
    cbytes.resize_with(count, || AtomicU32::new(0));
    let chunks = LazyChunksOnUse {
        offsets: offsets.to_vec(),
        sorted: (!is_ascending && data.is_some()).then_some(stored),
        cbytes,
        data,
        chunksize,
        last_nbytes,
        refs: OnceLock::new(),
    };
    // C can move the smaller chunk to another place. It keeps the total size, so
    // then the last chunk is not the size that is left for it.
    if !last_is_special {
        let mut chunk = chunks.get(count - 1).ok_or("Chunk index out of range")?;
        let Some(mut file) = open(last) else {
            return Ok(None);
        };
        if chunks.check(count - 1, &mut chunk, &mut file).is_err() {
            return Ok(None);
        }
    }
    Ok(Some(chunks))
}

/// Reference to a stored chunk with the given header.
pub(super) fn lazy_chunk_ref(offset: u64, cbytes: usize, header: &ChunkHeader) -> LazyChunkRef {
    if is_empty_repeat_chunk(header) {
        return LazyChunkRef {
            offset,
            cbytes: BLOSC_EXTENDED_HEADER_LENGTH,
            nbytes: 0,
            special: Some(BLOSC2_SPECIAL_ZERO),
            unknown_size: false,
        };
    }
    LazyChunkRef {
        offset,
        cbytes,
        nbytes: header.nbytes as usize,
        special: None,
        unknown_size: false,
    }
}

pub(super) fn unknown_size_chunk_ref(offset: u64, special: u8) -> LazyChunkRef {
    LazyChunkRef {
        offset,
        cbytes: BLOSC_EXTENDED_HEADER_LENGTH,
        nbytes: 0,
        special: Some(special),
        unknown_size: true,
    }
}

/// Read a frame lazily and return file-backed chunk references.
pub fn read_lazy_frame(path: &Path) -> Result<LazySchunk, String> {
    read_lazy_frame_at(path, 0)
}

/// Read a frame lazily from a byte offset and return file-backed chunk references.
pub fn read_lazy_frame_at(path: &Path, base_offset: u64) -> Result<LazySchunk, String> {
    let mut file = open_frame_file(path).map_err(|e| format!("Failed to open frame file: {e}"))?;
    let _lock = lock_frame_for_reading(&file);
    read_unchanged_frame(&mut file, base_offset, |file| {
        let mut lazy = read_lazy_frame_from(file, path, base_offset)?;
        // It checks all that a change in place needs. Without it there is none.
        lazy.pin = FrameFile::open(path, base_offset, false)
            .ok()
            .map(|frame| Arc::new(frame.snapshot().into()));
        Ok(lazy)
    })
}

fn read_lazy_frame_from(
    file: &mut std::fs::File,
    path: &Path,
    base_offset: u64,
) -> Result<LazySchunk, String> {
    let metadata = file
        .metadata()
        .map_err(|e| format!("Failed to stat frame file: {e}"))?;
    let version = FrameVersion::of(&metadata, path);
    let file_len = metadata.len();
    let remaining_len = file_len
        .checked_sub(base_offset)
        .ok_or_else(|| "Frame offset beyond end of file".to_string())?;
    if remaining_len < FRAME_HEADER_MIN_LEN as u64 {
        return Err("Frame too small".into());
    }

    let mut header = vec![0u8; FRAME_HEADER_MIN_LEN];
    read_exact_at(
        file,
        base_offset,
        &mut header,
        "Failed to read frame header",
    )?;

    if header[0] != MSGPACK_FIXARRAY_14 {
        return Err(format!("Invalid frame marker: 0x{:02X}", header[0]));
    }
    if header[1] != MSGPACK_STR8 || &header[2..10] != FRAME_MAGIC {
        return Err("Invalid frame magic".into());
    }
    if header[10] != MSGPACK_INT32 {
        return Err("Expected int32 for header_size".into());
    }
    let header_size_i32 = i32::from_be_bytes(header[11..15].try_into().unwrap());
    if header_size_i32 < FRAME_HEADER_MIN_LEN as i32 {
        return Err("Invalid frame header size".into());
    }
    let header_size = header_size_i32 as usize;
    if header_size as u64 > remaining_len {
        return Err("Frame truncated before data section".into());
    }
    resize_zeroed_fallible(&mut header, header_size, "frame header")?;
    if header_size > FRAME_HEADER_MIN_LEN {
        let extended_offset = base_offset
            .checked_add(FRAME_HEADER_MIN_LEN as u64)
            .ok_or_else(|| "Invalid frame: header offset overflow".to_string())?;
        read_exact_at(
            file,
            extended_offset,
            &mut header[FRAME_HEADER_MIN_LEN..],
            "Failed to read extended frame header",
        )?;
    }
    let metalayers = parse_metalayers(&header)?;

    if header[15] != MSGPACK_UINT64 {
        return Err("Expected uint64 for frame_size".into());
    }
    let frame_size_u64 = u64::from_be_bytes(header[16..24].try_into().unwrap());
    if frame_size_u64 < header_size as u64 || frame_size_u64 > remaining_len {
        return Err("Invalid frame size".into());
    }
    let frame_size =
        usize::try_from(frame_size_u64).map_err(|_| "Invalid frame size".to_string())?;

    if header[24] != MSGPACK_STR4 {
        return Err("Expected fixstr(4) for flags".into());
    }
    let general_flags = header[25];
    let frame_version = general_flags & 0x0F;
    if frame_version > BLOSC2_VERSION_FRAME_FORMAT {
        return Err("Invalid frame: unsupported frame version".into());
    }
    let frame_vlblocks = general_flags & FRAME_VL_BLOCKS != 0;
    let variable_chunks = general_flags & FRAME_VARIABLE_CHUNKS != 0;
    if header[26] != 0 {
        return Err("Invalid frame: unsupported frame type".into());
    }

    let codec_flags = header[27];
    let frame_compcode = codec_flags & 0x0F;
    validate_frame_codec_format(frame_compcode)?;
    let compcode = if frame_compcode == BLOSC_UDCODEC_FORMAT {
        header[FRAME_UDCODEC]
    } else {
        frame_compcode
    };
    let compcode_meta = header[FRAME_CODEC_META];
    let clevel = (codec_flags >> 4) & 0x0F;
    let splitmode = decode_frame_splitmode(header[28]);

    if header[29] != MSGPACK_INT64 {
        return Err("Expected int64 for nbytes".into());
    }
    let nbytes = i64::from_be_bytes(header[30..38].try_into().unwrap());
    if nbytes < 0 {
        return Err("Invalid frame: negative nbytes".into());
    }
    if header[38] != MSGPACK_INT64 {
        return Err("Expected int64 for cbytes".into());
    }
    let cbytes = i64::from_be_bytes(header[39..47].try_into().unwrap());

    if header[47] != MSGPACK_INT32 {
        return Err("Expected int32 for typesize".into());
    }
    let typesize = i32::from_be_bytes(header[48..52].try_into().unwrap());
    if !(1..=BLOSC2_MAXTYPESIZE as i32).contains(&typesize) {
        return Err("Invalid frame: invalid typesize".into());
    }
    if header[52] != MSGPACK_INT32 {
        return Err("Expected int32 for blocksize".into());
    }
    let blocksize = i32::from_be_bytes(header[53..57].try_into().unwrap());
    if blocksize < 0 {
        return Err("Invalid frame: negative blocksize".into());
    }
    if header[57] != MSGPACK_INT32 {
        return Err("Expected int32 for chunksize".into());
    }
    let chunksize_i32 = i32::from_be_bytes(header[58..62].try_into().unwrap());
    if chunksize_i32 < -1 || (chunksize_i32 == -1 && (nbytes != 0 || cbytes != 0)) {
        return Err("Invalid frame: negative chunksize".into());
    }
    let chunksize = chunksize_i32.max(0) as usize;
    if variable_chunks && chunksize != 0 {
        return Err("Invalid frame: variable chunk flag with nonzero chunksize".into());
    }

    if header[62] != MSGPACK_INT16 {
        return Err("Expected int16 for nthreads_comp".into());
    }
    if header[65] != MSGPACK_INT16 {
        return Err("Expected int16 for nthreads_decomp".into());
    }
    let has_vlmeta = match header[68] {
        MSGPACK_TRUE => true,
        MSGPACK_FALSE => false,
        _ => return Err("Invalid frame: invalid VL-metalayer flag".into()),
    };

    if header[69] != MSGPACK_FIXEXT16 {
        return Err("Expected fixext16 for filters".into());
    }
    if header[70] as usize > BLOSC2_MAX_FILTERS {
        return Err("Invalid frame: too many filters".into());
    }
    let nfilters = header[70] as usize;
    let (filters, filters_meta) = read_frame_filters(&header, 71, 79, nfilters);
    let use_dict = header[FRAME_OTHER_FLAGS2] & 0x01 != 0;
    let data_start = header_size;
    let mut after_header = [0u8; 1];
    if nbytes == 0 && header_size < frame_size {
        read_exact_at(
            file,
            base_offset + header_size as u64,
            &mut after_header,
            "Failed to read frame trailer",
        )?;
    }
    let cbytes = if is_chunkless_frame(nbytes, Some(after_header[0])) {
        0
    } else {
        cbytes
    };
    if cbytes < 0 {
        return Err("Invalid frame: negative cbytes".into());
    }
    let data_end = data_start
        .checked_add(cbytes as usize)
        .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
    if data_end > frame_size {
        return Err("Invalid frame: truncated data section".into());
    }

    let mut total_nbytes = 0i64;
    let mut total_cbytes = 0i64;
    let chunk_spec = FrameChunkSpec { typesize };
    let offsets_len = if cbytes == 0 && nbytes == 0 {
        0
    } else {
        offsets_chunk_len_from_file(file, base_offset, data_end, frame_size)?
    };
    let offsets = offsets_payload_from_file(
        file,
        base_offset,
        data_end,
        offsets_len,
        cbytes as usize / BLOSC_MIN_HEADER_LENGTH,
    )?;
    let terminal_empty_idx = terminal_empty_offset_index(offsets.len(), nbytes, chunksize)?;
    let mut actual_vlblocks = false;
    let mut actual_regular_chunks = false;
    let mut chunks = Vec::new();
    let on_use = match frame_vlblocks {
        true => None,
        false => chunks_on_use(
            &offsets,
            nbytes,
            chunksize,
            &chunk_spec,
            blocksize,
            Some((
                base_offset + data_start as u64,
                base_offset + data_end as u64,
            )),
            |_| file.try_clone().ok(),
        )?,
    };
    if on_use.is_some() {
        actual_regular_chunks = true;
        total_nbytes = nbytes;
    } else if offsets.is_empty() {
        let mut pos = data_start;
        while pos < data_end {
            let absolute_pos = base_offset
                .checked_add(pos as u64)
                .ok_or_else(|| "Invalid frame: chunk offset overflow".to_string())?;
            let absolute_data_end = base_offset
                .checked_add(data_end as u64)
                .ok_or_else(|| "Invalid frame: data section overflow".to_string())?;
            let ch = read_chunk_header_at(file, absolute_pos, absolute_data_end)?;
            validate_embedded_chunk_header(&ch, &chunk_spec)?;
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
            chunks.push(lazy_chunk_ref(absolute_pos, chunk_cbytes, &ch));
            pos = chunk_end;
        }
    } else {
        chunks
            .try_reserve_exact(offsets.len())
            .map_err(|_| "Failed to allocate frame chunks".to_string())?;
        let mut intervals = Vec::new();
        let mut expansion_left = MAX_OPEN_EXPANSION;
        let mut first_uses = std::collections::HashMap::<u64, usize>::new();
        let mut checked_empties = std::collections::HashSet::<u64>::new();
        for (logical_idx, &offset) in offsets.iter().enumerate() {
            let terminal_empty = terminal_empty_idx.is_some_and(|first| logical_idx >= first);
            if let Some(special) = special_type_from_offset(offset) {
                if terminal_empty {
                    continue;
                }
                if chunksize == 0 {
                    actual_regular_chunks = true;
                    chunks.push(unknown_size_chunk_ref(offset, special));
                    continue;
                }
                let nbytes = special_chunk_nbytes(logical_idx, offsets.len(), nbytes, chunksize)?;
                let chunk =
                    synthetic_special_chunk_with_spec(special, nbytes, blocksize, &chunk_spec)?;
                let header = ChunkHeader::read(&chunk)
                    .map_err(|_| "Invalid frame: invalid special chunk header".to_string())?;
                validate_embedded_chunk_header(&header, &chunk_spec)?;
                actual_regular_chunks = true;
                total_nbytes = total_nbytes
                    .checked_add(nbytes as i64)
                    .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                chunks.push(LazyChunkRef {
                    offset,
                    cbytes: BLOSC_EXTENDED_HEADER_LENGTH,
                    nbytes,
                    special: Some(special),
                    unknown_size: false,
                });
                continue;
            }
            if offset & (1u64 << 63) != 0 {
                return Err("Invalid frame: invalid special chunk offset".into());
            }
            if let Some(&first) = first_uses.get(&offset).filter(|_| !terminal_empty) {
                let shared: LazyChunkRef = chunks[first].clone();
                charge_shared_lazy_chunk(&mut expansion_left, &shared)?;
                total_nbytes = total_nbytes
                    .checked_add(shared.nbytes as i64)
                    .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                total_cbytes = total_cbytes
                    .checked_add(shared.cbytes as i64)
                    .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
                chunks.push(shared);
                continue;
            }
            if !terminal_empty {
                first_uses.insert(offset, chunks.len());
            } else if !checked_empties.insert(offset) {
                // A small file can repeat it millions of times.
                continue;
            }
            let pos = data_start
                .checked_add(offset as usize)
                .ok_or_else(|| "Invalid frame: chunk offset overflow".to_string())?;
            let absolute_pos = base_offset
                .checked_add(pos as u64)
                .ok_or_else(|| "Invalid frame: chunk offset overflow".to_string())?;
            let absolute_data_end = base_offset
                .checked_add(data_end as u64)
                .ok_or_else(|| "Invalid frame: data section overflow".to_string())?;
            let ch = read_chunk_header_at(file, absolute_pos, absolute_data_end)?;
            validate_embedded_chunk_header(&ch, &chunk_spec)?;
            if terminal_empty {
                if ch.nbytes != 0 {
                    return Err("Invalid frame: terminal empty chunk has nonzero size".into());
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
                if terminal_empty_idx == Some(offsets.len() - 1) {
                    chunks.push(lazy_chunk_ref(absolute_pos, chunk_cbytes, &ch));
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
            intervals.push((pos - data_start, chunk_end - data_start));
            total_nbytes = total_nbytes
                .checked_add(ch.nbytes as i64)
                .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
            total_cbytes = total_cbytes
                .checked_add(ch.cbytes as i64)
                .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
            chunks.push(lazy_chunk_ref(absolute_pos, chunk_cbytes, &ch));
        }
        validate_frame_data_intervals(&mut intervals)?;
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
    if trailer_start > frame_size {
        return Err("Invalid frame: trailer starts past frame".into());
    }
    let trailer_len = frame_size - trailer_start;
    let mut trailer = Vec::new();
    resize_zeroed_fallible(&mut trailer, trailer_len, "frame trailer")?;
    if trailer_len > 0 {
        let absolute_trailer_start = base_offset
            .checked_add(trailer_start as u64)
            .ok_or_else(|| "Invalid frame: trailer offset overflow".to_string())?;
        read_exact_at(
            file,
            absolute_trailer_start,
            &mut trailer,
            "Failed to read frame trailer",
        )?;
    }
    // User codecs may run from here on, and they may open the file too.
    let parsed_vlmetalayers = parse_vlmetalayers(&trailer, has_vlmeta)?;

    Ok(LazySchunk {
        cparams: CParams {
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
        },
        dparams: DParams {
            nthreads: compress::blosc2_get_nthreads(),
            ..Default::default()
        },
        chunksize,
        nbytes,
        cbytes,
        metalayers,
        vlmetalayers: parsed_vlmetalayers.layers,
        path: path.to_path_buf(),
        frame_offset: base_offset,
        regular_nbytes: match on_use {
            Some(_) => chunksize,
            None => regular_lazy_nbytes(&chunks),
        },
        chunks: match on_use {
            Some(chunks) => LazyChunks::OnUse(Arc::new(chunks)),
            None => LazyChunks::Listed(chunks),
        },
        sframe: false,
        sframe_slot: 0,
        sframe_index: None,
        version,
        pin: None,
        watch: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;

    #[test]
    fn test_lazy_schunk_file_backed_roundtrip() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.add_metalayer("codec", b"lz4").unwrap();
        schunk.add_vlmetalayer("owner", b"lazy").unwrap();

        let data1: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let data2: Vec<u8> = (4096..8192u32).flat_map(|i| i.to_le_bytes()).collect();
        let data3: Vec<u8> = (8192..12288u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data1).unwrap();
        schunk.append_buffer(&data2).unwrap();
        schunk.append_buffer(&data3).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lazy.b2frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.nchunks(), 3);
        assert_eq!(lazy.nbytes, schunk.nbytes);
        assert_eq!(lazy.cbytes, schunk.cbytes);
        assert_eq!(lazy.metalayers[0].content, b"lz4");
        assert_eq!(lazy.vlmetalayers[0].content, b"lazy");
        assert_eq!(lazy.chunk_refs().len(), 3);
        assert!(lazy
            .chunk_refs()
            .windows(2)
            .all(|pair| pair[0].offset + pair[0].cbytes as u64 == pair[1].offset));

        assert_eq!(lazy.decompress_chunk(0).unwrap(), data1);
        assert_eq!(lazy.decompress_chunk(2).unwrap(), data3);

        let start = data1.len() - 8;
        let len = 24;
        let expected: Vec<u8> = data1[data1.len() - 8..]
            .iter()
            .chain(data2[..16].iter())
            .copied()
            .collect();
        assert_eq!(lazy.get_slice(start, len).unwrap(), expected);
        assert_eq!(lazy.chunk_range_for_byte_slice(start, len).unwrap(), 0..2);
        assert!(lazy.decompress_chunk(-1).is_err());
        assert!(lazy.get_slice(schunk.nbytes as usize, 1).is_err());
    }

    #[test]
    fn test_lazy_open_defers_later_chunk_payload_validation() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let first: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let second: Vec<u8> = (4096..8192u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&second).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lazy-corrupt.b2frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let refs = Schunk::open_lazy_frame(&path)
            .unwrap()
            .chunk_refs()
            .to_vec();

        let mut frame = std::fs::read(&path).unwrap();
        let corrupt_pos = refs[1].offset as usize + BLOSC_EXTENDED_HEADER_LENGTH;
        frame[corrupt_pos] ^= 0x5a;
        std::fs::write(&path, frame).unwrap();

        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.decompress_chunk(0).unwrap(), first);
        assert_ne!(lazy.decompress_chunk(1).unwrap_or_default(), second);
    }

    #[test]
    fn test_lazy_frame_rejects_zero_byte_chunk_with_invalid_header_fields() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(&[]).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;

        let mut bad_typesize = frame.clone();
        bad_typesize[header_size + BLOSC2_CHUNK_TYPESIZE] = 0;
        assert!(Schunk::from_contiguous_frame(&bad_typesize).is_err());
        let dir = tempfile::tempdir().unwrap();
        let bad_typesize_path = dir.path().join("bad-zero-typesize.b2frame");
        std::fs::write(&bad_typesize_path, &bad_typesize).unwrap();
        assert!(Schunk::open_lazy_frame(&bad_typesize_path).is_err());

        let mut bad_blocksize = frame;
        bad_blocksize
            [header_size + BLOSC2_CHUNK_BLOCKSIZE..header_size + BLOSC2_CHUNK_BLOCKSIZE + 4]
            .copy_from_slice(&0i32.to_le_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_blocksize).is_err());
        let bad_blocksize_path = dir.path().join("bad-zero-blocksize.b2frame");
        std::fs::write(&bad_blocksize_path, &bad_blocksize).unwrap();
        assert!(Schunk::open_lazy_frame(&bad_blocksize_path).is_err());
    }

    #[test]
    fn test_nested_chunks_are_rejected_before_they_are_copied() {
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(100)).unwrap();
        schunk.append_buffer(&mixed_data(300)).unwrap();
        let start = schunk.cbytes as u64;
        // Every chunk contains all that follow. The last one is not even valid, but
        // reading must stop before it, or a small file could use any amount of memory.
        let mut nested = vec![0u8; 5 * 32];
        for idx in 0..4 {
            let cbytes = (nested.len() - idx * 32) as i32;
            let header = ChunkHeader {
                version: BLOSC2_VERSION_FORMAT_STABLE,
                versionlz: 1,
                flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE | BLOSC_MEMCPYED,
                typesize: 1,
                nbytes: cbytes - 32,
                blocksize: cbytes - 32,
                cbytes,
                ..Default::default()
            };
            header.try_write(&mut nested[idx * 32..]).unwrap();
        }
        let mut offsets = vec![0, schunk.stored_chunks()[0].len() as u64];
        offsets.extend((0..5).map(|idx| start + idx * 32));
        let frame = frame_with_offsets(&schunk, &nested, &offsets);
        let err = Schunk::from_contiguous_frame(&frame).err().unwrap();
        assert_eq!(err, "Invalid frame: chunk offsets partially overlap");
        assert!(open_lazy_bytes(&frame).is_err());
    }

    #[test]
    fn test_lazy_reader_skips_special_chunks_of_unknown_size() {
        let (first, last) = (mixed_data(100), mixed_data(300));
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&last).unwrap();
        let second = schunk.stored_chunks()[0].len() as u64;
        // C writes this when a frame with a special chunk gets variable-size chunks.
        let zeros = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO);
        let frame = frame_with_offsets(&schunk, &[], &[0, zeros, second]);
        let err = Schunk::from_contiguous_frame(&frame).err().unwrap();
        assert!(err.contains("LazySchunk"), "{err}");

        let (_dir, lazy) = open_lazy_bytes(&frame).unwrap();
        assert_eq!(lazy.nchunks(), 3);
        assert_eq!(lazy.decompress_chunk(0).unwrap(), first);
        assert_eq!(lazy.decompress_chunk(2).unwrap(), last);
        assert_eq!(lazy.get_slice(10, 90).unwrap(), first[10..]);
        for err in [
            lazy.decompress_chunk(1).err(),
            lazy.lazy_chunk(1).err(),
            lazy.decompress_all().err(),
            lazy.get_slice(50, 100).err(),
            lazy.chunk_range_for_byte_slice(50, 100).err(),
            lazy.chunk_range_for_byte_slice(150, 0).err(),
        ] {
            assert_eq!(err.as_deref(), Some(UNKNOWN_CHUNK_SIZE));
        }
    }

    #[test]
    fn test_lazy_reader_opens_frames_with_unregistered_codecs_and_filters() {
        let mut schunk = schunk_with_typesize(1);
        let data = b"frame payload".repeat(32);
        schunk.append_buffer(&data).unwrap();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let mut bad_filter = frame.clone();
        bad_filter[header_size + BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        let mut bad_codec = frame;
        bad_codec[header_size + BLOSC2_CHUNK_FLAGS] |= 0xe0;
        bad_codec[header_size + BLOSC2_CHUNK_FLAGS] ^= (BLOSC_UDCODEC_FORMAT ^ 7) << 5;
        bad_codec[header_size + BLOSC2_CHUNK_UDCOMPCODE] = 160;
        for (frame, what) in [(bad_filter, "filter"), (bad_codec, "codec")] {
            let err = Schunk::from_contiguous_frame(&frame).err().unwrap();
            assert!(err.contains(what) && err.contains("LazySchunk"), "{err}");
            let (_dir, lazy) = open_lazy_bytes(&frame).unwrap();
            let err = lazy.decompress_chunk(0).unwrap_err();
            assert!(err.contains(what), "{err}");
            assert_eq!(lazy.decompress_chunk(1).unwrap(), data);
        }
    }

    /// `count` chunks of 400 bytes, but the last one of `last`, some of them zeros.
    fn write_regular_frame(path: &Path, count: usize, last: usize, sparse: bool) -> Vec<Vec<u8>> {
        let mut schunk = schunk_with_typesize(1);
        let chunks: Vec<Vec<u8>> = (0..count)
            .map(|idx| match idx % 7 {
                5 => vec![0; 400],
                _ => (0..if idx + 1 == count { last } else { 400 })
                    .map(|i| (i / 9 + idx) as u8)
                    .collect(),
            })
            .collect();
        for chunk in &chunks {
            schunk.append_buffer(chunk).unwrap();
        }
        match sparse {
            true => schunk.write_sparse_frame_dir(path).unwrap(),
            false => schunk.to_file(path.to_str().unwrap()).unwrap(),
        }
        chunks
    }

    #[test]
    fn test_opening_lazily_does_not_look_at_every_chunk() {
        let dir = tempfile::tempdir().unwrap();
        for (sparse, last) in [(false, 400), (false, 90), (true, 400), (true, 90)] {
            let what = format!("sparse {sparse}, last {last}");
            let path = dir.path().join(&what);
            let chunks = write_regular_frame(&path, 300, last, sparse);
            frame::HEADER_READS.set(0);
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            // The last chunk, and the offsets chunk.
            let reads = frame::HEADER_READS.get();
            assert!(reads <= 2, "{what}: {reads} header reads");

            // Slices too only look at the chunks that they need, and once.
            frame::HEADER_READS.set(0);
            for _ in 0..2 {
                assert_eq!(lazy.decompress_chunk(100).unwrap(), chunks[100]);
                let expected = [&chunks[100][390..], &chunks[101][..7]].concat();
                assert_eq!(lazy.get_slice(100 * 400 + 390, 17).unwrap(), expected);
                assert_eq!(lazy.chunk_range_for_byte_slice(799, 2), Ok(1..3));
                assert!(lazy.lazy_chunk(101).is_ok());
            }
            assert_eq!(frame::HEADER_READS.get(), 2, "{what}");

            let eager = Schunk::open(path.to_str().unwrap()).unwrap();
            let offsets = eager.chunk_offsets().unwrap();
            assert_eq!(lazy.chunk_refs().len(), 300);
            for (idx, chunk) in lazy.chunk_refs().iter().enumerate() {
                assert_eq!(chunk.nbytes, chunks[idx].len(), "{what} {idx}");
                assert_eq!(
                    chunk.cbytes,
                    eager.stored_chunks()[idx].len(),
                    "{what} {idx}"
                );
                if chunk.special.is_none() && !sparse {
                    assert_eq!(chunk.offset - lazy.chunk_refs()[0].offset, offsets[idx]);
                }
            }
            assert_eq!(lazy.decompress_all().unwrap(), chunks.concat());
        }
    }

    #[test]
    fn test_damaged_chunk_of_a_lazy_schunk_gives_an_error_when_it_is_used() {
        let dir = tempfile::tempdir().unwrap();
        // Offset in the header, new content, and the error.
        let damages: [(usize, &[u8], &str); 8] = [
            (
                4,
                &399i32.to_le_bytes(),
                "chunk size does not fit the frame",
            ),
            (
                4,
                &401i32.to_le_bytes(),
                "chunk size does not fit the frame",
            ),
            (4, &i32::MAX.to_le_bytes(), "Invalid frame"),
            (12, &i32::MAX.to_le_bytes(), "Invalid frame"),
            (12, &5000i32.to_le_bytes(), "Invalid frame"),
            (12, &3i32.to_le_bytes(), "Invalid frame"),
            (8, &0i32.to_le_bytes(), "Invalid frame"),
            (BLOSC2_CHUNK_TYPESIZE, &[0], "Invalid frame"),
        ];
        for (sparse, (at, bytes, expected)) in [false, true]
            .into_iter()
            .flat_map(|sparse| damages.map(|damage| (sparse, damage)))
        {
            let what = format!("{sparse} {at} {bytes:?}");
            let path = dir.path().join(what.replace(['[', ']'], ""));
            let chunks = write_regular_frame(&path, 20, 90, sparse);
            // Its chunk number in a sparse frame, where zeros have none.
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            let offset = lazy.chunk_refs()[8].offset;
            let (file, start) = match sparse {
                true => (sframe_chunk_path(&path, offset as u32), 0),
                false => (path.clone(), offset as usize),
            };
            let mut content = std::fs::read(&file).unwrap();
            content[start + at..][..bytes.len()].copy_from_slice(bytes);
            std::fs::write(&file, content).unwrap();

            let opened = Schunk::open(path.to_str().unwrap());
            match sparse {
                true => assert!(opened.is_err(), "{what}"),
                false => assert!(opened.unwrap().decompress_chunk(8).is_err(), "{what}"),
            }
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            for (idx, chunk) in chunks.iter().enumerate().filter(|(idx, _)| *idx != 8) {
                assert_eq!(&lazy.decompress_chunk(idx as i64).unwrap(), chunk);
            }
            for _ in 0..2 {
                let errors = [
                    lazy.decompress_chunk(8).err(),
                    lazy.compressed_chunk_bytes(8).err(),
                    lazy.lazy_chunk(8).err(),
                    lazy.get_slice(8 * 400 + 3, 1).err(),
                    lazy.decompress_all().err(),
                ];
                for err in errors {
                    let err = err.unwrap();
                    assert!(err.contains(expected), "{what}: {err}");
                }
            }
            assert_eq!(lazy.get_slice(7 * 400, 400).unwrap(), chunks[7]);
            let damaged = &lazy.chunk_refs()[8];
            assert_eq!((damaged.cbytes, damaged.nbytes), (0, 400), "{what}");
            assert!(lazy.chunk_refs()[9].cbytes > 0);
        }
    }

    /// Whatever the offsets and the chunks look like, a lazy schunk gives the same data
    /// as an eager one, and an error somewhere if that cannot be opened.
    #[test]
    fn test_lazy_schunk_agrees_with_the_eager_one_on_odd_frames() {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut below = |limit: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 8) as usize % limit
        };
        let (mut readable, mut refused_late) = (0, 0);
        for case in 0..3000 {
            let mut schunk = schunk_with_typesize(1);
            let count = 1 + below(7);
            let last = [100, 100, 60][below(3)];
            for idx in 0..count {
                let len = if idx + 1 == count { last } else { 100 };
                let salt = below(200);
                let data: Vec<u8> = (0..len).map(|i| (i * i / 3 + salt) as u8).collect();
                schunk.append_buffer(&data).unwrap();
            }
            let mut offsets = schunk.chunk_offsets().unwrap();
            for _ in 0..below(4) {
                let (a, b) = (below(count), below(count));
                match below(9) {
                    0..=3 => offsets.swap(a, b),
                    4 | 5 => offsets[a] = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO),
                    6 => offsets[a] = offsets[b],
                    7 => offsets[a] = offsets[a].wrapping_add(below(40) as u64),
                    _ => offsets.push(offsets[b]),
                }
            }
            let mut bytes = frame_with_offsets(&schunk, &[], &offsets);
            let header_size = i32::from_be_bytes(bytes[11..15].try_into().unwrap()) as usize;
            if below(3) == 0 {
                let chunk = schunk.stored_chunks();
                let chunk = chunk[..below(count)].iter().map(|chunk| chunk.len());
                let at = header_size + chunk.sum::<usize>() + below(32);
                bytes[at] = [0, 1, 60, 100, 255, bytes[at] ^ 1][below(6)];
            }

            let eager = Schunk::from_contiguous_frame(&bytes);
            let lazy = open_lazy_bytes(&bytes);
            let eager = match (eager, lazy) {
                (Err(_), Err(_)) => continue,
                (Err(err), Ok((_dir, lazy))) => {
                    assert!(lazy.decompress_all().is_err(), "case {case}: {err}");
                    refused_late += 1;
                    continue;
                }
                (Ok(eager), lazy) => {
                    let (dir, lazy) = lazy.unwrap_or_else(|err| panic!("case {case}: {err}"));
                    assert_eq!(lazy.nchunks(), eager.nchunks(), "case {case}");
                    assert_eq!(lazy.nbytes, eager.nbytes, "case {case}");
                    let sizes =
                        |idx: usize| ChunkHeader::read(&eager.stored_chunks()[idx]).unwrap();
                    for idx in 0..eager.stored_chunks().len() {
                        let (a, b) = (
                            eager.decompress_chunk(idx as i64),
                            lazy.decompress_chunk(idx as i64),
                        );
                        assert_eq!(a.is_ok(), b.is_ok(), "case {case} {idx}");
                        assert_eq!(a.ok(), b.ok(), "case {case} {idx}");
                    }
                    for (idx, chunk) in lazy.chunk_refs().iter().enumerate() {
                        assert_eq!(chunk.nbytes, sizes(idx).nbytes as usize, "case {case}");
                        assert_eq!(chunk.cbytes, sizes(idx).cbytes as usize, "case {case}");
                    }
                    let start = below(eager.nbytes as usize);
                    let len = below(eager.nbytes as usize - start + 1);
                    assert_eq!(
                        eager.get_slice(start, len).ok(),
                        lazy.get_slice(start, len).ok(),
                        "case {case}"
                    );
                    drop(dir);
                    eager
                }
            };
            readable += usize::from(eager.nchunks() > 0);
        }
        assert!(
            readable > 500 && refused_late > 50,
            "{readable} {refused_late}"
        );
    }

    /// Frames of variable chunks still need a look at each of them.
    #[cfg(target_os = "linux")]
    #[test]
    fn test_chunk_headers_take_one_read_each() {
        let reads = || -> Option<usize> {
            let counters = std::fs::read_to_string("/proc/thread-self/io").ok()?;
            let line = counters
                .lines()
                .find_map(|line| line.strip_prefix("syscr: "))?;
            line.parse().ok()
        };
        if reads().is_none() {
            return;
        }
        let mut schunk = schunk_with_typesize(1);
        for idx in 0..400 {
            schunk.append_buffer(&mixed_data(40 + idx % 3)).unwrap();
        }
        assert_eq!(schunk.chunksize, 0);
        let frame = schunk.to_contiguous_frame().unwrap();
        let (dir, lazy) = open_lazy_bytes(&frame).unwrap();
        let before = reads().unwrap();
        let again = Schunk::open_lazy_frame(dir.path().join("frame.b2frame")).unwrap();
        let taken = reads().unwrap() - before;
        assert!((400..440).contains(&taken), "{taken} reads");
        assert_eq!(again.decompress_all(), lazy.decompress_all());
    }

    #[test]
    fn test_lazy_readers_limit_repeated_reads_of_large_chunks() {
        // 32 bytes in a zstd frame of 1 MB that is full of empty blocks.
        let data = mixed_data(32);
        let mut stream = vec![0x28, 0xb5, 0x2f, 0xfd, 0x20, 32];
        stream.resize(6 + 3 * 350_000, 0);
        stream.extend_from_slice(&((32u32 << 3) | 1).to_le_bytes()[..3]);
        stream.extend_from_slice(&data);
        let mut large = vec![0u8; 32];
        ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: 1,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE | 0x10 | (BLOSC_ZSTD_FORMAT << 5),
            typesize: 1,
            nbytes: 32,
            blocksize: 32,
            cbytes: 40 + stream.len() as i32,
            ..Default::default()
        }
        .try_write(&mut large)
        .unwrap();
        large.extend_from_slice(&36i32.to_le_bytes());
        large.extend_from_slice(&(stream.len() as i32).to_le_bytes());
        large.extend_from_slice(&stream);
        // A constant array as older versions stored it.
        let mut constant = schunk_with_typesize(1000);
        let value = mixed_data(1000);
        constant.append_buffer(&value.repeat(2)).unwrap();
        let constant = constant.chunk(0).unwrap().into_vec();
        assert!(constant.len() < 1100);

        let contiguous_and_sparse = |chunk: &[u8], count: usize| {
            let mut schunk = schunk_with_typesize(1);
            schunk.append_chunk(chunk).unwrap();
            let dir = tempfile::tempdir().unwrap();
            let sparse = dir.path().join("sparse");
            schunk.write_sparse_frame_dir(&sparse).unwrap();
            let index_path = sparse.join("chunks.b2frame");
            let index = std::fs::read(&index_path).unwrap();
            let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
            let nbytes = (schunk.nbytes * count as i64).to_be_bytes();
            let offsets = frame::build_offsets_chunk(&frame::offsets_bytes(&vec![0; count]));
            let offsets_len = frame::offsets_chunk_len(&index, header_size, index.len()).unwrap();
            let trailer = &index[header_size + offsets_len..];
            let mut index = [&index[..header_size], &offsets, trailer].concat();
            let len = index.len() as u64;
            index[16..24].copy_from_slice(&len.to_be_bytes());
            index[30..38].copy_from_slice(&nbytes);
            std::fs::write(&index_path, index).unwrap();

            let contiguous = dir.path().join("contiguous");
            let mut frame = frame_with_offsets(&schunk, &[], &vec![0; count]);
            frame[30..38].copy_from_slice(&nbytes);
            std::fs::write(&contiguous, frame).unwrap();
            let opened = [contiguous, sparse].map(|path| Schunk::open_lazy_frame(&path));
            (dir, opened)
        };
        let (_dir, opened) = contiguous_and_sparse(&large, 3);
        for lazy in opened {
            assert_eq!(lazy.unwrap().decompress_all().unwrap(), data.repeat(3));
        }
        for lazy in contiguous_and_sparse(&large, 3000).1 {
            assert_eq!(lazy.unwrap_err(), "Frame expands to too much memory");
        }
        let (_dir, opened) = contiguous_and_sparse(&constant, 1_000_000);
        for lazy in opened {
            let lazy = lazy.unwrap();
            assert_eq!(lazy.nchunks(), 1_000_000);
            assert_eq!(lazy.decompress_chunk(999_999).unwrap(), value.repeat(2));
        }
    }
}
