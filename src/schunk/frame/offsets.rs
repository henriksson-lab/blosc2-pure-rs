//! The offsets chunk, and special chunks that are stored in an offset.

use super::*;

pub(in crate::schunk) fn offsets_bytes(offsets: &[u64]) -> Vec<u8> {
    let mut data = Vec::with_capacity(offsets.len() * 8);
    for &offset in offsets {
        data.extend_from_slice(&offset.to_le_bytes());
    }
    data
}

/// Uncompressed size of a special chunk whose data has to be written out,
/// since C does not read it from a frame otherwise.
pub(super) fn materialized_nbytes(chunk: &[u8]) -> Option<usize> {
    let header = ChunkHeader::read(chunk).ok()?;
    let nbytes = usize::try_from(header.nbytes).ok()?;
    let has_items = match header.special_type() {
        BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_UNINIT => true,
        BLOSC2_SPECIAL_NAN => {
            matches!(header.typesize, 4 | 8) && nbytes.is_multiple_of(usize::from(header.typesize))
        }
        _ => false,
    };
    let stored = chunk.get(..usize::try_from(header.cbytes).ok()?)?;
    (has_items && compress::validate_chunk(stored).is_ok()).then_some(nbytes)
}

pub(super) fn materialized_special_chunk_for_frame(chunk: &[u8]) -> Result<Vec<u8>, &'static str> {
    let header = ChunkHeader::read(chunk)?;
    let data = compress::decompress_chunk(chunk)?;
    let cparams = CParams {
        compcode: header.compcode(),
        compcode_meta: header.compcode_meta,
        clevel: 0,
        typesize: i32::from(header.typesize),
        blocksize: header.blocksize,
        filters: header.filters,
        filters_meta: header.filters_meta,
        ..Default::default()
    };
    let blocksize = header.blocksize.max(1) as usize;
    Ok(compress::memcpy_chunk(&data, &cparams, blocksize))
}

/// Typesize that chunk sizes must be a multiple of to be encoded as special
/// offsets, or 0 when the frame cannot use special offsets at all.
pub(in crate::schunk) fn special_offset_typesize(typesize: i32, chunksize: i32) -> usize {
    if chunksize > 0 {
        typesize.max(1) as usize
    } else {
        0
    }
}

/// Return the special offset that stands for `chunk`, or `None` when the
/// chunk has to be stored. C readers rebuild special chunks from the offset
/// and reject sizes that are not a multiple of the frame typesize.
pub(in crate::schunk) fn special_offset_for_chunk(
    chunk: &[u8],
    special_typesize: usize,
) -> Option<u64> {
    let header = ChunkHeader::read(chunk).ok()?;
    if special_typesize == 0
        || header.nbytes <= 0
        || !(header.nbytes as usize).is_multiple_of(special_typesize)
    {
        return None;
    }
    match header.special_type() {
        BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_NAN | BLOSC2_SPECIAL_UNINIT => {
            Some(encoded_special_offset(header.special_type()))
        }
        _ => None,
    }
}

pub(in crate::schunk) fn encoded_special_offset(special: u8) -> u64 {
    (1u64 << 63) | ((special as u64) << 56)
}

pub(in crate::schunk) fn special_type_from_offset(offset: u64) -> Option<u8> {
    if offset & (1u64 << 63) == 0 {
        return None;
    }
    let special = ((offset >> 56) as u8) & !(1 << 7);
    if offset != encoded_special_offset(special) {
        return None;
    }
    match special {
        BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_UNINIT | BLOSC2_SPECIAL_NAN => Some(special),
        _ => None,
    }
}

pub(in crate::schunk) fn special_chunk_from_offset(
    offset: u64,
    logical_idx: usize,
    nchunks: usize,
    nbytes: i64,
    chunksize: usize,
    blocksize: i32,
    spec: &FrameChunkSpec,
) -> Result<Vec<u8>, String> {
    let special_type = special_type_from_offset(offset)
        .ok_or_else(|| "Invalid frame: invalid special chunk offset".to_string())?;
    let chunk_nbytes = special_chunk_nbytes(logical_idx, nchunks, nbytes, chunksize)?;
    synthetic_special_chunk_with_spec(special_type, chunk_nbytes, blocksize, spec)
}

pub(super) fn special_chunk_nbytes(
    logical_idx: usize,
    nchunks: usize,
    nbytes: i64,
    chunksize: usize,
) -> Result<usize, String> {
    if nbytes < 0 {
        return Err("Invalid frame: negative nbytes".into());
    }
    if chunksize > 0 {
        if logical_idx + 1 == nchunks {
            (nbytes as usize)
                .checked_sub(chunksize.saturating_mul(nchunks.saturating_sub(1)))
                .ok_or_else(|| "Invalid frame: special chunk nbytes underflow".to_string())
        } else {
            Ok(chunksize)
        }
    } else if nchunks == 0 {
        Ok(0)
    } else {
        Err(
            "Invalid frame: a special chunk among variable-size chunks has no known size; \
                 the other chunks can be read with LazySchunk"
                .into(),
        )
    }
}

pub(super) fn synthetic_special_chunk_with_spec(
    special_type: u8,
    nbytes: usize,
    blocksize: i32,
    spec: &FrameChunkSpec,
) -> Result<Vec<u8>, String> {
    if nbytes > i32::MAX as usize {
        return Err("Invalid frame: special chunk is too large".to_string());
    }
    let mut cparams = CParams {
        typesize: spec.typesize,
        blocksize,
        ..Default::default()
    };
    let chunk_blocksize = compress::compute_blocksize(&cparams, nbytes as i32);
    cparams = compress::normalized_cparams(&cparams);
    let typesize = cparams.typesize as usize;
    // Zero and uninitialized chunks have no items to split, so frames written
    // with such a tail stay readable.
    if special_type == BLOSC2_SPECIAL_NAN && !nbytes.is_multiple_of(typesize) {
        return Err("Invalid frame: special chunk size is not a multiple of typesize".into());
    }
    let mut chunk = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH];
    let header = ChunkHeader {
        version: BLOSC2_VERSION_FORMAT_STABLE,
        versionlz: BLOSC_BLOSCLZ_VERSION_FORMAT,
        flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
        typesize: chunk_header_typesize(cparams.typesize),
        nbytes: nbytes as i32,
        blocksize: chunk_blocksize,
        cbytes: BLOSC_EXTENDED_HEADER_LENGTH as i32,
        blosc2_flags: special_type << 4,
        ..Default::default()
    };
    header
        .try_write(&mut chunk)
        .map_err(|_| "Invalid frame: cannot build special chunk".to_string())?;
    Ok(chunk)
}

pub(super) fn expected_nchunks_from_frame(
    nbytes: i64,
    chunksize: usize,
) -> Result<Option<usize>, String> {
    if chunksize == 0 {
        return Ok(None);
    }
    let nbytes = usize::try_from(nbytes)
        .map_err(|_| "Invalid frame: invalid uncompressed size".to_string())?;
    Ok(Some(nbytes.div_ceil(chunksize)))
}

/// Index of the first of the empty chunks that follow a fixed-size frame.
///
/// Like C, readers stop there. Only a single one that is stored is kept.
pub(super) fn terminal_empty_offset_index(
    offsets_len: usize,
    nbytes: i64,
    chunksize: usize,
) -> Result<Option<usize>, String> {
    if let Some(expected) = expected_nchunks_from_frame(nbytes, chunksize)? {
        if offsets_len != expected {
            let allows_terminal_empty_chunk = nbytes > 0
                && chunksize > 0
                && (nbytes as usize).is_multiple_of(chunksize)
                && offsets_len > expected;
            if !allows_terminal_empty_chunk {
                return Err("Invalid frame: offsets count does not match fixed chunksize".into());
            }
            return Ok(Some(expected));
        }
    }
    Ok(None)
}

/// Uncompressed size of a frame whose chunks add up to `total`.
///
/// C leaves a too large total in the header of variable-chunk frames after
/// it replaces or deletes a special chunk or fails to append one. It never
/// uses that total to locate chunks, so the real sum is the right one.
pub(super) fn checked_frame_nbytes(
    declared: i64,
    total: i64,
    chunksize: usize,
) -> Result<i64, String> {
    if total == declared || (chunksize == 0 && total < declared) {
        Ok(total)
    } else {
        Err("Invalid frame: chunk nbytes total does not match frame".into())
    }
}

/// Total in-frame size of the offsets chunk that starts at `pos`, or `0`
/// if no offsets chunk is present.
pub(in crate::schunk) fn offsets_chunk_len(
    data: &[u8],
    pos: usize,
    frame_size: usize,
) -> Result<usize, String> {
    if pos >= frame_size {
        return Ok(0);
    }
    if pos + BLOSC_MIN_HEADER_LENGTH > frame_size {
        return Err("Invalid frame: truncated offsets chunk header".into());
    }
    let header = ChunkHeader::read(&data[pos..frame_size])
        .map_err(|_| "Invalid frame: invalid offsets chunk header".to_string())?;
    if header.cbytes < header.header_len() as i32 {
        return Err("Invalid frame: invalid offsets chunk size".into());
    }
    let cbytes = header.cbytes as usize;
    let end = pos
        .checked_add(cbytes)
        .ok_or_else(|| "Invalid frame: offsets chunk size overflow".to_string())?;
    if end > frame_size {
        return Err("Invalid frame: offsets chunk extends past frame".into());
    }
    Ok(cbytes)
}

/// File-backed counterpart of [`offsets_chunk_len`] used by the lazy
/// frame reader.
pub(super) fn offsets_chunk_len_from_file(
    file: &mut std::fs::File,
    base_offset: u64,
    pos: usize,
    frame_size: usize,
) -> Result<usize, String> {
    if pos >= frame_size {
        return Ok(0);
    }
    let absolute_pos = base_offset
        .checked_add(pos as u64)
        .ok_or_else(|| "Invalid frame: offsets chunk offset overflow".to_string())?;
    let absolute_end = base_offset
        .checked_add(frame_size as u64)
        .ok_or_else(|| "Invalid frame: frame size overflow".to_string())?;
    let header = read_chunk_header_at(file, absolute_pos, absolute_end)?;
    if header.cbytes < header.header_len() as i32 {
        return Err("Invalid frame: invalid offsets chunk size".into());
    }
    let cbytes = header.cbytes as usize;
    let end = pos
        .checked_add(cbytes)
        .ok_or_else(|| "Invalid frame: offsets chunk size overflow".to_string())?;
    if end > frame_size {
        return Err("Invalid frame: offsets chunk extends past frame".into());
    }
    Ok(cbytes)
}

/// Decompress an offsets chunk, unless it lists far more chunks than the
/// `max_stored` ones that the frame can really hold.
pub(in crate::schunk) fn decompress_offsets(
    offsets_chunk: &[u8],
    max_stored: usize,
) -> Result<Vec<u8>, String> {
    let header = ChunkHeader::read(offsets_chunk)
        .map_err(|_| "Invalid frame: invalid offsets chunk".to_string())?;
    let nchunks = usize::try_from(header.nbytes)
        .map_err(|_| "Invalid frame: invalid offsets chunk".to_string())?
        / 8;
    charge_open_expansion(
        &mut { MAX_OPEN_EXPANSION },
        nchunks
            .saturating_sub(max_stored)
            .saturating_mul(CHUNK_EXPANSION_COST),
    )?;
    // Frames without chunks have no offsets chunk at all.
    if nchunks == 0 {
        return Err("Invalid frame: empty offsets chunk".into());
    }
    compress::decompress_chunk(offsets_chunk)
        .map_err(|_| "Invalid frame: invalid offsets chunk".to_string())
}

pub(super) fn offsets_payload_from_file(
    file: &mut std::fs::File,
    base_offset: u64,
    pos: usize,
    len: usize,
    max_stored: usize,
) -> Result<Vec<u64>, String> {
    if len == 0 {
        return Ok(Vec::new());
    }
    let mut offsets_chunk = Vec::new();
    resize_zeroed_fallible(&mut offsets_chunk, len, "offsets chunk")?;
    let absolute_pos = base_offset
        .checked_add(pos as u64)
        .ok_or_else(|| "Invalid frame: offsets chunk offset overflow".to_string())?;
    read_exact_at(
        file,
        absolute_pos,
        &mut offsets_chunk,
        "Failed to read offsets chunk",
    )?;
    let offsets_payload = decompress_offsets(&offsets_chunk, max_stored)?;
    if offsets_payload.len() % 8 != 0 {
        return Err("Invalid frame: offsets payload has invalid length".into());
    }
    Ok(offsets_payload
        .chunks_exact(8)
        .map(|bytes| u64::from_le_bytes(bytes.try_into().unwrap()))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_special_offset_decoding_requires_canonical_form() {
        let canonical = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO);
        assert_eq!(
            frame::special_type_from_offset(canonical),
            Some(BLOSC2_SPECIAL_ZERO)
        );
        assert_eq!(
            frame::special_type_from_offset(frame::encoded_special_offset(BLOSC2_SPECIAL_UNINIT)),
            Some(BLOSC2_SPECIAL_UNINIT)
        );
        assert_eq!(frame::special_type_from_offset(canonical | 0x1234), None);
        assert_eq!(
            frame::special_type_from_offset(
                frame::encoded_special_offset(BLOSC2_SPECIAL_UNINIT) | 0x00ff_ffff
            ),
            None
        );
        assert_eq!(frame::special_type_from_offset(0x8500_0000_0000_0001), None);
        assert_eq!(frame::special_type_from_offset(0x8000_0000_0000_0000), None);
    }

    #[test]
    fn test_synthetic_special_zero_validates_cparams_and_sizes() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 100,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let chunk = synthetic_special_chunk_for_params(BLOSC2_SPECIAL_ZERO, 16, &cparams).unwrap();
        let header = ChunkHeader::read(&chunk).unwrap();
        assert_eq!(header.special_type(), BLOSC2_SPECIAL_ZERO);
        assert_eq!(header.typesize, 4);
        assert_eq!(header.nbytes, 16);
        assert_eq!(header.blocksize, 16);
        assert_eq!(header.cbytes as usize, BLOSC_EXTENDED_HEADER_LENGTH);

        assert!(synthetic_special_chunk_for_params(BLOSC2_SPECIAL_NAN, 18, &cparams).is_err());
        assert!(synthetic_special_chunk_for_params(
            BLOSC2_SPECIAL_ZERO,
            16,
            &CParams {
                typesize: 0,
                ..cparams.clone()
            },
        )
        .is_err());
        assert!(synthetic_special_chunk_for_params(
            BLOSC2_SPECIAL_ZERO,
            16,
            &CParams {
                blocksize: -1,
                ..cparams
            },
        )
        .is_err());
    }

    #[test]
    fn test_synthetic_special_offset_uses_frame_typesize() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(
            blosc2_schunk_fill_special(&mut schunk, 4, BLOSC2_SPECIAL_NAN, 16),
            1
        );
        let mut frame = schunk.to_contiguous_frame().unwrap();
        assert!(Schunk::from_contiguous_frame(&frame).is_ok());
        frame[48..52].copy_from_slice(&3i32.to_be_bytes());
        assert_eq!(
            Schunk::from_contiguous_frame(&frame).err(),
            Some("Invalid frame: special chunk size is not a multiple of typesize".to_string())
        );

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("special-offset-frame-typesize.b2frame");
        std::fs::write(&frame_path, &frame).unwrap();
        assert_eq!(
            Schunk::open_lazy_frame(&frame_path).err(),
            Some("Invalid frame: special chunk size is not a multiple of typesize".to_string())
        );
    }

    #[test]
    fn test_fixed_frame_writer_encodes_special_offsets() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let first = vec![1u8; 4096];
        let zeroes = vec![0u8; 4096];
        let last = vec![2u8; 4096];
        let expected = [first.clone(), zeroes.clone(), last.clone()].concat();
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&zeroes).unwrap();
        schunk.append_buffer(&last).unwrap();
        assert_eq!(schunk.chunksize, 4096);
        assert_eq!(
            ChunkHeader::read(&schunk.stored_chunks()[1])
                .unwrap()
                .special_type(),
            BLOSC2_SPECIAL_ZERO
        );
        assert_eq!(
            schunk.chunk_offsets().unwrap(),
            vec![
                0,
                frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO),
                schunk.stored_chunks()[0].len() as u64,
            ]
        );

        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let expected_cbytes = schunk.stored_chunks()[0].len() + schunk.stored_chunks()[2].len();
        assert_eq!(cbytes, expected_cbytes);

        let data_start = header_size;
        let data_end = data_start + cbytes;
        let mut pos = data_start;
        for chunk in [&schunk.stored_chunks()[0], &schunk.stored_chunks()[2]] {
            assert_eq!(*chunk, frame[pos..pos + chunk.len()]);
            pos += chunk.len();
        }
        assert_eq!(pos, data_end);

        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let offsets_end = data_end + offsets_header.cbytes as usize;
        let offsets_payload = compress::decompress_chunk(&frame[data_end..offsets_end]).unwrap();
        let offsets: Vec<u64> = offsets_payload
            .chunks_exact(8)
            .map(|bytes| u64::from_le_bytes(bytes.try_into().unwrap()))
            .collect();
        assert_eq!(
            offsets,
            vec![
                0,
                frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO),
                schunk.stored_chunks()[0].len() as u64,
            ]
        );
        assert_eq!(
            Schunk::from_contiguous_frame(&frame)
                .unwrap()
                .decompress_all()
                .unwrap(),
            expected
        );
        assert_eq!(
            Schunk::from_contiguous_frame(&frame).unwrap().cbytes,
            cbytes as i64
        );

        let mut streamed = Vec::new();
        frame::write_frame_to_writer(&schunk, &mut streamed).unwrap();
        assert_eq!(streamed, frame);

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("fixed-special-contiguous.b2frame");
        std::fs::write(&frame_path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
        assert_eq!(lazy.cbytes, cbytes as i64);
        assert_eq!(
            lazy.chunk_refs()[1].offset,
            frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO)
        );
        assert_eq!(lazy.chunk_refs()[1].special, Some(BLOSC2_SPECIAL_ZERO));
        assert_eq!(lazy.decompress_chunk(1).unwrap(), zeroes);
        assert_eq!(lazy.decompress_all().unwrap(), expected);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fixed-special.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        assert!(path.join("00000000.chunk").is_file());
        assert!(path.join("00000001.chunk").is_file());
        assert!(!path.join("00000002.chunk").exists());
        assert_eq!(
            Schunk::open_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            expected
        );
    }

    #[test]
    fn test_fixed_frame_ignores_extra_terminal_empty_offset() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                blocksize: 32,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_buffer(&[1u8; 32]).unwrap();
        schunk.append_buffer(&[2u8; 32]).unwrap();
        assert_eq!(schunk.chunksize, 32);
        assert_eq!(schunk.nbytes, 64);

        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let data_end = header_size + cbytes;
        let offsets_len = frame::offsets_chunk_len(&frame, data_end, frame.len()).unwrap();
        let offsets_end = data_end + offsets_len;
        let trailer = &frame[offsets_end..];

        let mut offsets_payload =
            compress::decompress_chunk(&frame[data_end..offsets_end]).unwrap();
        offsets_payload
            .extend_from_slice(&frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO).to_le_bytes());
        let offsets_chunk = frame::build_offsets_chunk(&offsets_payload);
        let mut extended = frame[..data_end].to_vec();
        extended.extend_from_slice(&offsets_chunk);
        extended.extend_from_slice(trailer);
        let extended_len = extended.len() as u64;
        extended[16..24].copy_from_slice(&extended_len.to_be_bytes());

        // C writes such a frame when empty data are appended.
        let restored = Schunk::from_contiguous_frame(&extended).unwrap();
        assert_eq!(restored.nchunks(), 2);
        assert_eq!(restored.nbytes, 64);
    }

    #[test]
    fn test_contiguous_frame_retains_terminal_empty_chunk_offset() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                blocksize: 32,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_buffer(&[1u8; 32]).unwrap();
        schunk.append_buffer(&[]).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.nchunks(), 2);
        assert_eq!(restored.decompress_chunk(1).unwrap(), Vec::<u8>::new());
        let (rc, offsets) = blosc2_frame_get_offsets(&restored);
        assert_eq!(rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(offsets.unwrap().len(), 2);

        let borrowed = Schunk::from_owned_contiguous_frame(frame).unwrap();
        assert_eq!(borrowed.nchunks(), 2);
        assert_eq!(borrowed.decompress_chunk(1).unwrap(), Vec::<u8>::new());
    }
}
