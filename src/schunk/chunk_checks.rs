//! Checks of compressed chunks before they are taken.

use super::*;

pub(super) fn synthetic_special_chunk_for_params(
    special_type: u8,
    nbytes: usize,
    cparams: &CParams,
) -> Result<Vec<u8>, String> {
    if nbytes > i32::MAX as usize {
        return Err("Invalid frame: special chunk is too large".to_string());
    }
    let normalized_cparams = compress::normalized_cparams(cparams);
    let typesize = normalized_cparams.typesize as usize;
    if cparams.typesize <= 0 || cparams.blocksize < 0 {
        return Err("Invalid frame: invalid special chunk parameters".to_string());
    }
    if special_type == BLOSC2_SPECIAL_NAN && !nbytes.is_multiple_of(typesize) {
        return Err("Invalid frame: special chunk size is not a multiple of typesize".to_string());
    }
    let blocksize = compress::checked_blocksize(cparams, nbytes as i32)?;
    let mut chunk = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH];
    let header = ChunkHeader {
        version: BLOSC2_VERSION_FORMAT_STABLE,
        versionlz: BLOSC_BLOSCLZ_VERSION_FORMAT,
        flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
        typesize: chunk_header_typesize(normalized_cparams.typesize),
        nbytes: nbytes as i32,
        blocksize,
        cbytes: BLOSC_EXTENDED_HEADER_LENGTH as i32,
        blosc2_flags: special_type << 4,
        ..Default::default()
    };
    header
        .try_write(&mut chunk)
        .map_err(|_| "Invalid frame: cannot build special chunk".to_string())?;
    Ok(chunk)
}

pub(super) fn validate_compressed_chunk_for_schunk(
    schunk: &Schunk,
    chunk: &[u8],
    replacing: Option<usize>,
) -> Result<usize, &'static str> {
    let cbytes = validate_compressed_chunk_bytes(chunk)?;
    let chunk = &chunk[..cbytes];
    let header = ChunkHeader::read(chunk)?;
    let new_vl = header.vl_blocks();
    if schunk.known_layout().is_some() {
        return match new_vl == schunk.vlblocks {
            true => Ok(cbytes),
            false => Err("Cannot mix regular and VL-block chunks"),
        };
    }
    let active_chunks = schunk.active_chunks();
    let existing_vl = active_chunks
        .iter()
        .enumerate()
        .filter(|(idx, _)| Some(*idx) != replacing)
        .try_fold(None, |seen, (_, stored)| {
            let stored_vl = ChunkHeader::read(stored)?.vl_blocks();
            match seen {
                Some(prev) if prev != stored_vl => Err("Cannot mix regular and VL-block chunks"),
                Some(prev) => Ok(Some(prev)),
                None => Ok(Some(stored_vl)),
            }
        })?;

    if existing_vl.is_some_and(|existing_vl| existing_vl != new_vl) {
        return Err("Cannot mix regular and VL-block chunks");
    }
    Ok(cbytes)
}

pub(super) fn validate_compressed_chunk_bytes(chunk: &[u8]) -> Result<usize, &'static str> {
    let (_, cbytes, _) = compress::chunk_sizes(chunk)?;
    if cbytes > chunk.len() {
        return Err("Chunk truncated");
    }
    compress::validate_chunk(&chunk[..cbytes])?;
    Ok(cbytes)
}

pub(super) fn chunk_header_typesize(typesize: i32) -> u8 {
    if typesize > BLOSC_MAX_TYPESIZE as i32 {
        1
    } else {
        typesize as u8
    }
}

pub(super) fn fixed_tail_chunksize(chunks: &[Vec<u8>]) -> Result<usize, &'static str> {
    let Some((first, rest)) = chunks.split_first() else {
        return Ok(0);
    };
    let (first_nbytes, _, _) = compress::chunk_sizes(first)?;
    for (idx, chunk) in rest.iter().enumerate() {
        let (chunk_nbytes, _, _) = compress::chunk_sizes(chunk)?;
        let is_last = idx + 1 == rest.len();
        if chunk_nbytes != first_nbytes && (!is_last || chunk_nbytes > first_nbytes) {
            return Ok(0);
        }
    }
    Ok(first_nbytes)
}

pub(super) fn chunks_compatible_with_fixed_chunksize(
    chunks: &[Vec<u8>],
    chunksize: usize,
) -> Result<bool, &'static str> {
    if chunksize == 0 {
        return Ok(false);
    }
    for (idx, chunk) in chunks.iter().enumerate() {
        let (chunk_nbytes, _, _) = compress::chunk_sizes(chunk)?;
        let is_last = idx + 1 == chunks.len();
        if chunk_nbytes > chunksize || (!is_last && chunk_nbytes != chunksize) {
            return Ok(false);
        }
    }
    Ok(true)
}
