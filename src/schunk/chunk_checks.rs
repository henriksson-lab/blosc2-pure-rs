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

/// Check a chunk that is added, or that replaces one. Returns its length.
pub(super) fn validate_compressed_chunk_for_schunk(
    schunk: &Schunk,
    chunk: &[u8],
    is_replacement: bool,
) -> Result<usize, &'static str> {
    let cbytes = validate_compressed_chunk_bytes(chunk)?;
    let vlblocks = ChunkHeader::read(chunk)?.vl_blocks();
    let totals = *schunk.contents()?.totals();
    if totals.nchunks > usize::from(is_replacement) && totals.vlblocks != vlblocks {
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
