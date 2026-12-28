//! Functions with the names and return codes of C.

use super::*;

/// C-name adapter for [`Schunk::append_chunk_c`].
///
/// A borrowed Rust slice cannot transfer ownership, so `copy=false` is modeled
/// by storing an owned copy. Use [`blosc2_schunk_append_chunk_owned`] for the
/// explicit Rust ownership-transfer path.
pub fn blosc2_schunk_append_chunk(schunk: &mut Schunk, chunk: &[u8], copy: bool) -> i64 {
    schunk.append_chunk_c(chunk, copy)
}

/// C-name owned-transfer adapter for [`Schunk::append_compressed_chunk_owned`].
///
/// This models C `copy=false` ownership transfer for callers that can pass a
/// Rust allocation into the schunk.
pub fn blosc2_schunk_append_chunk_owned(schunk: &mut Schunk, chunk: Vec<u8>) -> i64 {
    schunk
        .append_compressed_chunk_owned(chunk)
        .unwrap_or_else(|err| {
            i64::from(schunk_chunk_mutation_error_code(
                err,
                BLOSC2_ERROR_CHUNK_APPEND,
            ))
        })
}

/// C-style explicit-size adapter for [`Schunk::append_chunk_c`].
pub fn blosc2_schunk_append_chunk_c(
    schunk: &mut Schunk,
    chunk: &[u8],
    cbytes: i64,
    copy: bool,
) -> i64 {
    let chunk = match schunk_checked_buffer_prefix(chunk, cbytes) {
        Ok(chunk) => chunk,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_append_chunk(schunk, chunk, copy)
}

/// C-style constructor using defaults for omitted parameter blocks.
pub fn blosc2_schunk_new_c(
    cparams: Option<CParams>,
    dparams: Option<DParams>,
) -> (i32, Option<Schunk>) {
    (
        BLOSC2_ERROR_SUCCESS,
        Some(Schunk::new(
            cparams.unwrap_or_default(),
            dparams.unwrap_or_default(),
        )),
    )
}

/// Nullable lifecycle adapter for C API parity.
pub fn blosc2_schunk_free_c(_schunk: Option<Schunk>) -> i32 {
    BLOSC2_ERROR_SUCCESS
}

/// Rust-friendly alias for [`Schunk::from_contiguous_frame`].
pub fn blosc2_schunk_from_buffer_vec(frame: &[u8]) -> Result<Schunk, String> {
    Schunk::from_contiguous_frame(frame)
}

/// C-name adapter for [`Schunk::from_contiguous_frame`].
///
/// A borrowed Rust slice cannot transfer ownership like C `copy=false`, so
/// callers that need no-copy C ownership semantics must use
/// [`blosc2_schunk_from_buffer_owned`].
pub fn blosc2_schunk_from_buffer(frame: &[u8], len: i64, copy: bool) -> Result<Schunk, String> {
    if len < 0 {
        return Err("Invalid frame length".into());
    }
    let len = len as usize;
    if len > frame.len() {
        return Err("Invalid frame length".into());
    }
    let frame = &frame[..len];
    if let Some(frame_size) = frame::declared_frame_size(frame) {
        if frame_size != len {
            return Err("Invalid frame length".into());
        }
    }
    if copy {
        let mut schunk = Schunk::from_contiguous_frame(frame)?;
        schunk.detach_frame_metadata();
        Ok(schunk)
    } else {
        Err("copy=false requires owned frame buffer".into())
    }
}

/// C-name-style adapter for callers that can transfer frame buffer ownership.
pub fn blosc2_schunk_from_buffer_owned(
    mut frame: Vec<u8>,
    len: i64,
    copy: bool,
) -> Result<Schunk, String> {
    if len < 0 {
        return Err("Invalid frame length".into());
    }
    let len = len as usize;
    if len > frame.len() {
        return Err("Invalid frame length".into());
    }
    frame.truncate(len);
    if let Some(frame_size) = frame::declared_frame_size(&frame) {
        if frame_size != len {
            return Err("Invalid frame length".into());
        }
    }
    if copy {
        let mut schunk = Schunk::from_contiguous_frame(&frame)?;
        schunk.detach_frame_metadata();
        Ok(schunk)
    } else {
        Schunk::from_owned_contiguous_frame(frame)
    }
}

/// C-style status adapter for [`Schunk::from_contiguous_frame`].
pub fn blosc2_schunk_from_buffer_c(frame: &[u8], len: i64, copy: bool) -> (i32, Option<Schunk>) {
    if len < 0 {
        return (BLOSC2_ERROR_INVALID_PARAM, None);
    }
    match blosc2_schunk_from_buffer(frame, len, copy) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-style status adapter for [`blosc2_schunk_from_buffer_owned`].
pub fn blosc2_schunk_from_buffer_owned_c(
    frame: Vec<u8>,
    len: i64,
    copy: bool,
) -> (i32, Option<Schunk>) {
    if len < 0 {
        return (BLOSC2_ERROR_INVALID_PARAM, None);
    }
    match blosc2_schunk_from_buffer_owned(frame, len, copy) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-name adapter for lazy on-disk frame opening.
pub fn blosc2_schunk_open(path: &str) -> Result<LazySchunk, String> {
    Schunk::open_lazy_frame(path)
}

/// C-style status adapter for lazy on-disk frame opening.
pub fn blosc2_schunk_open_c(path: &str) -> (i32, Option<LazySchunk>) {
    match Schunk::open_lazy_frame(path) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-name adapter for lazy on-disk frame opening at an offset.
pub fn blosc2_schunk_open_offset(
    path: impl AsRef<Path>,
    offset: i64,
) -> Result<LazySchunk, String> {
    if offset < 0 {
        return Err("Invalid frame offset".into());
    }
    Schunk::open_lazy_frame_at(path, offset as u64)
}

/// C-style status adapter for lazy on-disk frame opening at an offset.
pub fn blosc2_schunk_open_offset_c(
    path: impl AsRef<Path>,
    offset: i64,
) -> (i32, Option<LazySchunk>) {
    let offset = match u64::try_from(offset) {
        Ok(offset) => offset,
        Err(_) => return (BLOSC2_ERROR_FILE_OPEN, None),
    };
    match Schunk::open_lazy_frame_at(path, offset) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-name-style lazy open helper for [`Schunk::open_lazy_frame`].
pub fn blosc2_schunk_open_lazy(path: impl AsRef<Path>) -> Result<LazySchunk, String> {
    Schunk::open_lazy_frame(path)
}

/// C-style status adapter for [`Schunk::open_lazy_frame`].
pub fn blosc2_schunk_open_lazy_c(path: impl AsRef<Path>) -> (i32, Option<LazySchunk>) {
    match Schunk::open_lazy_frame(path) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-name-style lazy offset open helper for [`Schunk::open_lazy_frame_at`].
pub fn blosc2_schunk_open_lazy_offset(
    path: impl AsRef<Path>,
    offset: i64,
) -> Result<LazySchunk, String> {
    if offset < 0 {
        return Err("Invalid frame offset".into());
    }
    Schunk::open_lazy_frame_at(path, offset as u64)
}

/// C-style status adapter for [`Schunk::open_lazy_frame_at`].
pub fn blosc2_schunk_open_lazy_offset_c(
    path: impl AsRef<Path>,
    offset: i64,
) -> (i32, Option<LazySchunk>) {
    let offset = match u64::try_from(offset) {
        Ok(offset) => offset,
        Err(_) => return (BLOSC2_ERROR_FILE_OPEN, None),
    };
    match Schunk::open_lazy_frame_at(path, offset) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// Rust-friendly alias for [`Schunk::to_contiguous_frame`].
pub fn blosc2_schunk_to_buffer_vec(schunk: &Schunk) -> Vec<u8> {
    schunk.to_contiguous_frame()
}

/// C-name adapter for [`Schunk::to_contiguous_frame`].
///
/// A schunk from [`Schunk::from_owned_contiguous_frame`] returns that frame
/// without a copy if nothing has changed. Unlike in C, finding that out compares
/// all chunks with the frame, so the time is linear in its size.
pub fn blosc2_schunk_to_buffer(schunk: &Schunk) -> (i64, Option<Cow<'_, [u8]>>, bool) {
    if validate_for_frame(schunk).is_err() {
        return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None, false);
    }
    if let Some(frame) = schunk.borrowed_contiguous_frame() {
        return (
            i64::try_from(frame.len()).unwrap_or(i64::from(BLOSC2_ERROR_2GB_LIMIT)),
            Some(Cow::Borrowed(frame)),
            false,
        );
    }
    let frame = schunk.to_contiguous_frame();
    (
        i64::try_from(frame.len()).unwrap_or(i64::from(BLOSC2_ERROR_2GB_LIMIT)),
        Some(Cow::Owned(frame)),
        true,
    )
}

/// Check that chunks and metalayers can be written to a frame.
pub(super) fn validate_for_frame(schunk: &Schunk) -> std::io::Result<()> {
    frame::validate_chunk_kinds(schunk)?;
    validate_c_frame_metalayers(schunk)
}

fn validate_c_frame_metalayers(schunk: &Schunk) -> std::io::Result<()> {
    if schunk.vlmetalayers.len() > BLOSC2_MAX_VLMETALAYERS {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Too many VL-metalayers",
        ));
    }
    validate_metalayers_encoded_size(
        schunk
            .metalayers
            .iter()
            .map(|layer| (layer.name.as_str(), layer.content.as_slice())),
    )
    .and_then(|_| {
        validate_vlmetalayers_encoded_size_parts(schunk.vlmetalayer_size_bounds()).or_else(|_| {
            validate_vlmetalayers_encoded_size_parts(schunk.vlmetalayer_encoded_sizes())
        })
    })
    .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))
}

fn schunk_file_write_error_code(err: &std::io::Error) -> i32 {
    match err.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied => {
            BLOSC2_ERROR_FILE_OPEN
        }
        std::io::ErrorKind::InvalidData => BLOSC2_ERROR_SCHUNK_COPY,
        _ => BLOSC2_ERROR_FILE_WRITE,
    }
}

/// C-name adapter for [`Schunk::write_contiguous_frame_file_len`].
pub fn blosc2_schunk_to_file(schunk: &Schunk, path: &str) -> i64 {
    schunk
        .write_contiguous_frame_file_len(path)
        .unwrap_or_else(|err| i64::from(schunk_file_write_error_code(&err)))
}

/// C-name adapter for [`Schunk::append_contiguous_frame_file`].
pub fn blosc2_schunk_append_file(schunk: &Schunk, path: impl AsRef<Path>) -> i64 {
    match schunk.append_contiguous_frame_file(path) {
        Ok(offset) => i64::try_from(offset).unwrap_or(i64::from(BLOSC2_ERROR_FILE_WRITE)),
        Err(err) => i64::from(schunk_file_write_error_code(&err)),
    }
}

/// C-name adapter for [`Schunk::copy_schunk_with_params`].
pub fn blosc2_schunk_copy(
    schunk: &Schunk,
    cparams: Option<CParams>,
    dparams: Option<DParams>,
) -> Result<Schunk, &'static str> {
    match (cparams, dparams) {
        (Some(cparams), Some(dparams)) => schunk.copy_schunk_with_params(cparams, dparams),
        (Some(cparams), None) => schunk.copy_schunk_with_params(cparams, schunk.dparams.clone()),
        (None, Some(dparams)) => schunk.copy_schunk_with_params(schunk.cparams.clone(), dparams),
        (None, None) => Ok(schunk.copy_schunk()),
    }
}

/// C-style status adapter for [`blosc2_schunk_copy`].
pub fn blosc2_schunk_copy_c(
    schunk: &Schunk,
    cparams: Option<CParams>,
    dparams: Option<DParams>,
) -> (i32, Option<Schunk>) {
    match blosc2_schunk_copy(schunk, cparams, dparams) {
        Ok(copy) => (BLOSC2_ERROR_SUCCESS, Some(copy)),
        Err(err) => (schunk_error_code(err), None),
    }
}

/// C-name adapter for [`Schunk::get_cparams`].
pub fn blosc2_schunk_get_cparams(schunk: &Schunk) -> CParams {
    schunk.get_cparams()
}

/// C-style status adapter for [`Schunk::get_cparams`].
pub fn blosc2_schunk_get_cparams_c(schunk: &Schunk) -> (i32, CParams) {
    (BLOSC2_ERROR_SUCCESS, schunk.get_cparams())
}

/// C-name adapter for [`Schunk::get_dparams`].
pub fn blosc2_schunk_get_dparams(schunk: &Schunk) -> DParams {
    schunk.get_dparams()
}

/// C-style status adapter for [`Schunk::get_dparams`].
pub fn blosc2_schunk_get_dparams_c(schunk: &Schunk) -> (i32, DParams) {
    (BLOSC2_ERROR_SUCCESS, schunk.get_dparams())
}

/// C-name adapter for [`Schunk::append_buffer`].
pub fn blosc2_schunk_append_buffer(schunk: &mut Schunk, data: &[u8]) -> i64 {
    schunk.append_buffer(data).unwrap_or_else(|err| {
        i64::from(schunk_chunk_mutation_error_code(
            err,
            BLOSC2_ERROR_CHUNK_APPEND,
        ))
    })
}

/// C-style explicit-length adapter for [`Schunk::append_buffer`].
pub fn blosc2_schunk_append_buffer_c(schunk: &mut Schunk, data: &[u8], nbytes: i64) -> i64 {
    let data = match schunk_checked_buffer_prefix(data, nbytes) {
        Ok(data) => data,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_append_buffer(schunk, data)
}

/// C-name adapter for [`Schunk::update_compressed_chunk_c`].
///
/// A borrowed Rust slice cannot transfer ownership, so `copy=false` is modeled
/// by storing an owned copy. Use [`blosc2_schunk_update_chunk_owned`] for the
/// explicit Rust ownership-transfer path.
pub fn blosc2_schunk_update_chunk(
    schunk: &mut Schunk,
    nchunk: i64,
    chunk: &[u8],
    copy: bool,
) -> i64 {
    schunk.update_compressed_chunk_c(nchunk, chunk, copy)
}

/// C-name owned-transfer adapter for [`Schunk::replace_compressed_chunk_owned`].
///
/// This is the Rust API that models C `copy=false` ownership transfer. The
/// borrowed-slice [`blosc2_schunk_update_chunk`] adapter copies for
/// `copy=false` because a `&[u8]` cannot be soundly transferred to the
/// schunk/free path.
pub fn blosc2_schunk_update_chunk_owned(schunk: &mut Schunk, nchunk: i64, chunk: Vec<u8>) -> i64 {
    schunk
        .replace_compressed_chunk_owned(nchunk, chunk)
        .unwrap_or_else(|err| {
            i64::from(schunk_chunk_mutation_error_code(
                err,
                BLOSC2_ERROR_CHUNK_UPDATE,
            ))
        })
}

/// C-style explicit-size adapter for [`Schunk::update_compressed_chunk_c`].
pub fn blosc2_schunk_update_chunk_c(
    schunk: &mut Schunk,
    nchunk: i64,
    chunk: &[u8],
    cbytes: i64,
    copy: bool,
) -> i64 {
    let chunk = match schunk_checked_buffer_prefix(chunk, cbytes) {
        Ok(chunk) => chunk,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_update_chunk(schunk, nchunk, chunk, copy)
}

/// C-name adapter for [`Schunk::insert_chunk_c`].
///
/// A borrowed Rust slice cannot transfer ownership, so `copy=false` is modeled
/// by storing an owned copy. Use [`blosc2_schunk_insert_chunk_owned`] for the
/// explicit Rust ownership-transfer path.
pub fn blosc2_schunk_insert_chunk(
    schunk: &mut Schunk,
    nchunk: i64,
    chunk: &[u8],
    copy: bool,
) -> i64 {
    schunk.insert_chunk_c(nchunk, chunk, copy)
}

/// C-name owned-transfer adapter for [`Schunk::insert_compressed_chunk_owned`].
///
/// This models C `copy=false` ownership transfer for callers that can pass a
/// Rust allocation into the schunk.
pub fn blosc2_schunk_insert_chunk_owned(schunk: &mut Schunk, nchunk: i64, chunk: Vec<u8>) -> i64 {
    schunk
        .insert_compressed_chunk_owned(nchunk, chunk)
        .unwrap_or_else(|err| {
            i64::from(schunk_chunk_mutation_error_code(
                err,
                BLOSC2_ERROR_CHUNK_INSERT,
            ))
        })
}

/// C-style explicit-size adapter for [`Schunk::insert_chunk_c`].
pub fn blosc2_schunk_insert_chunk_c(
    schunk: &mut Schunk,
    nchunk: i64,
    chunk: &[u8],
    cbytes: i64,
    copy: bool,
) -> i64 {
    let chunk = match schunk_checked_buffer_prefix(chunk, cbytes) {
        Ok(chunk) => chunk,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_insert_chunk(schunk, nchunk, chunk, copy)
}

/// C-name adapter for [`Schunk::insert_buffer`].
pub fn blosc2_schunk_insert_buffer(schunk: &mut Schunk, nchunk: i64, data: &[u8]) -> i64 {
    schunk
        .insert_buffer(nchunk, data)
        .unwrap_or_else(|err| i64::from(schunk_error_code(err)))
}

/// C-style explicit-length adapter for [`Schunk::insert_buffer`].
pub fn blosc2_schunk_insert_buffer_c(
    schunk: &mut Schunk,
    nchunk: i64,
    data: &[u8],
    nbytes: i64,
) -> i64 {
    let data = match schunk_checked_buffer_prefix(data, nbytes) {
        Ok(data) => data,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_insert_buffer(schunk, nchunk, data)
}

/// C-name adapter for [`Schunk::update_chunk`].
pub fn blosc2_schunk_update_buffer(schunk: &mut Schunk, nchunk: i64, data: &[u8]) -> i64 {
    schunk
        .update_chunk(nchunk, data)
        .unwrap_or_else(|err| i64::from(schunk_error_code(err)))
}

/// C-style explicit-length adapter for [`Schunk::update_chunk`].
pub fn blosc2_schunk_update_buffer_c(
    schunk: &mut Schunk,
    nchunk: i64,
    data: &[u8],
    nbytes: i64,
) -> i64 {
    let data = match schunk_checked_buffer_prefix(data, nbytes) {
        Ok(data) => data,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_update_buffer(schunk, nchunk, data)
}

/// C-style VL-block append adapter with explicit block count and sizes.
pub fn blosc2_schunk_append_vlblocks_c(
    schunk: &mut Schunk,
    blocks: &[&[u8]],
    block_sizes: &[i32],
    nblocks: i32,
) -> i64 {
    let sized_blocks = match checked_vlblock_prefixes(blocks, block_sizes, nblocks) {
        Ok(blocks) => blocks,
        Err(code) => return i64::from(code),
    };
    schunk
        .append_vlblocks(&sized_blocks)
        .unwrap_or_else(|err| i64::from(schunk_error_code(err)))
}

/// C-style VL-block insert adapter with explicit block count and sizes.
pub fn blosc2_schunk_insert_vlblocks_c(
    schunk: &mut Schunk,
    nchunk: i64,
    blocks: &[&[u8]],
    block_sizes: &[i32],
    nblocks: i32,
) -> i64 {
    let sized_blocks = match checked_vlblock_prefixes(blocks, block_sizes, nblocks) {
        Ok(blocks) => blocks,
        Err(code) => return i64::from(code),
    };
    schunk
        .insert_vlblocks(nchunk, &sized_blocks)
        .unwrap_or_else(|err| i64::from(schunk_error_code(err)))
}

/// C-style VL-block update adapter with explicit block count and sizes.
pub fn blosc2_schunk_update_vlblocks_c(
    schunk: &mut Schunk,
    nchunk: i64,
    blocks: &[&[u8]],
    block_sizes: &[i32],
    nblocks: i32,
) -> i64 {
    let sized_blocks = match checked_vlblock_prefixes(blocks, block_sizes, nblocks) {
        Ok(blocks) => blocks,
        Err(code) => return i64::from(code),
    };
    schunk
        .update_vlblocks(nchunk, &sized_blocks)
        .unwrap_or_else(|err| i64::from(schunk_error_code(err)))
}

fn checked_vlblock_prefixes<'a>(
    blocks: &'a [&'a [u8]],
    block_sizes: &[i32],
    nblocks: i32,
) -> Result<Vec<&'a [u8]>, i32> {
    let nblocks = match usize::try_from(nblocks) {
        Ok(nblocks) if nblocks <= blocks.len() => nblocks,
        _ => return Err(BLOSC2_ERROR_INVALID_PARAM),
    };
    if block_sizes.len() < nblocks {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    let mut sized_blocks = Vec::with_capacity(nblocks);
    for (block, &declared_size) in blocks.iter().zip(block_sizes.iter()).take(nblocks) {
        let declared_size = match usize::try_from(declared_size) {
            Ok(size) => size,
            Err(_) => return Err(BLOSC2_ERROR_INVALID_PARAM),
        };
        if declared_size > block.len() {
            return Err(BLOSC2_ERROR_INVALID_PARAM);
        }
        sized_blocks.push(&block[..declared_size]);
    }
    Ok(sized_blocks)
}

/// C-style VL-block decompression adapter with signed index and destination size.
pub fn blosc2_schunk_decompress_vlblock_c(
    schunk: &Schunk,
    nchunk: i64,
    nblock: i32,
    dest: &mut [u8],
    destsize: i64,
) -> i32 {
    if nblock < 0 {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let destsize = match schunk_checked_dest_len(dest.len(), destsize) {
        Ok(destsize) => destsize,
        Err(code) => return code,
    };
    match schunk.decompress_vlblock(nchunk, nblock as usize) {
        Ok(block) => {
            if destsize < block.len() {
                return BLOSC2_ERROR_WRITE_BUFFER;
            }
            dest[..block.len()].copy_from_slice(&block);
            i32::try_from(block.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT)
        }
        Err(err) => schunk_error_code(err),
    }
}

fn schunk_checked_buffer_prefix(data: &[u8], nbytes: i64) -> Result<&[u8], i32> {
    let nbytes = usize::try_from(nbytes).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    data.get(..nbytes).ok_or(BLOSC2_ERROR_INVALID_PARAM)
}

fn schunk_checked_dest_len(available: usize, nbytes: i64) -> Result<usize, i32> {
    let nbytes = usize::try_from(nbytes).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    if nbytes > available {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    Ok(nbytes)
}

/// C-name adapter for [`Schunk::delete_chunk_c`].
pub fn blosc2_schunk_delete_chunk(schunk: &mut Schunk, nchunk: i64) -> i64 {
    schunk.delete_chunk_c(nchunk)
}

/// C-name adapter for [`Schunk::compressed_chunk_bytes`].
pub fn blosc2_schunk_get_chunk(schunk: &Schunk, nchunk: i64) -> (i32, Option<Cow<'_, [u8]>>, bool) {
    let must_allocate = schunk.has_shared_chunks()
        || schunk.attached_frame.is_some()
        || schunk
            .borrowed_frame
            .as_ref()
            .is_some_and(|_| schunk.storage != FrameStorage::Contiguous);
    if must_allocate {
        return match schunk.compressed_chunk_bytes_owned(nchunk) {
            Ok(chunk) => (
                i32::try_from(chunk.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
                Some(Cow::Owned(chunk)),
                true,
            ),
            Err("Chunk index out of range") => (BLOSC2_ERROR_INVALID_PARAM, None, false),
            Err(err) => (schunk_error_code(err), None, false),
        };
    }

    match schunk.compressed_chunk_bytes(nchunk) {
        Ok(chunk) => (
            i32::try_from(chunk.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
            Some(Cow::Borrowed(chunk)),
            false,
        ),
        Err("Chunk index out of range") => (BLOSC2_ERROR_INVALID_PARAM, None, false),
        Err(err) => (schunk_error_code(err), None, false),
    }
}

/// Borrow-preserving C-style chunk accessor for in-memory [`Schunk`] values.
pub fn blosc2_schunk_get_chunk_ref(schunk: &Schunk, nchunk: i64) -> (i32, Option<&[u8]>, bool) {
    match schunk.compressed_chunk_bytes(nchunk) {
        Ok(chunk) => (
            i32::try_from(chunk.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
            Some(chunk),
            false,
        ),
        Err("Chunk index out of range") => (BLOSC2_ERROR_INVALID_PARAM, None, false),
        Err(err) => (schunk_error_code(err), None, false),
    }
}

/// C-name-style lazy chunk accessor for [`Schunk`] and [`LazySchunk`].
pub fn blosc2_schunk_get_lazychunk<S: SchunkLazyChunkAccessor + ?Sized>(
    schunk: &S,
    nchunk: i64,
) -> (i32, Option<Vec<u8>>) {
    match schunk.lazychunk_for_c(nchunk) {
        Ok((chunk, _needs_free)) => (
            i32::try_from(chunk.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
            Some(chunk),
        ),
        Err(err) if err == "Chunk index out of range" => (BLOSC2_ERROR_INVALID_PARAM, None),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-style lazy chunk accessor including ownership information.
pub fn blosc2_schunk_get_lazychunk_c<S: SchunkLazyChunkAccessor + ?Sized>(
    schunk: &S,
    nchunk: i64,
) -> (i32, Option<Vec<u8>>, bool) {
    match schunk.lazychunk_for_c(nchunk) {
        Ok((chunk, needs_free)) => (
            i32::try_from(chunk.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
            Some(chunk),
            needs_free,
        ),
        Err(err) if err == "Chunk index out of range" => (BLOSC2_ERROR_INVALID_PARAM, None, false),
        Err(err) => (schunk_string_error_code(&err), None, false),
    }
}

/// C-name adapter for [`Schunk::decompress_chunk_into`].
///
/// An index past the end gives `BLOSC2_ERROR_INVALID_PARAM`; for frames in files C can
/// return another error code.
pub fn blosc2_schunk_decompress_chunk(schunk: &Schunk, nchunk: i64, dest: &mut [u8]) -> i32 {
    match schunk.decompress_chunk_into(nchunk, dest) {
        Ok(len) => i32::try_from(len).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
        Err("Chunk index out of range") => BLOSC2_ERROR_INVALID_PARAM,
        Err("Destination too small") if schunk_is_frame_backed(schunk) => BLOSC2_ERROR_WRITE_BUFFER,
        Err("Destination too small") => BLOSC2_ERROR_INVALID_PARAM,
        Err(err) => schunk_error_code(err),
    }
}

/// C-style adapter for [`Schunk::decompress_chunk_into`] with explicit destination size.
pub fn blosc2_schunk_decompress_chunk_c(
    schunk: &Schunk,
    nchunk: i64,
    dest: &mut [u8],
    destsize: i64,
) -> i32 {
    let destsize = match schunk_checked_dest_len(dest.len(), destsize) {
        Ok(destsize) => destsize,
        Err(code) => return code,
    };
    match schunk.decompress_chunk_into(nchunk, &mut dest[..destsize]) {
        Ok(len) => i32::try_from(len).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
        Err("Chunk index out of range") => BLOSC2_ERROR_INVALID_PARAM,
        Err("Destination too small") if schunk_is_frame_backed(schunk) => BLOSC2_ERROR_WRITE_BUFFER,
        Err("Destination too small") => BLOSC2_ERROR_INVALID_PARAM,
        Err(err) => schunk_error_code(err),
    }
}

fn schunk_is_frame_backed(schunk: &Schunk) -> bool {
    schunk.borrowed_frame.is_some() || schunk.attached_frame.is_some()
}

/// C-name-style VL-block accessor returning an owned block and its size.
pub fn blosc2_schunk_get_vlblock(
    schunk: &Schunk,
    nchunk: i64,
    nblock: i32,
) -> (i32, Option<Vec<u8>>, i32) {
    if nblock < 0 {
        return (BLOSC2_ERROR_INVALID_PARAM, None, 0);
    }
    match schunk.decompress_vlblock(nchunk, nblock as usize) {
        Ok(block) => {
            let len = match i32::try_from(block.len()) {
                Ok(len) => len,
                Err(_) => return (BLOSC2_ERROR_2GB_LIMIT, None, 0),
            };
            (len, Some(block), len)
        }
        Err(err) => (schunk_error_code(err), None, 0),
    }
}

/// C-name adapter for [`Schunk::reorder_offsets_c`].
pub fn blosc2_schunk_reorder_offsets(schunk: &mut Schunk, order: &[i64]) -> i32 {
    schunk.reorder_offsets_c(order)
}

/// C-name adapter for [`Schunk::frame_get_offsets`].
pub fn blosc2_schunk_frame_get_offsets(schunk: &Schunk) -> (i32, Option<Vec<i64>>) {
    if schunk.borrowed_frame.is_none() && schunk.attached_frame.is_none() {
        return (BLOSC2_ERROR_FAILURE, None);
    }
    match schunk.frame_get_offsets() {
        Ok(offsets) => (BLOSC2_ERROR_SUCCESS, Some(offsets)),
        Err(err) => (schunk_error_code(err), None),
    }
}

/// Exact C-name alias for [`Schunk::frame_get_offsets`].
pub fn blosc2_frame_get_offsets(schunk: &Schunk) -> (i32, Option<Vec<i64>>) {
    if schunk.frame_offsets.is_none()
        && schunk.borrowed_frame.is_none()
        && schunk.attached_frame.is_none()
    {
        return (BLOSC2_ERROR_FAILURE, None);
    }
    match schunk.frame_get_offsets() {
        Ok(offsets) => (BLOSC2_ERROR_SUCCESS, Some(offsets)),
        Err(err) => (schunk_error_code(err), None),
    }
}

/// C-name adapter for [`Schunk::frame_len`].
pub fn blosc2_schunk_frame_len(schunk: &Schunk) -> i64 {
    schunk
        .frame_len()
        .unwrap_or(i64::from(BLOSC2_ERROR_2GB_LIMIT))
}

fn schunk_c_slice_nchunks(schunk: &Schunk, start: usize, stop: usize) -> (i64, Option<Vec<i64>>) {
    if schunk.nchunks() == 0 {
        return (0, None);
    }
    if stop < start {
        return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None);
    }
    if schunk.variable_chunks {
        return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None);
    }
    let typesize = match usize::try_from(schunk.cparams.typesize) {
        Ok(typesize) if typesize > 0 => typesize,
        _ => return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None),
    };
    if schunk.chunksize == 0 {
        return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None);
    }

    let byte_start = match start.checked_mul(typesize) {
        Some(byte_start) => byte_start,
        None => return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None),
    };
    let byte_stop = match stop.checked_mul(typesize) {
        Some(byte_stop) => byte_stop,
        None => return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None),
    };
    let nchunk_start = byte_start / schunk.chunksize;
    let mut nchunk_stop = byte_stop / schunk.chunksize;
    if !byte_stop.is_multiple_of(schunk.chunksize) {
        nchunk_stop = match nchunk_stop.checked_add(1) {
            Some(nchunk_stop) => nchunk_stop,
            None => return (i64::from(BLOSC2_ERROR_2GB_LIMIT), None),
        };
    }
    let nchunks = match nchunk_stop.checked_sub(nchunk_start) {
        Some(nchunks) => nchunks,
        None => return (i64::from(BLOSC2_ERROR_2GB_LIMIT), None),
    };
    // Like C, count on after the last chunk, but not without a limit.
    if nchunks > i32::MAX as usize && nchunks as i64 > schunk.nchunks() {
        return (i64::from(BLOSC2_ERROR_2GB_LIMIT), None);
    }
    let mut chunks = Vec::new();
    if chunks.try_reserve_exact(nchunks).is_err() {
        return (i64::from(BLOSC2_ERROR_MEMORY_ALLOC), None);
    }
    for idx in nchunk_start..nchunk_stop {
        let idx = match i64::try_from(idx) {
            Ok(idx) => idx,
            Err(_) => return (i64::from(BLOSC2_ERROR_2GB_LIMIT), None),
        };
        chunks.push(idx);
    }
    (nchunks as i64, Some(chunks))
}

/// C-name adapter for [`Schunk::get_slice_nchunks`].
pub fn blosc2_schunk_get_slice_nchunks(
    schunk: &Schunk,
    start: usize,
    stop: usize,
) -> (i64, Option<Vec<i64>>) {
    schunk_c_slice_nchunks(schunk, start, stop)
}

/// C-style signed adapter for [`Schunk::get_slice_nchunks`].
pub fn blosc2_schunk_get_slice_nchunks_c(
    schunk: &Schunk,
    start: i64,
    stop: i64,
) -> (i64, Option<Vec<i64>>) {
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return (i64::from(code), None),
    };
    blosc2_schunk_get_slice_nchunks(schunk, start, stop)
}

/// Exact C-name adapter for C `blosc2_get_slice_nchunks`.
///
/// Plain super-chunks use the first scalar `start`/`stop` item. Super-chunks
/// carrying a `b2nd` or legacy `caterva` metalayer dispatch through the B2ND
/// multidimensional chunk-index logic.
pub fn blosc2_get_slice_nchunks(
    schunk: &Schunk,
    start: &[i64],
    stop: &[i64],
) -> (i64, Option<Vec<i64>>) {
    if schunk_has_b2nd_slice_dispatch_metalayer(schunk) {
        return crate::b2nd::b2nd_schunk_get_slice_nchunks(schunk, start, stop);
    }

    let (Some(&start), Some(&stop)) = (start.first(), stop.first()) else {
        return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None);
    };
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return (i64::from(code), None),
    };
    schunk_c_slice_nchunks(schunk, start, stop)
}

/// C-name adapter for [`Schunk::get_slice_items`].
pub fn blosc2_schunk_get_slice_buffer(
    schunk: &Schunk,
    start: usize,
    stop: usize,
    dest: &mut [u8],
) -> i32 {
    if schunk.variable_chunks {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let (byte_start, byte_len) =
        match item_slice_to_byte_range(start, stop, schunk.cparams.typesize as usize) {
            Ok(range) => range,
            Err("Invalid item slice range" | "Slice range overflow") => {
                return BLOSC2_ERROR_INVALID_PARAM;
            }
            Err(err) => return schunk_error_code(err),
        };
    let located = schunk.chunk_snapshot(None).and_then(|chunks| {
        let slice = chunks.locate_slice(byte_start, byte_len)?;
        Ok((chunks, slice))
    });
    let (chunks, slice) = match located {
        Ok(located) => located,
        Err("Slice range out of bounds" | "Slice range overflow") => return BLOSC2_ERROR_FAILURE,
        Err(err) => return schunk_error_code(err),
    };
    if dest.len() < byte_len {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    match chunks.read_slice(&slice) {
        Ok(data) => {
            dest[..data.len()].copy_from_slice(&data);
            BLOSC2_ERROR_SUCCESS
        }
        Err("Slice range out of bounds" | "Slice range overflow") => BLOSC2_ERROR_FAILURE,
        Err(err) => schunk_error_code(err),
    }
}

/// C-name adapter for [`Schunk::get_sparse_items`]. Like C, it refuses chunks of
/// different sizes, and blocks that do not hold whole items.
pub fn blosc2_schunk_get_sparse_buffer(schunk: &Schunk, coords: &[i64], dest: &mut [u8]) -> i32 {
    if coords.is_empty() {
        return BLOSC2_ERROR_SUCCESS;
    }
    let typesize = usize::try_from(schunk.cparams.typesize).unwrap_or(0);
    let is_whole = |nbytes: usize| nbytes > 0 && typesize > 0 && nbytes.is_multiple_of(typesize);
    let blocksize = usize::try_from(schunk.cparams.blocksize).unwrap_or(0);
    if schunk.variable_chunks
        || schunk.vlblocks
        || !is_whole(schunk.chunksize)
        // 0 is an automatic size, which is made of whole items.
        || (blocksize != 0 && !is_whole(blocksize))
    {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let result = SparseItems::new(coords, schunk.cparams.typesize).and_then(|items| {
        let chunks = schunk.chunk_snapshot(None)?;
        let located = chunks.locate_items(&items, None)?;
        schunk.read_sparse(&items, &located, &chunks.reader(), dest)
    });
    match result {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(INVALID_COORDINATE | "Item is not in a single chunk") => BLOSC2_ERROR_INVALID_PARAM,
        Err("Sparse items destination too small") => BLOSC2_ERROR_WRITE_BUFFER,
        Err(err) => schunk_error_code(err),
    }
}

/// C-style signed adapter for [`Schunk::get_slice_items`].
pub fn blosc2_schunk_get_slice_buffer_c(
    schunk: &Schunk,
    start: i64,
    stop: i64,
    dest: &mut [u8],
) -> i32 {
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return code,
    };
    blosc2_schunk_get_slice_buffer(schunk, start, stop, dest)
}

/// C-style signed adapter for [`Schunk::get_slice_items`] with explicit destination size.
pub fn blosc2_schunk_get_slice_buffer_size_c(
    schunk: &Schunk,
    start: i64,
    stop: i64,
    dest: &mut [u8],
    destsize: i64,
) -> i32 {
    let destsize = match schunk_checked_dest_len(dest.len(), destsize) {
        Ok(destsize) => destsize,
        Err(code) => return code,
    };
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return code,
    };
    let (byte_start, byte_len) =
        match item_slice_to_byte_range(start, stop, schunk.cparams.typesize as usize) {
            Ok(range) => range,
            Err("Invalid item slice range" | "Slice range overflow") => {
                return BLOSC2_ERROR_INVALID_PARAM;
            }
            Err(err) => return schunk_error_code(err),
        };
    let located = schunk.chunk_snapshot(None).and_then(|chunks| {
        let slice = chunks.locate_slice(byte_start, byte_len)?;
        Ok((chunks, slice))
    });
    let (chunks, slice) = match located {
        Ok(located) => located,
        Err("Slice range out of bounds" | "Slice range overflow") => return BLOSC2_ERROR_FAILURE,
        Err(err) => return schunk_error_code(err),
    };
    if destsize < byte_len {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    match chunks.read_slice(&slice) {
        Ok(data) => {
            dest[..destsize].fill(0);
            dest[..data.len()].copy_from_slice(&data);
            BLOSC2_ERROR_SUCCESS
        }
        Err("Slice range out of bounds" | "Slice range overflow") => BLOSC2_ERROR_FAILURE,
        Err(err) => schunk_error_code(err),
    }
}

/// C-name adapter for [`Schunk::set_slice_items`].
pub fn blosc2_schunk_set_slice_buffer(
    schunk: &mut Schunk,
    start: usize,
    stop: usize,
    data: &[u8],
) -> i32 {
    if schunk.variable_chunks {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let (_, byte_len) =
        match item_slice_to_byte_range(start, stop, schunk.cparams.typesize as usize) {
            Ok(range) => range,
            Err("Invalid item slice range" | "Slice range overflow") => {
                return BLOSC2_ERROR_INVALID_PARAM;
            }
            Err(err) => return schunk_error_code(err),
        };
    let Some(data) = data.get(..byte_len) else {
        return BLOSC2_ERROR_INVALID_PARAM;
    };
    match schunk.set_slice_items(start, stop, data) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err("Invalid item slice range" | "Slice data size does not match item range") => {
            BLOSC2_ERROR_INVALID_PARAM
        }
        Err("Slice range out of bounds" | "Slice range overflow") => BLOSC2_ERROR_FAILURE,
        Err(err) => schunk_error_code(err),
    }
}

/// C-style signed adapter for [`Schunk::set_slice_items`].
pub fn blosc2_schunk_set_slice_buffer_c(
    schunk: &mut Schunk,
    start: i64,
    stop: i64,
    data: &[u8],
) -> i32 {
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return code,
    };
    blosc2_schunk_set_slice_buffer(schunk, start, stop, data)
}

/// C-style signed adapter for [`Schunk::set_slice_items`] with explicit input size.
pub fn blosc2_schunk_set_slice_buffer_size_c(
    schunk: &mut Schunk,
    start: i64,
    stop: i64,
    data: &[u8],
    buffersize: i64,
) -> i32 {
    let data = match schunk_checked_buffer_prefix(data, buffersize) {
        Ok(data) => data,
        Err(code) => return code,
    };
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return code,
    };
    blosc2_schunk_set_slice_buffer(schunk, start, stop, data)
}

fn schunk_checked_slice_bounds(start: i64, stop: i64) -> Result<(usize, usize), i32> {
    let start = usize::try_from(start).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    let stop = usize::try_from(stop).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    Ok((start, stop))
}

/// C-name adapter for [`Schunk::fill_special`].
pub fn blosc2_schunk_fill_special(
    schunk: &mut Schunk,
    nitems: usize,
    special: u8,
    chunksize: usize,
) -> i64 {
    if nitems == 0 {
        return 0;
    }
    match schunk.fill_special(nitems, special, chunksize) {
        Ok(nchunks) => nchunks,
        Err("Can only fill an empty schunk") => i64::from(BLOSC2_ERROR_FRAME_SPECIAL),
        Err("Invalid chunksize" | "Invalid typesize") => i64::from(BLOSC2_ERROR_INVALID_PARAM),
        Err("Unsupported special value")
        | Err("Too many chunks")
        | Err("Special chunk creation failed") => i64::from(BLOSC2_ERROR_SCHUNK_SPECIAL),
        Err(err) => i64::from(schunk_error_code(err)),
    }
}

/// C-name adapter for [`Schunk::meta_exists_c`].
pub fn blosc2_meta_exists(schunk: &Schunk, name: &str) -> i32 {
    schunk.meta_exists_c(name)
}

/// C-name adapter for [`Schunk::meta_add_c`].
pub fn blosc2_meta_add(schunk: &mut Schunk, name: &str, content: &[u8]) -> i32 {
    schunk.meta_add_c(name, content)
}

/// C-style fixed metalayer add adapter with explicit content length.
pub fn blosc2_meta_add_c(schunk: &mut Schunk, name: &str, content: &[u8], content_len: i64) -> i32 {
    let content = match schunk_checked_buffer_prefix(content, content_len) {
        Ok(content) => content,
        Err(code) => return code,
    };
    blosc2_meta_add(schunk, name, content)
}

/// C-name adapter for [`Schunk::meta_update_c`].
pub fn blosc2_meta_update(schunk: &mut Schunk, name: &str, content: &[u8]) -> i32 {
    schunk.meta_update_c(name, content)
}

/// C-style fixed metalayer update adapter with explicit content length.
pub fn blosc2_meta_update_c(
    schunk: &mut Schunk,
    name: &str,
    content: &[u8],
    content_len: i64,
) -> i32 {
    let content = match schunk_checked_buffer_prefix(content, content_len) {
        Ok(content) => content,
        Err(code) => return code,
    };
    blosc2_meta_update(schunk, name, content)
}

/// C-name adapter for fixed metalayer retrieval. Returns the metalayer index
/// and a copied payload on success, or a negative `BLOSC2_ERROR_*` code.
pub fn blosc2_meta_get(schunk: &Schunk, name: &str) -> (i32, Option<Vec<u8>>) {
    let idx = schunk.meta_exists_c(name);
    if idx < 0 {
        return (idx, None);
    }
    match schunk.metalayer(name) {
        Some(content) => (idx, Some(content.to_vec())),
        None => (BLOSC2_ERROR_NOT_FOUND, None),
    }
}

/// Rust extension matching the fixed-metalayer delete semantics used by this
/// crate. C-Blosc2 only exposes delete/get-names for VL metalayers.
pub fn blosc2_meta_delete(schunk: &mut Schunk, name: &str) -> i32 {
    schunk.meta_delete_c(name)
}

/// Rust extension matching the fixed-metalayer names query used by this crate.
/// C-Blosc2 only exposes delete/get-names for VL metalayers.
pub fn blosc2_meta_get_names(schunk: &Schunk) -> (i32, Vec<&str>) {
    schunk.meta_get_names_c()
}

/// C-name adapter for [`Schunk::vlmeta_exists_c`].
pub fn blosc2_vlmeta_exists(schunk: &Schunk, name: &str) -> i32 {
    schunk.vlmeta_exists_c(name)
}

/// C-name adapter for [`Schunk::vlmeta_add_c`].
pub fn blosc2_vlmeta_add(
    schunk: &mut Schunk,
    name: &str,
    content: &[u8],
    cparams: Option<CParams>,
) -> i32 {
    match cparams {
        Some(cparams) => match schunk.add_vlmetalayer_index_c(name, content, Some(cparams)) {
            Ok(idx) => idx as i32,
            Err(err) => metalayer_error_code(err),
        },
        None => schunk.vlmeta_add_c(name, content),
    }
}

/// C-style variable-length metalayer add adapter with explicit content length.
pub fn blosc2_vlmeta_add_c(
    schunk: &mut Schunk,
    name: &str,
    content: &[u8],
    content_len: i64,
    cparams: Option<CParams>,
) -> i32 {
    let content = match schunk_checked_buffer_prefix(content, content_len) {
        Ok(content) => content,
        Err(code) => return code,
    };
    blosc2_vlmeta_add(schunk, name, content, cparams)
}

/// C-name adapter for variable-length metalayer retrieval. Returns the
/// metalayer index and a copied payload on success, or a negative
/// `BLOSC2_ERROR_*` code.
pub fn blosc2_vlmeta_get(schunk: &Schunk, name: &str) -> (i32, Option<Vec<u8>>) {
    let idx = schunk.vlmeta_exists_c(name);
    if idx < 0 {
        return (idx, None);
    }
    match schunk.vlmetalayer(name) {
        Some(content) => (idx, Some(content.to_vec())),
        None => (BLOSC2_ERROR_NOT_FOUND, None),
    }
}

/// C-name adapter for [`Schunk::vlmeta_update_c`].
pub fn blosc2_vlmeta_update(
    schunk: &mut Schunk,
    name: &str,
    content: &[u8],
    cparams: Option<CParams>,
) -> i32 {
    match cparams {
        Some(cparams) => match schunk.update_vlmetalayer_index_c(name, content, Some(cparams)) {
            Ok(idx) => idx as i32,
            Err(err) => metalayer_error_code(err),
        },
        None => schunk.vlmeta_update_c(name, content),
    }
}

/// C-style variable-length metalayer update adapter with explicit content length.
pub fn blosc2_vlmeta_update_c(
    schunk: &mut Schunk,
    name: &str,
    content: &[u8],
    content_len: i64,
    cparams: Option<CParams>,
) -> i32 {
    let content = match schunk_checked_buffer_prefix(content, content_len) {
        Ok(content) => content,
        Err(code) => return code,
    };
    blosc2_vlmeta_update(schunk, name, content, cparams)
}

/// C-name adapter for [`Schunk::vlmeta_delete_c`].
pub fn blosc2_vlmeta_delete(schunk: &mut Schunk, name: &str) -> i32 {
    schunk.vlmeta_delete_c(name)
}

/// C-name adapter for [`Schunk::vlmeta_get_names_c`].
pub fn blosc2_vlmeta_get_names(schunk: &Schunk) -> (i32, Vec<&str>) {
    schunk.vlmeta_get_names_c()
}

pub(super) fn metalayer_error_code(err: &str) -> i32 {
    match err {
        "Metalayer does not exist" | "VL-metalayer does not exist" => BLOSC2_ERROR_NOT_FOUND,
        "Metalayer name too large"
        | "VL-metalayer name too large"
        | "VL-metalayer content too large"
        | "Metalayer name contains embedded NUL"
        | "VL-metalayer name contains embedded NUL"
        | "Metalayer already exists"
        | "VL-metalayer already exists" => BLOSC2_ERROR_INVALID_PARAM,
        "Fixed-size metalayer cannot grow" => BLOSC2_ERROR_INVALID_PARAM,
        _ => compress::blosc2_error_code(err),
    }
}

pub(super) fn schunk_error_code(err: &str) -> i32 {
    match err {
        "Invalid chunk permutation" => BLOSC2_ERROR_DATA,
        "Chunk index out of range"
        | "Chunk does not use VL-blocks"
        | "VL-block index out of range" => BLOSC2_ERROR_INVALID_PARAM,
        "Chunk too small"
        | "Chunk too small for header"
        | "Chunk too small for block table"
        | "Chunk too small for compressed block" => BLOSC2_ERROR_READ_BUFFER,
        err if err.contains("Invalid")
            || err.contains("Malformed")
            || err.contains("Unsupported")
            || err.contains("mismatch") =>
        {
            BLOSC2_ERROR_INVALID_HEADER
        }
        _ => BLOSC2_ERROR_FAILURE,
    }
}

pub(super) fn schunk_chunk_mutation_error_code(err: &str, operation_error: i32) -> i32 {
    match err {
        "Cannot mix regular and VL-block chunks"
        | "Chunk is larger than frame chunksize"
        | "Cannot append after a short frame tail chunk"
        | "Cannot append two short chunks to frame"
        | "Failed to write attached frame"
        | SFRAME_LOCKED
        | "Sparse frame chunk ID overflow" => operation_error,
        "Chunk truncated" | "Chunk size does not match header" => BLOSC2_ERROR_INVALID_HEADER,
        _ => schunk_error_code(err),
    }
}

fn schunk_string_error_code(err: &str) -> i32 {
    if err.contains("Failed to read file")
        || err.contains("Failed to open")
        || err.contains("No such file")
        || err.contains("Permission denied")
    {
        BLOSC2_ERROR_FILE_OPEN
    } else if err.contains("Invalid frame length")
        || err.contains("Invalid frame offset")
        || err.contains("copy=false requires owned frame buffer")
    {
        BLOSC2_ERROR_INVALID_PARAM
    } else {
        schunk_error_code(err)
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn test_schunk_c_output_buffers_preflight_destination_size() {
        let mut schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        let first = vec![7u8; 1024];
        let second = vec![9u8; 1024];
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&second).unwrap();

        let mut tiny = [0u8; 8];
        assert_eq!(
            blosc2_schunk_decompress_chunk_c(&schunk, 0, &mut tiny, 8),
            BLOSC2_ERROR_INVALID_PARAM
        );
        let frame_backed =
            Schunk::from_owned_contiguous_frame(schunk.to_contiguous_frame()).unwrap();
        assert_eq!(
            blosc2_schunk_decompress_chunk_c(&frame_backed, 0, &mut tiny, 8),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_schunk_decompress_chunk(&frame_backed, 0, &mut tiny),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_schunk_get_slice_buffer(&schunk, 0, 1024, &mut tiny),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_schunk_get_slice_buffer_size_c(&schunk, 0, 1024, &mut tiny, 8),
            BLOSC2_ERROR_WRITE_BUFFER
        );

        let mut out = vec![0u8; 1024];
        assert_eq!(
            blosc2_schunk_decompress_chunk_c(&schunk, 0, &mut out, 1024),
            1024
        );
        assert_eq!(out, first);
    }

    #[test]
    fn test_schunk_c_name_frame_io_aliases() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        schunk.append_buffer(b"chunk-zero").unwrap();
        schunk.append_buffer(b"chunk-one").unwrap();
        let (new_rc, new_schunk) = blosc2_schunk_new_c(None, None);
        assert_eq!(new_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(new_schunk.unwrap().nchunks(), 0);
        assert_eq!(blosc2_schunk_free_c(None), BLOSC2_ERROR_SUCCESS);

        let (frame_len, frame, needs_free) = blosc2_schunk_to_buffer(&schunk);
        let frame = frame.unwrap();
        assert_eq!(frame_len, frame.len() as i64);
        assert!(needs_free);
        let restored = blosc2_schunk_from_buffer(&frame, frame_len, true).unwrap();
        let (from_buffer_rc, from_buffer_c) = blosc2_schunk_from_buffer_c(&frame, frame_len, true);
        assert_eq!(from_buffer_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            from_buffer_c.unwrap().decompress_all().unwrap(),
            b"chunk-zerochunk-one"
        );
        assert_eq!(
            blosc2_schunk_from_buffer_c(&frame, -1, true).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(restored.decompress_all().unwrap(), b"chunk-zerochunk-one");
        assert_eq!(
            blosc2_schunk_from_buffer_c(&frame, frame_len, false).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_from_buffer_owned(frame.clone().into_owned(), frame_len, false)
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"chunk-zerochunk-one"
        );
        let mut frame_with_trailing = frame.clone().into_owned();
        frame_with_trailing.extend_from_slice(b"trailing");
        assert!(blosc2_schunk_from_buffer(&frame_with_trailing, frame_len, true).is_ok());
        assert!(blosc2_schunk_from_buffer(
            &frame_with_trailing,
            frame_with_trailing.len() as i64,
            true
        )
        .is_err());
        assert!(
            blosc2_schunk_from_buffer_c(
                &frame_with_trailing,
                frame_with_trailing.len() as i64,
                true
            )
            .0 < 0
        );

        let copied = blosc2_schunk_copy(&restored, None, None).unwrap();
        assert_eq!(
            copied.decompress_all().unwrap(),
            restored.decompress_all().unwrap()
        );
        let (copy_rc, copy_c) = blosc2_schunk_copy_c(&restored, None, None);
        assert_eq!(copy_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            copy_c.unwrap().decompress_all().unwrap(),
            restored.decompress_all().unwrap()
        );

        let (offset_rc, offsets) = blosc2_frame_get_offsets(&restored);
        assert_eq!(offset_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(offsets.unwrap().len(), restored.nchunks() as usize);

        let (nchunks, chunks) = blosc2_get_slice_nchunks(&restored, &[1], &[11]);
        assert_eq!(nchunks, chunks.as_ref().unwrap().len() as i64);
        assert_eq!(chunks.unwrap(), vec![0, 1]);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame.b2frame");
        let frame_len = blosc2_schunk_to_file(&restored, path.to_str().unwrap());
        assert_eq!(frame_len, frame.len() as i64);
        assert_eq!(
            blosc2_schunk_to_file(
                &restored,
                dir.path().join("missing/frame.b2frame").to_str().unwrap()
            ),
            i64::from(BLOSC2_ERROR_FILE_OPEN)
        );
        let opened = blosc2_schunk_open(path.to_str().unwrap()).unwrap();
        assert_eq!(
            opened.decompress_all().unwrap(),
            restored.decompress_all().unwrap()
        );
        assert_eq!(
            blosc2_schunk_open_c(path.to_str().unwrap()).0,
            BLOSC2_ERROR_SUCCESS
        );

        let offset = blosc2_schunk_append_file(&restored, &path);
        assert_eq!(offset, frame_len);
        assert_eq!(
            blosc2_schunk_append_file(&restored, dir.path().join("missing/frame.b2frame")),
            i64::from(BLOSC2_ERROR_FILE_OPEN)
        );
        assert!(blosc2_schunk_open_offset(&path, -1).is_err());
        let opened_negative_offset = blosc2_schunk_open_offset_c(&path, -1);
        assert_ne!(opened_negative_offset.0, BLOSC2_ERROR_SUCCESS);
        assert!(opened_negative_offset.1.is_none());
        let opened_offset = blosc2_schunk_open_offset(&path, offset).unwrap();
        assert_eq!(
            blosc2_schunk_open_offset_c(&path, offset).0,
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            opened_offset.decompress_all().unwrap(),
            restored.decompress_all().unwrap()
        );
        let lazy = blosc2_schunk_open_lazy(&path).unwrap();
        assert_eq!(blosc2_schunk_open_lazy_c(&path).0, BLOSC2_ERROR_SUCCESS);
        let (lazy_cbytes, lazy_chunk) = blosc2_schunk_get_lazychunk(&lazy, 0);
        assert!(lazy_cbytes > 0);
        assert!(lazy_chunk.unwrap().len() >= BLOSC_EXTENDED_HEADER_LENGTH);
        assert!(blosc2_schunk_open_lazy_offset(&path, -1).is_err());
        let opened_negative_lazy_offset = blosc2_schunk_open_lazy_offset_c(&path, -1);
        assert_ne!(opened_negative_lazy_offset.0, BLOSC2_ERROR_SUCCESS);
        assert!(opened_negative_lazy_offset.1.is_none());
        let lazy_offset = blosc2_schunk_open_lazy_offset(&path, offset).unwrap();
        assert_eq!(
            blosc2_schunk_open_lazy_offset_c(&path, offset).0,
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            lazy_offset.decompress_chunk(0).unwrap(),
            b"chunk-zero".to_vec()
        );
        let lazy_missing = blosc2_schunk_open_lazy(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            blosc2_schunk_get_lazychunk(&lazy_missing, 0).0,
            BLOSC2_ERROR_FILE_OPEN
        );
        assert_eq!(
            blosc2_schunk_get_lazychunk_c(&lazy_missing, 0).0,
            BLOSC2_ERROR_FILE_OPEN
        );
    }

    #[test]
    fn test_from_buffer_copy_false_requires_owned_frame_backing() {
        let mut source = Schunk::new(CParams::default(), DParams::default());
        source.append_buffer(b"borrowed-alpha").unwrap();
        source.append_buffer(b"borrowed-bravo").unwrap();
        let frame = source.to_contiguous_frame();
        let frame_start = frame.as_ptr() as usize;
        let frame_end = frame_start + frame.len();

        match blosc2_schunk_from_buffer(&frame, frame.len() as i64, false) {
            Ok(_) => panic!("borrowed copy=false frame should be rejected"),
            Err(err) => assert_eq!(err, "copy=false requires owned frame buffer"),
        }
        let (borrowed_rc, borrowed) =
            blosc2_schunk_from_buffer_c(&frame, frame.len() as i64, false);
        assert_eq!(borrowed_rc, BLOSC2_ERROR_INVALID_PARAM);
        assert!(borrowed.is_none());

        let owned =
            blosc2_schunk_from_buffer_owned(frame.clone(), frame.len() as i64, false).unwrap();
        assert_eq!(owned.frame_len().unwrap(), frame.len() as i64);
        assert_eq!(blosc2_schunk_frame_len(&owned), frame.len() as i64);
        let (owned_frame_len, owned_frame, owned_needs_free) = blosc2_schunk_to_buffer(&owned);
        assert_eq!(owned_frame_len, frame.len() as i64);
        assert!(!owned_needs_free);
        assert!(matches!(owned_frame.unwrap(), Cow::Borrowed(_)));
        let owned_chunk = owned.compressed_chunk_bytes(1).unwrap();
        let owned_chunk_ptr = owned_chunk.as_ptr() as usize;
        assert!(!(frame_start..frame_end).contains(&owned_chunk_ptr));
        assert_eq!(
            owned.decompress_all().unwrap(),
            b"borrowed-alphaborrowed-bravo"
        );
        let (owned_rc, owned_c) =
            blosc2_schunk_from_buffer_owned_c(frame.clone(), frame.len() as i64, false);
        assert_eq!(owned_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            owned_c.unwrap().decompress_all().unwrap(),
            b"borrowed-alphaborrowed-bravo"
        );

        let copied = blosc2_schunk_from_buffer(&frame, frame.len() as i64, true).unwrap();
        let copied_ptr = copied.compressed_chunk_bytes(1).unwrap().as_ptr() as usize;
        assert!(!(frame_start..frame_end).contains(&copied_ptr));
        let copied_estimate = copied.cbytes + copied.nchunks() * std::mem::size_of::<i64>() as i64;
        assert_eq!(copied.frame_len().unwrap(), copied_estimate);
        assert_eq!(blosc2_schunk_frame_len(&copied), copied_estimate);
        assert_eq!(
            blosc2_schunk_frame_get_offsets(&copied),
            (BLOSC2_ERROR_FAILURE, None)
        );
        let (_, copied_frame, copied_needs_free) = blosc2_schunk_to_buffer(&copied);
        assert!(copied_needs_free);
        assert!(matches!(copied_frame.unwrap(), Cow::Owned(_)));
    }

    #[test]
    fn test_compressed_chunk_mutator_c_adapters_preserve_validation_codes() {
        let mut source = Schunk::new(CParams::default(), DParams::default());
        source.append_buffer(b"validation-source").unwrap();
        let mut bad = source.compressed_chunk_bytes(0).unwrap().to_vec();
        bad.truncate(bad.len() - 1);

        let mut appended = Schunk::new(CParams::default(), DParams::default());
        assert_eq!(
            blosc2_schunk_append_chunk(&mut appended, &bad, true),
            i64::from(BLOSC2_ERROR_INVALID_HEADER)
        );

        let mut inserted = Schunk::new(CParams::default(), DParams::default());
        inserted.append_buffer(b"insert-target").unwrap();
        assert_eq!(
            blosc2_schunk_insert_chunk(&mut inserted, 0, &bad, true),
            i64::from(BLOSC2_ERROR_INVALID_HEADER)
        );
        assert_eq!(
            blosc2_schunk_insert_chunk(
                &mut inserted,
                99,
                source.compressed_chunk_bytes(0).unwrap(),
                true
            ),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(
            blosc2_schunk_insert_chunk(&mut inserted, 99, &bad, true),
            i64::from(BLOSC2_ERROR_INVALID_HEADER)
        );
        assert_eq!(inserted.nchunks(), 1);
        assert_eq!(inserted.decompress_all().unwrap(), b"insert-target");

        let mut updated = Schunk::new(CParams::default(), DParams::default());
        updated.append_buffer(b"update-target").unwrap();
        assert_eq!(
            blosc2_schunk_update_chunk(&mut updated, 0, &bad, true),
            i64::from(BLOSC2_ERROR_INVALID_HEADER)
        );
        assert_eq!(
            blosc2_schunk_update_chunk(&mut updated, 99, &bad, true),
            i64::from(BLOSC2_ERROR_INVALID_HEADER)
        );
        assert_eq!(
            blosc2_schunk_update_chunk(
                &mut updated,
                99,
                source.compressed_chunk_bytes(0).unwrap(),
                true
            ),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
    }

    #[test]
    fn test_compressed_chunk_copy_false_slice_adapters_copy_and_owned_paths_transfer() {
        let mut first_source = Schunk::new(CParams::default(), DParams::default());
        first_source.append_buffer(b"owned-append-source").unwrap();
        let mut first_chunk = first_source.compressed_chunk_bytes(0).unwrap().to_vec();
        let first_stored = first_chunk.clone();

        let mut appended = Schunk::new(CParams::default(), DParams::default());
        assert_eq!(
            blosc2_schunk_append_chunk(&mut appended, &first_chunk, false),
            1
        );
        first_chunk[0] ^= 0xff;
        assert_eq!(appended.compressed_chunk_bytes(0).unwrap(), first_stored);
        assert_eq!(appended.decompress_all().unwrap(), b"owned-append-source");
        assert_eq!(
            blosc2_schunk_append_chunk_owned(&mut appended, first_stored),
            2
        );
        assert_eq!(
            appended.decompress_all().unwrap(),
            b"owned-append-sourceowned-append-source"
        );

        let mut second_source = Schunk::new(CParams::default(), DParams::default());
        second_source.append_buffer(b"owned-insert-source").unwrap();
        let mut second_chunk = second_source.compressed_chunk_bytes(0).unwrap().to_vec();
        let second_stored = second_chunk.clone();
        assert_eq!(
            blosc2_schunk_insert_chunk(&mut appended, 0, &second_chunk, false),
            3
        );
        second_chunk[0] ^= 0xff;
        assert_eq!(appended.compressed_chunk_bytes(0).unwrap(), second_stored);
        assert_eq!(
            blosc2_schunk_insert_chunk_owned(&mut appended, 0, second_stored),
            4
        );
        assert_eq!(
            appended.decompress_all().unwrap(),
            b"owned-insert-sourceowned-insert-sourceowned-append-sourceowned-append-source"
        );

        let mut third_source = Schunk::new(CParams::default(), DParams::default());
        third_source.append_buffer(b"owned-update-source").unwrap();
        let mut third_chunk = third_source.compressed_chunk_bytes(0).unwrap().to_vec();
        let third_stored = third_chunk.clone();
        assert_eq!(
            blosc2_schunk_update_chunk(&mut appended, 0, &third_chunk, false),
            4
        );
        third_chunk[0] ^= 0xff;
        assert_eq!(appended.compressed_chunk_bytes(0).unwrap(), third_stored);
        assert_eq!(
            blosc2_schunk_update_chunk_owned(&mut appended, 0, third_stored),
            4
        );
        assert_eq!(
            appended.decompress_all().unwrap(),
            b"owned-update-sourceowned-insert-sourceowned-append-sourceowned-append-source"
        );
    }

    #[test]
    fn test_get_chunk_needs_free_tracks_backing_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("needs-free.b2frame");
        let mut source = Schunk::new(CParams::default(), DParams::default());
        source.append_buffer(b"needs-free").unwrap();
        source.to_file(path.to_str().unwrap()).unwrap();

        let opened = Schunk::open(path.to_str().unwrap()).unwrap();
        let (_, opened_chunk, opened_needs_free) = blosc2_schunk_get_chunk(&opened, 0);
        assert!(opened_needs_free);
        assert!(matches!(opened_chunk.unwrap(), Cow::Owned(_)));

        let frame = source.to_contiguous_frame();
        let owned_frame =
            blosc2_schunk_from_buffer_owned(frame.clone(), frame.len() as i64, false).unwrap();
        let (_, owned_chunk, owned_needs_free) = blosc2_schunk_get_chunk(&owned_frame, 0);
        assert!(!owned_needs_free);
        assert!(matches!(owned_chunk.unwrap(), Cow::Borrowed(_)));

        let mut special = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        special.fill_special(4, BLOSC2_SPECIAL_ZERO, 4).unwrap();
        let (_, special_chunk, special_needs_free) = blosc2_schunk_get_chunk(&special, 0);
        assert!(!special_needs_free);
        assert!(matches!(special_chunk.unwrap(), Cow::Borrowed(_)));

        let mut plain = Schunk::new(CParams::default(), DParams::default());
        plain.append_buffer(b"plain").unwrap();
        let (_, plain_chunk, plain_needs_free) = blosc2_schunk_get_chunk(&plain, 0);
        assert!(!plain_needs_free);
        assert!(matches!(plain_chunk.unwrap(), Cow::Borrowed(_)));
    }

    #[test]
    fn test_c_style_vlblock_insert_update_adapters() {
        let mut schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        let first: [&[u8]; 1] = [b"first-full"];
        assert_eq!(
            blosc2_schunk_append_vlblocks_c(&mut schunk, &first, &[5], 1),
            1
        );
        let inserted: [&[u8]; 2] = [b"inserted-a", b"inserted-b"];
        assert_eq!(
            blosc2_schunk_insert_vlblocks_c(&mut schunk, 0, &inserted, &[10, 10], 2),
            2
        );
        let updated: [&[u8]; 1] = [b"updated"];
        assert_eq!(
            blosc2_schunk_update_vlblocks_c(&mut schunk, 1, &updated, &[7], 1),
            2
        );
        assert_eq!(schunk.decompress_vlblock(0, 0).unwrap(), b"inserted-a");
        assert_eq!(schunk.decompress_vlblock(0, 1).unwrap(), b"inserted-b");
        assert_eq!(schunk.decompress_vlblock(1, 0).unwrap(), b"updated");
        assert_eq!(
            blosc2_schunk_insert_vlblocks_c(&mut schunk, 3, &updated, &[7], 1),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(
            blosc2_schunk_update_vlblocks_c(&mut schunk, 0, &updated, &[99], 1),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
    }
}
