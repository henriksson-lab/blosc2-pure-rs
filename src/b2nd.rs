//! Blosc2 N-dimensional array (b2nd) layer.
//!
//! A [`B2ndArray`] is a multidimensional array of fixed-size items backed by a
//! super-chunk ([`Schunk`]). It is described by three shapes:
//!
//! * `shape` — the logical extent of the array in items per dimension.
//! * `chunkshape` — the per-dimension extent of one compressed chunk. The
//!   array is tiled by chunks; each chunk maps to a [`Schunk`] entry.
//! * `blockshape` — the per-dimension extent of one block inside a chunk,
//!   which is also Blosc's compression unit.
//!
//! The shape/chunkshape/blockshape triple, the dtype string and the dtype
//! format are serialized into the `b2nd` fixed-size metalayer of the
//! super-chunk so that an array can be reconstructed from a frame on disk.

#![allow(
    clippy::manual_contains,
    clippy::needless_range_loop,
    clippy::too_many_arguments,
    clippy::type_complexity
)]

mod build;

use crate::compress::{self, CParams, ChunkBlocks, DParams};
use crate::constants::{
    BLOSC2_ERROR_DATA, BLOSC2_ERROR_FAILURE, BLOSC2_ERROR_FILE_OPEN, BLOSC2_ERROR_FILE_WRITE,
    BLOSC2_ERROR_INVALID_INDEX, BLOSC2_ERROR_INVALID_PARAM, BLOSC2_ERROR_LOCK,
    BLOSC2_ERROR_METALAYER_NOT_FOUND, BLOSC2_ERROR_NULL_POINTER, BLOSC2_ERROR_SUCCESS,
    BLOSC2_ERROR_WRITE_BUFFER, BLOSC2_MAXBLOCKSIZE, BLOSC2_MAX_BUFFERSIZE, BLOSC2_MAX_METALAYERS,
    BLOSC2_SPECIAL_NAN, BLOSC2_SPECIAL_UNINIT, BLOSC2_SPECIAL_ZERO, BLOSC_BITSHUFFLE, BLOSC_BLIZZ,
    BLOSC_CODEC_NDLZ, BLOSC_CODEC_ZFP_FIXED_ACCURACY, BLOSC_CODEC_ZFP_FIXED_PRECISION,
    BLOSC_CODEC_ZFP_FIXED_RATE, BLOSC_SHUFFLE,
};
use crate::error::Error;
use crate::filters::filter_can_be_lossy;
use crate::header::ChunkHeader;
use crate::schunk::{
    blosc2_schunk_to_buffer, ChunkBytes, Compacted, FrameLock, FrameLockGuard, FrameStorage,
    LockableSchunk, Schunk, SchunkBuilder, StdioParams, Storage, DESTINATION_EXISTS,
};
use crate::utils::normalized_path;
use build::{build_array, schunk_for_array, NewFile, Part, StoredChunks};
use rayon::prelude::*;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Bytes of a chunk from which on several threads fill it. For less, waking them takes longer.
const MIN_THREADED_COPY: usize = 256 * 1024;
/// Name of the fixed-size metalayer that carries the b2nd shape descriptor.
pub const B2ND_METALAYER_NAME: &str = "b2nd";
const CHUNK_COUNT_MISMATCH: Error = Error::Frame("B2ND chunk count does not match metadata");
const CHUNK_SIZE_MISMATCH: Error = Error::Frame("B2ND chunk size does not match metadata");
/// Legacy Caterva metalayer name used by older b2nd frames.
const CATERVA_METALAYER_NAME: &str = "caterva";
/// Version of the b2nd metalayer format; must not exceed 127.
pub const B2ND_METALAYER_VERSION: u8 = 0;
/// Maximum number of dimensions supported by a b2nd array.
pub const B2ND_MAX_DIM: usize = 16;
/// Maximum number of user metalayers supported by a b2nd array.
pub const B2ND_MAX_METALAYERS: usize = BLOSC2_MAX_METALAYERS - 1;
/// `dtype_format` value indicating that the dtype string follows the
/// NumPy dtype convention.
pub const DTYPE_NUMPY_FORMAT: i8 = 0;
/// Default B2ND dtype used by C-Blosc2 when no dtype string is supplied.
pub const B2ND_DEFAULT_DTYPE: &str = "|u1";
/// Default B2ND dtype format used by C-Blosc2.
pub const B2ND_DEFAULT_DTYPE_FORMAT: i8 = DTYPE_NUMPY_FORMAT;

/// Lightweight B2ND creation context mirroring the shape of C-Blosc2's
/// `b2nd_context_t`.
#[derive(Clone, Debug)]
pub struct B2ndContext {
    pub meta: B2ndMeta,
    pub cparams: CParams,
    pub dparams: DParams,
    pub metalayers: Vec<(String, Vec<u8>)>,
    pub storage: Option<B2ndStorage>,
}

/// The fields of C's `blosc2_storage` that tell where a new array or super-chunk is stored.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct B2ndStorage {
    /// `true` writes/marks contiguous frames; `false` writes/marks sparse frames.
    pub contiguous: bool,
    /// The new file or directory. Without one it is in memory.
    pub urlpath: Option<PathBuf>,
    /// For the file, `io` in C.
    pub params: StdioParams,
}

impl B2ndStorage {
    /// In-memory storage preference without an attached `urlpath`.
    pub fn in_memory(contiguous: bool) -> Self {
        Self {
            contiguous,
            ..Self::default()
        }
    }

    /// File-backed contiguous frame target.
    pub fn contiguous_urlpath(path: impl Into<PathBuf>) -> Self {
        Self {
            contiguous: true,
            urlpath: Some(path.into()),
            ..Self::default()
        }
    }

    /// File-backed sparse frame target.
    pub fn sparse_urlpath(path: impl Into<PathBuf>) -> Self {
        Self {
            contiguous: false,
            urlpath: Some(path.into()),
            ..Self::default()
        }
    }

    pub(crate) fn storage(&self) -> Storage {
        Storage {
            contiguous: self.contiguous,
            params: self.params,
        }
    }
}

impl LockableSchunk for B2ndArray {
    fn frame_lock(&self) -> Option<&Arc<FrameLock>> {
        self.schunk.frame_lock()
    }

    fn refresh_frame(&mut self) -> Result<bool, Error> {
        self.refresh()
    }
}

impl B2ndContext {
    fn metalayer_refs(&self) -> Vec<(&str, &[u8])> {
        self.metalayers
            .iter()
            .map(|(name, content)| (name.as_str(), content.as_slice()))
            .collect()
    }
}

/// Rust-friendly B2ND context constructor.
pub fn b2nd_create_ctx(
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
    metalayers: Vec<(String, Vec<u8>)>,
) -> Result<B2ndContext, Error> {
    b2nd_create_ctx_impl(
        meta,
        cparams,
        dparams,
        metalayers,
        Some(B2ndStorage::default()),
    )
}

/// Rust-friendly B2ND context constructor with explicit storage behavior.
pub fn b2nd_create_ctx_with_storage(
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
    metalayers: Vec<(String, Vec<u8>)>,
    storage: B2ndStorage,
) -> Result<B2ndContext, Error> {
    b2nd_create_ctx_impl(meta, cparams, dparams, metalayers, Some(storage))
}

fn b2nd_create_ctx_impl(
    meta: B2ndMeta,
    mut cparams: CParams,
    dparams: DParams,
    metalayers: Vec<(String, Vec<u8>)>,
    storage: Option<B2ndStorage>,
) -> Result<B2ndContext, Error> {
    meta.validate()?;
    let typesize = b2nd_cparams_typesize(&cparams)?;
    b2nd_validate_ctx_plugin_codecs(&cparams)?;
    cparams.blocksize = b2nd_c_context_blocksize(&meta.blockshape, typesize)?;
    b2nd_validate_ctx_metalayers(&metalayers)?;
    Ok(B2ndContext {
        meta,
        cparams,
        dparams,
        metalayers,
        storage,
    })
}

fn b2nd_create_ctx_impl_c(
    mut meta: B2ndMeta,
    mut cparams: CParams,
    dparams: DParams,
    metalayers: Vec<(String, Vec<u8>)>,
    storage: B2ndStorage,
) -> Result<B2ndContext, Error> {
    let typesize = b2nd_cparams_typesize(&cparams)?;
    b2nd_validate_ctx_metalayers(&metalayers)?;
    b2nd_validate_ctx_shapes(&meta)?;
    b2nd_validate_ctx_plugin_codecs(&cparams)?;
    if meta.dtype.is_empty() {
        meta.dtype = format!("|S{typesize}");
    }
    cparams.blocksize = b2nd_c_context_blocksize(&meta.blockshape, typesize)?;
    Ok(B2ndContext {
        meta,
        cparams,
        dparams,
        metalayers,
        storage: Some(storage),
    })
}

fn b2nd_create_ctx_parts_impl_c(
    shape: Vec<i64>,
    chunkshape: Vec<i32>,
    blockshape: Vec<i32>,
    dtype: Option<&str>,
    dtype_format: i8,
    mut cparams: CParams,
    dparams: DParams,
    metalayers: Vec<(String, Vec<u8>)>,
    storage: B2ndStorage,
) -> Result<B2ndContext, Error> {
    let typesize = b2nd_cparams_typesize(&cparams)?;
    b2nd_validate_ctx_metalayers(&metalayers)?;
    b2nd_validate_ctx_plugin_codecs(&cparams)?;
    let meta = B2ndMeta {
        shape,
        chunkshape,
        blockshape,
        dtype: dtype
            .map(str::to_string)
            .unwrap_or_else(|| format!("|S{typesize}")),
        dtype_format,
    };
    b2nd_validate_ctx_shapes(&meta)?;
    cparams.blocksize = b2nd_c_context_blocksize(&meta.blockshape, typesize)?;
    Ok(B2ndContext {
        meta,
        cparams,
        dparams,
        metalayers,
        storage: Some(storage),
    })
}

fn b2nd_validate_ctx_metalayers(metalayers: &[(String, Vec<u8>)]) -> Result<(), Error> {
    if metalayers.len() > B2ND_MAX_METALAYERS {
        return Err(Error::Invalid("Too many B2ND context metalayers"));
    }
    Ok(())
}

/// The checks of C for a context. A dimension without chunks is allowed here even if
/// there are items, as a slice taken with the context has a shape of its own.
fn b2nd_validate_ctx_shapes(meta: &B2ndMeta) -> Result<(), Error> {
    let ndim = meta.shape.len();
    if ndim > B2ND_MAX_DIM {
        return Err(Error::Invalid("Invalid B2ND ndim"));
    }
    if meta.chunkshape.len() != ndim || meta.blockshape.len() != ndim {
        return Err(Error::Invalid("B2ND shape ranks differ"));
    }
    if meta.shape.iter().any(|&dim| dim < 0) {
        return Err(Error::Invalid("Invalid B2ND shape"));
    }
    for (&chunk, &block) in meta.chunkshape.iter().zip(&meta.blockshape) {
        if chunk < 0 || block < 0 || (block == 0 && chunk != 0) {
            return Err(Error::Invalid("Invalid B2ND chunk or block shape"));
        }
    }
    Ok(())
}

fn b2nd_c_context_blocksize(blockshape: &[i32], typesize: usize) -> Result<i32, Error> {
    let typesize = i32::try_from(typesize).map_err(|_| Error::Invalid("B2ND block too large"))?;
    let block_nitems = blockshape.iter().try_fold(1i32, |acc, &dim| {
        acc.checked_mul(dim)
            .ok_or(Error::Invalid("B2ND block too large"))
    })?;
    block_nitems
        .checked_mul(typesize)
        .filter(|&nbytes| nbytes <= BLOSC2_MAXBLOCKSIZE as i32)
        .ok_or(Error::Invalid("B2ND block too large"))
}

fn b2nd_validate_ctx_plugin_codecs(cparams: &CParams) -> Result<(), Error> {
    if matches!(
        cparams.compcode,
        BLOSC_CODEC_ZFP_FIXED_ACCURACY
            | BLOSC_CODEC_ZFP_FIXED_PRECISION
            | BLOSC_CODEC_ZFP_FIXED_RATE
    ) && cparams
        .filters
        .iter()
        .any(|&filter| matches!(filter, BLOSC_SHUFFLE | BLOSC_BITSHUFFLE))
    {
        return Err(Error::Invalid(
            "ZFP cannot be run in presence of SHUFFLE / BITSHUFFLE",
        ));
    }
    Ok(())
}

fn b2nd_validate_cparams_for_array(cparams: &CParams) -> Result<(), Error> {
    b2nd_validate_ctx_plugin_codecs(cparams)
}

/// C-style status adapter for [`b2nd_create_ctx`].
pub fn b2nd_create_ctx_c(
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
    metalayers: Vec<(String, Vec<u8>)>,
) -> (i32, Option<B2ndContext>) {
    match b2nd_create_ctx_impl_c(meta, cparams, dparams, metalayers, B2ndStorage::default()) {
        Ok(ctx) => (BLOSC2_ERROR_SUCCESS, Some(ctx)),
        Err(err) => (b2nd_array_error_code(err), None),
    }
}

/// C-style status adapter for [`b2nd_create_ctx_with_storage`].
pub fn b2nd_create_ctx_with_storage_c(
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
    metalayers: Vec<(String, Vec<u8>)>,
    storage: B2ndStorage,
) -> (i32, Option<B2ndContext>) {
    match b2nd_create_ctx_impl_c(meta, cparams, dparams, metalayers, storage) {
        Ok(ctx) => (BLOSC2_ERROR_SUCCESS, Some(ctx)),
        Err(err) => (b2nd_array_error_code(err), None),
    }
}

/// C-style context constructor from shape parts.
///
/// When `dtype` is `None`, this mirrors C-Blosc2 context creation by using
/// the byte-string default dtype `"|S{typesize}"`.
pub fn b2nd_create_ctx_parts_c(
    shape: Vec<i64>,
    chunkshape: Vec<i32>,
    blockshape: Vec<i32>,
    dtype: Option<&str>,
    dtype_format: i8,
    cparams: CParams,
    dparams: DParams,
    metalayers: Vec<(String, Vec<u8>)>,
) -> (i32, Option<B2ndContext>) {
    match b2nd_create_ctx_parts_impl_c(
        shape,
        chunkshape,
        blockshape,
        dtype,
        dtype_format,
        cparams,
        dparams,
        metalayers,
        B2ndStorage::default(),
    ) {
        Ok(ctx) => (BLOSC2_ERROR_SUCCESS, Some(ctx)),
        Err(err) => (b2nd_array_error_code(err), None),
    }
}

/// C-style context constructor from shape parts with explicit storage behavior.
pub fn b2nd_create_ctx_parts_with_storage_c(
    shape: Vec<i64>,
    chunkshape: Vec<i32>,
    blockshape: Vec<i32>,
    dtype: Option<&str>,
    dtype_format: i8,
    cparams: CParams,
    dparams: DParams,
    metalayers: Vec<(String, Vec<u8>)>,
    storage: B2ndStorage,
) -> (i32, Option<B2ndContext>) {
    match b2nd_create_ctx_parts_impl_c(
        shape,
        chunkshape,
        blockshape,
        dtype,
        dtype_format,
        cparams,
        dparams,
        metalayers,
        storage,
    ) {
        Ok(ctx) => (BLOSC2_ERROR_SUCCESS, Some(ctx)),
        Err(err) => (b2nd_array_error_code(err), None),
    }
}

/// C-style B2ND context destructor.
pub fn b2nd_free_ctx_c(_ctx: Option<B2ndContext>) -> i32 {
    BLOSC2_ERROR_SUCCESS
}

/// C-name alias for [`B2ndMeta::serialize`].
pub fn b2nd_serialize_meta(meta: &B2ndMeta) -> Result<Vec<u8>, Error> {
    meta.serialize()
}

/// C-style metadata serializer for [`B2ndMeta::serialize`].
pub fn b2nd_serialize_meta_c(meta: &B2ndMeta, dest: &mut [u8]) -> i32 {
    if meta.dtype_format < 0 {
        return BLOSC2_ERROR_FAILURE;
    }
    match meta.serialize() {
        Ok(encoded) => {
            if dest.len() < encoded.len() {
                return BLOSC2_ERROR_WRITE_BUFFER;
            }
            dest[..encoded.len()].copy_from_slice(&encoded);
            i32::try_from(encoded.len()).unwrap_or(BLOSC2_ERROR_INVALID_PARAM)
        }
        Err(_) => BLOSC2_ERROR_INVALID_PARAM,
    }
}

/// C-name alias for [`B2ndMeta::deserialize`].
pub fn b2nd_deserialize_meta(data: &[u8]) -> Result<B2ndMeta, Error> {
    B2ndMeta::deserialize(data)
}

/// C-style metadata deserializer for [`B2ndMeta::deserialize`]. This also is C's
/// `b2nd_deserialize_meta_inline`, which only exists for plugins that do not link the library.
pub fn b2nd_deserialize_meta_c(data: &[u8]) -> (i32, Option<B2ndMeta>) {
    match B2ndMeta::deserialize_c(data) {
        Ok(decoded) => match i32::try_from(decoded.consumed) {
            Ok(consumed) => (consumed, Some(decoded.meta)),
            Err(_) => (BLOSC2_ERROR_INVALID_PARAM, None),
        },
        Err(_) => (BLOSC2_ERROR_FAILURE, None),
    }
}

/// C-name-style metadata serializer from parts.
///
/// C `b2nd_serialize_meta` uses `"|u1"` when `dtype == NULL`; this differs
/// from context creation, where a missing dtype defaults to `"|S{typesize}"`.
pub fn b2nd_serialize_meta_parts(
    shape: Vec<i64>,
    chunkshape: Vec<i32>,
    blockshape: Vec<i32>,
    dtype: Option<&str>,
    dtype_format: i8,
) -> Result<Vec<u8>, Error> {
    B2ndMeta::new(
        shape,
        chunkshape,
        blockshape,
        dtype.unwrap_or("|u1"),
        dtype_format,
    )?
    .serialize()
}

fn b2nd_serialize_meta_parts_raw_c(
    shape: Vec<i64>,
    chunkshape: Vec<i32>,
    blockshape: Vec<i32>,
    dtype: &str,
    dtype_format: i8,
) -> Result<Vec<u8>, Error> {
    let dtype = dtype.as_bytes();
    if dtype.len() > i32::MAX as usize {
        return Err(Error::Invalid("B2ND dtype too large"));
    }
    let ndim = shape.len();
    if chunkshape.len() < ndim || blockshape.len() < ndim {
        return Err(Error::Invalid("B2ND shape ranks differ"));
    }
    let mut out = Vec::with_capacity(3 + 3 * (3 + ndim * 9) + 6 + dtype.len());
    out.push(0x90 + 7);
    out.push(B2ND_METALAYER_VERSION);
    out.push(ndim as u8);

    write_array_header(&mut out, ndim)?;
    for dim in shape {
        out.push(0xd3);
        out.extend_from_slice(&dim.to_be_bytes());
    }

    write_array_header(&mut out, ndim)?;
    for dim in chunkshape.into_iter().take(ndim) {
        out.push(0xd2);
        out.extend_from_slice(&dim.to_be_bytes());
    }

    write_array_header(&mut out, ndim)?;
    for dim in blockshape.into_iter().take(ndim) {
        out.push(0xd2);
        out.extend_from_slice(&dim.to_be_bytes());
    }

    out.push(dtype_format as u8);
    out.push(0xdb);
    out.extend_from_slice(&(dtype.len() as i32).to_be_bytes());
    out.extend_from_slice(dtype);
    Ok(out)
}

/// C-style metadata serializer from parts.
pub fn b2nd_serialize_meta_parts_c(
    shape: Vec<i64>,
    chunkshape: Vec<i32>,
    blockshape: Vec<i32>,
    dtype: Option<&str>,
    dtype_format: i8,
    dest: &mut [u8],
) -> i32 {
    if dtype_format < 0 {
        return BLOSC2_ERROR_FAILURE;
    }
    match b2nd_serialize_meta_parts_raw_c(
        shape,
        chunkshape,
        blockshape,
        dtype.unwrap_or(B2ND_DEFAULT_DTYPE),
        dtype_format,
    ) {
        Ok(encoded) => {
            if dest.len() < encoded.len() {
                return BLOSC2_ERROR_WRITE_BUFFER;
            }
            dest[..encoded.len()].copy_from_slice(&encoded);
            i32::try_from(encoded.len()).unwrap_or(BLOSC2_ERROR_INVALID_PARAM)
        }
        Err(Error::Invalid("B2ND dtype too large")) => BLOSC2_ERROR_FAILURE,
        Err(_) => BLOSC2_ERROR_INVALID_PARAM,
    }
}

/// C-name alias for [`B2ndArray::uninit`].
pub fn b2nd_uninit(meta: B2ndMeta, cparams: CParams, dparams: DParams) -> Result<B2ndArray, Error> {
    B2ndArray::uninit(meta, cparams, dparams)
}

/// C-style status adapter for [`B2ndArray::uninit`].
pub fn b2nd_uninit_c(
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
) -> (i32, Option<B2ndArray>) {
    b2nd_array_result_to_c(B2ndArray::uninit(meta, cparams, dparams))
}

/// C-style context adapter for [`B2ndArray::uninit`].
pub fn b2nd_uninit_ctx_c(ctx: &B2ndContext) -> (i32, Option<B2ndArray>) {
    let metalayers = ctx.metalayer_refs();
    b2nd_ctx_array_result_to_c(
        ctx,
        B2ndArray::uninit_with_metalayers(
            ctx.meta.clone(),
            ctx.cparams.clone(),
            ctx.dparams.clone(),
            &metalayers,
        ),
    )
}

/// C-name alias for [`B2ndArray::empty`].
pub fn b2nd_empty(meta: B2ndMeta, cparams: CParams, dparams: DParams) -> Result<B2ndArray, Error> {
    B2ndArray::empty(meta, cparams, dparams)
}

/// C-style status adapter for [`B2ndArray::empty`].
pub fn b2nd_empty_c(
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
) -> (i32, Option<B2ndArray>) {
    b2nd_array_result_to_c(B2ndArray::empty(meta, cparams, dparams))
}

/// C-style context adapter for [`B2ndArray::empty`].
pub fn b2nd_empty_ctx_c(ctx: &B2ndContext) -> (i32, Option<B2ndArray>) {
    let metalayers = ctx.metalayer_refs();
    b2nd_ctx_array_result_to_c(
        ctx,
        B2ndArray::empty_with_metalayers(
            ctx.meta.clone(),
            ctx.cparams.clone(),
            ctx.dparams.clone(),
            &metalayers,
        ),
    )
}

/// C-name alias for [`B2ndArray::zeros`].
pub fn b2nd_zeros(meta: B2ndMeta, cparams: CParams, dparams: DParams) -> Result<B2ndArray, Error> {
    B2ndArray::zeros(meta, cparams, dparams)
}

/// C-style status adapter for [`B2ndArray::zeros`].
pub fn b2nd_zeros_c(
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
) -> (i32, Option<B2ndArray>) {
    b2nd_array_result_to_c(B2ndArray::zeros(meta, cparams, dparams))
}

/// C-style context adapter for [`B2ndArray::zeros`].
pub fn b2nd_zeros_ctx_c(ctx: &B2ndContext) -> (i32, Option<B2ndArray>) {
    let metalayers = ctx.metalayer_refs();
    b2nd_ctx_array_result_to_c(
        ctx,
        B2ndArray::zeros_with_metalayers(
            ctx.meta.clone(),
            ctx.cparams.clone(),
            ctx.dparams.clone(),
            &metalayers,
        ),
    )
}

/// C-name alias for [`B2ndArray::nans`].
pub fn b2nd_nans(meta: B2ndMeta, cparams: CParams, dparams: DParams) -> Result<B2ndArray, Error> {
    B2ndArray::nans(meta, cparams, dparams)
}

/// C-style status adapter for [`B2ndArray::nans`].
pub fn b2nd_nans_c(meta: B2ndMeta, cparams: CParams, dparams: DParams) -> (i32, Option<B2ndArray>) {
    if let Err(err) = b2nd_special_size_preflight(&meta, &cparams) {
        return (b2nd_array_error_code(err), None);
    }
    let valid_nan_typesize = matches!(cparams.typesize, 4 | 8);
    let array = match B2ndArray::nans_unchecked_with_metalayers(meta, cparams, dparams, &[]) {
        Ok(array) => array,
        Err(err) => return (b2nd_array_error_code(err), None),
    };
    if !valid_nan_typesize {
        return (BLOSC2_ERROR_DATA, Some(array));
    }
    (BLOSC2_ERROR_SUCCESS, Some(array))
}

/// C-style context adapter for [`B2ndArray::nans`].
pub fn b2nd_nans_ctx_c(ctx: &B2ndContext) -> (i32, Option<B2ndArray>) {
    if let Err(err) = b2nd_special_size_preflight(&ctx.meta, &ctx.cparams) {
        return (b2nd_array_error_code(err), None);
    }
    let valid_nan_typesize = matches!(ctx.cparams.typesize, 4 | 8);
    let metalayers = ctx.metalayer_refs();
    let array = match B2ndArray::nans_unchecked_with_metalayers(
        ctx.meta.clone(),
        ctx.cparams.clone(),
        ctx.dparams.clone(),
        &metalayers,
    ) {
        Ok(array) => array,
        Err(err) => return (b2nd_array_error_code(err), None),
    };
    let array = match finish_ctx_array_storage(ctx, array) {
        Ok(array) => array,
        Err(err) => return (b2nd_array_error_code(err), None),
    };
    if !valid_nan_typesize {
        return (BLOSC2_ERROR_DATA, Some(array));
    }
    (BLOSC2_ERROR_SUCCESS, Some(array))
}

/// C-name alias for [`B2ndArray::full`].
pub fn b2nd_full(
    meta: B2ndMeta,
    value: &[u8],
    cparams: CParams,
    dparams: DParams,
) -> Result<B2ndArray, Error> {
    B2ndArray::full(meta, value, cparams, dparams)
}

/// C-style status adapter for [`B2ndArray::full`].
pub fn b2nd_full_c(
    meta: B2ndMeta,
    value: &[u8],
    value_size: i64,
    cparams: CParams,
    dparams: DParams,
) -> (i32, Option<B2ndArray>) {
    let value = match b2nd_checked_item_prefix(value, value_size, cparams.typesize) {
        Ok(value) => value,
        Err(code) => return (code, None),
    };
    b2nd_array_result_to_c(B2ndArray::full(meta, value, cparams, dparams))
}

/// C-style context adapter for [`B2ndArray::full`].
pub fn b2nd_full_ctx_c(
    ctx: &B2ndContext,
    value: &[u8],
    value_size: i64,
) -> (i32, Option<B2ndArray>) {
    let value = match b2nd_checked_item_prefix(value, value_size, ctx.cparams.typesize) {
        Ok(value) => value,
        Err(code) => return (code, None),
    };
    let metalayers = ctx.metalayer_refs();
    b2nd_ctx_array_result_to_c(
        ctx,
        B2ndArray::full_with_metalayers(
            ctx.meta.clone(),
            value,
            ctx.cparams.clone(),
            ctx.dparams.clone(),
            &metalayers,
        ),
    )
}

/// C-name alias for [`B2ndArray::from_dense_buffer`].
pub fn b2nd_from_cbuffer(
    meta: B2ndMeta,
    data: &[u8],
    cparams: CParams,
    dparams: DParams,
) -> Result<B2ndArray, Error> {
    B2ndArray::from_dense_buffer(meta, data, cparams, dparams)
}

/// C-style status adapter for [`B2ndArray::from_dense_buffer`].
pub fn b2nd_from_cbuffer_c(
    meta: B2ndMeta,
    data: &[u8],
    buffersize: i64,
    cparams: CParams,
    dparams: DParams,
) -> (i32, Option<B2ndArray>) {
    match B2ndArray::empty(meta, cparams, dparams) {
        Ok(array) => b2nd_fill_created_array_from_cbuffer_c(array, data, buffersize),
        Err(err) => (b2nd_array_error_code(err), None),
    }
}

/// C-style context adapter for [`B2ndArray::from_dense_buffer`].
pub fn b2nd_from_cbuffer_ctx_c(
    ctx: &B2ndContext,
    data: &[u8],
    buffersize: i64,
) -> (i32, Option<B2ndArray>) {
    let metalayers = ctx.metalayer_refs();
    let array = match B2ndArray::empty_with_metalayers(
        ctx.meta.clone(),
        ctx.cparams.clone(),
        ctx.dparams.clone(),
        &metalayers,
    ) {
        Ok(array) => array,
        Err(err) => return (b2nd_array_error_code(err), None),
    };
    let has_file = ctx.storage.as_ref().is_some_and(|s| s.urlpath.is_some());
    let required = array.preflight_dense_cbuffer_len().ok();
    let given = usize::try_from(buffersize)
        .ok()
        .and_then(|len| data.get(..len));
    let data_for_file =
        given.filter(|data| required.is_some_and(|len| 0 < len && len <= data.len()));
    if let Some(data) = data_for_file.filter(|_| has_file) {
        return b2nd_ctx_build_to_c(ctx, |file| {
            let (cparams, dparams) = (ctx.cparams.clone(), ctx.dparams.clone());
            B2ndArray::from_cbuffer_in(ctx.meta.clone(), data, cparams, dparams, &metalayers, file)
        });
    }
    match b2nd_fill_created_array_from_cbuffer_c(array, data, buffersize) {
        (BLOSC2_ERROR_SUCCESS, Some(array)) => b2nd_ctx_array_result_to_c(ctx, Ok(array)),
        result => result,
    }
}

fn b2nd_fill_created_array_from_cbuffer_c(
    mut array: B2ndArray,
    data: &[u8],
    buffersize: i64,
) -> (i32, Option<B2ndArray>) {
    let buffersize = match usize::try_from(buffersize) {
        Ok(buffersize) => buffersize,
        Err(_) => return (BLOSC2_ERROR_INVALID_PARAM, Some(array)),
    };
    let required = match array.preflight_dense_cbuffer_len() {
        Ok(required) => required,
        Err(err) => return (b2nd_array_error_code(err), Some(array)),
    };
    if buffersize < required {
        return (BLOSC2_ERROR_INVALID_PARAM, Some(array));
    }
    let data = match data.get(..buffersize) {
        Some(data) => data,
        None => return (BLOSC2_ERROR_INVALID_PARAM, Some(array)),
    };
    if array.meta.nitems().unwrap_or(usize::MAX) == 0 {
        return (BLOSC2_ERROR_SUCCESS, Some(array));
    }
    let ndim = array.meta.ndim();
    let start = vec![0i64; ndim];
    let stop = array.meta.shape.clone();
    let buffershape = array.meta.shape.clone();
    match array.set_slice_from_dense_buffer(&start, &stop, &buffershape, data) {
        Ok(()) => (BLOSC2_ERROR_SUCCESS, Some(array)),
        Err(err) => (b2nd_selection_error_code(err), Some(array)),
    }
}

/// C-name alias for [`B2ndArray::from_schunk`].
pub fn b2nd_from_schunk(schunk: Schunk) -> Result<B2ndArray, Error> {
    B2ndArray::from_schunk(schunk)
}

/// C-style status adapter for [`B2ndArray::from_schunk`].
pub fn b2nd_from_schunk_c(schunk: Schunk) -> (i32, Option<B2ndArray>) {
    if let Err(err) = meta_of_schunk(&schunk) {
        let code = match err {
            // As C says for metadata that it cannot read.
            Error::Frame(_) => BLOSC2_ERROR_FAILURE,
            err => b2nd_array_error_code(err),
        };
        return (code, None);
    }
    b2nd_array_result_to_c(B2ndArray::from_schunk(schunk))
}

/// C-name alias for [`B2ndArray::from_contiguous_frame`].
pub fn b2nd_from_cframe(frame: &[u8], copy: bool) -> Result<B2ndArray, Error> {
    if !copy {
        return Err(Error::Invalid("copy=false requires owned frame buffer"));
    }
    B2ndArray::from_contiguous_frame(frame)
}

/// C-style status adapter for [`B2ndArray::from_contiguous_frame`].
pub fn b2nd_from_cframe_c(frame: &[u8], cframe_len: i64, copy: bool) -> (i32, Option<B2ndArray>) {
    let frame = match b2nd_checked_cbuffer_prefix(frame, cframe_len) {
        Ok(frame) => frame,
        Err(_) => return (BLOSC2_ERROR_FAILURE, None),
    };
    if !copy {
        return (BLOSC2_ERROR_INVALID_PARAM, None);
    }
    match Schunk::from_contiguous_frame(frame) {
        Ok(schunk) => b2nd_from_schunk_c(schunk),
        Err(_) => (BLOSC2_ERROR_FAILURE, None),
    }
}

/// C-style form of [`B2ndArray::flush`].
pub fn b2nd_flush(array: &B2ndArray) -> i32 {
    crate::schunk::blosc2_schunk_flush(&array.schunk)
}

/// C-style form of [`B2ndArray::refresh`]. Returns 1 if there was anything, 0 if not, or an
/// error.
pub fn b2nd_refresh(array: &mut B2ndArray) -> i32 {
    match array.refresh() {
        Ok(is_changed) => i32::from(is_changed),
        Err(err) => b2nd_array_error_code(err),
    }
}

/// C-name alias for [`B2ndArray::to_contiguous_frame`].
pub fn b2nd_to_cframe(array: &B2ndArray) -> Result<Vec<u8>, Error> {
    array.to_contiguous_frame()
}

/// C-style frame writer for [`B2ndArray::to_contiguous_frame`].
///
/// The returned `needs_free` flag mirrors `blosc2_schunk_to_buffer`, including
/// `false` for a borrowed in-memory contiguous frame. This Rust adapter still
/// returns a `Vec<u8>` so callers cannot observe a dangling borrowed pointer.
pub fn b2nd_to_cframe_c(array: &B2ndArray) -> (i32, Option<Vec<u8>>, i64, bool) {
    let (len, frame, needs_free) = blosc2_schunk_to_buffer(&array.schunk);
    if len < 0 {
        return (len as i32, None, 0, false);
    }
    let Some(frame) = frame else {
        return (BLOSC2_ERROR_INVALID_PARAM, None, 0, false);
    };
    (
        BLOSC2_ERROR_SUCCESS,
        Some(frame.into_owned()),
        len,
        needs_free,
    )
}

/// Rust ownership drops arrays automatically; this consumes the value for C API parity.
pub fn b2nd_free_c(_array: B2ndArray) -> i32 {
    BLOSC2_ERROR_SUCCESS
}

/// Nullable lifecycle adapter for C API parity.
pub fn b2nd_free_option_c(array: Option<B2ndArray>) -> i32 {
    if array.is_none() {
        return BLOSC2_ERROR_NULL_POINTER;
    }
    BLOSC2_ERROR_SUCCESS
}

/// C-name alias for [`B2ndArray::open`].
pub fn b2nd_open(path: impl AsRef<Path>) -> Result<B2ndArray, Error> {
    B2ndArray::open(path)
}

/// C-style status adapter for [`B2ndArray::open`].
pub fn b2nd_open_c(path: impl AsRef<Path>) -> (i32, Option<B2ndArray>) {
    b2nd_open_offset_c(path, 0)
}

/// C-name alias for [`B2ndArray::open_frame_at`].
pub fn b2nd_open_offset(path: impl AsRef<Path>, offset: i64) -> Result<B2ndArray, Error> {
    if offset < 0 {
        return Err(Error::Invalid("Invalid frame offset"));
    }
    B2ndArray::open_frame_at(path, offset as u64)
}

/// C-style status adapter for [`B2ndArray::open_frame_at`].
pub fn b2nd_open_offset_c(path: impl AsRef<Path>, offset: i64) -> (i32, Option<B2ndArray>) {
    let offset = match u64::try_from(offset) {
        Ok(offset) => offset,
        Err(_) => return (BLOSC2_ERROR_FAILURE, None),
    };
    // C has this code for everything that is wrong with the frame.
    match Schunk::open_frame_at(path, offset) {
        Ok(schunk) => b2nd_from_schunk_c(schunk),
        Err(Error::Lock(_)) => (BLOSC2_ERROR_LOCK, None),
        Err(_) => (BLOSC2_ERROR_FAILURE, None),
    }
}

/// C-name alias for [`B2ndArray::save`].
pub fn b2nd_save(array: &B2ndArray, path: impl AsRef<Path>) -> i32 {
    array
        .save(path)
        .map(|()| BLOSC2_ERROR_SUCCESS)
        .unwrap_or_else(b2nd_file_write_error_code)
}

/// C-name alias for [`B2ndArray::save_append`].
pub fn b2nd_save_append(array: &B2ndArray, path: impl AsRef<Path>) -> i64 {
    match array.save_append(path) {
        Ok(offset) => i64::try_from(offset).unwrap_or(i64::from(BLOSC2_ERROR_FILE_WRITE)),
        Err(err) => i64::from(b2nd_file_write_error_code(err)),
    }
}

fn b2nd_file_write_error_code(err: Error) -> i32 {
    if let Error::Lock(_) = err {
        return BLOSC2_ERROR_LOCK;
    }
    match std::io::Error::from(err).kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied => {
            BLOSC2_ERROR_FILE_OPEN
        }
        _ => BLOSC2_ERROR_FILE_WRITE,
    }
}

/// C-name alias for [`B2ndArray::to_dense_buffer`].
pub fn b2nd_to_cbuffer_vec(array: &B2ndArray) -> Result<Vec<u8>, Error> {
    array.to_dense_buffer()
}

/// C-style dense buffer writer for [`B2ndArray::to_dense_buffer`].
///
/// If a chunk cannot be read, `dest` may already be partly written, as in C.
pub fn b2nd_to_cbuffer(array: &B2ndArray, dest: &mut [u8]) -> i32 {
    let present = match array.present() {
        Ok(present) => present,
        Err(err) => return b2nd_selection_error_code(err),
    };
    let array = present.get();
    let required = match array.preflight_dense_cbuffer_len() {
        Ok(required) => required,
        Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
    };
    if required == 0 {
        return BLOSC2_ERROR_SUCCESS;
    }
    if dest.len() < required {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    match array.read_dense_into(&mut dest[..required]) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(_) => BLOSC2_ERROR_INVALID_PARAM,
    }
}

/// C-style dense buffer writer with an explicit destination size.
///
/// If a chunk cannot be read, `dest` may already be partly written, as in C.
pub fn b2nd_to_cbuffer_c(array: &B2ndArray, dest: &mut [u8], buffersize: i64) -> i32 {
    let present = match array.present() {
        Ok(present) => present,
        Err(err) => return b2nd_selection_error_code(err),
    };
    let array = present.get();
    let buffersize = match b2nd_checked_dest_len(dest.len(), buffersize) {
        Ok(buffersize) => buffersize,
        Err(code) => return code,
    };
    let required = match array.preflight_dense_cbuffer_len() {
        Ok(required) => required,
        Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
    };
    if required == 0 {
        return BLOSC2_ERROR_SUCCESS;
    }
    if buffersize < required {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    match array.read_dense_into(&mut dest[..required]) {
        Ok(()) => {
            dest[required..buffersize].fill(0);
            BLOSC2_ERROR_SUCCESS
        }
        Err(_) => BLOSC2_ERROR_INVALID_PARAM,
    }
}

/// C-name alias for [`B2ndArray::format_meta`].
pub fn b2nd_print_meta(array: &B2ndArray) -> String {
    array.format_meta()
}

struct B2ndPrintableMeta {
    meta: B2ndMeta,
    dtype_present: bool,
}

fn b2nd_meta_from_print_metalayer(array: &B2ndArray) -> Result<B2ndPrintableMeta, i32> {
    let typesize =
        b2nd_cparams_typesize(&array.schunk.cparams).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    if let Some(content) = array.schunk.metalayer(B2ND_METALAYER_NAME) {
        return B2ndMeta::deserialize_legacy_optional_dtype_with_info(content, typesize)
            .map(|decoded| B2ndPrintableMeta {
                meta: decoded.meta,
                dtype_present: decoded.dtype_present,
            })
            .map_err(|_| BLOSC2_ERROR_INVALID_PARAM);
    }
    if let Some(content) = array.schunk.metalayer(CATERVA_METALAYER_NAME) {
        return B2ndMeta::deserialize_caterva_with_info(content, typesize)
            .map(|decoded| B2ndPrintableMeta {
                meta: decoded.meta,
                dtype_present: decoded.dtype_present,
            })
            .map_err(|_| BLOSC2_ERROR_INVALID_PARAM);
    }
    Err(BLOSC2_ERROR_METALAYER_NOT_FOUND)
}

fn b2nd_format_meta_c(printable: &B2ndPrintableMeta) -> String {
    let meta = &printable.meta;
    let shape = b2nd_format_i64_dims_c(&meta.shape);
    let chunkshape = b2nd_format_i32_dims_c(&meta.chunkshape);
    let blockshape = b2nd_format_i32_dims_c(&meta.blockshape);
    let mut out = format!(
        "b2nd metalayer parameters:\n Ndim:       {}\n shape:      {}\n chunkshape: {}\n",
        meta.ndim(),
        shape,
        chunkshape
    );
    if printable.dtype_present {
        out.push_str(&format!(" dtype: {}\n", meta.dtype));
    }
    out.push_str(&format!(" blockshape: {}\n", blockshape));
    out
}

fn b2nd_format_i64_dims_c(dims: &[i64]) -> String {
    if dims.is_empty() {
        return "1".to_string();
    }
    dims.iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

fn b2nd_format_i32_dims_c(dims: &[i32]) -> String {
    if dims.is_empty() {
        return "1".to_string();
    }
    dims.iter()
        .map(i32::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

/// C-style status adapter for printing B2ND metadata.
pub fn b2nd_print_meta_c(array: &B2ndArray) -> i32 {
    match b2nd_meta_from_print_metalayer(array) {
        Ok(meta) => {
            // C ignores what printf returns; `print!` would panic if stdout is closed.
            let _ = std::io::stdout().write_all(b2nd_format_meta_c(&meta).as_bytes());
            BLOSC2_ERROR_SUCCESS
        }
        Err(code) => code,
    }
}

/// C-style metadata formatter with an explicit destination size.
pub fn b2nd_print_meta_to_buffer_c(array: &B2ndArray, dest: &mut [u8], buffersize: i64) -> i32 {
    let buffersize = match b2nd_checked_dest_len(dest.len(), buffersize) {
        Ok(buffersize) => buffersize,
        Err(code) => return code,
    };
    let meta = match b2nd_meta_from_print_metalayer(array) {
        Ok(meta) => meta,
        Err(code) => return code,
    };
    let formatted = b2nd_format_meta_c(&meta);
    let bytes = formatted.as_bytes();
    if buffersize < bytes.len() {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    dest[..bytes.len()].copy_from_slice(bytes);
    i32::try_from(bytes.len()).unwrap_or(BLOSC2_ERROR_INVALID_PARAM)
}

/// C-name alias for [`B2ndArray::expand_dims_view`].
pub fn b2nd_expand_dims(array: &B2ndArray, axes: &[bool]) -> Result<B2ndArray, Error> {
    b2nd_expand_dims_view_c(array, axes)
}

/// C-style status adapter for [`B2ndArray::expand_dims_view`].
pub fn b2nd_expand_dims_c(array: &B2ndArray, axes: &[bool]) -> (i32, Option<B2ndArray>) {
    b2nd_array_result_to_c(b2nd_expand_dims_view_c(array, axes))
}

/// C-style status adapter for [`B2ndArray::expand_dims_view`] with explicit final ndim.
pub fn b2nd_expand_dims_final_c(
    array: &B2ndArray,
    axes: &[bool],
    final_dims: i32,
) -> (i32, Option<B2ndArray>) {
    let final_dims = match usize::try_from(final_dims) {
        Ok(final_dims) if final_dims <= axes.len() => final_dims,
        _ => return (BLOSC2_ERROR_INVALID_PARAM, None),
    };
    if axes[..final_dims].iter().filter(|&&axis| !axis).count() > array.meta.ndim() {
        return (BLOSC2_ERROR_INVALID_PARAM, None);
    }
    b2nd_array_result_to_c(b2nd_expand_dims_view_c(array, &axes[..final_dims]))
}

/// C-name alias for [`B2ndArray::squeeze_view`].
pub fn b2nd_squeeze(array: &B2ndArray) -> Result<B2ndArray, Error> {
    array.squeeze_view()
}

/// C-style status adapter for [`B2ndArray::squeeze_view`].
pub fn b2nd_squeeze_c(array: &B2ndArray) -> (i32, Option<B2ndArray>) {
    b2nd_array_result_to_c(array.squeeze_view())
}

/// C-name alias for [`B2ndArray::squeeze_index_view`].
pub fn b2nd_squeeze_index(array: &B2ndArray, axes: &[bool]) -> Result<B2ndArray, Error> {
    b2nd_squeeze_index_view_c(array, axes)
}

/// C-style status adapter for [`B2ndArray::squeeze_index_view`].
pub fn b2nd_squeeze_index_c(array: &B2ndArray, axes: &[bool]) -> (i32, Option<B2ndArray>) {
    match b2nd_squeeze_index_view_c(array, axes) {
        Ok(array) => (BLOSC2_ERROR_SUCCESS, Some(array)),
        Err(err) => (b2nd_selection_error_code(err), None),
    }
}

/// C-name alias for [`B2ndArray::copy_with_meta`].
pub fn b2nd_copy(
    array: &B2ndArray,
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
) -> Result<B2ndArray, Error> {
    array.copy_with_meta(meta, cparams, dparams)
}

/// C-style status adapter for [`B2ndArray::copy_with_meta`].
pub fn b2nd_copy_c(
    array: &B2ndArray,
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
) -> (i32, Option<B2ndArray>) {
    b2nd_array_result_to_c(array.copy_with_meta(meta, cparams, dparams))
}

/// C-style context adapter for [`B2ndArray::copy_with_meta`].
pub fn b2nd_copy_ctx_c(ctx: &mut B2ndContext, array: &B2ndArray) -> (i32, Option<B2ndArray>) {
    ctx.meta.shape = array.meta.shape.clone();
    if array.schunk.chunksize == 0 || array.schunk.has_vlblocks() {
        // A file cannot get such chunks one by one.
        let (cparams, dparams) = (ctx.cparams.clone(), ctx.dparams.clone());
        let copied = array.copy_with_meta(ctx.meta.clone(), cparams, dparams);
        return b2nd_ctx_array_result_to_c(ctx, copied);
    }
    b2nd_ctx_build_to_c(ctx, |file| {
        let (cparams, dparams) = (ctx.cparams.clone(), ctx.dparams.clone());
        array.copy_in(ctx.meta.clone(), cparams, dparams, file)
    })
}

/// C-name alias for [`B2ndArray::concatenate_with_meta`] and
/// [`B2ndArray::concatenate_in_place`].
///
/// With `copy == false`, `array` itself grows, and what is returned is a copy of it with
/// all compressed chunks. In C it is the same array. The copy does not belong to a file,
/// so later changes of it are not saved. Unless it is needed, use
/// [`B2ndArray::concatenate_in_place`], which makes no copy.
pub fn b2nd_concatenate(
    array: &mut B2ndArray,
    other: &B2ndArray,
    axis: usize,
    copy: bool,
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
) -> Result<Option<B2ndArray>, Error> {
    if copy {
        array
            .concatenate_with_meta(other, axis, meta, cparams, dparams)
            .map(Some)
    } else {
        array
            .concatenate_in_place(other, axis)
            .map(|()| Some(array.clone()))
    }
}

/// C-style status adapter for [`b2nd_concatenate`].
///
/// With `copy == false` this returns a copy, see [`b2nd_concatenate`].
pub fn b2nd_concatenate_c(
    array: &mut B2ndArray,
    other: &B2ndArray,
    axis: usize,
    copy: bool,
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
) -> (i32, Option<B2ndArray>) {
    if !copy {
        return match array.concatenate_in_place(other, axis) {
            Ok(()) => (BLOSC2_ERROR_SUCCESS, Some(array.clone())),
            Err(_) => (BLOSC2_ERROR_INVALID_PARAM, None),
        };
    }
    match b2nd_concatenate(array, other, axis, copy, meta, cparams, dparams) {
        Ok(array) => (BLOSC2_ERROR_SUCCESS, array),
        Err(_) => (BLOSC2_ERROR_INVALID_PARAM, None),
    }
}

/// Signed-axis C-style status adapter for [`b2nd_concatenate`].
///
/// With `copy == false` this returns a copy, see [`b2nd_concatenate`].
pub fn b2nd_concatenate_axis_c(
    array: &mut B2ndArray,
    other: &B2ndArray,
    axis: i8,
    copy: bool,
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
) -> (i32, Option<B2ndArray>) {
    let axis = match usize::try_from(axis) {
        Ok(axis) => axis,
        Err(_) => return (BLOSC2_ERROR_INVALID_PARAM, None),
    };
    b2nd_concatenate_c(array, other, axis, copy, meta, cparams, dparams)
}

/// C-style context adapter for [`b2nd_concatenate`].
///
/// With `copy == false` this returns a copy, see [`b2nd_concatenate`].
pub fn b2nd_concatenate_ctx_c(
    ctx: &mut B2ndContext,
    array: &mut B2ndArray,
    other: &B2ndArray,
    axis: usize,
    copy: bool,
) -> (i32, Option<B2ndArray>) {
    if !copy {
        return match array.concatenate_in_place(other, axis) {
            Ok(()) => (BLOSC2_ERROR_SUCCESS, Some(array.clone())),
            Err(_) => (BLOSC2_ERROR_INVALID_PARAM, None),
        };
    }
    let shape = match array.concatenated_shape(other, axis) {
        Ok(shape) => shape,
        Err(_) => return (BLOSC2_ERROR_INVALID_PARAM, None),
    };
    ctx.meta.shape = array.meta.shape.clone();
    let mut meta = ctx.meta.clone();
    meta.shape = shape;
    b2nd_ctx_build_to_c(ctx, |file| {
        let (cparams, dparams) = (ctx.cparams.clone(), ctx.dparams.clone());
        array.concatenate_in(other, axis, meta, cparams, dparams, file)
    })
}

/// Signed-axis C-style context adapter for [`b2nd_concatenate`].
///
/// With `copy == false` this returns a copy, see [`b2nd_concatenate`].
pub fn b2nd_concatenate_ctx_axis_c(
    ctx: &mut B2ndContext,
    array: &mut B2ndArray,
    other: &B2ndArray,
    axis: i8,
    copy: bool,
) -> (i32, Option<B2ndArray>) {
    let axis = match usize::try_from(axis) {
        Ok(axis) => axis,
        Err(_) => return (BLOSC2_ERROR_INVALID_PARAM, None),
    };
    b2nd_concatenate_ctx_c(ctx, array, other, axis, copy)
}

/// C-name alias for [`B2ndArray::slice_with_meta`].
pub fn b2nd_get_slice(
    array: &B2ndArray,
    start: &[i64],
    stop: &[i64],
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
) -> Result<B2ndArray, Error> {
    b2nd_get_slice_array_with_meta_c(array, start, stop, meta, cparams, dparams, &[])
}

/// C-style status adapter for [`B2ndArray::slice_with_meta`].
pub fn b2nd_get_slice_c(
    array: &B2ndArray,
    start: &[i64],
    stop: &[i64],
    meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
) -> (i32, Option<B2ndArray>) {
    b2nd_array_result_to_c(b2nd_get_slice_array_with_meta_c(
        array,
        start,
        stop,
        meta,
        cparams,
        dparams,
        &[],
    ))
}

/// C-style context adapter for [`B2ndArray::slice_with_meta`].
pub fn b2nd_get_slice_ctx_c(
    ctx: &mut B2ndContext,
    array: &B2ndArray,
    start: &[i64],
    stop: &[i64],
) -> (i32, Option<B2ndArray>) {
    let extents_as_i64 = match slice_extents_without_source_bounds(&array.meta, start, stop) {
        Ok(extents_as_i64) => extents_as_i64,
        Err(_) => return (BLOSC2_ERROR_INVALID_PARAM, None),
    };
    ctx.meta.shape = extents_as_i64.clone();
    if product_i64(&extents_as_i64) == Ok(0) {
        return b2nd_empty_ctx_c(ctx);
    }
    match validate_slice_bounds(&array.meta, start, stop) {
        Ok(_) => {}
        Err(_) => return (BLOSC2_ERROR_INVALID_PARAM, None),
    }
    let metalayers = ctx.metalayer_refs();
    b2nd_ctx_build_to_c(ctx, |file| {
        array.slice_in(
            start,
            stop,
            ctx.meta.clone(),
            ctx.cparams.clone(),
            ctx.dparams.clone(),
            &metalayers,
            file,
        )
    })
}

/// C-name alias for [`B2ndArray::slice_to_dense_buffer`].
pub fn b2nd_get_slice_cbuffer_vec(
    array: &B2ndArray,
    start: &[i64],
    stop: &[i64],
    buffershape: &[i64],
) -> Result<Vec<u8>, Error> {
    array.slice_to_dense_buffer(start, stop, buffershape)
}

/// C-style slice writer for [`B2ndArray::slice_to_dense_buffer`].
///
/// If a chunk cannot be read, `dest` may already be partly written, as in C.
pub fn b2nd_get_slice_cbuffer(
    array: &B2ndArray,
    start: &[i64],
    stop: &[i64],
    dest: &mut [u8],
    buffershape: &[i64],
) -> i32 {
    let present = match array.present() {
        Ok(present) => present,
        Err(err) => return b2nd_selection_error_code(err),
    };
    let array = present.get();
    let extents_as_i64 = match slice_extents_without_source_bounds(&array.meta, start, stop) {
        Ok(extents_as_i64) => extents_as_i64,
        Err(err) => return b2nd_selection_error_code(err),
    };
    let required = match array.preflight_slice_cbuffer_len_c(start, stop, buffershape) {
        Ok(required) => required,
        Err(err) => return b2nd_selection_error_code(err),
    };
    if dest.len() < required {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if array.meta.nitems().unwrap_or(usize::MAX) == 0
        || extents_as_i64.iter().any(|&extent| extent == 0)
    {
        dest.fill(0);
        return BLOSC2_ERROR_SUCCESS;
    }
    let result = (|| {
        let typesize = b2nd_cparams_typesize(&array.schunk.cparams)?;
        let slice = validate_slice_bounds(&array.meta, start, stop)?;
        array.preflight_chunk_count()?;
        let dest = &mut dest[..required];
        if slice.extents_as_i64 != buffershape {
            dest.fill(0);
        }
        array.read_slice_chunks(&slice, buffershape, dest, typesize, false)
    })();
    match result {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(err) => b2nd_selection_error_code(err),
    }
}

/// C-style slice writer with an explicit destination size.
pub fn b2nd_get_slice_cbuffer_c(
    array: &B2ndArray,
    start: &[i64],
    stop: &[i64],
    dest: &mut [u8],
    buffershape: &[i64],
    buffersize: i64,
) -> i32 {
    let present = match array.present() {
        Ok(present) => present,
        Err(err) => return b2nd_selection_error_code(err),
    };
    let array = present.get();
    let buffersize = match b2nd_checked_dest_len(dest.len(), buffersize) {
        Ok(buffersize) => buffersize,
        Err(code) => return code,
    };
    let result = (|| {
        let typesize = b2nd_cparams_typesize(&array.schunk.cparams)?;
        let extents_as_i64 = slice_extents_without_source_bounds(&array.meta, start, stop)?;
        validate_slice_buffershape(&extents_as_i64, buffershape)?;
        if array.meta.nitems()? == 0 || extents_as_i64.iter().any(|&extent| extent == 0) {
            return Ok(None);
        }
        let slice = validate_slice_bounds(&array.meta, start, stop)?;
        let required_len = dense_region_required_len(buffershape, &slice.extents, typesize)?;
        if buffersize < required_len {
            return Err(Error::Invalid("Invalid B2ND destination buffer size"));
        }
        Ok(Some((slice, typesize, required_len)))
    })();
    let (slice, typesize, slice_len) = match result {
        Ok(Some(validated)) => validated,
        Ok(None) => {
            dest[..buffersize].fill(0);
            return BLOSC2_ERROR_SUCCESS;
        }
        Err(err) => return b2nd_selection_error_code(err),
    };
    // Every byte is written below if the buffer has just the size of the slice.
    let is_zeroed = slice.extents_as_i64 != buffershape || buffersize != slice_len;
    if is_zeroed {
        dest[..buffersize].fill(0);
    }
    let out = &mut dest[..buffersize];
    match array.read_slice_chunks(&slice, buffershape, out, typesize, is_zeroed) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(err) => b2nd_selection_error_code(err),
    }
}

/// C-style adapter for [`B2ndArray::read_slice_into`] with an explicit destination size.
pub fn b2nd_get_slice_cbuffer_into(
    array: &B2ndArray,
    start: &[i64],
    stop: &[i64],
    dest: &mut [u8],
    buffershape: &[i64],
    buffersize: i64,
) -> i32 {
    let buffersize = match b2nd_checked_dest_len(dest.len(), buffersize) {
        Ok(buffersize) => buffersize,
        Err(code) => return code,
    };
    match array.read_slice_into(start, stop, buffershape, &mut dest[..buffersize]) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(err) => b2nd_selection_error_code(err),
    }
}

/// C-name alias for [`B2ndArray::get_slice_nchunks`].
pub fn b2nd_get_slice_nchunks_vec(
    array: &B2ndArray,
    start: &[i64],
    stop: &[i64],
) -> Result<Vec<i64>, Error> {
    array.get_slice_nchunks(start, stop)
}

/// C-style chunk-index query for [`B2ndArray::get_slice_nchunks`].
pub fn b2nd_get_slice_nchunks(
    array: &B2ndArray,
    start: &[i64],
    stop: &[i64],
) -> (i64, Option<Vec<i64>>) {
    slice_nchunks_to_c(array.get_slice_nchunks(start, stop))
}

fn slice_nchunks_to_c(result: Result<Vec<i64>, Error>) -> (i64, Option<Vec<i64>>) {
    match result {
        Ok(chunks) if chunks.is_empty() => (0, None),
        Ok(chunks) => (chunks.len() as i64, Some(chunks)),
        Err(err) => (i64::from(b2nd_array_error_code(err)), None),
    }
}

/// [`b2nd_get_slice_nchunks`] for the super-chunk of an array. Making an array of it
/// would take a copy of all compressed chunks.
pub(crate) fn b2nd_schunk_get_slice_nchunks(
    schunk: &Schunk,
    start: &[i64],
    stop: &[i64],
) -> (i64, Option<Vec<i64>>) {
    slice_nchunks_to_c(
        meta_of_schunk(schunk).and_then(|meta| slice_nchunks(&meta, schunk, start, stop)),
    )
}

/// [`B2ndArray::get_slice_nchunks`] for the parts of an array.
fn slice_nchunks(
    meta: &B2ndMeta,
    schunk: &Schunk,
    start: &[i64],
    stop: &[i64],
) -> Result<Vec<i64>, Error> {
    let ndim = meta.ndim();
    if start.len() != ndim || stop.len() != ndim {
        return Err(Error::Invalid("B2ND slice rank does not match array rank"));
    }
    if meta.nitems()? == 0 {
        return Ok(Vec::new());
    }
    for dim in 0..ndim {
        if start[dim] < 0 || stop[dim] < 0 {
            return Err(Error::Invalid("Invalid B2ND slice bounds"));
        }
        if start[dim] >= stop[dim] || start[dim] >= meta.shape[dim] {
            return Ok(Vec::new());
        }
    }
    // Damaged metadata may claim far more chunks than there are.
    preflight_chunk_count(meta, schunk)?;
    let chunk_grid = chunk_grid(meta)?;
    let mut first = vec![0usize; ndim];
    let mut counts = vec![0usize; ndim];
    for dim in 0..ndim {
        let chunk = meta.chunkshape[dim] as usize;
        first[dim] = start[dim] as usize / chunk;
        counts[dim] = (stop[dim].min(meta.shape[dim]) as usize).div_ceil(chunk) - first[dim];
    }
    (0..product_usize(&counts)?)
        .map(|nth| {
            let mut index = unravel_index(nth, &counts);
            index
                .iter_mut()
                .zip(&first)
                .for_each(|(i, first)| *i += first);
            Ok(ravel_index(&index, &chunk_grid)? as i64)
        })
        .collect()
}

const SHAPE_CHANGED: Error = Error::Changed(
    "Somebody else changed the shape of the B2ND array in the frame \
    file; this one has the new shape now, and was not resized",
);

/// Number of chunks that `meta` asks for, all of which `schunk` has.
fn preflight_chunk_count(meta: &B2ndMeta, schunk: &Schunk) -> Result<usize, Error> {
    schunk.check_not_outdated()?;
    let chunk_grid = chunk_grid(meta)?;
    let chunk_count = product_usize(&chunk_grid)?;
    if (schunk.nchunks() as usize) < chunk_count {
        return Err(CHUNK_COUNT_MISMATCH);
    }
    if chunk_count > 0 {
        checked_chunk_nbytes(meta, schunk)?;
    }
    Ok(chunk_count)
}

/// Check that a super-chunk does not contradict its metadata, as damaged frames do.
fn check_schunk_matches_meta(meta: &B2ndMeta, schunk: &Schunk) -> Result<(), Error> {
    let nchunks = schunk.nchunks() as usize;
    if product_usize(&chunk_grid(meta)?).map_or(true, |needed| nchunks < needed) {
        return Err(CHUNK_COUNT_MISMATCH);
    }
    let chunk_nbytes = extchunk_nitems(meta)
        .ok()
        .and_then(|nitems| nitems.checked_mul(schunk.cparams.typesize as usize));
    if nchunks > 0 && schunk.chunksize > 0 && chunk_nbytes != Some(schunk.chunksize) {
        return Err(CHUNK_SIZE_MISMATCH);
    }
    Ok(())
}

/// Padded chunk size in bytes. The metadata may come from a damaged frame,
/// so check it against the super-chunk before anything is allocated from it.
fn checked_chunk_nbytes(meta: &B2ndMeta, schunk: &Schunk) -> Result<usize, Error> {
    let chunk_nbytes = extchunk_nitems(meta)?
        .checked_mul(b2nd_cparams_typesize(&schunk.cparams)?)
        .ok_or(Error::TooLarge("B2ND chunk too large"))?;
    if chunk_nbytes > BLOSC2_MAX_BUFFERSIZE as usize {
        return Err(Error::TooLarge("B2ND chunk too large"));
    }
    if schunk.nchunks() > 0 {
        let stored = match schunk.chunksize {
            // Chunks of any size, so look at one.
            0 => schunk.chunk_snapshot()?.chunk_nbytes(0)?,
            chunksize => chunksize,
        };
        if stored != chunk_nbytes {
            return Err(CHUNK_SIZE_MISMATCH);
        }
    }
    Ok(chunk_nbytes)
}

/// The shapes and dtype that the b2nd or caterva metalayer of `schunk` holds.
fn meta_of_schunk(schunk: &Schunk) -> Result<B2ndMeta, Error> {
    meta_of_layers(&schunk.metalayers, b2nd_cparams_typesize(&schunk.cparams)?)
}

/// `None` if these are not metalayers of an array.
pub(crate) fn array_meta(
    layers: &[crate::schunk::Metalayer],
    cparams: &CParams,
) -> Option<B2ndMeta> {
    meta_of_layers(layers, b2nd_cparams_typesize(cparams).ok()?).ok()
}

fn meta_of_layers(layers: &[crate::schunk::Metalayer], typesize: usize) -> Result<B2ndMeta, Error> {
    let content = |name: &str| {
        let layer = layers.iter().find(|layer| layer.name == name);
        layer.map(|layer| &layer.content[..])
    };
    if let Some(content) = content(B2ND_METALAYER_NAME) {
        B2ndMeta::deserialize_legacy_optional_dtype(content, typesize)
    } else if let Some(content) = content(CATERVA_METALAYER_NAME) {
        B2ndMeta::deserialize_caterva(content, typesize)
    } else {
        Err(Error::NotB2nd("Schunk does not contain a B2ND metalayer"))
    }
}

/// C-name alias for [`B2ndArray::set_slice_from_dense_buffer`].
pub fn b2nd_set_slice_cbuffer(
    data: &[u8],
    buffershape: &[i64],
    start: &[i64],
    stop: &[i64],
    array: &mut B2ndArray,
) -> i32 {
    let done = array.atomic_mutation(|array| {
        Ok(b2nd_set_slice_cbuffer_now(
            data,
            buffershape,
            start,
            stop,
            array,
        ))
    });
    done.unwrap_or_else(b2nd_array_error_code)
}

fn b2nd_set_slice_cbuffer_now(
    data: &[u8],
    buffershape: &[i64],
    start: &[i64],
    stop: &[i64],
    array: &mut B2ndArray,
) -> i32 {
    let extents_as_i64 = match slice_extents_without_source_bounds(&array.meta, start, stop) {
        Ok(extents_as_i64) => extents_as_i64,
        Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
    };
    if validate_slice_buffershape(&extents_as_i64, buffershape).is_err() {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if array.meta.nitems().unwrap_or(usize::MAX) == 0
        || extents_as_i64.iter().any(|&extent| extent == 0)
    {
        return BLOSC2_ERROR_SUCCESS;
    }
    match array.set_slice_from_dense_buffer(start, stop, buffershape, data) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(_) => BLOSC2_ERROR_INVALID_PARAM,
    }
}

/// C-style slice setter with an explicit source size.
pub fn b2nd_set_slice_cbuffer_c(
    data: &[u8],
    buffersize: i64,
    buffershape: &[i64],
    start: &[i64],
    stop: &[i64],
    array: &mut B2ndArray,
) -> i32 {
    let done = array.atomic_mutation(|array| {
        Ok(b2nd_set_slice_cbuffer_c_now(
            data,
            buffersize,
            buffershape,
            start,
            stop,
            array,
        ))
    });
    done.unwrap_or_else(b2nd_array_error_code)
}

fn b2nd_set_slice_cbuffer_c_now(
    data: &[u8],
    buffersize: i64,
    buffershape: &[i64],
    start: &[i64],
    stop: &[i64],
    array: &mut B2ndArray,
) -> i32 {
    let data = match b2nd_checked_cbuffer_prefix(data, buffersize) {
        Ok(data) => data,
        Err(code) => return code,
    };
    if array.meta.nitems().unwrap_or(usize::MAX) == 0 {
        return BLOSC2_ERROR_SUCCESS;
    }
    let extents_as_i64 = match slice_extents_without_source_bounds(&array.meta, start, stop) {
        Ok(extents_as_i64) => extents_as_i64,
        Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
    };
    if validate_slice_buffershape(&extents_as_i64, buffershape).is_err() {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if extents_as_i64.iter().any(|&extent| extent == 0) {
        return BLOSC2_ERROR_SUCCESS;
    }
    b2nd_set_slice_cbuffer(data, buffershape, start, stop, array)
}

/// C-style adapter for [`B2ndArray::select_sparse`] with an explicit destination size,
/// which can be larger than needed. Like C, it refuses arrays without dimensions.
pub fn b2nd_get_sparse_cbuffer(
    array: &B2ndArray,
    coords: &[i64],
    dest: &mut [u8],
    buffersize: i64,
) -> i32 {
    let present = match array.present() {
        Ok(present) => present,
        Err(err) => return b2nd_array_error_code(err),
    };
    let array = present.get();
    if coords.is_empty() {
        return BLOSC2_ERROR_SUCCESS;
    }
    let needed = b2nd_cparams_typesize(&array.schunk.cparams)
        .ok()
        .and_then(|typesize| coords.len().checked_mul(typesize));
    match (b2nd_checked_dest_len(dest.len(), buffersize), needed) {
        (Err(code), _) => return code,
        (Ok(buffersize), Some(needed)) if needed <= buffersize && array.meta.ndim() > 0 => {}
        _ => return BLOSC2_ERROR_INVALID_PARAM,
    }
    match array.select_sparse_into(coords, || Ok(dest)) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(err) => b2nd_array_error_code(err),
    }
}

/// C-name alias for [`B2ndArray::select_orthogonal`].
pub fn b2nd_get_orthogonal_selection(
    array: &B2ndArray,
    selection: &[Vec<i64>],
) -> Result<Vec<u8>, Error> {
    array.select_orthogonal(selection)
}

/// C-name alias for [`B2ndArray::orthogonal_selection_to_dense_buffer`].
pub fn b2nd_get_orthogonal_selection_cbuffer(
    array: &B2ndArray,
    selection: &[Vec<i64>],
    buffershape: &[i64],
) -> Result<Vec<u8>, Error> {
    array.orthogonal_selection_to_dense_buffer(selection, buffershape)
}

/// C-style orthogonal selection writer with an explicit destination size.
///
/// `buffersize` must reach to the last selected item in a buffer of `buffershape`,
/// and `dest` must have that size. It can be larger; an empty selection needs none.
pub fn b2nd_get_orthogonal_selection_cbuffer_c(
    array: &B2ndArray,
    selection: &[Vec<i64>],
    dest: &mut [u8],
    buffershape: &[i64],
    buffersize: i64,
) -> i32 {
    let present = match array.present() {
        Ok(present) => present,
        Err(err) => return b2nd_selection_error_code(err),
    };
    let array = present.get();
    let buffersize = match b2nd_checked_dest_len(dest.len(), buffersize) {
        Ok(buffersize) => buffersize,
        Err(code) => return code,
    };
    match array.get_orthogonal_selection_cbuffer_c_into(selection, buffershape, dest, buffersize) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(err) => b2nd_selection_error_code(err),
    }
}

/// C-shaped orthogonal selection writer with per-dimension selection sizes.
///
/// `selection` is one coordinate slice per dimension, and `selection_size`
/// says how many coordinates to consume from each dimension. For `buffersize`
/// see [`b2nd_get_orthogonal_selection_cbuffer_c`].
pub fn b2nd_get_orthogonal_selection_c_sizes_c(
    array: &B2ndArray,
    selection: &[&[i64]],
    selection_size: &[i64],
    dest: &mut [u8],
    buffershape: &[i64],
    buffersize: i64,
) -> i32 {
    let selection = match b2nd_c_shaped_selection(array.meta.ndim(), selection, selection_size) {
        Ok(selection) => selection,
        Err(code) => return code,
    };
    b2nd_get_orthogonal_selection_cbuffer_c(array, &selection, dest, buffershape, buffersize)
}

impl B2ndArray {
    fn get_orthogonal_selection_cbuffer_c_into(
        &self,
        selection: &[Vec<i64>],
        buffershape: &[i64],
        dest: &mut [u8],
        buffersize: usize,
    ) -> Result<(), Error> {
        let (coords, extents, _) = validate_orthogonal_selection(&self.meta, selection)?;
        validate_orthogonal_buffershape(buffershape, &extents)?;
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        if extents.iter().any(|&extent| extent == 0) {
            return Ok(());
        }
        let required_len = dense_region_required_len(buffershape, &extents, typesize)?;
        let dest = dest
            .get_mut(..buffersize)
            .and_then(|dest| dest.get_mut(..required_len))
            .ok_or(Error::TooSmall("B2ND destination too small"))?;
        self.read_orthogonal_selection_chunks(&coords, buffershape, dest, typesize)
    }
}

/// C-style orthogonal selection writer with per-dimension selection sizes.
///
/// For `buffersize` see [`b2nd_get_orthogonal_selection_cbuffer_c`].
pub fn b2nd_get_orthogonal_selection_c(
    array: &B2ndArray,
    selection: &[&[i64]],
    selection_size: &[i64],
    dest: &mut [u8],
    buffershape: &[i64],
    buffersize: i64,
) -> i32 {
    b2nd_get_orthogonal_selection_c_sizes_c(
        array,
        selection,
        selection_size,
        dest,
        buffershape,
        buffersize,
    )
}

/// Rust-shaped compatibility adapter with an explicit number of dimensions to consume.
///
/// For `buffersize` see [`b2nd_get_orthogonal_selection_cbuffer_c`].
pub fn b2nd_get_orthogonal_selection_count_c(
    array: &B2ndArray,
    selection: &[Vec<i64>],
    selection_size: i32,
    dest: &mut [u8],
    buffershape: &[i64],
    buffersize: i64,
) -> i32 {
    let selection_size = match usize::try_from(selection_size) {
        Ok(selection_size) if selection_size <= selection.len() => selection_size,
        _ => return BLOSC2_ERROR_INVALID_PARAM,
    };
    b2nd_get_orthogonal_selection_cbuffer_c(
        array,
        &selection[..selection_size],
        dest,
        buffershape,
        buffersize,
    )
}

/// C-name alias for [`B2ndArray::set_orthogonal_selection`].
pub fn b2nd_set_orthogonal_selection(
    array: &mut B2ndArray,
    selection: &[Vec<i64>],
    data: &[u8],
) -> Result<(), Error> {
    array.set_orthogonal_selection(selection, data)
}

/// C-name alias for [`B2ndArray::set_orthogonal_selection_from_dense_buffer`].
pub fn b2nd_set_orthogonal_selection_cbuffer(
    array: &mut B2ndArray,
    selection: &[Vec<i64>],
    buffershape: &[i64],
    data: &[u8],
) -> Result<(), Error> {
    array.set_orthogonal_selection_from_dense_buffer(selection, buffershape, data)
}

/// C-style orthogonal selection setter with an explicit source size.
///
/// `buffersize` must reach to the last selected item in a buffer of `buffershape`,
/// and `data` must have that size. It can be larger; an empty selection needs none.
pub fn b2nd_set_orthogonal_selection_cbuffer_c(
    array: &mut B2ndArray,
    selection: &[Vec<i64>],
    buffershape: &[i64],
    data: &[u8],
    buffersize: i64,
) -> i32 {
    let buffersize = match usize::try_from(buffersize) {
        Ok(buffersize) => buffersize,
        Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
    };
    match array.set_orthogonal_selection_cbuffer_c_from(selection, buffershape, data, buffersize) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(err) => b2nd_selection_error_code(err),
    }
}

/// C-shaped orthogonal selection setter with per-dimension selection sizes.
///
/// `selection` is one coordinate slice per dimension, and `selection_size`
/// says how many coordinates to consume from each dimension. For `buffersize`
/// see [`b2nd_set_orthogonal_selection_cbuffer_c`].
pub fn b2nd_set_orthogonal_selection_c_sizes_c(
    array: &mut B2ndArray,
    selection: &[&[i64]],
    selection_size: &[i64],
    buffershape: &[i64],
    data: &[u8],
    buffersize: i64,
) -> i32 {
    let selection = match b2nd_c_shaped_selection(array.meta.ndim(), selection, selection_size) {
        Ok(selection) => selection,
        Err(code) => return code,
    };
    b2nd_set_orthogonal_selection_cbuffer_c(array, &selection, buffershape, data, buffersize)
}

/// C-style orthogonal selection setter with per-dimension selection sizes.
///
/// For `buffersize` see [`b2nd_set_orthogonal_selection_cbuffer_c`].
pub fn b2nd_set_orthogonal_selection_c(
    array: &mut B2ndArray,
    selection: &[&[i64]],
    selection_size: &[i64],
    buffershape: &[i64],
    data: &[u8],
    buffersize: i64,
) -> i32 {
    b2nd_set_orthogonal_selection_c_sizes_c(
        array,
        selection,
        selection_size,
        buffershape,
        data,
        buffersize,
    )
}

/// Rust-shaped compatibility adapter with an explicit number of dimensions to consume.
///
/// For `buffersize` see [`b2nd_set_orthogonal_selection_cbuffer_c`].
pub fn b2nd_set_orthogonal_selection_count_c(
    array: &mut B2ndArray,
    selection: &[Vec<i64>],
    selection_size: i32,
    buffershape: &[i64],
    data: &[u8],
    buffersize: i64,
) -> i32 {
    let selection_size = match usize::try_from(selection_size) {
        Ok(selection_size) if selection_size <= selection.len() => selection_size,
        _ => return BLOSC2_ERROR_INVALID_PARAM,
    };
    b2nd_set_orthogonal_selection_cbuffer_c(
        array,
        &selection[..selection_size],
        buffershape,
        data,
        buffersize,
    )
}

/// C-name alias for [`B2ndArray::resize_with_start`].
pub fn b2nd_resize(
    array: &mut B2ndArray,
    new_shape: Vec<i64>,
    start: Option<&[i64]>,
) -> Result<(), Error> {
    array.resize_with_start(new_shape, start)
}

/// C-style status adapter for [`B2ndArray::resize_with_start`].
pub fn b2nd_resize_c(array: &mut B2ndArray, new_shape: Vec<i64>, start: Option<&[i64]>) -> i32 {
    match array.resize_with_start(new_shape, start) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(_) => BLOSC2_ERROR_INVALID_PARAM,
    }
}

/// C-name alias for [`B2ndArray::insert_dense_buffer`].
pub fn b2nd_insert(
    array: &mut B2ndArray,
    data: &[u8],
    axis: usize,
    start: i64,
) -> Result<(), Error> {
    array.insert_dense_buffer(axis, start, data)
}

/// C-style status adapter for [`B2ndArray::insert_dense_buffer`].
pub fn b2nd_insert_c(
    array: &mut B2ndArray,
    data: &[u8],
    buffersize: i64,
    axis: usize,
    start: i64,
) -> i32 {
    let data = match b2nd_checked_cbuffer_prefix(data, buffersize) {
        Ok(data) => data,
        Err(code) => return code,
    };
    match array.insert_dense_buffer(axis, start, data) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(_) => BLOSC2_ERROR_INVALID_PARAM,
    }
}

/// Signed-axis C-style status adapter for [`B2ndArray::insert_dense_buffer`].
pub fn b2nd_insert_axis_c(
    array: &mut B2ndArray,
    data: &[u8],
    buffersize: i64,
    axis: i8,
    start: i64,
) -> i32 {
    let axis = match usize::try_from(axis) {
        Ok(axis) => axis,
        Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
    };
    b2nd_insert_c(array, data, buffersize, axis, start)
}

/// Append dense data or a full padded chunk using C-Blosc2 append semantics.
///
/// Warning: like C, when `axis` is 0, chunkshape and blockshape agree in all
/// other dimensions and `data` is exactly one padded chunk long, `data` is stored
/// as a raw chunk even if it was meant as dense rows. Unless the array's trailing
/// dimensions equal the chunk's and its length is a multiple of `chunkshape[0]`,
/// the appended items then end up in the wrong place or are not reachable at all.
/// Use [`B2ndArray::append`] or [`B2ndArray::append_dense_buffer`] to always
/// append dense data.
pub fn b2nd_append(array: &mut B2ndArray, data: &[u8], axis: usize) -> Result<(), Error> {
    array.atomic_mutation(|array| {
        // The C API accepts an entire padded chunk in addition to dense input.
        if array.try_append_full_chunk(axis, None, data)? {
            return Ok(());
        }
        array.append_dense_buffer(axis, data)
    })
}

/// C-style status adapter for [`b2nd_append`].
pub fn b2nd_append_c(array: &mut B2ndArray, data: &[u8], buffersize: i64, axis: usize) -> i32 {
    let data = match b2nd_checked_cbuffer_prefix(data, buffersize) {
        Ok(data) => data,
        Err(code) => return code,
    };
    match b2nd_append(array, data, axis) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(_) => BLOSC2_ERROR_INVALID_PARAM,
    }
}

/// Signed-axis C-style status adapter for [`b2nd_append`].
pub fn b2nd_append_axis_c(array: &mut B2ndArray, data: &[u8], buffersize: i64, axis: i8) -> i32 {
    let axis = match usize::try_from(axis) {
        Ok(axis) => axis,
        Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
    };
    b2nd_append_c(array, data, buffersize, axis)
}

/// C-name alias for [`B2ndArray::delete`].
pub fn b2nd_delete(array: &mut B2ndArray, axis: usize, start: i64, len: i64) -> Result<(), Error> {
    array.delete(axis, start, len)
}

/// C-style status adapter for [`B2ndArray::delete`].
pub fn b2nd_delete_c(array: &mut B2ndArray, axis: usize, start: i64, len: i64) -> i32 {
    let done = array.atomic_mutation(|array| Ok(b2nd_delete_c_now(array, axis, start, len)));
    done.unwrap_or_else(b2nd_array_error_code)
}

fn b2nd_delete_c_now(array: &mut B2ndArray, axis: usize, start: i64, len: i64) -> i32 {
    let ndim = array.meta.ndim();
    if axis >= ndim {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let mut new_shape = array.meta.shape.clone();
    let is_inside = 0 <= len && len <= new_shape[axis];
    if !is_inside || !(0..=new_shape[axis] - len).contains(&start) {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    new_shape[axis] -= len;
    let mut resize_start = vec![0i64; ndim];
    resize_start[axis] = start;
    let resize = if start == new_shape[axis] {
        array.resize_with_start(new_shape, None)
    } else {
        array.resize_with_start(new_shape, Some(&resize_start))
    };
    match resize {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(err) => b2nd_array_error_code(err),
    }
}

/// Signed-axis C-style status adapter for [`B2ndArray::delete`].
pub fn b2nd_delete_axis_c(array: &mut B2ndArray, axis: i8, start: i64, len: i64) -> i32 {
    let axis = match usize::try_from(axis) {
        Ok(axis) => axis,
        Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
    };
    b2nd_delete_c(array, axis, start, len)
}

fn b2nd_checked_cbuffer_prefix(data: &[u8], buffersize: i64) -> Result<&[u8], i32> {
    let buffersize = usize::try_from(buffersize).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    data.get(..buffersize).ok_or(BLOSC2_ERROR_INVALID_PARAM)
}

fn b2nd_special_size_preflight(meta: &B2ndMeta, cparams: &CParams) -> Result<(), Error> {
    meta.validate()?;
    let typesize = b2nd_cparams_typesize(cparams)?;
    let chunk_nbytes = extchunk_nitems(meta)?
        .checked_mul(typesize)
        .ok_or(Error::TooLarge("B2ND chunk too large"))?;
    if chunk_nbytes > BLOSC2_MAX_BUFFERSIZE as usize {
        return Err(Error::TooLarge("B2ND chunk too large"));
    }
    let block_nbytes = product_i32(&meta.blockshape)?
        .checked_mul(typesize)
        .ok_or(Error::Invalid("B2ND block too large"))?;
    if block_nbytes > BLOSC2_MAXBLOCKSIZE {
        return Err(Error::Invalid("B2ND block too large"));
    }
    Ok(())
}

fn b2nd_cparams_typesize(cparams: &CParams) -> Result<usize, Error> {
    let typesize =
        usize::try_from(cparams.typesize).map_err(|_| Error::Invalid("Invalid typesize"))?;
    if typesize == 0 {
        return Err(Error::Invalid("Invalid typesize"));
    }
    Ok(typesize)
}

fn b2nd_checked_item_prefix(data: &[u8], buffersize: i64, typesize: i32) -> Result<&[u8], i32> {
    let buffersize = usize::try_from(buffersize).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    let typesize = usize::try_from(typesize).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    if buffersize < typesize {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    data.get(..typesize).ok_or(BLOSC2_ERROR_INVALID_PARAM)
}

fn b2nd_checked_dest_len(available: usize, buffersize: i64) -> Result<usize, i32> {
    let buffersize = usize::try_from(buffersize).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    if buffersize > available {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    Ok(buffersize)
}

fn b2nd_c_shaped_selection(
    ndim: usize,
    selection: &[&[i64]],
    selection_size: &[i64],
) -> Result<Vec<Vec<i64>>, i32> {
    if selection.len() != ndim || selection_size.len() != ndim {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    let mut out = Vec::with_capacity(ndim);
    for (&dim_selection, &dim_size) in selection.iter().zip(selection_size) {
        let dim_size = usize::try_from(dim_size).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
        let dim_selection = dim_selection
            .get(..dim_size)
            .ok_or(BLOSC2_ERROR_INVALID_PARAM)?;
        out.push(dim_selection.to_vec());
    }
    Ok(out)
}

fn b2nd_array_result_to_c(result: Result<B2ndArray, Error>) -> (i32, Option<B2ndArray>) {
    match result {
        Ok(array) => (BLOSC2_ERROR_SUCCESS, Some(array)),
        Err(err) => (b2nd_array_error_code(err), None),
    }
}

fn b2nd_ctx_array_result_to_c(
    ctx: &B2ndContext,
    result: Result<B2ndArray, Error>,
) -> (i32, Option<B2ndArray>) {
    match result {
        Ok(array) => match finish_ctx_array_storage(ctx, array) {
            Ok(array) => (BLOSC2_ERROR_SUCCESS, Some(array)),
            Err(err) => (b2nd_array_error_code(err), None),
        },
        Err(err) => (b2nd_array_error_code(err), None),
    }
}

/// Build an array where the context wants it. A new file gets the chunks one by one.
fn b2nd_ctx_build_to_c(
    ctx: &B2ndContext,
    build: impl FnOnce(Option<NewFile<'_>>) -> Result<B2ndArray, Error>,
) -> (i32, Option<B2ndArray>) {
    let storage = ctx.storage.as_ref();
    let target = storage.and_then(|storage| Some((storage.storage(), storage.urlpath.as_ref()?)));
    // Without items there are no chunks for a file.
    let target = target.filter(|_| !ctx.meta.shape.contains(&0));
    let Some((storage, path)) = target else {
        return b2nd_ctx_array_result_to_c(ctx, build(None));
    };
    let path = normalized_path(path.as_path());
    let array = NewFile::new(path.as_ref(), storage).and_then(|file| build(Some(file)));
    match array {
        Ok(array) => (BLOSC2_ERROR_SUCCESS, Some(array)),
        Err(err) => (b2nd_array_error_code(err), None),
    }
}

fn b2nd_get_slice_array_with_meta_c(
    array: &B2ndArray,
    start: &[i64],
    stop: &[i64],
    mut meta: B2ndMeta,
    cparams: CParams,
    dparams: DParams,
    metalayers: &[(&str, &[u8])],
) -> Result<B2ndArray, Error> {
    let extents_as_i64 = slice_extents_without_source_bounds(&array.meta, start, stop)?;
    meta.shape = extents_as_i64.clone();
    if product_i64(&extents_as_i64)? == 0 {
        return B2ndArray::empty_with_metalayers(meta, cparams, dparams, metalayers);
    }
    match validate_slice_bounds(&array.meta, start, stop) {
        Ok(_) => {}
        Err(err) => return Err(err),
    }
    array.slice_with_meta_and_metalayers(start, stop, meta, cparams, dparams, metalayers)
}

fn finish_ctx_array_storage(ctx: &B2ndContext, mut array: B2ndArray) -> Result<B2ndArray, Error> {
    let Some(storage) = &ctx.storage else {
        return Ok(array);
    };
    array.schunk.set_storage(storage.storage().kind());
    let Some(urlpath) = &storage.urlpath else {
        return Ok(array);
    };
    let path = normalized_path(urlpath.as_path());
    let file = NewFile::new(path.as_ref(), storage.storage())?;
    array.schunk = file.save(array.schunk)?;
    Ok(array)
}

fn b2nd_expand_dims_view_c(array: &B2ndArray, axes: &[bool]) -> Result<B2ndArray, Error> {
    array.ensure_viewable_metalayers()?;
    if axes.len() > B2ND_MAX_DIM {
        return Err(Error::Invalid("Invalid B2ND ndim"));
    }
    let mut old_axis = 0usize;
    let mut meta = array.meta.clone();
    meta.shape.clear();
    meta.chunkshape.clear();
    meta.blockshape.clear();
    for &insert_axis in axes {
        if insert_axis {
            meta.shape.push(1);
            meta.chunkshape.push(1);
            meta.blockshape.push(1);
        } else {
            if old_axis == array.meta.ndim() {
                return Err(Error::Invalid(
                    "B2ND expand_dims axes do not match array rank",
                ));
            }
            meta.shape.push(array.meta.shape[old_axis]);
            meta.chunkshape.push(array.meta.chunkshape[old_axis]);
            meta.blockshape.push(array.meta.blockshape[old_axis]);
            old_axis += 1;
        }
    }
    array.view_with_meta(meta)
}

fn b2nd_squeeze_index_view_c(array: &B2ndArray, axes: &[bool]) -> Result<B2ndArray, Error> {
    let ndim = array.meta.ndim();
    if axes.len() < ndim {
        return Err(Error::Invalid("B2ND squeeze axes do not match array rank"));
    }
    array.squeeze_index_view(&axes[..ndim])
}

fn b2nd_array_error_code(err: Error) -> i32 {
    match err {
        // C has no code of its own for a dtype that cannot be stored.
        Error::TooLarge("B2ND dtype too large") | Error::Invalid("Invalid B2ND dtype format") => {
            BLOSC2_ERROR_FAILURE
        }
        Error::OutOfRange(_) | Error::NotAllowed(_) | Error::TooSmall(_) => {
            BLOSC2_ERROR_INVALID_PARAM
        }
        // Another shape than the one that the caller knows.
        Error::Changed(_) => BLOSC2_ERROR_DATA,
        Error::Io { .. } => match err.code() {
            BLOSC2_ERROR_FILE_OPEN => BLOSC2_ERROR_FILE_OPEN,
            _ => BLOSC2_ERROR_FILE_WRITE,
        },
        err => err.code(),
    }
}

/// For functions that take coordinates or dimensions.
fn b2nd_selection_error_code(err: Error) -> i32 {
    match err {
        Error::OutOfRange(_) => BLOSC2_ERROR_INVALID_INDEX,
        err => b2nd_array_error_code(err),
    }
}

/// Shape descriptor for a b2nd array.
///
/// Holds the logical shape, the chunkshape, the blockshape and the dtype
/// string. This is exactly the information serialized into the `b2nd`
/// metalayer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct B2ndMeta {
    /// Shape of the original data in items per dimension.
    pub shape: Vec<i64>,
    /// Shape of each chunk in items per dimension.
    pub chunkshape: Vec<i32>,
    /// Shape of each block in items per dimension.
    pub blockshape: Vec<i32>,
    /// Data type as a string (NumPy dtype string when `dtype_format = 0`).
    ///
    /// A changed dtype is stored when the shape of the array changes next. It must
    /// not be longer than the stored one then; [`B2ndArray::copy_with_meta`] has no
    /// such limit.
    pub dtype: String,
    /// Format of the data type string. `0` means NumPy.
    pub dtype_format: i8,
}

struct B2ndMetaDecode {
    meta: B2ndMeta,
    consumed: usize,
    dtype_present: bool,
}

/// A multidimensional array of fixed-size items backed by a super-chunk.
///
/// `schunk` is intentionally public for compatibility with the crate's
/// existing Rust API. An array and its metadata-only expand/squeeze views share
/// an internal chunk backing while preserving the public owned field. Once the
/// array changes its shape or adds, removes or reorders chunks, its earlier views
/// return errors; a view that does so becomes an array of its own, or gets an
/// error if the array is attached to a file.
///
/// An array and its views may be used in different threads. Only one of them
/// writes at a time and the others wait, while readers go on with the chunks from
/// before the write. A filter callback that runs for such a write gets an error
/// if it writes to the array or its views, and must not wait for another thread
/// that does so.
pub struct B2ndArray {
    /// Shape descriptor stored as the b2nd metalayer.
    pub meta: B2ndMeta,
    /// Underlying owned super-chunk holding the compressed chunks.
    pub schunk: Schunk,
}

impl Clone for B2ndArray {
    /// See [`Schunk::clone`].
    fn clone(&self) -> Self {
        let present = self.present();
        if let Ok(Some(now)) = present.map(|present| present.other) {
            return now;
        }
        Self {
            meta: self.meta.clone(),
            schunk: self.schunk.clone(),
        }
    }
}

/// See [`B2ndArray::present`].
struct PresentArray<'a> {
    array: &'a B2ndArray,
    /// Used instead of `array` if somebody else changed the frame.
    other: Option<B2ndArray>,
    /// Holds the lock.
    _present: crate::schunk::Present,
}

impl PresentArray<'_> {
    fn get(&self) -> &B2ndArray {
        self.other.as_ref().unwrap_or(self.array)
    }
}

impl B2ndMeta {
    /// Build a validated [`B2ndMeta`] from the array shape, chunkshape,
    /// blockshape and dtype string.
    pub fn new(
        shape: Vec<i64>,
        chunkshape: Vec<i32>,
        blockshape: Vec<i32>,
        dtype: impl Into<String>,
        dtype_format: i8,
    ) -> Result<Self, Error> {
        let meta = Self {
            shape,
            chunkshape,
            blockshape,
            dtype: dtype.into(),
            dtype_format,
        };
        meta.validate()?;
        Ok(meta)
    }

    /// Build metadata using C-Blosc2's default byte-string dtype for `typesize`.
    pub fn with_default_dtype(
        shape: Vec<i64>,
        chunkshape: Vec<i32>,
        blockshape: Vec<i32>,
        typesize: usize,
    ) -> Result<Self, Error> {
        if typesize == 0 {
            return Err(Error::Invalid("Invalid typesize"));
        }
        Self::new(
            shape,
            chunkshape,
            blockshape,
            format!("|S{typesize}"),
            DTYPE_NUMPY_FORMAT,
        )
    }

    /// Number of dimensions of the array.
    pub fn ndim(&self) -> usize {
        self.shape.len()
    }

    /// Total number of items in the original (un-padded) array.
    pub fn nitems(&self) -> Result<usize, Error> {
        product_i64(&self.shape)
    }

    /// Number of items in a single chunk.
    pub fn chunk_nitems(&self) -> Result<usize, Error> {
        product_i32(&self.chunkshape)
    }

    /// Check that ranks, sizes and dtype satisfy all b2nd invariants.
    pub fn validate(&self) -> Result<(), Error> {
        let ndim = self.shape.len();
        if ndim > B2ND_MAX_DIM {
            return Err(Error::Invalid("Invalid B2ND ndim"));
        }
        if self.chunkshape.len() != ndim || self.blockshape.len() != ndim {
            return Err(Error::Invalid("B2ND shape ranks differ"));
        }
        if self.dtype.len() > i32::MAX as usize {
            return Err(Error::Invalid("B2ND dtype too large"));
        }
        if !(0..=127).contains(&self.dtype_format) {
            return Err(Error::Invalid("Invalid B2ND dtype format"));
        }
        for dim in 0..ndim {
            if self.shape[dim] < 0 {
                return Err(Error::Invalid("Invalid B2ND shape"));
            }
            if self.shape[dim] == 0 {
                if self.chunkshape[dim] < 0 || self.blockshape[dim] < 0 {
                    return Err(Error::Invalid("Invalid B2ND chunk or block shape"));
                }
                // C allows an empty dimension to have no chunks, but not chunks without blocks.
                if self.chunkshape[dim] != 0 && self.blockshape[dim] == 0 {
                    return Err(Error::Invalid("Invalid B2ND chunk or block shape"));
                }
            } else if self.chunkshape[dim] <= 0 || self.blockshape[dim] <= 0 {
                return Err(Error::Invalid("Invalid B2ND chunk or block shape"));
            }
        }
        self.check_products()
    }

    /// The limits of C for the sizes that it computes from the shapes: 64 bits for those
    /// of an array and 32 bits for those of a chunk or block.
    fn check_products(&self) -> Result<(), Error> {
        let mut padded_shape = Vec::with_capacity(self.ndim());
        for (&dim, &chunk) in self.shape.iter().zip(&self.chunkshape) {
            let chunk = i64::from(chunk);
            padded_shape.push(match chunk {
                0 => 0,
                _ => (dim.checked_add((chunk - dim % chunk) % chunk))
                    .ok_or(Error::Invalid("B2ND shape too large"))?,
            });
        }
        for shape in [&self.shape, &padded_shape] {
            if i64::try_from(product_i64(shape)?).is_err() {
                return Err(Error::Invalid("B2ND shape too large"));
            }
        }
        if i32::try_from(product_i32(&self.chunkshape)?).is_err() {
            return Err(Error::Invalid("B2ND chunk shape too large"));
        }
        if i32::try_from(product_i32(&self.blockshape)?).is_err() {
            return Err(Error::Invalid("B2ND block shape too large"));
        }
        Ok(())
    }

    /// Encode the metadata as a msgpack buffer suitable for the b2nd metalayer.
    pub fn serialize(&self) -> Result<Vec<u8>, Error> {
        self.validate()?;
        let ndim = self.ndim();

        let dtype = self.dtype.as_bytes();
        let mut out = Vec::with_capacity(3 + 3 * (3 + ndim * 9) + 6 + dtype.len());
        out.push(0x90 + 7);
        out.push(B2ND_METALAYER_VERSION);
        out.push(ndim as u8);

        write_array_header(&mut out, ndim)?;
        for &dim in &self.shape {
            out.push(0xd3);
            out.extend_from_slice(&dim.to_be_bytes());
        }

        write_array_header(&mut out, ndim)?;
        for &dim in &self.chunkshape {
            out.push(0xd2);
            out.extend_from_slice(&dim.to_be_bytes());
        }

        write_array_header(&mut out, ndim)?;
        for &dim in &self.blockshape {
            out.push(0xd2);
            out.extend_from_slice(&dim.to_be_bytes());
        }

        out.push(self.dtype_format as u8);
        out.push(0xdb);
        out.extend_from_slice(&(dtype.len() as i32).to_be_bytes());
        out.extend_from_slice(dtype);
        Ok(out)
    }

    /// Decode the msgpack buffer stored in the b2nd metalayer back into a
    /// validated [`B2ndMeta`].
    pub fn deserialize(data: &[u8]) -> Result<Self, Error> {
        Self::deserialize_inner(data, None)
    }

    fn deserialize_legacy_optional_dtype(data: &[u8], typesize: usize) -> Result<Self, Error> {
        Self::deserialize_legacy_optional_dtype_with_info(data, typesize)
            .map(|decoded| decoded.meta)
    }

    fn deserialize_caterva(data: &[u8], typesize: usize) -> Result<Self, Error> {
        Self::deserialize_caterva_with_info(data, typesize).map(|decoded| decoded.meta)
    }

    fn deserialize_legacy_optional_dtype_with_info(
        data: &[u8],
        _typesize: usize,
    ) -> Result<B2ndMetaDecode, Error> {
        Self::deserialize_inner_with_info(data, Some(B2ND_DEFAULT_DTYPE.to_string()))
    }

    fn deserialize_caterva_with_info(
        data: &[u8],
        typesize: usize,
    ) -> Result<B2ndMetaDecode, Error> {
        Self::deserialize_legacy_optional_dtype_with_info(data, typesize)
    }

    fn deserialize_c(data: &[u8]) -> Result<B2ndMetaDecode, Error> {
        if data.len() < 3 {
            return Err(Error::Frame("truncated B2ND metadata"));
        }
        let ndim = data[2] as usize;
        if ndim > B2ND_MAX_DIM {
            return Err(Error::Frame("wrong number of B2ND dimensions"));
        }
        let mut pos = 3usize;

        skip_byte(data, &mut pos)?;
        let mut shape = Vec::with_capacity(ndim);
        for _ in 0..ndim {
            expect_byte(data, &mut pos, 0xd3)?;
            shape.push(read_i64(data, &mut pos)?);
        }

        skip_byte(data, &mut pos)?;
        let mut chunkshape = Vec::with_capacity(ndim);
        for _ in 0..ndim {
            expect_byte(data, &mut pos, 0xd2)?;
            chunkshape.push(read_i32(data, &mut pos)?);
        }

        skip_byte(data, &mut pos)?;
        let mut blockshape = Vec::with_capacity(ndim);
        for _ in 0..ndim {
            expect_byte(data, &mut pos, 0xd2)?;
            blockshape.push(read_i32(data, &mut pos)?);
        }

        let (dtype, dtype_format, dtype_present) = if pos == data.len() {
            (String::new(), DTYPE_NUMPY_FORMAT, false)
        } else {
            let dtype_format = *data
                .get(pos)
                .ok_or(Error::Frame("truncated B2ND metadata"))?
                as i8;
            pos += 1;
            expect_byte(data, &mut pos, 0xdb)?;
            let dtype_len = read_i32(data, &mut pos)?;
            if dtype_len < 0 {
                return Err(Error::Frame("B2ND dtype length"));
            }
            let dtype_len = dtype_len as usize;
            let end = pos
                .checked_add(dtype_len)
                .ok_or(Error::Frame("B2ND dtype length"))?;
            if end > data.len() {
                return Err(Error::Frame("B2ND metadata length"));
            }
            let dtype = String::from_utf8_lossy(&data[pos..end]).into_owned();
            pos = end;
            (dtype, dtype_format, true)
        };

        let meta = Self {
            shape,
            chunkshape,
            blockshape,
            dtype,
            dtype_format,
        };
        Ok(B2ndMetaDecode {
            meta,
            consumed: pos,
            dtype_present,
        })
    }

    fn deserialize_inner(data: &[u8], legacy_dtype: Option<String>) -> Result<Self, Error> {
        Self::deserialize_inner_with_info(data, legacy_dtype).map(|decoded| decoded.meta)
    }

    fn deserialize_inner_with_info(
        data: &[u8],
        legacy_dtype: Option<String>,
    ) -> Result<B2ndMetaDecode, Error> {
        let mut pos = 0usize;
        let fields = read_array_header(data, &mut pos)?;
        if fields != 7 && !(fields == 5 && legacy_dtype.is_some()) {
            return Err(Error::Frame("B2ND metadata"));
        }
        let version = read_fixint(data, &mut pos)?;
        if version != B2ND_METALAYER_VERSION {
            return Err(Error::Frame("unsupported B2ND metalayer version"));
        }
        let ndim = read_fixint(data, &mut pos)? as usize;
        if ndim > B2ND_MAX_DIM {
            return Err(Error::Frame("wrong number of B2ND dimensions"));
        }

        expect_array_header(data, &mut pos, ndim)?;
        let mut shape = Vec::with_capacity(ndim);
        for _ in 0..ndim {
            expect_byte(data, &mut pos, 0xd3)?;
            shape.push(read_i64(data, &mut pos)?);
        }

        expect_array_header(data, &mut pos, ndim)?;
        let mut chunkshape = Vec::with_capacity(ndim);
        for _ in 0..ndim {
            expect_byte(data, &mut pos, 0xd2)?;
            chunkshape.push(read_i32(data, &mut pos)?);
        }

        expect_array_header(data, &mut pos, ndim)?;
        let mut blockshape = Vec::with_capacity(ndim);
        for _ in 0..ndim {
            expect_byte(data, &mut pos, 0xd2)?;
            blockshape.push(read_i32(data, &mut pos)?);
        }

        let (dtype, dtype_format, dtype_present) = match legacy_dtype {
            Some(dtype) if pos == data.len() || fields == 5 => {
                if pos != data.len() {
                    return Err(Error::Frame("B2ND metadata length"));
                }
                (dtype, DTYPE_NUMPY_FORMAT, false)
            }
            _ => {
                let dtype_format = read_fixint(data, &mut pos)? as i8;
                expect_byte(data, &mut pos, 0xdb)?;
                let dtype_len = read_i32(data, &mut pos)?;
                if dtype_len < 0 {
                    return Err(Error::Frame("B2ND dtype length"));
                }
                let dtype_len = dtype_len as usize;
                let end = pos
                    .checked_add(dtype_len)
                    .ok_or(Error::Frame("B2ND dtype length"))?;
                if end > data.len() {
                    return Err(Error::Frame("B2ND metadata length"));
                }
                let dtype = std::str::from_utf8(&data[pos..end])
                    .map_err(|_| Error::Invalid("B2ND dtype is not UTF-8"))?
                    .to_string();
                // As in C, more bytes may follow: a metalayer keeps its size when a
                // shorter dtype is stored in it.
                pos = end;
                (dtype, dtype_format, true)
            }
        };

        let meta = Self::new(shape, chunkshape, blockshape, dtype, dtype_format)?;
        Ok(B2ndMetaDecode {
            meta,
            consumed: pos,
            dtype_present,
        })
    }
}

impl B2ndArray {
    fn from_parts(meta: B2ndMeta, schunk: Schunk) -> Self {
        Self { meta, schunk }
    }

    /// Build a b2nd array filled with zeros, stored as Blosc2 special chunks.
    pub fn zeros(meta: B2ndMeta, cparams: CParams, dparams: DParams) -> Result<Self, Error> {
        Self::zeros_with_metalayers(meta, cparams, dparams, &[])
    }

    /// Build a zero-filled b2nd array and attach extra fixed-size metalayers.
    pub fn zeros_with_metalayers(
        meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
    ) -> Result<Self, Error> {
        Self::from_special(meta, cparams, dparams, BLOSC2_SPECIAL_ZERO, metalayers)
    }

    /// Build a b2nd array filled with uninitialized bytes, stored as Blosc2
    /// special chunks.
    pub fn uninit(meta: B2ndMeta, cparams: CParams, dparams: DParams) -> Result<Self, Error> {
        Self::uninit_with_metalayers(meta, cparams, dparams, &[])
    }

    /// Build an uninitialized b2nd array and attach extra fixed-size metalayers.
    pub fn uninit_with_metalayers(
        meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
    ) -> Result<Self, Error> {
        Self::from_special(meta, cparams, dparams, BLOSC2_SPECIAL_UNINIT, metalayers)
    }

    /// Build a b2nd array with uninitialized storage.
    pub fn empty(meta: B2ndMeta, cparams: CParams, dparams: DParams) -> Result<Self, Error> {
        Self::empty_with_metalayers(meta, cparams, dparams, &[])
    }

    /// Build an empty b2nd array and attach extra fixed-size metalayers.
    pub fn empty_with_metalayers(
        meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
    ) -> Result<Self, Error> {
        Self::zeros_with_metalayers(meta, cparams, dparams, metalayers)
    }

    /// Build a b2nd array filled with NaNs, stored as Blosc2 special chunks.
    /// Materializing the data requires a 4- or 8-byte floating-point item.
    pub fn nans(meta: B2ndMeta, cparams: CParams, dparams: DParams) -> Result<Self, Error> {
        Self::nans_with_metalayers(meta, cparams, dparams, &[])
    }

    /// Build a NaN-filled b2nd array and attach extra fixed-size metalayers.
    pub fn nans_with_metalayers(
        meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
    ) -> Result<Self, Error> {
        if cparams.typesize != 4 && cparams.typesize != 8 {
            return Err(Error::Chunk("NaN special only valid for 4 or 8 byte types"));
        }
        Self::from_special(meta, cparams, dparams, BLOSC2_SPECIAL_NAN, metalayers)
    }

    fn nans_unchecked_with_metalayers(
        meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
    ) -> Result<Self, Error> {
        Self::from_special(meta, cparams, dparams, BLOSC2_SPECIAL_NAN, metalayers)
    }

    /// Build a b2nd array filled with one repeated item value.
    pub fn full(
        meta: B2ndMeta,
        value: &[u8],
        cparams: CParams,
        dparams: DParams,
    ) -> Result<Self, Error> {
        Self::full_with_metalayers(meta, value, cparams, dparams, &[])
    }

    /// Build a repeat-value b2nd array and attach extra fixed-size metalayers.
    pub fn full_with_metalayers(
        meta: B2ndMeta,
        value: &[u8],
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
    ) -> Result<Self, Error> {
        let typesize = b2nd_cparams_typesize(&cparams)?;
        if value.len() != typesize {
            return Err(Error::Invalid(
                "B2ND fill value size does not match typesize",
            ));
        }
        Self::from_repeatval(meta, value, cparams, dparams, metalayers)
    }

    fn from_special(
        meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
        special: u8,
        metalayers: &[(&str, &[u8])],
    ) -> Result<Self, Error> {
        let mut schunk = schunk_for_array(&meta, cparams, dparams, metalayers)?;
        let stored_nitems = stored_nitems(&meta)?;
        let chunk_nbytes = schunk.chunksize;
        schunk.fill_special(stored_nitems, special, chunk_nbytes)?;

        Ok(Self::from_parts(meta, schunk))
    }

    fn from_repeatval(
        meta: B2ndMeta,
        value: &[u8],
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
    ) -> Result<Self, Error> {
        let mut schunk = schunk_for_array(&meta, cparams, dparams, metalayers)?;
        let stored_nitems = stored_nitems(&meta)?;
        let chunk_nbytes = schunk.chunksize;
        schunk.fill_repeatval(stored_nitems, value, chunk_nbytes)?;

        Ok(Self::from_parts(meta, schunk))
    }

    /// Build a b2nd array from a dense row-major C buffer.
    ///
    /// The buffer must contain `meta.nitems() * cparams.typesize` bytes laid out
    /// in C order. Data is split into chunks and blocks, compressed with
    /// `cparams`, and written to a new super-chunk that carries `meta` as the
    /// `b2nd` metalayer.
    pub fn from_dense_buffer(
        meta: B2ndMeta,
        data: &[u8],
        cparams: CParams,
        dparams: DParams,
    ) -> Result<Self, Error> {
        Self::from_cbuffer_with_metalayers(meta, data, cparams, dparams, &[])
    }

    /// Build a b2nd array from a dense row-major C buffer and attach extra
    /// fixed-size metalayers after the b2nd descriptor.
    pub fn from_cbuffer_with_metalayers(
        meta: B2ndMeta,
        data: &[u8],
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
    ) -> Result<Self, Error> {
        Self::from_cbuffer_in(meta, data, cparams, dparams, metalayers, None)
    }

    fn from_cbuffer_in(
        meta: B2ndMeta,
        data: &[u8],
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
        file: Option<NewFile<'_>>,
    ) -> Result<Self, Error> {
        meta.validate()?;
        let typesize = b2nd_cparams_typesize(&cparams)?;
        b2nd_validate_cparams_for_array(&cparams)?;
        let expected_len = meta
            .nitems()?
            .checked_mul(typesize)
            .ok_or(Error::Invalid("B2ND buffer too large"))?;
        if data.len() < expected_len {
            return Err(Error::Invalid(
                "B2ND buffer size does not match shape and typesize",
            ));
        }

        let schunk = schunk_for_array(&meta, cparams, dparams, metalayers)?;
        let chunk_nbytes = schunk.chunksize;
        let layout = B2ndLayout::new(&meta, typesize)?;
        let chunk_grid = chunk_grid(&meta)?;
        let mut array = SchunkBuilder::new(schunk, file)?;
        let mut writer = array.chunk_writer();
        for linear_chunk in 0..product_usize(&chunk_grid)? {
            let chunk_index = unravel_index(linear_chunk, &chunk_grid);
            let mut chunk = vec![0u8; chunk_nbytes];
            let nthreads = writer.nthreads();
            copy_dense_to_chunk(&meta, data, &layout, &chunk_index, &mut chunk, nthreads)?;
            array.append(writer.compress(linear_chunk, &chunk)?.into())?;
        }
        Ok(Self::from_parts(meta, array.finish()?))
    }

    /// Reinterpret a super-chunk as a b2nd array by reading its `b2nd`
    /// metalayer.
    ///
    /// The super-chunk must have all chunks of the shape, and their size must fit the
    /// chunkshape and the typesize. It may have more chunks. If its chunks have different
    /// sizes, only the data accessors check them.
    pub fn from_schunk(schunk: Schunk) -> Result<Self, Error> {
        let meta = meta_of_schunk(&schunk)?;
        check_schunk_matches_meta(&meta, &schunk)?;
        Ok(Self::from_parts(meta, schunk))
    }

    /// Build a b2nd array from a serialized contiguous frame.
    pub fn from_contiguous_frame(frame: &[u8]) -> Result<Self, Error> {
        Self::from_schunk(Schunk::from_contiguous_frame(frame)?)
    }

    /// Open a b2nd array from a contiguous frame file or sparse frame
    /// directory on disk.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::open_frame_at(path, 0)
    }

    /// Open a b2nd array from a contiguous frame embedded at `offset` bytes in
    /// a file.
    pub fn open_frame_at(path: impl AsRef<Path>, offset: u64) -> Result<Self, Error> {
        Self::open_with(path, offset, StdioParams::default())
    }

    /// Open an array with or without file locking, see [`Schunk::open_with`]. With it, items
    /// are always read from the present version of the array, also if another process gave it
    /// another shape.
    pub fn open_with(
        path: impl AsRef<Path>,
        offset: u64,
        params: StdioParams,
    ) -> Result<Self, Error> {
        let schunk = Schunk::open_with(path, offset, params)?;
        Self::from_schunk(schunk)
    }

    /// Wait until the array is on the disk, see [`Schunk::flush`].
    pub fn flush(&self) -> Result<(), Error> {
        self.schunk.flush()
    }

    /// Serialize the array as a contiguous in-memory frame.
    pub fn to_contiguous_frame(&self) -> Result<Vec<u8>, Error> {
        self.schunk.to_contiguous_frame()
    }

    /// Write the array at `path`, preserving the source storage kind when the
    /// array was opened from a frame.
    pub fn save(&self, path: impl AsRef<Path>) -> Result<(), Error> {
        let path = normalized_path(path.as_ref());
        if path.as_ref().exists() {
            return Err(DESTINATION_EXISTS);
        }
        match self.schunk.storage() {
            FrameStorage::Contiguous => self
                .schunk
                .write_contiguous_frame_path(path.as_ref())
                .map(|_| ()),
            FrameStorage::Sparse => self.save_sframe(path),
        }
    }

    /// Write the array as a sparse frame directory.
    pub fn save_sframe(&self, path: impl AsRef<Path>) -> Result<(), Error> {
        self.schunk.write_sparse_frame_dir(path)
    }

    /// Append the array as a contiguous frame to `path`, returning the frame's
    /// starting byte offset.
    pub fn save_append(&self, path: impl AsRef<Path>) -> Result<u64, Error> {
        self.schunk.append_contiguous_frame_file(path)
    }

    /// Decompress every chunk and assemble a dense row-major C buffer covering
    /// the full array shape. Blocks that hold only padding are skipped, as in C.
    pub fn to_dense_buffer(&self) -> Result<Vec<u8>, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.to_dense_buffer();
        }
        let mut out = zeroed_buffer(self.preflight_dense_cbuffer_len()?)?;
        self.read_dense_into(&mut out)?;
        Ok(out)
    }

    /// Read all items into `out`, which has exactly the size of the array.
    fn read_dense_into(&self, out: &mut [u8]) -> Result<(), Error> {
        if self.preflight_chunk_count()? == 0 {
            return Ok(());
        }
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        let start = vec![0; self.meta.ndim()];
        let slice = validate_slice_bounds(&self.meta, &start, &self.meta.shape)?;
        self.read_slice_chunks(&slice, &self.meta.shape, out, typesize, false)
    }

    /// Shape of the original data in items per dimension.
    pub fn shape(&self) -> &[i64] {
        &self.meta.shape
    }

    /// Shape of each chunk in items per dimension.
    pub fn chunkshape(&self) -> &[i32] {
        &self.meta.chunkshape
    }

    /// Shape of each block in items per dimension.
    pub fn blockshape(&self) -> &[i32] {
        &self.meta.blockshape
    }

    /// Return a human-readable summary of the b2nd metadata.
    pub fn format_meta(&self) -> String {
        format!(
            "shape: {:?}\nchunkshape: {:?}\nblockshape: {:?}\ndtype: {}\ndtype_format: {}\ntypesize: {}",
            self.meta.shape,
            self.meta.chunkshape,
            self.meta.blockshape,
            self.meta.dtype,
            self.meta.dtype_format,
            self.schunk.cparams.typesize
        )
    }

    /// Return a chunk-compatible metadata view with singleton dimensions
    /// inserted wherever `axes` is true.
    ///
    /// The number of `false` entries must match the current rank. Like
    /// C-Blosc2's b2nd view helpers, this rejects arrays carrying fixed-size
    /// metalayers other than the b2nd descriptor.
    ///
    /// The returned array has independent metadata but shares chunk backing
    /// with the source for B2ND methods. Its public [`Schunk::chunks`] needs a copy
    /// of all compressed chunks, so making a view takes that much time and memory,
    /// unlike in C.
    ///
    /// Plugins that depend on the block shape see the one of the view, as in C.
    /// Views of ZFP arrays give an error for compressed blocks, and so can those of
    /// NDCELL and NDMEAN arrays. Views of NDLZ arrays can be read but usually not
    /// written. Use [`Self::to_dense_buffer`] on the source and
    /// [`Self::from_dense_buffer`] for such arrays instead.
    pub fn expand_dims_view(&self, axes: &[bool]) -> Result<Self, Error> {
        self.ensure_viewable_metalayers()?;
        if axes.len() > B2ND_MAX_DIM {
            return Err(Error::Invalid("Invalid B2ND ndim"));
        }
        let retained = axes.iter().filter(|&&axis| !axis).count();
        if retained != self.meta.ndim() {
            return Err(Error::Invalid(
                "B2ND expand_dims axes do not match array rank",
            ));
        }

        let mut old_axis = 0usize;
        let mut meta = self.meta.clone();
        meta.shape.clear();
        meta.chunkshape.clear();
        meta.blockshape.clear();
        for &insert_axis in axes {
            if insert_axis {
                meta.shape.push(1);
                meta.chunkshape.push(1);
                meta.blockshape.push(1);
            } else {
                meta.shape.push(self.meta.shape[old_axis]);
                meta.chunkshape.push(self.meta.chunkshape[old_axis]);
                meta.blockshape.push(self.meta.blockshape[old_axis]);
                old_axis += 1;
            }
        }
        self.view_with_meta(meta)
    }

    /// Return a chunk-compatible metadata view with every singleton dimension
    /// removed.
    ///
    /// The returned array has independent metadata but shares chunk backing
    /// with the source for B2ND methods. As for [`Self::expand_dims_view`], the
    /// compressed chunks are copied.
    pub fn squeeze_view(&self) -> Result<Self, Error> {
        let axes: Vec<bool> = self.meta.shape.iter().map(|&dim| dim == 1).collect();
        self.squeeze_index_view(&axes)
    }

    /// Return a chunk-compatible metadata view with selected singleton
    /// dimensions removed.
    ///
    /// Selected dimensions must have shape equal to one. Their chunkshape and
    /// blockshape must be one too: the view shares the compressed chunks, so
    /// dropping a padded dimension would change the item layout and is an
    /// error. [`Self::slice`] keeps the source chunkshape; use
    /// [`Self::slice_with_meta`] or [`Self::copy_with_meta`] with a chunkshape
    /// of one in the dropped dimensions first. As for [`Self::expand_dims_view`],
    /// the compressed chunks are copied.
    pub fn squeeze_index_view(&self, axes: &[bool]) -> Result<Self, Error> {
        self.ensure_viewable_metalayers()?;
        if axes.len() != self.meta.ndim() {
            return Err(Error::Invalid("B2ND squeeze axes do not match array rank"));
        }

        let mut meta = self.meta.clone();
        meta.shape.clear();
        meta.chunkshape.clear();
        meta.blockshape.clear();
        for (axis, &squeeze_axis) in axes.iter().enumerate() {
            if squeeze_axis {
                if self.meta.shape[axis] != 1 {
                    return Err(Error::OutOfRange(
                        "Cannot squeeze a non-singleton B2ND dimension",
                    ));
                }
            } else {
                meta.shape.push(self.meta.shape[axis]);
                meta.chunkshape.push(self.meta.chunkshape[axis]);
                meta.blockshape.push(self.meta.blockshape[axis]);
            }
        }
        self.view_with_meta(meta)
    }

    /// Return a dense row-major buffer for the half-open item slice
    /// `start..stop` in each dimension.
    ///
    /// Only the blocks that the slice touches are decompressed, but always as a
    /// whole. As in C, a small file can hold blocks of up to 512 MB, so reading one
    /// item of an untrusted array can take a while. Check [`Self::blockshape`] first.
    pub fn get_slice(&self, start: &[i64], stop: &[i64]) -> Result<Vec<u8>, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.get_slice(start, stop);
        }
        let slice = validate_slice_bounds(&self.meta, start, stop)?;
        self.slice_to_dense_buffer(start, stop, &slice.extents_as_i64)
    }

    /// Return the linear chunk indexes touched by the half-open item slice
    /// `start..stop`, matching C-Blosc2 `b2nd_get_slice_nchunks`: there are none for a
    /// slice without items, and `stop` may be past the end.
    pub fn get_slice_nchunks(&self, start: &[i64], stop: &[i64]) -> Result<Vec<i64>, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.get_slice_nchunks(start, stop);
        }
        slice_nchunks(&self.meta, &self.schunk, start, stop)
    }

    /// Return the half-open item slice `start..stop` as a new b2nd array.
    ///
    /// The new array keeps this array's chunkshape, blockshape, dtype and
    /// compression/decompression parameters.
    pub fn slice(&self, start: &[i64], stop: &[i64]) -> Result<Self, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.slice(start, stop);
        }
        self.slice_with_meta(
            start,
            stop,
            self.meta.clone(),
            self.schunk.cparams.clone(),
            self.schunk.dparams.clone(),
        )
    }

    /// Return the half-open item slice `start..stop` as a new b2nd array using
    /// caller-provided destination metadata and compression parameters.
    ///
    /// The returned shape is always `stop - start`; `meta` supplies chunkshape,
    /// blockshape, dtype and dtype_format, mirroring C-Blosc2's destination
    /// context behavior for `b2nd_get_slice`.
    pub fn slice_with_meta(
        &self,
        start: &[i64],
        stop: &[i64],
        meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
    ) -> Result<Self, Error> {
        self.slice_with_meta_and_metalayers(start, stop, meta, cparams, dparams, &[])
    }

    /// Return the half-open item slice `start..stop` as a new b2nd array using
    /// caller-provided destination metadata, compression parameters and
    /// fixed-size user metalayers.
    ///
    /// `meta.shape` is overwritten with `stop - start`; `metalayers` are
    /// attached after the managed `b2nd` descriptor.
    ///
    /// Only the chunks being copied are unpacked at one time. They are taken over as they
    /// are where the slice has the same chunks as this array.
    pub fn slice_with_meta_and_metalayers(
        &self,
        start: &[i64],
        stop: &[i64],
        meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
    ) -> Result<Self, Error> {
        self.slice_in(start, stop, meta, cparams, dparams, metalayers, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn slice_in(
        &self,
        start: &[i64],
        stop: &[i64],
        mut meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
        metalayers: &[(&str, &[u8])],
        file: Option<NewFile<'_>>,
    ) -> Result<Self, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.slice_in(start, stop, meta, cparams, dparams, metalayers, file);
        }
        let slice = validate_slice_bounds(&self.meta, start, stop)?;
        self.validate_destination_typesize(&cparams)?;
        meta.shape = slice.extents_as_i64;
        let schunk = schunk_for_array(&meta, cparams, dparams, metalayers)?;
        let at = vec![0; start.len()];
        let part = Part {
            array: self,
            start,
            at: &at,
        };
        build_array(meta, schunk, &[part], file)
    }

    /// Items are copied verbatim, so source and destination typesize must agree.
    fn validate_destination_typesize(&self, cparams: &CParams) -> Result<(), Error> {
        if cparams.typesize != self.schunk.cparams.typesize {
            return Err(Error::Invalid(
                "B2ND destination typesize does not match source typesize",
            ));
        }
        Ok(())
    }

    /// A copy of this array in memory, with all metalayers. It needs memory for all compressed
    /// chunks, see [`Schunk::copy_schunk`].
    pub fn copy_array(&self) -> Result<Self, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.copy_array();
        }
        self.copy_with_meta(
            self.meta.clone(),
            self.schunk.cparams.clone(),
            self.schunk.dparams.clone(),
        )
    }

    /// Deep-copy this array using caller-provided destination chunk/block/dtype
    /// metadata and compression parameters.
    ///
    /// `meta.shape` is overwritten with the source shape, mirroring C-Blosc2's
    /// destination context behavior for `b2nd_copy`.
    pub fn copy_with_meta(
        &self,
        meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
    ) -> Result<Self, Error> {
        self.copy_in(meta, cparams, dparams, None)
    }

    fn copy_in(
        &self,
        mut meta: B2ndMeta,
        mut cparams: CParams,
        dparams: DParams,
        file: Option<NewFile<'_>>,
    ) -> Result<Self, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.copy_in(meta, cparams, dparams, file);
        }
        meta.shape = self.meta.shape.clone();
        b2nd_validate_cparams_for_array(&cparams)?;
        self.validate_destination_typesize(&cparams)?;
        cparams.blocksize =
            b2nd_c_context_blocksize(&meta.blockshape, b2nd_cparams_typesize(&cparams)?)?;
        if meta.chunkshape == self.meta.chunkshape && meta.blockshape == self.meta.blockshape {
            let encoded = Some(meta.serialize()?);
            let mut copied = self
                .schunk
                .copy_with_b2nd_metadata(cparams, dparams, encoded, file)?;
            if file.is_none() {
                copied.set_storage(FrameStorage::Sparse);
            }
            return Ok(Self::from_parts(meta, copied));
        }

        let fixed_metalayers = user_fixed_metalayers(&self.schunk);
        let mut schunk = schunk_for_array(&meta, cparams, dparams, &fixed_metalayers)?;
        copy_vlmetalayers(&self.schunk, &mut schunk)?;
        let origin = vec![0; self.meta.ndim()];
        let part = Part {
            array: self,
            start: &origin,
            at: &origin,
        };
        build_array(meta, schunk, &[part], file)
    }

    /// Concatenate two arrays along `axis`, returning a new array.
    ///
    /// The result uses this array's chunkshape, blockshape, dtype and
    /// compression parameters and preserves this array's user metalayers.
    pub fn concatenate(&self, other: &Self, axis: usize) -> Result<Self, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.concatenate(other, axis);
        }
        self.concatenate_with_meta(
            other,
            axis,
            self.meta.clone(),
            self.schunk.cparams.clone(),
            self.schunk.dparams.clone(),
        )
    }

    /// Concatenate `other` onto this array along `axis`, mutating this array.
    ///
    /// This mirrors C-Blosc2's `b2nd_concatenate(..., copy=false, ...)` mode.
    /// Existing user metalayers on this array are preserved.
    ///
    /// The chunks of `other` are added as they are if they have the same shapes, dtype
    /// and compression parameters, and this array ends at a chunk border.
    /// Damaged data in them is then only found when they are read, as in C. The same goes
    /// for chunks that a view cannot decode, see [`Self::expand_dims_view`].
    pub fn concatenate_in_place(&mut self, other: &Self, axis: usize) -> Result<(), Error> {
        // Also because a view of this array could not be read any more once the shape has
        // changed.
        let other = &other.without_frame()?;
        self.atomic_mutation(|array| {
            let mut new_meta = array.meta.clone();
            new_meta.shape = array.concatenated_shape(other, axis)?;
            let mut start = vec![0; array.meta.ndim()];
            start[axis] = array.meta.shape[axis];
            let slice = validate_slice_bounds(&new_meta, &start, &new_meta.shape)?;
            let fill = B2ndFill {
                slice: &slice,
                items: NewItems::Array(other),
            };
            array.resize_and_fill(new_meta.shape.clone(), None, B2ndNewCells::Items(fill))
        })
    }

    /// Concatenate two arrays along `axis` using caller-provided destination
    /// metadata and compression parameters.
    ///
    /// `meta.shape` is overwritten with the concatenated shape. User metalayers
    /// are copied from the first array, matching C-Blosc2's documented result.
    pub fn concatenate_with_meta(
        &self,
        other: &Self,
        axis: usize,
        meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
    ) -> Result<Self, Error> {
        self.concatenate_in(other, axis, meta, cparams, dparams, None)
    }

    fn concatenate_in(
        &self,
        other: &Self,
        axis: usize,
        mut meta: B2ndMeta,
        cparams: CParams,
        dparams: DParams,
        file: Option<NewFile<'_>>,
    ) -> Result<Self, Error> {
        let other = &other.without_frame()?;
        let own = self.present()?;
        let own = own.get();
        meta.shape = own.concatenated_shape(other, axis)?;
        b2nd_validate_cparams_for_array(&cparams)?;
        own.validate_destination_typesize(&cparams)?;
        let fixed_metalayers = user_fixed_metalayers(&own.schunk);
        let mut schunk = schunk_for_array(&meta, cparams, dparams, &fixed_metalayers)?;
        copy_vlmetalayers(&own.schunk, &mut schunk)?;
        let origin = vec![0; own.meta.ndim()];
        let mut behind = origin.clone();
        behind[axis] = own.meta.shape[axis];
        let parts = [(own, &origin), (other, &behind)].map(|(array, at)| Part {
            array,
            start: &origin,
            at,
        });
        build_array(meta, schunk, &parts, file)
    }

    fn concatenated_shape(&self, other: &Self, axis: usize) -> Result<Vec<i64>, Error> {
        let ndim = self.meta.ndim();
        if ndim == 0 || other.meta.ndim() == 0 {
            return Err(Error::Invalid(
                "B2ND concatenation does not support scalar arrays",
            ));
        }
        if axis >= ndim || other.meta.ndim() != ndim {
            return Err(Error::Invalid("B2ND concatenate rank mismatch"));
        }
        if self.schunk.cparams.typesize != other.schunk.cparams.typesize {
            return Err(Error::Invalid("B2ND concatenate typesize mismatch"));
        }
        let mut new_shape = self.meta.shape.clone();
        for dim in 0..ndim {
            if dim == axis {
                new_shape[dim] = new_shape[dim]
                    .checked_add(other.meta.shape[dim])
                    .ok_or(Error::Invalid("B2ND shape too large"))?;
            } else if self.meta.shape[dim] != other.meta.shape[dim] {
                return Err(Error::Invalid("B2ND concatenate shape mismatch"));
            }
        }
        Ok(new_shape)
    }

    /// Return a dense row-major buffer with explicit buffer shape, filling the
    /// leading region with the half-open item slice and leaving padding zeroed.
    pub fn slice_to_dense_buffer(
        &self,
        start: &[i64],
        stop: &[i64],
        buffershape: &[i64],
    ) -> Result<Vec<u8>, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.slice_to_dense_buffer(start, stop, buffershape);
        }
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        let slice = validate_slice_bounds(&self.meta, start, stop)?;
        if buffershape.len() != slice.extents.len() {
            return Err(Error::Invalid("B2ND buffer rank does not match array rank"));
        }
        for (extent, &buffer_dim) in slice.extents_as_i64.iter().zip(buffershape) {
            if buffer_dim < *extent {
                return Err(Error::Invalid(
                    "B2ND buffer shape is smaller than slice shape",
                ));
            }
        }
        let out_len = product_i64(buffershape)?
            .checked_mul(typesize)
            .ok_or(Error::Invalid("B2ND slice too large"))?;
        // The typesize of a damaged frame can ask for far too much memory.
        self.preflight_chunk_count()?;
        if slice.extents.iter().any(|&extent| extent == 0) {
            return zeroed_buffer(out_len);
        }
        let mut out = zeroed_buffer(out_len)?;
        self.read_slice_chunks(&slice, buffershape, &mut out, typesize, true)?;
        Ok(out)
    }

    /// Read the half-open item slice `start..stop` into its place in a larger row-major
    /// buffer of shape `buffershape`, such as one item of a batch or the inside of a padded
    /// array. `out` starts at the first item of the slice and has to reach at least to the
    /// last one. Nothing else in it is written.
    ///
    /// If a chunk cannot be read, the slice may already be partly written.
    pub fn read_slice_into(
        &self,
        start: &[i64],
        stop: &[i64],
        buffershape: &[i64],
        out: &mut [u8],
    ) -> Result<(), Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.read_slice_into(start, stop, buffershape, out);
        }
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        let slice = validate_slice_bounds(&self.meta, start, stop)?;
        if slice.extents.contains(&0) {
            return Ok(());
        }
        validate_slice_buffershape(&slice.extents_as_i64, buffershape)?;
        if out.len() < dense_region_required_len(buffershape, &slice.extents, typesize)? {
            return Err(Error::Invalid("Invalid B2ND destination buffer size"));
        }
        self.read_slice_chunks(&slice, buffershape, out, typesize, false)
    }

    fn preflight_dense_cbuffer_len(&self) -> Result<usize, Error> {
        self.meta.validate()?;
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        self.preflight_chunk_count()?;
        self.meta
            .nitems()?
            .checked_mul(typesize)
            .ok_or(Error::Invalid("B2ND buffer too large"))
    }

    fn preflight_chunk_count(&self) -> Result<usize, Error> {
        preflight_chunk_count(&self.meta, &self.schunk)
    }

    fn checked_chunk_nbytes(&self) -> Result<usize, Error> {
        checked_chunk_nbytes(&self.meta, &self.schunk)
    }

    fn preflight_slice_cbuffer_len_c(
        &self,
        start: &[i64],
        stop: &[i64],
        buffershape: &[i64],
    ) -> Result<usize, Error> {
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        let extents_as_i64 = slice_extents_without_source_bounds(&self.meta, start, stop)?;
        validate_slice_buffershape(&extents_as_i64, buffershape)?;
        if self.meta.nitems()? != 0 && extents_as_i64.iter().all(|&extent| extent != 0) {
            validate_slice_bounds(&self.meta, start, stop)?;
        }
        product_i64(buffershape)?
            .checked_mul(typesize)
            .ok_or(Error::Invalid("B2ND slice too large"))
    }

    /// Overwrite the half-open item slice `start..stop` from a dense row-major
    /// source buffer whose shape is `stop - start`.
    ///
    /// This is one change: if it fails, the array is as before. Only for an array in a file,
    /// a change of more than 48 MB of compressed chunks is done in parts, so that they need
    /// not all be in memory. If it fails after the first part, some chunks have the new items
    /// and others the old ones, and the error says so. The same holds for
    /// [`Self::set_orthogonal_selection`], [`Self::insert`], [`Self::append`] and
    /// [`Self::concatenate_in_place`]; there the array has its new shape after the first part,
    /// and zeros where items are missing.
    pub fn set_slice(&mut self, start: &[i64], stop: &[i64], data: &[u8]) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            let slice = validate_slice_bounds(&array.meta, start, stop)?;
            array.set_slice_from_dense_buffer(start, stop, &slice.extents_as_i64, data)
        })
    }

    /// Overwrite the half-open item slice from the leading region of a dense
    /// row-major source buffer with explicit buffer shape.
    pub fn set_slice_from_dense_buffer(
        &mut self,
        start: &[i64],
        stop: &[i64],
        buffershape: &[i64],
        data: &[u8],
    ) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            let typesize = b2nd_cparams_typesize(&array.schunk.cparams)?;
            let slice = validate_slice_bounds(&array.meta, start, stop)?;
            if buffershape.len() != slice.extents.len() {
                return Err(Error::Invalid("B2ND buffer rank does not match array rank"));
            }
            for (extent, &buffer_dim) in slice.extents_as_i64.iter().zip(buffershape) {
                if buffer_dim < *extent {
                    return Err(Error::Invalid(
                        "B2ND buffer shape is smaller than slice shape",
                    ));
                }
            }
            if slice.extents.iter().any(|&extent| extent == 0) {
                return Ok(());
            }
            let required_len = dense_region_required_len(buffershape, &slice.extents, typesize)?;
            if data.len() < required_len {
                return Err(Error::Invalid(
                    "B2ND slice buffer size does not match slice shape and typesize",
                ));
            }

            array.preflight_chunk_count()?;
            let items = NewItems::Dense { buffershape, data };
            let fill = B2ndFill {
                slice: &slice,
                items,
            };
            array.write_slice(&fill, Some(0))
        })
    }

    /// Store the items of `fill` from its chunk `next` on, in parts if there are many. If
    /// that is not the first chunk, a part is there already.
    fn write_slice(&mut self, fill: &B2ndFill<'_>, mut next: Option<usize>) -> Result<(), Error> {
        while let Some(from) = next {
            let mut write = || {
                let updates;
                {
                    let chunks = self.schunk.chunk_snapshot()?;
                    let mut reader = chunks.unmasked_reader();
                    (updates, next) =
                        self.chunks_with_slice(&self.meta, fill, from, |idx| reader.read(idx))?;
                    // Else the change would have to copy the table of all chunks.
                }
                self.schunk.replace_chunks(updates)
            };
            write().map_err(|err| if from == 0 { err } else { Error::PartlyWritten })?;
        }
        Ok(())
    }

    /// Read single items, one after another in the order of `coords`. These are positions
    /// in the row-major array; they can be unsorted, and repeated.
    pub fn select_sparse(&self, coords: &[i64]) -> Result<Vec<u8>, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.select_sparse(coords);
        }
        let nbytes = coords
            .len()
            .checked_mul(b2nd_cparams_typesize(&self.schunk.cparams)?)
            .ok_or(Error::Invalid("B2ND selection too large"))?;
        let mut out = Vec::new();
        let buffer = &mut out;
        self.select_sparse_into(coords, move || {
            *buffer = zeroed_buffer(nbytes)?;
            Ok(buffer)
        })?;
        Ok(out)
    }

    /// [`Self::select_sparse`] into what `out` returns, which must have room for the
    /// items. It is called after all checks, as damaged frames can have huge items.
    fn select_sparse_into<'a>(
        &self,
        coords: &[i64],
        out: impl FnOnce() -> Result<&'a mut [u8], Error>,
    ) -> Result<(), Error> {
        if coords.is_empty() {
            return Ok(());
        }
        let nitems = self.meta.nitems()?;
        let is_valid = |&coord: &i64| usize::try_from(coord).is_ok_and(|coord| coord < nitems);
        if !coords.iter().all(is_valid) {
            return Err(Error::OutOfRange("B2ND item coordinate out of bounds"));
        }
        self.preflight_chunk_count()?;
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        let layout = B2ndLayout::new(&self.meta, typesize)?;
        let chunk_nbytes = self.checked_chunk_nbytes()?;
        // For every axis: its length, that of a chunk and of a block, and how far apart
        // two neighbours in the grid of chunks, that of blocks, and in a block are stored.
        let chunk_grid = chunk_grid(&self.meta)?;
        let mut axes = Vec::with_capacity(self.meta.ndim());
        let mut item_stride = 1usize;
        let mut block_stride = layout.block_nitems;
        let mut chunk_stride = chunk_nbytes / typesize;
        for dim in (0..self.meta.ndim()).rev() {
            let block = self.meta.blockshape[dim] as usize;
            axes.push((
                self.meta.shape[dim] as usize,
                self.meta.chunkshape[dim] as usize,
                block,
                [chunk_stride, block_stride, item_stride],
            ));
            item_stride *= block;
            block_stride *= layout.blocks_in_chunk[dim];
            // There are as many chunks, so this only is too large if there are not enough.
            chunk_stride = chunk_stride
                .checked_mul(chunk_grid[dim])
                .filter(|&stride| i64::try_from(stride).is_ok())
                .ok_or(Error::Invalid("B2ND chunk index overflow"))?;
        }
        let stored: Vec<i64> = coords
            .iter()
            .map(|&coord| {
                let mut rest = coord as usize;
                let mut stored = 0;
                for &(shape, chunk, block, [chunk_stride, block_stride, item_stride]) in &axes {
                    let index = rest % shape;
                    rest /= shape;
                    let local = index % chunk;
                    stored += index / chunk * chunk_stride
                        + local / block * block_stride
                        + local % block * item_stride;
                }
                stored as i64
            })
            .collect();
        self.schunk
            .sparse_items_of_array(&stored, chunk_nbytes, out)
    }

    /// Return a dense row-major buffer for an orthogonal selection.
    pub fn select_orthogonal(&self, selection: &[Vec<i64>]) -> Result<Vec<u8>, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.select_orthogonal(selection);
        }
        let (coords, extents, out_shape) = validate_orthogonal_selection(&self.meta, selection)?;
        self.get_orthogonal_selection_cbuffer_with_validated(&coords, &extents, &out_shape)
    }

    /// Return a dense row-major buffer for an orthogonal selection with an
    /// explicit output buffer shape, filling its leading region with the
    /// selection and leaving padding zeroed.
    pub fn orthogonal_selection_to_dense_buffer(
        &self,
        selection: &[Vec<i64>],
        buffershape: &[i64],
    ) -> Result<Vec<u8>, Error> {
        let present = self.present()?;
        if let Some(array) = &present.other {
            return array.orthogonal_selection_to_dense_buffer(selection, buffershape);
        }
        let (coords, extents, _) = validate_orthogonal_selection(&self.meta, selection)?;
        self.get_orthogonal_selection_cbuffer_with_validated(&coords, &extents, buffershape)
    }

    fn get_orthogonal_selection_cbuffer_with_validated(
        &self,
        coords: &[Vec<usize>],
        extents: &[usize],
        buffershape: &[i64],
    ) -> Result<Vec<u8>, Error> {
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        validate_orthogonal_buffershape(buffershape, extents)?;
        let out_len = product_i64(buffershape)?
            .checked_mul(typesize)
            .ok_or(Error::Invalid("B2ND selection too large"))?;
        self.preflight_chunk_count()?;
        let mut out = zeroed_buffer(out_len)?;
        if extents.iter().any(|&extent| extent == 0) {
            return Ok(out);
        }
        self.read_orthogonal_selection_chunks(coords, buffershape, &mut out, typesize)?;
        Ok(out)
    }

    /// Copy a rectangular slice into the leading region of `out`, one chunk at a
    /// time, decompressing only the blocks that intersect the slice. Nothing else of
    /// `out` is written. `is_zeroed` tells that the region has only zeros so far.
    fn read_slice_chunks(
        &self,
        slice: &B2ndSlice,
        buffershape: &[i64],
        out: &mut [u8],
        typesize: usize,
        is_zeroed: bool,
    ) -> Result<(), Error> {
        // Threads write to `out` at once, so no two items may have the same place.
        validate_slice_buffershape(&slice.extents_as_i64, buffershape)?;
        self.preflight_chunk_count()?;
        let chunk_grid = chunk_grid(&self.meta)?;
        let ndim = self.meta.ndim();
        let layout = B2ndLayout::new(&self.meta, typesize)?;
        let chunk_nbytes = self.checked_chunk_nbytes()?;
        let nblocks = product_usize(&layout.blocks_in_chunk)?;
        let dst_strides = byte_strides_i64(buffershape, typesize)?;

        let mut first_chunk = vec![0usize; ndim];
        let mut chunk_counts = vec![0usize; ndim];
        for dim in 0..ndim {
            let chunk = self.meta.chunkshape[dim] as usize;
            first_chunk[dim] = slice.starts[dim] / chunk;
            let last_chunk = (slice.starts[dim] + slice.extents[dim] - 1) / chunk;
            chunk_counts[dim] = last_chunk - first_chunk[dim] + 1;
        }

        /// What the slice needs from one chunk.
        struct Part {
            chunk: usize,
            maskout: Option<Vec<bool>>,
            /// Intersection of the slice with the chunk, in chunk-local items.
            start: Vec<usize>,
            extents: Vec<usize>,
            /// Origin of that intersection in the output buffer, in items.
            dst_start: Vec<usize>,
        }
        let part_of = |touched: usize| -> Result<Part, Error> {
            let mut chunk_index = unravel_index(touched, &chunk_counts);
            let mut local_start = vec![0usize; ndim];
            let mut extents = vec![0usize; ndim];
            let mut dst_start = vec![0usize; ndim];
            let mut first_block = vec![0usize; ndim];
            let mut block_counts = vec![0usize; ndim];
            for dim in 0..ndim {
                let chunk = self.meta.chunkshape[dim] as usize;
                let block = self.meta.blockshape[dim] as usize;
                chunk_index[dim] += first_chunk[dim];
                let chunk_start = chunk_index[dim] * chunk;
                let slice_stop = slice.starts[dim] + slice.extents[dim];
                let start = chunk_start.max(slice.starts[dim]);
                let stop = slice_stop.min(chunk_start.saturating_add(chunk));
                local_start[dim] = start - chunk_start;
                extents[dim] = stop - start;
                dst_start[dim] = start - slice.starts[dim];
                first_block[dim] = local_start[dim] / block;
                let last_block = (local_start[dim] + extents[dim] - 1) / block;
                block_counts[dim] = last_block - first_block[dim] + 1;
            }
            let mut maskout = None;
            if block_counts != layout.blocks_in_chunk {
                let maskout = maskout.insert(vec![true; nblocks]);
                for touched_block in 0..product_usize(&block_counts)? {
                    let mut block_index = unravel_index(touched_block, &block_counts);
                    for dim in 0..ndim {
                        block_index[dim] += first_block[dim];
                    }
                    maskout[ravel_index(&block_index, &layout.blocks_in_chunk)?] = false;
                }
            }
            Ok(Part {
                chunk: ravel_index(&chunk_index, &chunk_grid)?,
                maskout,
                start: local_start,
                extents,
                dst_start,
            })
        };

        let chunks = self.schunk.chunk_snapshot()?;
        let mut reader = chunks.unmasked_reader();
        let fetcher = reader.fetcher();
        fetcher.in_order(
            product_usize(&chunk_counts)?,
            |touched, reads| {
                let part = part_of(touched)?;
                let chunk = fetcher.fetch_blocks(part.chunk, part.maskout.as_ref(), reads)?;
                Ok((chunk, part))
            },
            |_, (chunk, part)| {
                let maskout = part.maskout.as_ref();
                let dest = SharedBytes::new(out);
                let sizes = (chunk_nbytes, layout.block_nitems * typesize);
                let use_block = |nblock: usize, block: &[u8]| {
                    // SAFETY: each block has other items of the chunk, and each item has its
                    // own place in a buffer of a valid shape.
                    unsafe {
                        copy_block_to_dense(
                            &self.meta,
                            &layout,
                            (nblock, block),
                            &part.start,
                            &part.extents,
                            &dest,
                            &part.dst_start,
                            &dst_strides,
                        )
                    }
                };
                if reader.decode_each_block(part.chunk, &chunk, maskout, sizes, use_block)? {
                    return Ok(());
                }
                let chunk = reader.decode_unless_zero(part.chunk, &chunk, maskout, chunk_nbytes)?;
                let Some(chunk) = chunk else {
                    if is_zeroed {
                        return Ok(());
                    }
                    let dst = Strided {
                        data: &mut *out,
                        start: dense_offset(&part.dst_start, &vec![0; ndim], &dst_strides)?,
                        strides: &dst_strides,
                    };
                    return zero_box(dst, &part.extents, typesize);
                };
                if chunk.len() != chunk_nbytes {
                    return Err(CHUNK_SIZE_MISMATCH);
                }
                copy_chunk_region_to_dense(
                    &self.meta,
                    &layout,
                    &chunk,
                    &part.start,
                    &part.extents,
                    out,
                    &part.dst_start,
                    &dst_strides,
                )
            },
        )
    }

    fn read_orthogonal_selection_chunks(
        &self,
        coords: &[Vec<usize>],
        buffershape: &[i64],
        out: &mut [u8],
        typesize: usize,
    ) -> Result<(), Error> {
        let chunk_grid = chunk_grid(&self.meta)?;
        if self.preflight_chunk_count()? == 0 {
            // The sizes inside a chunk are not limited then.
            return Ok(());
        }
        let layout = B2ndLayout::new(&self.meta, typesize)?;
        let chunk_nbytes = self.checked_chunk_nbytes()?;
        let nblocks = product_usize(&layout.blocks_in_chunk)?;
        let dst_strides = byte_strides_i64(buffershape, typesize)?;
        let plan = OrthogonalPlan::new(&self.meta, &layout, coords, &dst_strides)?;

        let chunks = self.schunk.chunk_snapshot()?;
        let mut reader = chunks.unmasked_reader();
        let fetcher = reader.fetcher();
        fetcher.in_order(
            plan.nchunks()?,
            |touched, reads| {
                let (linear_chunk, runs) = plan.chunk(&chunk_grid, touched)?;
                let maskout = OrthogonalPlan::maskout(&runs, nblocks)?;
                let chunk = fetcher.fetch_blocks(linear_chunk, Some(&maskout), reads)?;
                Ok((chunk, maskout))
            },
            |touched, (chunk, maskout)| {
                let (linear_chunk, runs) = plan.chunk(&chunk_grid, touched)?;
                let chunk = reader.decode_blocks(linear_chunk, &chunk, Some(&maskout))?;
                if chunk.len() != chunk_nbytes {
                    return Err(CHUNK_SIZE_MISMATCH);
                }
                plan.for_each_run(&runs, |src, dst, len| {
                    copy_run(chunk.get(src..src + len)?, 0, out, dst, len)
                })
            },
        )
    }

    /// Overwrite an orthogonal selection from a dense row-major source buffer.
    pub fn set_orthogonal_selection(
        &mut self,
        selection: &[Vec<i64>],
        data: &[u8],
    ) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            let (coords, extents, out_shape) =
                validate_orthogonal_selection(&array.meta, selection)?;
            array.set_orthogonal_selection_cbuffer_with_validated(
                &coords, &extents, &out_shape, data,
            )
        })
    }

    /// Overwrite an orthogonal selection from the leading region of a dense
    /// row-major source buffer with explicit buffer shape.
    pub fn set_orthogonal_selection_from_dense_buffer(
        &mut self,
        selection: &[Vec<i64>],
        buffershape: &[i64],
        data: &[u8],
    ) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            let (coords, extents, _) = validate_orthogonal_selection(&array.meta, selection)?;
            array.set_orthogonal_selection_cbuffer_with_validated(
                &coords,
                &extents,
                buffershape,
                data,
            )
        })
    }

    fn set_orthogonal_selection_cbuffer_with_validated(
        &mut self,
        coords: &[Vec<usize>],
        extents: &[usize],
        buffershape: &[i64],
        data: &[u8],
    ) -> Result<(), Error> {
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        validate_orthogonal_buffershape(buffershape, extents)?;
        let is_empty = extents.contains(&0);
        // Like in C, the end of the buffer after the last selected item may be missing.
        let required_len = match is_empty {
            true => 0,
            false => dense_region_required_len(buffershape, extents, typesize)?,
        };
        let full_len = product_i64(buffershape)?
            .checked_mul(typesize)
            .ok_or(Error::Invalid("B2ND selection too large"))?;
        if data.len() < required_len || data.len() > full_len {
            return Err(Error::Invalid(
                "B2ND selection buffer size does not match selection shape and typesize",
            ));
        }
        if is_empty {
            return Ok(());
        }
        self.atomic_mutation(|array| {
            array.update_orthogonal_chunks_from_dense(coords, buffershape, data, typesize)
        })
    }

    fn set_orthogonal_selection_cbuffer_c_from(
        &mut self,
        selection: &[Vec<i64>],
        buffershape: &[i64],
        data: &[u8],
        buffersize: usize,
    ) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            let (coords, extents, _) = validate_orthogonal_selection(&array.meta, selection)?;
            validate_orthogonal_buffershape(buffershape, &extents)?;
            let typesize = b2nd_cparams_typesize(&array.schunk.cparams)?;
            if extents.iter().any(|&extent| extent == 0) {
                return Ok(());
            }
            let required_len = dense_region_required_len(buffershape, &extents, typesize)?;
            let data = data
                .get(..buffersize)
                .and_then(|data| data.get(..required_len))
                .ok_or(Error::TooSmall("B2ND selection buffer too small"))?;
            array.atomic_mutation(|array| {
                array.update_orthogonal_chunks_from_dense(&coords, buffershape, data, typesize)
            })
        })
    }

    /// Resize the array, preserving the overlapping prefix region and zero-filling
    /// new cells.
    pub fn resize(&mut self, new_shape: Vec<i64>) -> Result<(), Error> {
        self.resize_with_start(new_shape, None)
    }

    /// Resize the array at `start`, following C-Blosc2 `b2nd_resize`
    /// semantics. `None` resizes at the array end in each dimension.
    ///
    /// If somebody else has given the array in the file another shape than this one knew,
    /// nothing is resized, but this one has that shape after the error.
    pub fn resize_with_start(
        &mut self,
        new_shape: Vec<i64>,
        start: Option<&[i64]>,
    ) -> Result<(), Error> {
        let known_shape = self.meta.shape.clone();
        self.atomic_mutation(|array| {
            // Else items could be removed that somebody else has just added.
            if array.meta.shape != known_shape {
                return Err(SHAPE_CHANGED);
            }
            array.resize_and_fill(new_shape, start, B2ndNewCells::Zeros)
        })
    }

    /// Resize and store `fill` in the new cells.
    fn resize_and_fill(
        &mut self,
        new_shape: Vec<i64>,
        start: Option<&[i64]>,
        fill: B2ndNewCells<'_>,
    ) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            let mut new_meta = array.meta.clone();
            new_meta.shape = new_shape;
            new_meta.validate()?;
            let resize = validate_resize_at(&array.meta, &new_meta.shape, start)?;
            if array.schunk.is_view_of_attached_frame() {
                if new_meta.shape == array.meta.shape {
                    return array.schunk.check_not_outdated();
                }
                return Err(Error::NotAllowed(
                    "Cannot resize a view of a file-backed array",
                ));
            }
            // Fail before any chunk is compressed.
            let encoded = array.encoded_meta(&new_meta)?;
            // The metalayer differs if the dtype was edited.
            if new_meta.shape == array.meta.shape
                && array.schunk.metalayer(B2ND_METALAYER_NAME) == Some(&encoded)
            {
                return array.schunk.check_not_outdated();
            }

            array.atomic_mutation(|array| array.resize_chunks(new_meta, &resize, fill))
        })
    }

    /// Give the chunks the grid of `new_meta`: drop and add whole chunks and
    /// write the new cells of the others, all in one commit.
    fn resize_chunks(
        &mut self,
        new_meta: B2ndMeta,
        resize: &B2ndResize,
        fill: B2ndNewCells<'_>,
    ) -> Result<(), Error> {
        let old_grid = chunk_grid(&self.meta)?;
        let new_grid = chunk_grid(&new_meta)?;
        let shrunk_shape: Vec<i64> = self
            .meta
            .shape
            .iter()
            .zip(&new_meta.shape)
            .map(|(&old_dim, &new_dim)| old_dim.min(new_dim))
            .collect();

        // Old indexes of the chunks that stay, unless all of them do.
        let mut kept = None;
        let mut deleted = Vec::new();
        let mut fresh = Vec::new();
        if old_grid == new_grid {
            self.preflight_chunk_count()?;
        } else {
            let old_count = product_usize(&old_grid)?;
            if self.schunk.nchunks() as usize != old_count {
                return Err(Error::Invalid("B2ND chunk count does not match shape"));
            }
            let new_count = checked_new_chunk_count(&new_grid)?;
            if new_meta.shape[1..] == self.meta.shape[1..]
                && new_meta.shape[0] > self.meta.shape[0]
                && resize.starts[0] == self.meta.shape[0] as usize
            {
                // Growth at the end of the first axis only adds chunks at the end.
                fresh.extend(old_count..new_count);
            } else if new_meta.shape[1..] == self.meta.shape[1..]
                && resize.starts[0] == new_meta.shape[0] as usize
            {
                // Shrinking there only drops chunks at the end.
                deleted.extend(new_count..old_count);
            } else {
                deleted = chunks_in_resize_region(
                    &old_grid,
                    &self.meta.chunkshape,
                    resize,
                    &self.meta.shape,
                    &shrunk_shape,
                )?;
                fresh = chunks_in_resize_region(
                    &new_grid,
                    &new_meta.chunkshape,
                    resize,
                    &new_meta.shape,
                    &shrunk_shape,
                )?;
                let mut skip = deleted.iter().copied().peekable();
                let stay = (0..old_count)
                    .filter(|idx| skip.next_if_eq(idx).is_none())
                    .collect::<Vec<_>>();
                kept = Some(stay);
            }
            if old_count - deleted.len() + fresh.len() != new_count {
                return Err(Error::Invalid(
                    "B2ND resized chunk count does not match shape",
                ));
            }
        }

        let chunk_nbytes = self.checked_chunk_nbytes()?;
        // Old index of a chunk in the new grid, or `None` for a new chunk.
        let old_chunk = |linear_chunk: usize| match fresh.binary_search(&linear_chunk) {
            Ok(_) => None,
            Err(before) => Some(match &kept {
                Some(kept) => kept[linear_chunk - before],
                None => linear_chunk - before,
            }),
        };
        match fill {
            B2ndNewCells::Zeros => {
                let replaced = self.zero_growth_in_parts(&new_meta, resize, &old_chunk)?;
                self.commit_chunks_and_meta(
                    &deleted,
                    None,
                    &fresh,
                    chunk_nbytes,
                    replaced,
                    new_meta,
                )
            }
            B2ndNewCells::Items(fill) => {
                let (replaced, next) = {
                    let chunks = self.schunk.chunk_snapshot()?;
                    let mut reader = chunks.unmasked_reader();
                    self.chunks_with_slice(&new_meta, &fill, 0, |chunk| match old_chunk(chunk) {
                        Some(chunk) => reader.read(chunk),
                        None => Ok(vec![0; chunk_nbytes]),
                    })?
                };
                if next.is_some() {
                    // After the first part, no old items may be where new ones are missing.
                    let zeroed = self.zero_growth_in_parts(&new_meta, resize, &old_chunk)?;
                    self.replace_old_chunks(zeroed, &old_chunk)?;
                }
                self.commit_chunks_and_meta(
                    &deleted,
                    None,
                    &fresh,
                    chunk_nbytes,
                    replaced,
                    new_meta,
                )?;
                self.write_slice(&fill, next)
            }
        }
    }

    /// `meta` as it goes into the present b2nd metalayer. That cannot change its
    /// size, so the rest of it is zeros after a shorter dtype.
    fn encoded_meta(&self, meta: &B2ndMeta) -> Result<Vec<u8>, Error> {
        let mut encoded = meta.serialize()?;
        if let Some(stored) = self.schunk.metalayer(B2ND_METALAYER_NAME) {
            if encoded.len() > stored.len() {
                return Err(Error::Invalid(
                    "B2ND dtype is longer than the stored one, copy the array instead",
                ));
            }
            encoded.resize(stored.len(), 0);
        }
        Ok(encoded)
    }

    /// Store changed chunks (see [`Schunk::rearrange_chunks`]) and their metadata.
    fn commit_chunks_and_meta(
        &mut self,
        deleted: &[usize],
        appended: Option<Vec<u8>>,
        fresh: &[usize],
        chunk_nbytes: usize,
        replaced: Vec<(usize, ChunkBytes)>,
        meta: B2ndMeta,
    ) -> Result<(), Error> {
        let encoded = self.encoded_meta(&meta)?;
        self.schunk
            .rearrange_chunks(deleted, appended, fresh, chunk_nbytes, replaced, &encoded)?;
        self.schunk.cparams.b2nd_metalayer = Some(encoded.clone());
        self.schunk.dparams.b2nd_metalayer = Some(encoded);
        self.meta = meta;
        Ok(())
    }

    /// [`Self::chunks_with_zeroed_growth`] without the parts before the last one, which are
    /// stored. Nobody sees these cells before the shape changes, so nothing is wrong if this
    /// stops half way.
    fn zero_growth_in_parts(
        &mut self,
        new_meta: &B2ndMeta,
        resize: &B2ndResize,
        old_chunk: &impl Fn(usize) -> Option<usize>,
    ) -> Result<Vec<(usize, ChunkBytes)>, Error> {
        let mut from = 0;
        loop {
            let (chunks, next) =
                self.chunks_with_zeroed_growth(new_meta, resize, old_chunk, from)?;
            let Some(next) = next else {
                return Ok(chunks);
            };
            self.replace_old_chunks(chunks, old_chunk)?;
            from = next;
        }
    }

    /// Replace chunks that have their index in a new grid.
    fn replace_old_chunks(
        &mut self,
        chunks: Vec<(usize, ChunkBytes)>,
        old_chunk: &impl Fn(usize) -> Option<usize>,
    ) -> Result<(), Error> {
        let chunks = chunks.into_iter();
        let chunks: Vec<_> = chunks
            .filter_map(|(idx, chunk)| Some((old_chunk(idx)?, chunk)))
            .collect();
        match chunks.is_empty() {
            true => Ok(()),
            false => self.schunk.replace_chunks(chunks),
        }
    }

    /// Clear the cells that `resize` adds inside chunks that already hold data;
    /// a chunk cut by an earlier shrink still has the old items in its tail.
    /// Returns the changed chunks with their index in `new_meta`'s grid, starting with
    /// chunk `from` of all that are looked at;
    /// `old_chunk` turns that into the present index, or `None` for new chunks.
    ///
    /// This works on the data as it is stored: the user's prefilter and
    /// postfilter would change the items that stay in a chunk.
    fn chunks_with_zeroed_growth(
        &self,
        new_meta: &B2ndMeta,
        resize: &B2ndResize,
        old_chunk: &impl Fn(usize) -> Option<usize>,
        from: usize,
    ) -> Result<ChunksOfPart, Error> {
        let ndim = new_meta.ndim();
        let mut replaced = Vec::new();
        let mut growth = vec![None; ndim];
        for axis in 0..ndim {
            let (old, new) = (self.meta.shape[axis], new_meta.shape[axis]);
            if new > old {
                let start = resize.starts[axis];
                let stop = start
                    .checked_add((new - old) as usize)
                    .ok_or(Error::Invalid("Invalid B2ND resize shape"))?;
                growth[axis] = Some(start..stop);
            }
        }
        let chunk_grid = chunk_grid(new_meta)?;
        if self.meta.shape.contains(&0) || chunk_grid.contains(&0) {
            return Ok((replaced, None));
        }
        // Chunk indexes that the new cells of an axis touch.
        let touched: Vec<_> = growth
            .iter()
            .zip(&new_meta.chunkshape)
            .map(|(growth, &chunk)| {
                growth.as_ref().map(|cells| {
                    let chunk = chunk as usize;
                    cells.start / chunk..cells.end.div_ceil(chunk)
                })
            })
            .collect();

        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        let layout = B2ndLayout::new(new_meta, typesize)?;
        let chunk_nbytes = self.checked_chunk_nbytes()?;
        let chunks = self.schunk.chunk_snapshot()?;
        let mut reader = chunks.stored_reader();
        let mut writer = self.schunk.stored_chunk_writer();
        let mut seen = 0;
        let mut nbytes = 0;
        for (axis, range) in touched.iter().enumerate() {
            let Some(range) = range else {
                continue;
            };
            let mut counts = chunk_grid.clone();
            counts[axis] = range.len();
            let count = product_usize(&counts)?;
            let first = from.saturating_sub(seen).min(count);
            seen += count;
            for nth in first..count {
                if nbytes >= self.schunk.part_bytes() {
                    return Ok((replaced, Some(seen - count + nth)));
                }
                let mut chunk_index = unravel_index(nth, &counts);
                chunk_index[axis] += range.start;
                // Done already with an earlier axis.
                if chunk_index[..axis]
                    .iter()
                    .zip(&touched)
                    .any(|(idx, range)| range.as_ref().is_some_and(|range| range.contains(idx)))
                {
                    continue;
                }
                let linear_chunk = ravel_index(&chunk_index, &chunk_grid)?;
                let Some(old_chunk) = old_chunk(linear_chunk) else {
                    continue;
                };
                let cells = growth_cells_in_chunk(new_meta, &chunk_index, &growth)?;
                let block_nbytes = layout.block_nitems * typesize;
                let mut maskout = vec![true; chunk_nbytes / block_nbytes];
                for_each_growth_run(new_meta, &layout, &cells, |start, _| {
                    maskout[start / block_nbytes] = false;
                })?;
                let is_partial = maskout.contains(&true);
                let data = reader.read_blocks(old_chunk, is_partial.then_some(maskout))?;
                if data.len() != chunk_nbytes {
                    return Err(CHUNK_SIZE_MISMATCH);
                }
                // Usually the padding is zero already; then leave the chunk as it is.
                let mut is_zero = true;
                for_each_growth_run(new_meta, &layout, &cells, |start, len| {
                    // Runs that cannot be read show up in the complete read below.
                    is_zero &= data
                        .get(start..start + len)
                        .is_ok_and(|run| run.iter().all(|&byte| byte == 0));
                })?;
                if is_zero {
                    continue;
                }
                let mut data = match is_partial {
                    true => reader.read(old_chunk)?,
                    false => data.into_vec(),
                };
                for_each_growth_run(new_meta, &layout, &cells, |start, len| {
                    data[start..start + len].fill(0);
                })?;
                let chunk = writer.compress(linear_chunk, &data)?;
                nbytes += chunk.len();
                replaced.push((linear_chunk, chunk.into()));
            }
        }
        Ok((replaced, None))
    }

    /// Run a `mutation` that leaves the array and its frame alone when it fails. Until it
    /// is done, no view and nobody else in this process can write.
    ///
    /// The array first goes on with the present version of its frame, so the arguments have
    /// to be checked in here.
    fn atomic_mutation<T, F>(&mut self, mutation: F) -> Result<T, Error>
    where
        F: FnOnce(&mut Self) -> Result<T, Error>,
    {
        if self.schunk.is_changing() {
            return mutation(self);
        }
        let seen = self.schunk.refreshes();
        let claim = self.schunk.begin_write();
        self.follow_schunk(seen)?;
        let _claim = claim?;
        let seen = self.schunk.refreshes();
        self.schunk.set_changing(true);
        // A filter or codec of the user can panic.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| mutation(self)));
        self.schunk.set_changing(false);
        // Changes that waited can have failed, also the shape.
        self.follow_schunk(seen)?;
        result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }

    /// Go on with the present version of the array if somebody else changed its frame,
    /// see [`Schunk::refresh`]. Tells whether that is so.
    ///
    /// Reading items does this for the time of reading if locking is on, see
    /// [`Schunk::open_with`]. This is needed to see another shape.
    pub fn refresh(&mut self) -> Result<bool, Error> {
        let seen = self.schunk.refreshes();
        let refreshed = self.schunk.refresh();
        self.follow_schunk(seen)?;
        refreshed
    }

    /// Keep others from changing or reading the array until the guard is dropped, see
    /// [`Schunk::lock`].
    pub fn lock(&self) -> Result<Option<FrameLockGuard>, Error> {
        self.schunk.lock()
    }

    /// Collect many small changes, such as [`Self::set_slice`] and [`Self::resize`], and
    /// write them together, see [`Schunk::begin_updates`].
    pub fn begin_updates(&mut self) -> Result<(), Error> {
        let seen = self.schunk.refreshes();
        self.schunk.begin_updates()?;
        let followed = self.follow_schunk(seen);
        if followed.is_err() {
            let _ = self.schunk.end_updates();
        }
        followed
    }

    /// Write the changes since [`Self::begin_updates`]. If this fails, they are undone.
    pub fn end_updates(&mut self) -> Result<(), Error> {
        let seen = self.schunk.refreshes();
        let result = self.schunk.end_updates();
        result.and(self.follow_schunk(seen))
    }

    /// Give free space in the file back to the system, see [`Schunk::compact`].
    pub fn compact(&mut self, max_bytes: u64) -> Result<Compacted, Error> {
        let seen = self.schunk.refreshes();
        let result = self.schunk.compact(max_bytes);
        self.follow_schunk(seen)?;
        result
    }

    /// Take over the shape after somebody else changed the frame. `seen` tells how often
    /// that had happened before.
    fn follow_schunk(&mut self, seen: u64) -> Result<(), Error> {
        // Views only follow if the shape is still the same.
        if self.schunk.refreshes() == seen || self.schunk.is_view_of_attached_frame() {
            return Ok(());
        }
        self.meta = meta_of_schunk(&self.schunk)?;
        let encoded = self.schunk.metalayer(B2ND_METALAYER_NAME);
        let encoded = encoded.map(<[u8]>::to_vec);
        self.schunk.cparams.b2nd_metalayer = encoded.clone();
        self.schunk.dparams.b2nd_metalayer = encoded;
        Ok(())
    }

    /// The array as its frame is now, for reading. If file locking is on, nobody changes it
    /// before this is dropped. Otherwise it is this array.
    fn present(&self) -> Result<PresentArray<'_>, Error> {
        let mut present = self.schunk.present()?;
        let other = present.schunk.take().map(|schunk| {
            let meta = match self.schunk.is_view_of_attached_frame() {
                true => self.meta.clone(),
                false => meta_of_schunk(&schunk)?,
            };
            Ok::<_, Error>(Self::from_parts(meta, schunk))
        });
        Ok(PresentArray {
            array: self,
            other: other.transpose()?,
            _present: present,
        })
    }

    /// See [`Schunk::without_frame`].
    fn without_frame(&self) -> Result<Self, Error> {
        let present = self.present()?;
        let now = present.get();
        Ok(Self::from_parts(
            now.meta.clone(),
            now.schunk.without_frame()?,
        ))
    }

    fn ensure_viewable_metalayers(&self) -> Result<(), Error> {
        if self
            .schunk
            .metalayers
            .iter()
            .any(|layer| layer.name != B2ND_METALAYER_NAME)
        {
            return Err(Error::NotAllowed(
                "Cannot create a B2ND view with non-b2nd metalayers",
            ));
        }
        if self.schunk.metalayer(B2ND_METALAYER_NAME).is_none() {
            return Err(Error::NotB2nd("Schunk does not contain a B2ND metalayer"));
        }
        Ok(())
    }

    fn view_with_meta(&self, meta: B2ndMeta) -> Result<Self, Error> {
        meta.validate()?;
        let new_chunk_count = product_usize(&chunk_grid(&meta)?)?;
        let old_chunk_count = product_usize(&chunk_grid(&self.meta)?)?;
        let new_extchunk_nitems = extchunk_nitems(&meta)?;
        let old_extchunk_nitems = extchunk_nitems(&self.meta)?;
        // A view shares the compressed chunks, so the padded chunk must not change.
        if new_chunk_count != old_chunk_count || new_extchunk_nitems != old_extchunk_nitems {
            return Err(Error::Invalid("B2ND view metadata is not chunk-compatible"));
        }
        let encoded = meta.serialize()?;
        let mut view = Self::from_parts(meta, self.schunk.clone_with_shared_chunks()?);
        view.schunk.remove_metalayer(B2ND_METALAYER_NAME);
        view.schunk.add_metalayer(B2ND_METALAYER_NAME, &encoded)?;
        view.schunk.set_view_parent(&self.schunk);
        Ok(view)
    }

    /// Insert a dense row-major buffer along one axis.
    pub fn insert(
        &mut self,
        axis: usize,
        start: i64,
        buffershape: &[i64],
        data: &[u8],
    ) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            let ndim = array.meta.ndim();
            if axis >= ndim || buffershape.len() != ndim {
                return Err(Error::Invalid("B2ND insert rank does not match array rank"));
            }
            if start < 0 || start > array.meta.shape[axis] || buffershape[axis] < 0 {
                return Err(Error::Invalid("Invalid B2ND insert bounds"));
            }
            for (dim, &buffer_dim) in buffershape.iter().enumerate() {
                if dim != axis && buffer_dim != array.meta.shape[dim] {
                    return Err(Error::Invalid(
                        "B2ND insert buffer shape does not match array shape",
                    ));
                }
            }

            let mut new_shape = array.meta.shape.clone();
            new_shape[axis] = new_shape[axis]
                .checked_add(buffershape[axis])
                .ok_or(Error::Invalid("B2ND shape too large"))?;
            validate_insert_buffer_size(
                b2nd_cparams_typesize(&array.schunk.cparams)?,
                buffershape,
                data,
            )?;
            let mut slice_start = vec![0i64; ndim];
            let mut slice_stop = new_shape.clone();
            slice_start[axis] = start;
            slice_stop[axis] = start + buffershape[axis];
            let mut new_meta = array.meta.clone();
            new_meta.shape = new_shape.clone();
            let slice = validate_slice_bounds(&new_meta, &slice_start, &slice_stop)?;
            let fill = B2ndFill {
                slice: &slice,
                items: NewItems::Dense { buffershape, data },
            };
            let resize_start = (start != array.meta.shape[axis]).then_some(slice_start.as_slice());
            array.resize_and_fill(new_shape, resize_start, B2ndNewCells::Items(fill))
        })
    }

    /// Insert a dense row-major buffer along one axis, deriving the inserted
    /// extent from `data.len()` like C-Blosc2 `b2nd_insert`.
    pub fn insert_dense_buffer(
        &mut self,
        axis: usize,
        start: i64,
        data: &[u8],
    ) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            let buffershape = array.axis_buffer_shape(axis, data.len())?;
            array.insert(axis, start, &buffershape, data)
        })
    }

    /// Append a dense row-major buffer to the end of one axis.
    pub fn append(&mut self, axis: usize, buffershape: &[i64], data: &[u8]) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            if axis >= array.meta.ndim() {
                return Err(Error::OutOfRange("B2ND append axis out of range"));
            }
            if array.try_append_full_chunk(axis, Some(buffershape), data)? {
                return Ok(());
            }
            array.insert(axis, array.meta.shape[axis], buffershape, data)
        })
    }

    /// Append a dense row-major buffer to the end of one axis, deriving the
    /// appended extent from `data.len()` like C-Blosc2 `b2nd_append`.
    pub fn append_dense_buffer(&mut self, axis: usize, data: &[u8]) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            let buffershape = array.axis_buffer_shape(axis, data.len())?;
            array.append(axis, &buffershape, data)
        })
    }

    fn try_append_full_chunk(
        &mut self,
        axis: usize,
        buffershape: Option<&[i64]>,
        data: &[u8],
    ) -> Result<bool, Error> {
        self.atomic_mutation(|array| {
            if axis != 0 || array.meta.ndim() == 0 || axis >= array.meta.ndim() {
                return Ok(false);
            }
            if let Some(buffershape) = buffershape {
                // Dense appends must fill a partial tail and span every trailing axis.
                let rows = i64::from(array.meta.chunkshape[0]);
                if rows <= 0
                    || array.meta.shape[0] % rows != 0
                    || buffershape.len() != array.meta.ndim()
                    || buffershape[1..] != array.meta.shape[1..]
                    || buffershape
                        .iter()
                        .zip(&array.meta.chunkshape)
                        .any(|(&buffer_dim, &chunk_dim)| buffer_dim != i64::from(chunk_dim))
                {
                    return Ok(false);
                }
            }
            if array
                .meta
                .chunkshape
                .iter()
                .zip(&array.meta.blockshape)
                .enumerate()
                .skip(1)
                .any(|(_, (&chunk, &block))| chunk != block)
            {
                return Ok(false);
            }
            let typesize = b2nd_cparams_typesize(&array.schunk.cparams)?;
            let chunk_nbytes = extchunk_nitems(&array.meta)?
                .checked_mul(typesize)
                .ok_or(Error::TooLarge("B2ND chunk too large"))?;
            if chunk_nbytes == 0 || data.len() != chunk_nbytes {
                return Ok(false);
            }
            let axis_growth = i64::from(array.meta.chunkshape[0]);
            if axis_growth <= 0 {
                return Ok(false);
            }
            let mut new_meta = array.meta.clone();
            new_meta.shape[0] = new_meta.shape[0]
                .checked_add(axis_growth)
                .ok_or(Error::Invalid("B2ND shape too large"))?;
            new_meta.validate()?;
            array.atomic_mutation(|array| {
                let nchunks = array.schunk.nchunks() as usize;
                let old_count = product_usize(&chunk_grid(&array.meta)?)?;
                // Raw chunks appended like in C may have left more chunks than the
                // shape has. Dense rows would end up behind them.
                if nchunks < old_count || (buffershape.is_some() && nchunks != old_count) {
                    return Err(Error::Invalid("B2ND chunk count does not match shape"));
                }
                let new_grid = chunk_grid(&new_meta)?;
                let new_count = checked_new_chunk_count(&new_grid)?;
                // Growth at the end of the first axis only adds chunks at the end.
                let fresh: Vec<usize> = match nchunks + 1 < new_count {
                    true => (old_count..new_count).collect(),
                    false => Vec::new(),
                };
                let chunk_nbytes = array.checked_chunk_nbytes()?;
                let chunk = array.schunk.chunk_writer().compress(nchunks, data)?;
                array.commit_chunks_and_meta(
                    &[],
                    Some(chunk),
                    &fresh,
                    chunk_nbytes,
                    Vec::new(),
                    new_meta,
                )
            })?;
            Ok(true)
        })
    }

    /// Delete `len` items along one axis starting at `start`.
    pub fn delete(&mut self, axis: usize, start: i64, len: i64) -> Result<(), Error> {
        self.atomic_mutation(|array| {
            let ndim = array.meta.ndim();
            let end = start
                .checked_add(len)
                .ok_or(Error::Invalid("Invalid B2ND delete bounds"))?;
            if axis >= ndim || start < 0 || len < 0 || end > array.meta.shape[axis] {
                return Err(Error::Invalid("Invalid B2ND delete bounds"));
            }
            let mut new_shape = array.meta.shape.clone();
            new_shape[axis] = new_shape[axis]
                .checked_sub(len)
                .ok_or(Error::Invalid("Invalid B2ND delete bounds"))?;
            if end == array.meta.shape[axis] {
                array.resize_with_start(new_shape, None)
            } else {
                let mut resize_start = vec![0i64; ndim];
                resize_start[axis] = start;
                array.resize_with_start(new_shape, Some(&resize_start))
            }
        })
    }

    fn axis_buffer_shape(&self, axis: usize, data_len: usize) -> Result<Vec<i64>, Error> {
        let ndim = self.meta.ndim();
        if axis >= ndim {
            return Err(Error::OutOfRange("B2ND axis out of range"));
        }
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        if typesize == 0 || !data_len.is_multiple_of(typesize) {
            return Err(Error::Invalid(
                "B2ND buffer size does not match array shape and typesize",
            ));
        }
        let mut axis_items = typesize;
        let mut buffershape = self.meta.shape.clone();
        for dim in 0..ndim {
            if dim != axis {
                axis_items = axis_items
                    .checked_mul(self.meta.shape[dim] as usize)
                    .ok_or(Error::Invalid("B2ND buffer too large"))?;
            }
        }
        if axis_items == 0 || !data_len.is_multiple_of(axis_items) {
            return Err(Error::Invalid(
                "B2ND buffer size does not match array shape and typesize",
            ));
        }
        buffershape[axis] = (data_len / axis_items) as i64;
        Ok(buffershape)
    }

    /// Compress the chunks of an array described by `meta` that `fill` changes, from the one
    /// with number `from` among them until there are enough for a part of the change.
    /// `read_chunk` supplies the present items of those it covers only in part.
    fn chunks_with_slice(
        &self,
        meta: &B2ndMeta,
        fill: &B2ndFill<'_>,
        from: usize,
        mut read_chunk: impl FnMut(usize) -> Result<Vec<u8>, Error>,
    ) -> Result<ChunksOfPart, Error> {
        let &B2ndFill { slice, items } = fill;
        // Every chunk is touched once, so all can be stored together.
        let mut updates = Vec::new();
        if slice.extents.contains(&0) {
            return Ok((updates, None));
        }
        let ndim = meta.ndim();
        let typesize = b2nd_cparams_typesize(&self.schunk.cparams)?;
        let layout = B2ndLayout::new(meta, typesize)?;
        let chunk_grid = chunk_grid(meta)?;
        let chunk_nbytes = self.checked_chunk_nbytes()?;
        if self.schunk.chunksize == 0 {
            // The chunks may have any size, and those that `fill` covers completely
            // are not read below.
            let chunks = self.schunk.chunk_snapshot()?;
            for idx in 0..chunks.len() {
                if chunks.chunk_nbytes(idx)? != chunk_nbytes {
                    return Err(CHUNK_SIZE_MISMATCH);
                }
            }
        }
        let part_bytes = self.schunk.part_bytes();
        let mut dense_strides = Vec::new();
        let source_chunks;
        let mut source = None;
        match items {
            NewItems::Dense { buffershape, .. } => {
                dense_strides = byte_strides_i64(buffershape, typesize)?;
            }
            NewItems::Array(array) => {
                source_chunks = array.schunk.chunk_snapshot()?;
                source = StoredChunks::new(array, &source_chunks, meta, &self.schunk.cparams)?;
            }
        }
        let mut copied = Vec::new();

        let mut first_chunk = vec![0usize; ndim];
        let mut chunk_counts = vec![0usize; ndim];
        for dim in 0..ndim {
            let chunk = meta.chunkshape[dim] as usize;
            first_chunk[dim] = slice.starts[dim] / chunk;
            let last_chunk = (slice.starts[dim] + slice.extents[dim] - 1) / chunk;
            chunk_counts[dim] = last_chunk - first_chunk[dim] + 1;
        }

        let mut chunk_index = vec![0usize; ndim];
        let mut extents = vec![0usize; ndim];
        let mut chunk_local_start = vec![0usize; ndim];
        let mut src_start = vec![0usize; ndim];
        let mut writer = self.schunk.chunk_writer();
        let mut nbytes = 0;
        for touched in from..product_usize(&chunk_counts)? {
            if nbytes >= part_bytes {
                return Ok((updates, Some(touched)));
            }
            let offset = unravel_index(touched, &chunk_counts);
            let mut covers_full_logical_chunk = true;
            for axis in 0..ndim {
                chunk_index[axis] = first_chunk[axis] + offset[axis];
                let chunk = meta.chunkshape[axis] as usize;
                let chunk_start = chunk_index[axis] * chunk;
                let chunk_stop = chunk_start.saturating_add(chunk);
                let slice_start = slice.starts[axis];
                let start = chunk_start.max(slice_start);
                let stop = chunk_stop.min(slice_start + slice.extents[axis]);
                covers_full_logical_chunk &=
                    start == chunk_start && stop == chunk_stop.min(meta.shape[axis] as usize);
                extents[axis] = stop - start;
                chunk_local_start[axis] = start - chunk_start;
                src_start[axis] = start - slice_start;
            }

            let linear_chunk = ravel_index(&chunk_index, &chunk_grid)?;
            let (data, src_start, src_strides) = match items {
                NewItems::Dense { data, .. } => (data, src_start.clone(), dense_strides.clone()),
                NewItems::Array(array) => {
                    let start: Vec<i64> = src_start.iter().map(|&at| at as i64).collect();
                    let shape: Vec<i64> = extents.iter().map(|&len| len as i64).collect();
                    let stop: Vec<i64> = start.iter().zip(&shape).map(|(a, b)| a + b).collect();
                    let chunks = source.as_mut().filter(|_| covers_full_logical_chunk);
                    if let Some(chunks) = chunks {
                        if let Some(chunk) = chunks.chunk(&start, &stop)? {
                            nbytes += chunk.len();
                            updates.push((linear_chunk, chunk));
                            continue;
                        }
                    }
                    copied.resize(product_usize(&extents)? * typesize, 0);
                    array.read_slice_into(&start, &stop, &shape, &mut copied)?;
                    let strides = byte_strides_i64(&shape, typesize)?;
                    (&copied[..], vec![0; ndim], strides)
                }
            };
            let mut chunk = if covers_full_logical_chunk {
                vec![0u8; chunk_nbytes]
            } else {
                read_chunk(linear_chunk)?
            };
            if chunk.len() != chunk_nbytes {
                return Err(CHUNK_SIZE_MISMATCH);
            }
            copy_dense_region_to_chunk(
                meta,
                &layout,
                data,
                &src_start,
                &src_strides,
                &mut chunk,
                &chunk_local_start,
                &extents,
                writer.nthreads(),
            )?;
            let chunk = writer.compress(linear_chunk, &chunk)?;
            nbytes += chunk.len();
            updates.push((linear_chunk, chunk.into()));
        }
        Ok((updates, None))
    }

    fn update_orthogonal_chunks_from_dense(
        &mut self,
        coords: &[Vec<usize>],
        buffershape: &[i64],
        data: &[u8],
        typesize: usize,
    ) -> Result<(), Error> {
        let chunk_grid = chunk_grid(&self.meta)?;
        let chunk_count = product_usize(&chunk_grid)?;
        if (self.schunk.nchunks() as usize) < chunk_count {
            return Err(CHUNK_COUNT_MISMATCH);
        }
        if chunk_count == 0 {
            return Ok(());
        }

        let layout = B2ndLayout::new(&self.meta, typesize)?;
        let chunk_nbytes = self.checked_chunk_nbytes()?;
        let src_strides = byte_strides_i64(buffershape, typesize)?;
        let plan = OrthogonalPlan::new(&self.meta, &layout, coords, &src_strides)?;

        // Every chunk is touched once, so all can be stored together, or in parts.
        let mut done = 0;
        loop {
            let mut updates = Vec::new();
            let mut nbytes = 0;
            let mut touched = 0;
            let mut write = || {
                {
                    let chunks = self.schunk.chunk_snapshot()?;
                    let mut reader = chunks.unmasked_reader();
                    let mut writer = self.schunk.chunk_writer();
                    plan.for_each_chunk(&chunk_grid, |linear_chunk, runs| {
                        touched += 1;
                        if touched <= done || nbytes >= self.schunk.part_bytes() {
                            return Ok(());
                        }
                        let mut chunk = reader.read(linear_chunk)?;
                        if chunk.len() != chunk_nbytes {
                            return Err(CHUNK_SIZE_MISMATCH);
                        }
                        plan.for_each_run(runs, |dst, src, len| {
                            copy_run(data, src, &mut chunk, dst, len)
                        })?;
                        let chunk = writer.compress(linear_chunk, &chunk)?;
                        nbytes += chunk.len();
                        updates.push((linear_chunk, chunk.into()));
                        Ok(())
                    })?;
                }
                let count = updates.len();
                self.schunk.replace_chunks(std::mem::take(&mut updates))?;
                Ok(count)
            };
            done += write().map_err(|err| if done == 0 { err } else { Error::PartlyWritten })?;
            if done == touched {
                return Ok(());
            }
        }
    }
}

/// Items in all chunks, with their padding.
fn stored_nitems(meta: &B2ndMeta) -> Result<usize, Error> {
    product_usize(&chunk_grid(meta)?)?
        .checked_mul(extchunk_nitems(meta)?)
        .ok_or(Error::Invalid("B2ND buffer too large"))
}

fn add_fixed_metalayers(schunk: &mut Schunk, metalayers: &[(&str, &[u8])]) -> Result<(), Error> {
    for &(name, content) in metalayers {
        if name == B2ND_METALAYER_NAME {
            return Err(Error::NotAllowed("B2ND metalayer is managed by the array"));
        }
        if schunk.metalayers.len() >= BLOSC2_MAX_METALAYERS {
            return Err(Error::Invalid("Too many metalayers"));
        }
        schunk.add_metalayer(name, content)?;
    }
    Ok(())
}

fn user_fixed_metalayers(schunk: &Schunk) -> Vec<(&str, &[u8])> {
    schunk
        .metalayers
        .iter()
        .filter(|layer| layer.name != B2ND_METALAYER_NAME)
        .map(|layer| (layer.name.as_str(), layer.content.as_slice()))
        .collect()
}

fn copy_vlmetalayers(src: &Schunk, dst: &mut Schunk) -> Result<(), Error> {
    src.copy_vlmetalayers_to(dst)
}

fn cparams_raw_copy_compatible(src: &CParams, dst: &CParams) -> bool {
    src.compcode == dst.compcode
        && src.compcode_meta == dst.compcode_meta
        && src.clevel == dst.clevel
        && src.typesize == dst.typesize
        && src.blocksize == dst.blocksize
        && src.splitmode == dst.splitmode
        && src.filters == dst.filters
        && src.filters_meta == dst.filters_meta
        && src.use_dict == dst.use_dict
        && src.nthreads == dst.nthreads
        && src.nchunk == dst.nchunk
        && src.prefilter.is_none()
        && dst.prefilter.is_none()
        && src.prefilter_user_data == dst.prefilter_user_data
        && src.prefilter_output_typesize == dst.prefilter_output_typesize
        && src.prefilter_output_is_disposable == dst.prefilter_output_is_disposable
}

/// Whether compressing data and reading it back may give other data. Nothing is known
/// about codecs and filters registered by the user.
fn cparams_can_be_lossy(cparams: &CParams) -> bool {
    let is_lossless = cparams.compcode <= BLOSC_BLIZZ || cparams.compcode == BLOSC_CODEC_NDLZ;
    let mut filters = cparams.filters.iter();
    !is_lossless || filters.any(|&filter| filter_can_be_lossy(filter))
}

fn validate_insert_buffer_size(
    typesize: usize,
    buffershape: &[i64],
    data: &[u8],
) -> Result<(), Error> {
    let mut extents = Vec::with_capacity(buffershape.len());
    for &dim in buffershape {
        extents
            .push(usize::try_from(dim).map_err(|_| Error::Invalid("Invalid B2ND insert bounds"))?);
    }
    if extents.iter().any(|&extent| extent == 0) {
        if !data.is_empty() {
            return Err(Error::Invalid(
                "B2ND insert buffer size does not match buffer shape and typesize",
            ));
        }
        return Ok(());
    }
    let required_len = dense_region_required_len(buffershape, &extents, typesize)?;
    if data.len() < required_len {
        return Err(Error::Invalid(
            "B2ND insert buffer size does not match buffer shape and typesize",
        ));
    }
    Ok(())
}

/// Validated `start..stop` slice expressed in three forms used by callers.
struct B2ndSlice {
    starts: Vec<usize>,
    extents: Vec<usize>,
    extents_as_i64: Vec<i64>,
}

/// Leading region of a dense buffer that goes to `slice` of an array.
struct B2ndFill<'a> {
    slice: &'a B2ndSlice,
    items: NewItems<'a>,
}

/// Where the items for a slice come from.
#[derive(Clone, Copy)]
enum NewItems<'a> {
    Dense {
        buffershape: &'a [i64],
        data: &'a [u8],
    },
    /// An array with the shape of the slice. It does not belong to the changed one.
    Array(&'a B2ndArray),
}

/// Changed chunks for one commit, and with which of the touched ones to go on after that.
type ChunksOfPart = (Vec<(usize, ChunkBytes)>, Option<usize>);

/// What a resize stores in the new cells.
enum B2ndNewCells<'a> {
    Zeros,
    /// Items for all new cells.
    Items(B2ndFill<'a>),
}

struct B2ndResize {
    starts: Vec<usize>,
}

fn validate_resize_at(
    meta: &B2ndMeta,
    new_shape: &[i64],
    start: Option<&[i64]>,
) -> Result<B2ndResize, Error> {
    let ndim = meta.ndim();
    if new_shape.len() != ndim {
        return Err(Error::Invalid("B2ND resize rank does not match array rank"));
    }

    let mut starts = Vec::with_capacity(ndim);
    for dim in 0..ndim {
        let old_dim = meta.shape[dim];
        let new_dim = new_shape[dim];
        let start_dim = match start {
            Some(start) => {
                if start.len() != ndim {
                    return Err(Error::Invalid(
                        "B2ND resize start rank does not match array rank",
                    ));
                }
                if start[dim] < 0 || start[dim] > old_dim {
                    return Err(Error::Invalid("Invalid B2ND resize start"));
                }
                start[dim]
            }
            None => {
                if new_dim > old_dim {
                    old_dim
                } else {
                    new_dim
                }
            }
        };

        if start.is_some() {
            if new_dim < old_dim && start_dim > new_dim {
                return Err(Error::Invalid("Invalid B2ND resize start"));
            }
            let delta = new_dim
                .checked_sub(old_dim)
                .or_else(|| old_dim.checked_sub(new_dim).and_then(i64::checked_neg))
                .ok_or(Error::Invalid("Invalid B2ND resize shape"))?;
            let touches_end = if delta > 0 {
                start_dim == old_dim
            } else if delta < 0 {
                start_dim == new_dim
            } else {
                true
            };
            if !touches_end {
                let chunk = meta.chunkshape[dim] as i64;
                if start_dim % chunk != 0 || delta % chunk != 0 {
                    return Err(Error::Invalid(
                        "B2ND resize start and delta must be chunk aligned",
                    ));
                }
            }
        }

        starts.push(start_dim as usize);
    }

    Ok(B2ndResize { starts })
}

/// Linear indexes of the chunks of `chunk_grid` that begin in the cells which `resize`
/// adds or removes along any axis.
fn chunks_in_resize_region(
    chunk_grid: &[usize],
    chunkshape: &[i32],
    resize: &B2ndResize,
    shape: &[i64],
    shrunk_shape: &[i64],
) -> Result<Vec<usize>, Error> {
    let mut inside = Vec::new();
    let count = product_usize(chunk_grid)?;
    if count == 0 {
        return Ok(inside);
    }
    // The same range of the grid for all chunks, along each axis.
    let mut ranges = Vec::with_capacity(chunk_grid.len());
    for (dim, &chunk) in chunkshape.iter().enumerate() {
        let start = resize.starts[dim];
        let stop = shape[dim]
            .checked_sub(shrunk_shape[dim])
            .and_then(|delta| start.checked_add(usize::try_from(delta).ok()?))
            .ok_or(Error::Invalid("Invalid B2ND resize shape"))?;
        let chunk = chunk as usize;
        ranges.push(start.div_ceil(chunk)..stop.div_ceil(chunk));
    }
    let mut index = vec![0usize; chunk_grid.len()];
    for linear_chunk in 0..count {
        if index
            .iter()
            .zip(&ranges)
            .any(|(idx, range)| range.contains(idx))
        {
            inside.push(linear_chunk);
        }
        for (idx, &extent) in index.iter_mut().zip(chunk_grid).rev() {
            *idx += 1;
            if *idx < extent {
                break;
            }
            *idx = 0;
        }
    }
    Ok(inside)
}

/// New cells of a chunk, as one box for each axis that grows inside it: the first
/// item in the chunk and the extents. Boxes can overlap.
fn growth_cells_in_chunk(
    meta: &B2ndMeta,
    chunk_index: &[usize],
    growth: &[Option<std::ops::Range<usize>>],
) -> Result<Vec<(Vec<usize>, Vec<usize>)>, Error> {
    let (origin, extents) = chunk_logical_region(meta, chunk_index)?;
    let mut boxes = Vec::new();
    for (axis, cells) in growth.iter().enumerate() {
        let Some(cells) = cells else {
            continue;
        };
        let start = cells.start.max(origin[axis]);
        let stop = cells.end.min(origin[axis] + extents[axis]);
        if start < stop {
            let mut box_start = vec![0; extents.len()];
            let mut box_extents = extents.clone();
            box_start[axis] = start - origin[axis];
            box_extents[axis] = stop - start;
            boxes.push((box_start, box_extents));
        }
    }
    Ok(boxes)
}

/// Call `visit` with the byte offset in the chunk and the length of every run of
/// `cells` from [`growth_cells_in_chunk`]. A run never crosses a block border.
fn for_each_growth_run(
    meta: &B2ndMeta,
    layout: &B2ndLayout,
    cells: &[(Vec<usize>, Vec<usize>)],
    mut visit: impl FnMut(usize, usize),
) -> Result<(), Error> {
    // There is no dense buffer, so its offsets do not matter.
    let unused = vec![0; meta.ndim()];
    for (start, extents) in cells {
        for_each_chunk_run(
            meta,
            layout,
            start,
            extents,
            &unused,
            &unused,
            |chunk_start, _, len| {
                visit(chunk_start, len);
                Ok(())
            },
        )?;
    }
    Ok(())
}

/// Validate that `start..stop` is an in-bounds slice and return it
/// in the convenience forms used by the dense copy helpers.
fn validate_slice_bounds(meta: &B2ndMeta, start: &[i64], stop: &[i64]) -> Result<B2ndSlice, Error> {
    let ndim = meta.ndim();
    if start.len() != ndim || stop.len() != ndim {
        return Err(Error::Invalid("B2ND slice rank does not match array rank"));
    }

    let mut starts = Vec::with_capacity(ndim);
    let mut extents = Vec::with_capacity(ndim);
    let mut extents_as_i64 = Vec::with_capacity(ndim);
    for dim in 0..ndim {
        if start[dim] < 0 || stop[dim] > meta.shape[dim] || start[dim] > stop[dim] {
            return Err(Error::Invalid("Invalid B2ND slice bounds"));
        }
        let extent = stop[dim]
            .checked_sub(start[dim])
            .ok_or(Error::Invalid("Invalid B2ND slice bounds"))?;
        starts.push(start[dim] as usize);
        extents.push(extent as usize);
        extents_as_i64.push(extent);
    }
    product_usize(&extents)?;
    Ok(B2ndSlice {
        starts,
        extents,
        extents_as_i64,
    })
}

fn slice_extents_without_source_bounds(
    meta: &B2ndMeta,
    start: &[i64],
    stop: &[i64],
) -> Result<Vec<i64>, Error> {
    let ndim = meta.ndim();
    if start.len() != ndim || stop.len() != ndim {
        return Err(Error::Invalid("B2ND slice rank does not match array rank"));
    }
    let mut extents = Vec::with_capacity(ndim);
    for dim in 0..ndim {
        let extent = stop[dim]
            .checked_sub(start[dim])
            .ok_or(Error::Invalid("Invalid B2ND slice bounds"))?;
        if extent < 0 {
            return Err(Error::Invalid("Invalid B2ND slice bounds"));
        }
        extents.push(extent);
    }
    product_i64(&extents)?;
    Ok(extents)
}

fn validate_slice_buffershape(extents_as_i64: &[i64], buffershape: &[i64]) -> Result<(), Error> {
    if buffershape.len() != extents_as_i64.len() {
        return Err(Error::Invalid("B2ND buffer rank does not match array rank"));
    }
    for (extent, &buffer_dim) in extents_as_i64.iter().zip(buffershape) {
        if buffer_dim < *extent {
            return Err(Error::Invalid(
                "B2ND buffer shape is smaller than slice shape",
            ));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn validate_orthogonal_selection(
    meta: &B2ndMeta,
    selection: &[Vec<i64>],
) -> Result<(Vec<Vec<usize>>, Vec<usize>, Vec<i64>), Error> {
    let ndim = meta.ndim();
    if selection.len() != ndim {
        return Err(Error::Invalid(
            "B2ND selection rank does not match array rank",
        ));
    }
    let mut coords = Vec::with_capacity(ndim);
    let mut extents = Vec::with_capacity(ndim);
    let mut shape = Vec::with_capacity(ndim);
    for (dim, dim_selection) in selection.iter().enumerate() {
        let mut dim_coords = Vec::with_capacity(dim_selection.len());
        for &coord in dim_selection {
            if coord < 0 || coord >= meta.shape[dim] {
                return Err(Error::OutOfRange("Invalid B2ND selection coordinate"));
            }
            dim_coords.push(coord as usize);
        }
        extents.push(dim_coords.len());
        shape.push(dim_coords.len() as i64);
        coords.push(dim_coords);
    }
    product_usize(&extents)?;
    Ok((coords, extents, shape))
}

/// Check that the leading region of a buffer can hold the selection.
fn validate_orthogonal_buffershape(buffershape: &[i64], extents: &[usize]) -> Result<(), Error> {
    if buffershape.len() != extents.len() {
        return Err(Error::Invalid(
            "B2ND buffer rank does not match selection rank",
        ));
    }
    for (&buffer_dim, &extent) in buffershape.iter().zip(extents) {
        if buffer_dim < 0 || buffer_dim < extent as i64 {
            return Err(Error::Invalid(
                "B2ND buffer shape is smaller than selection shape",
            ));
        }
    }
    product_i64(buffershape)?;
    Ok(())
}

/// Selected coordinates of one axis that follow each other both in a block and
/// in the dense buffer. Only [`OrthogonalPlan::run_axis`] has runs of more than one,
/// and the axes after it.
///
/// The byte offset of an item in a chunk or in the dense buffer, and the index of
/// its block, are the sums of the shares of its coordinates.
struct OrthogonalRun {
    chunk_offset: usize,
    dense_offset: usize,
    nblock: usize,
    nbytes: usize,
}

/// An orthogonal selection grouped by the chunks that it touches.
struct OrthogonalPlan {
    /// For every axis the touched chunk indexes in ascending order, each with its
    /// coordinates in the order of the selection.
    axes: Vec<Vec<(usize, Vec<OrthogonalRun>)>>,
    /// The first axis whose runs are one piece of memory. From each axis after it, the
    /// selection takes exactly one whole block, in order.
    run_axis: usize,
    typesize: usize,
}

impl OrthogonalPlan {
    fn new(
        meta: &B2ndMeta,
        layout: &B2ndLayout,
        coords: &[Vec<usize>],
        dense_strides: &[usize],
    ) -> Result<Self, Error> {
        let ndim = meta.ndim();
        // Sizes inside a chunk were checked before, so these do not overflow.
        let mut block_stride = 1usize;
        let mut item_stride = layout.typesize;
        let block_nbytes = layout.block_nitems * layout.typesize;
        let mut axes = Vec::with_capacity(ndim);
        let mut run_axis = ndim;
        // Whether an index along the axis is one piece of memory, in both buffers.
        let mut is_piece = true;
        for axis in (0..ndim).rev() {
            if is_piece {
                run_axis = axis;
            }
            let chunk = meta.chunkshape[axis] as usize;
            let block = meta.blockshape[axis] as usize;
            let mut chunks: BTreeMap<usize, Vec<OrthogonalRun>> = BTreeMap::new();
            for (pos, &coord) in coords[axis].iter().enumerate() {
                let local = coord % chunk;
                let nblock = local / block * block_stride;
                let chunk_offset = nblock * block_nbytes + local % block * item_stride;
                let dense_offset = pos
                    .checked_mul(dense_strides[axis])
                    .ok_or(Error::Invalid("B2ND dense offset overflow"))?;
                let runs = chunks.entry(coord / chunk).or_default();
                match runs.last_mut() {
                    Some(run)
                        if is_piece
                            && run.nblock == nblock
                            && run.chunk_offset + run.nbytes == chunk_offset
                            && run.dense_offset + run.nbytes == dense_offset =>
                    {
                        run.nbytes += item_stride;
                    }
                    _ => runs.push(OrthogonalRun {
                        chunk_offset,
                        dense_offset,
                        nblock,
                        nbytes: item_stride,
                    }),
                }
            }
            let chunks: Vec<(usize, Vec<OrthogonalRun>)> = chunks.into_iter().collect();
            block_stride *= layout.blocks_in_chunk[axis];
            item_stride *= block;
            let is_whole_block = matches!(
                &chunks[..],
                [(_, runs)] if matches!(&runs[..], [run] if run.nbytes == item_stride)
            );
            is_piece &= is_whole_block;
            axes.push(chunks);
        }
        axes.reverse();
        Ok(Self {
            axes,
            run_axis,
            typesize: layout.typesize,
        })
    }

    /// Call `visit` for every touched chunk, in ascending order, with its index in
    /// the array and its runs along every axis.
    fn for_each_chunk(
        &self,
        chunk_grid: &[usize],
        mut visit: impl FnMut(usize, &[&[OrthogonalRun]]) -> Result<(), Error>,
    ) -> Result<(), Error> {
        for touched in 0..self.nchunks()? {
            let (linear_chunk, runs) = self.chunk(chunk_grid, touched)?;
            visit(linear_chunk, &runs)?;
        }
        Ok(())
    }

    /// Number of touched chunks.
    fn nchunks(&self) -> Result<usize, Error> {
        let counts: Vec<usize> = self.axes.iter().map(Vec::len).collect();
        product_usize(&counts)
    }

    /// Index in the array of a touched chunk, and its runs along every axis.
    fn chunk(
        &self,
        chunk_grid: &[usize],
        touched: usize,
    ) -> Result<(usize, Vec<&[OrthogonalRun]>), Error> {
        let counts: Vec<usize> = self.axes.iter().map(Vec::len).collect();
        let axes = self.axes.iter().zip(unravel_index(touched, &counts));
        let (chunk_index, runs): (Vec<usize>, Vec<&[OrthogonalRun]>) = axes
            .map(|(axis, idx)| (axis[idx].0, &axis[idx].1[..]))
            .unzip();
        Ok((ravel_index(&chunk_index, chunk_grid)?, runs))
    }

    /// Call `visit` with the byte offsets in the chunk and in the dense buffer and
    /// the length of every run of items, in the order of the selection.
    fn for_each_run(
        &self,
        runs: &[&[OrthogonalRun]],
        mut visit: impl FnMut(usize, usize, usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let Some(pieces) = runs.get(self.run_axis) else {
            return visit(0, 0, self.typesize);
        };
        let (outer, inner) = (&runs[..self.run_axis], &runs[self.run_axis + 1..]);
        let inner = inner.iter().filter_map(|runs| runs.first());
        let (inner_chunk_offset, inner_dense_offset) = inner.fold((0, 0), |sum, run| {
            (sum.0 + run.chunk_offset, sum.1 + run.dense_offset)
        });
        let mut idx = vec![0usize; outer.len()];
        loop {
            let mut chunk_offset = inner_chunk_offset;
            let mut dense_offset = inner_dense_offset;
            for (axis_runs, &idx) in outer.iter().zip(&idx) {
                chunk_offset += axis_runs[idx].chunk_offset;
                dense_offset += axis_runs[idx].dense_offset;
            }
            for run in *pieces {
                visit(
                    chunk_offset + run.chunk_offset,
                    dense_offset + run.dense_offset,
                    run.nbytes,
                )?;
            }
            // Advance to the next row in C order.
            let Some(axis) = (0..outer.len())
                .rev()
                .find(|&axis| idx[axis] + 1 < outer[axis].len())
            else {
                return Ok(());
            };
            idx[axis] += 1;
            idx[axis + 1..].fill(0);
        }
    }

    /// Mask of the blocks of a chunk that `runs` do not touch.
    fn maskout(runs: &[&[OrthogonalRun]], nblocks: usize) -> Result<Vec<bool>, Error> {
        let mut touched = vec![0usize];
        for axis_runs in runs {
            let mut nblocks: Vec<usize> = axis_runs.iter().map(|run| run.nblock).collect();
            nblocks.sort_unstable();
            nblocks.dedup();
            touched = touched
                .iter()
                .flat_map(|&outer| nblocks.iter().map(move |&nblock| outer + nblock))
                .collect();
        }
        let mut maskout = vec![true; nblocks];
        for nblock in touched {
            *maskout
                .get_mut(nblock)
                .ok_or(Error::OutOfRange("B2ND chunk index out of range"))? = false;
        }
        Ok(maskout)
    }
}

/// Consume one byte from `data` at `pos`, whatever it is.
fn skip_byte(data: &[u8], pos: &mut usize) -> Result<(), Error> {
    data.get(*pos)
        .ok_or(Error::Frame("truncated B2ND metadata"))?;
    *pos += 1;
    Ok(())
}

/// Consume one byte from `data` at `pos` and check it matches `expected`.
fn expect_byte(data: &[u8], pos: &mut usize, expected: u8) -> Result<(), Error> {
    if data.get(*pos).copied() != Some(expected) {
        return Err(Error::Frame("B2ND metadata"));
    }
    *pos += 1;
    Ok(())
}

/// Write a msgpack array header for ranks used by b2nd metadata.
fn write_array_header(out: &mut Vec<u8>, len: usize) -> Result<(), Error> {
    if len <= 15 {
        out.push(0x90 + len as u8);
    } else if len == 16 {
        // C-Blosc2 historically writes 0x90 + ndim even for ndim == 16.
        out.push(0xa0);
    } else if len <= u16::MAX as usize {
        out.push(0xdc);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        return Err(Error::Invalid("B2ND array too large"));
    }
    Ok(())
}

/// Consume a msgpack array header and check it has the expected length.
fn expect_array_header(data: &[u8], pos: &mut usize, expected_len: usize) -> Result<(), Error> {
    let len = read_array_header(data, pos)?;
    if len != expected_len {
        return Err(Error::Frame("B2ND metadata"));
    }
    Ok(())
}

/// Consume a msgpack array header and return its length.
fn read_array_header(data: &[u8], pos: &mut usize) -> Result<usize, Error> {
    let byte = *data
        .get(*pos)
        .ok_or(Error::Frame("truncated B2ND metadata"))?;
    *pos += 1;
    let len = if (0x90..=0x9f).contains(&byte) {
        (byte - 0x90) as usize
    } else if byte == 0xa0 {
        16
    } else if byte == 0xdc {
        let end = pos.checked_add(2).ok_or(Error::Frame("B2ND metadata"))?;
        let bytes = data
            .get(*pos..end)
            .ok_or(Error::Frame("truncated B2ND metadata"))?;
        *pos = end;
        u16::from_be_bytes(bytes.try_into().unwrap()) as usize
    } else {
        return Err(Error::Frame("B2ND metadata"));
    };
    Ok(len)
}

/// Read a msgpack positive fixint (0x00-0x7f).
fn read_fixint(data: &[u8], pos: &mut usize) -> Result<u8, Error> {
    let byte = *data
        .get(*pos)
        .ok_or(Error::Frame("truncated B2ND metadata"))?;
    if byte > 0x7f {
        return Err(Error::Invalid("Invalid B2ND fixint"));
    }
    *pos += 1;
    Ok(byte)
}

/// Read a big-endian `i64` and advance `pos` past it.
fn read_i64(data: &[u8], pos: &mut usize) -> Result<i64, Error> {
    let end = pos.checked_add(8).ok_or(Error::Frame("B2ND metadata"))?;
    let bytes = data
        .get(*pos..end)
        .ok_or(Error::Frame("truncated B2ND metadata"))?;
    *pos = end;
    Ok(i64::from_be_bytes(bytes.try_into().unwrap()))
}

/// Read a big-endian `i32` and advance `pos` past it.
fn read_i32(data: &[u8], pos: &mut usize) -> Result<i32, Error> {
    let end = pos.checked_add(4).ok_or(Error::Frame("B2ND metadata"))?;
    let bytes = data
        .get(*pos..end)
        .ok_or(Error::Frame("truncated B2ND metadata"))?;
    *pos = end;
    Ok(i32::from_be_bytes(bytes.try_into().unwrap()))
}

/// Product of non-negative `i64` values, or an error on overflow or negative
/// entries. A zero entry makes the product zero however large the others are.
fn product_i64(values: &[i64]) -> Result<usize, Error> {
    if values.iter().any(|&value| value < 0) {
        return Err(Error::Invalid("Invalid B2ND shape"));
    }
    if values.contains(&0) {
        return Ok(0);
    }
    values.iter().try_fold(1usize, |acc, &value| {
        usize::try_from(value)
            .ok()
            .and_then(|value| acc.checked_mul(value))
            .ok_or(Error::Invalid("B2ND shape too large"))
    })
}

/// Zeroed output buffer. A small damaged frame can claim an enormous shape, so
/// running out of memory must be an error instead of an abort.
fn zeroed_buffer(len: usize) -> Result<Vec<u8>, Error> {
    let layout = std::alloc::Layout::array::<u8>(len)
        .map_err(|_| Error::Invalid("B2ND buffer too large"))?;
    if len == 0 {
        return Ok(Vec::new());
    }
    // The system has zeroed pages, which cost nothing until they are used.
    // SAFETY: the layout has a size, and is that of a vector of this capacity.
    unsafe {
        let data = std::alloc::alloc_zeroed(layout);
        if data.is_null() {
            return Err(Error::OutOfMemory("Not enough memory for the B2ND buffer"));
        }
        Ok(Vec::from_raw_parts(data, len, len))
    }
}

/// Product of non-negative `i32` values, or an error on overflow or negative
/// entries.
fn product_i32(values: &[i32]) -> Result<usize, Error> {
    values.iter().try_fold(1usize, |acc, &value| {
        if value < 0 {
            return Err(Error::Invalid("Invalid B2ND shape"));
        }
        acc.checked_mul(value as usize)
            .ok_or(Error::Invalid("B2ND shape too large"))
    })
}

/// Product of `usize` values guarded against overflow.
fn product_usize(values: &[usize]) -> Result<usize, Error> {
    if values.contains(&0) {
        return Ok(0);
    }
    values.iter().try_fold(1usize, |acc, &value| {
        acc.checked_mul(value)
            .ok_or(Error::Invalid("B2ND shape too large"))
    })
}

/// Number of chunks needed to tile the shape along each dimension
/// (`ceil(shape[d] / chunkshape[d])`).
fn chunk_grid(meta: &B2ndMeta) -> Result<Vec<usize>, Error> {
    meta.shape
        .iter()
        .zip(&meta.chunkshape)
        .map(|(&shape, &chunk)| {
            if shape < 0 || chunk < 0 || (shape > 0 && chunk == 0) {
                return Err(Error::Invalid("Invalid B2ND shape"));
            }
            Ok(if shape == 0 {
                0
            } else {
                (shape as usize).div_ceil(chunk as usize)
            })
        })
        .collect()
}

/// Number of chunks of a grid that an array is to get, limited like in
/// [`Schunk::fill_special`] before anything is listed or allocated for them.
fn checked_new_chunk_count(chunk_grid: &[usize]) -> Result<usize, Error> {
    let count = product_usize(chunk_grid)?;
    if count > i32::MAX as usize {
        return Err(Error::TooLarge("Too many chunks"));
    }
    Ok(count)
}

/// Padded chunk shape: each chunk dimension rounded up to a multiple of the
/// matching block dimension so that a chunk holds a whole number of blocks.
fn extchunkshape(meta: &B2ndMeta) -> Result<Vec<i32>, Error> {
    meta.chunkshape
        .iter()
        .zip(&meta.blockshape)
        .map(|(&chunk, &block)| {
            if chunk == 0 && block >= 0 {
                return Ok(0);
            }
            if chunk <= 0 || block <= 0 {
                return Err(Error::Invalid("Invalid B2ND chunk or block shape"));
            }
            let padded = if chunk % block == 0 {
                chunk as i64
            } else {
                (chunk as i64)
                    .checked_add(block as i64)
                    .and_then(|value| value.checked_sub((chunk % block) as i64))
                    .ok_or(Error::TooLarge("B2ND chunk too large"))?
            };
            i32::try_from(padded).map_err(|_| Error::TooLarge("B2ND chunk too large"))
        })
        .collect()
}

/// Number of items in a padded chunk.
fn extchunk_nitems(meta: &B2ndMeta) -> Result<usize, Error> {
    product_i32(&extchunkshape(meta)?)
}

/// Number of blocks per dimension inside one padded chunk.
fn blocks_in_chunk(extchunkshape: &[i32], blockshape: &[i32]) -> Result<Vec<usize>, Error> {
    extchunkshape
        .iter()
        .zip(blockshape)
        .map(|(&extchunk, &block)| {
            if extchunk == 0 && block >= 0 {
                return Ok(0);
            }
            if extchunk <= 0 || block <= 0 || extchunk % block != 0 {
                return Err(Error::Invalid("Invalid B2ND block grid"));
            }
            Ok((extchunk / block) as usize)
        })
        .collect()
}

/// Row-major byte strides for the given shape and item size.
fn byte_strides_i64(shape: &[i64], typesize: usize) -> Result<Vec<usize>, Error> {
    let mut strides = vec![0; shape.len()];
    let mut stride = typesize;
    for idx in (0..shape.len()).rev() {
        strides[idx] = stride;
        stride = stride
            .checked_mul(shape[idx] as usize)
            .ok_or(Error::Invalid("B2ND shape too large"))?;
    }
    Ok(strides)
}

/// [`byte_strides_i64`] of at most `B2ND_MAX_DIM` dimensions, without an allocation.
fn byte_strides_array(shape: &[i64], typesize: usize) -> Result<[usize; B2ND_MAX_DIM], Error> {
    let mut strides = [0; B2ND_MAX_DIM];
    let mut stride = typesize;
    let dims = strides
        .get_mut(..shape.len())
        .ok_or(Error::Invalid("Invalid B2ND ndim"))?;
    for (out, &dim) in dims.iter_mut().zip(shape).rev() {
        *out = stride;
        stride = stride
            .checked_mul(dim as usize)
            .ok_or(Error::Invalid("B2ND shape too large"))?;
    }
    Ok(strides)
}

/// Byte offset of an item at multi-index `starts + idx` in a row-major buffer
/// with the given byte strides.
fn dense_offset(starts: &[usize], idx: &[usize], strides: &[usize]) -> Result<usize, Error> {
    starts
        .iter()
        .zip(idx)
        .zip(strides)
        .try_fold(0usize, |acc, ((&start, &idx), &stride)| {
            start
                .checked_add(idx)
                .and_then(|coord| coord.checked_mul(stride))
                .and_then(|offset| acc.checked_add(offset))
                .ok_or(Error::Invalid("B2ND dense offset overflow"))
        })
}

fn dense_region_required_len(
    shape: &[i64],
    extents: &[usize],
    typesize: usize,
) -> Result<usize, Error> {
    if shape.len() != extents.len() {
        return Err(Error::Invalid("B2ND dense copy rank mismatch"));
    }
    if extents.is_empty() {
        return Ok(typesize);
    }
    let strides = byte_strides_array(shape, typesize)?;
    let mut last_idx = [0; B2ND_MAX_DIM];
    for (last, &extent) in last_idx.iter_mut().zip(extents) {
        *last = extent
            .checked_sub(1)
            .ok_or(Error::Invalid("Invalid B2ND slice bounds"))?;
    }
    dense_offset(&[0; B2ND_MAX_DIM], &last_idx, &strides)?
        .checked_add(typesize)
        .ok_or(Error::Invalid("B2ND dense offset overflow"))
}

/// Copy a rectangular item region between dense row-major buffers.
///
/// This is the Rust equivalent of C-Blosc2 `b2nd_copy_buffer2`. `src_stop`
/// is exclusive, coordinates are measured in items, and `itemsize` is measured
/// in bytes. C treats bounds as caller preconditions; this Rust implementation
/// validates slice extents and buffer lengths to avoid unchecked out-of-bounds
/// memory access.
pub fn copy_buffer2(
    src: &[u8],
    src_pad_shape: &[i64],
    src_start: &[i64],
    src_stop: &[i64],
    dst: &mut [u8],
    dst_pad_shape: &[i64],
    dst_start: &[i64],
    itemsize: usize,
) -> Result<(), Error> {
    if itemsize == 0 {
        return Err(Error::Invalid("Invalid B2ND itemsize"));
    }
    let ndim = src_pad_shape.len();
    if ndim == 0 || ndim > B2ND_MAX_DIM {
        return Err(Error::Invalid("Invalid B2ND ndim"));
    }
    if src_start.len() != ndim
        || src_stop.len() != ndim
        || dst_pad_shape.len() != ndim
        || dst_start.len() != ndim
    {
        return Err(Error::Invalid("B2ND dense copy rank mismatch"));
    }
    if src_pad_shape.iter().any(|&dim| dim < 0) || dst_pad_shape.iter().any(|&dim| dim < 0) {
        return Err(Error::Invalid("Invalid B2ND shape"));
    }

    let mut extents = [0usize; B2ND_MAX_DIM];
    let mut src_start_usize = [0usize; B2ND_MAX_DIM];
    let mut dst_start_usize = [0usize; B2ND_MAX_DIM];
    for dim in 0..ndim {
        let start = src_start[dim];
        let stop = src_stop[dim];
        let dst_start_dim = dst_start[dim];
        if start < 0 || stop < start || dst_start_dim < 0 {
            return Err(Error::Invalid("Invalid B2ND slice bounds"));
        }
        let extent = usize::try_from(stop - start)
            .map_err(|_| Error::Invalid("B2ND dense copy too large"))?;
        if extent == 0 {
            return Ok(());
        }
        let src_pad = src_pad_shape[dim];
        let dst_pad = dst_pad_shape[dim];
        if stop > src_pad
            || dst_start_dim
                .checked_add(stop - start)
                .is_none_or(|end| end > dst_pad)
        {
            return Err(Error::Invalid("Invalid B2ND slice bounds"));
        }
        extents[dim] = extent;
        src_start_usize[dim] =
            usize::try_from(start).map_err(|_| Error::Invalid("Invalid B2ND slice bounds"))?;
        dst_start_usize[dim] = usize::try_from(dst_start_dim)
            .map_err(|_| Error::Invalid("Invalid B2ND slice bounds"))?;
    }
    let extents = &extents[..ndim];

    let src_required = dense_region_required_len(src_pad_shape, extents, itemsize)?;
    let dst_required = dense_region_required_len(dst_pad_shape, extents, itemsize)?;
    let src_origin = dense_offset(
        &src_start_usize,
        &[0; B2ND_MAX_DIM],
        &byte_strides_array(src_pad_shape, itemsize)?,
    )?;
    let dst_origin = dense_offset(
        &dst_start_usize,
        &[0; B2ND_MAX_DIM],
        &byte_strides_array(dst_pad_shape, itemsize)?,
    )?;
    if src_origin
        .checked_add(src_required)
        .is_none_or(|len| len > src.len())
        || dst_origin
            .checked_add(dst_required)
            .is_none_or(|len| len > dst.len())
    {
        return Err(Error::TooSmall("B2ND buffer too small"));
    }

    copy_dense_region(
        src,
        DenseRegion {
            shape: src_pad_shape,
            start: &src_start_usize[..ndim],
        },
        dst,
        DenseRegion {
            shape: dst_pad_shape,
            start: &dst_start_usize[..ndim],
        },
        extents,
        itemsize,
    )
}

fn b2nd_copy_buffer_error_code(err: Error) -> i32 {
    match err {
        Error::TooSmall(_) => BLOSC2_ERROR_WRITE_BUFFER,
        _ => BLOSC2_ERROR_INVALID_PARAM,
    }
}

/// Rust-friendly wrapper for [`copy_buffer2`].
pub fn b2nd_copy_buffer2_result(
    ndim: i8,
    itemsize: i32,
    src: &[u8],
    src_pad_shape: &[i64],
    src_start: &[i64],
    src_stop: &[i64],
    dst: &mut [u8],
    dst_pad_shape: &[i64],
    dst_start: &[i64],
) -> Result<(), Error> {
    if ndim < 0 || src_pad_shape.len() != ndim as usize {
        return Err(Error::Invalid("Invalid B2ND ndim"));
    }
    let itemsize =
        usize::try_from(itemsize).map_err(|_| Error::Invalid("Invalid B2ND itemsize"))?;
    copy_buffer2(
        src,
        src_pad_shape,
        src_start,
        src_stop,
        dst,
        dst_pad_shape,
        dst_start,
        itemsize,
    )
}

/// C-name adapter for [`copy_buffer2`].
pub fn b2nd_copy_buffer2(
    ndim: i8,
    itemsize: i32,
    src: &[u8],
    src_pad_shape: &[i64],
    src_start: &[i64],
    src_stop: &[i64],
    dst: &mut [u8],
    dst_pad_shape: &[i64],
    dst_start: &[i64],
) -> i32 {
    match b2nd_copy_buffer2_result(
        ndim,
        itemsize,
        src,
        src_pad_shape,
        src_start,
        src_stop,
        dst,
        dst_pad_shape,
        dst_start,
    ) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(err) => b2nd_copy_buffer_error_code(err),
    }
}

/// Rust-friendly deprecated wrapper for [`copy_buffer2`].
pub fn b2nd_copy_buffer_result(
    ndim: i8,
    itemsize: u8,
    src: &[u8],
    src_pad_shape: &[i64],
    src_start: &[i64],
    src_stop: &[i64],
    dst: &mut [u8],
    dst_pad_shape: &[i64],
    dst_start: &[i64],
) -> Result<(), Error> {
    if ndim < 0 || src_pad_shape.len() != ndim as usize {
        return Err(Error::Invalid("Invalid B2ND ndim"));
    }
    copy_buffer2(
        src,
        src_pad_shape,
        src_start,
        src_stop,
        dst,
        dst_pad_shape,
        dst_start,
        itemsize as usize,
    )
}

/// Deprecated C-name adapter for [`copy_buffer2`].
pub fn b2nd_copy_buffer(
    ndim: i8,
    itemsize: u8,
    src: &[u8],
    src_pad_shape: &[i64],
    src_start: &[i64],
    src_stop: &[i64],
    dst: &mut [u8],
    dst_pad_shape: &[i64],
    dst_start: &[i64],
) -> i32 {
    match b2nd_copy_buffer_result(
        ndim,
        itemsize,
        src,
        src_pad_shape,
        src_start,
        src_stop,
        dst,
        dst_pad_shape,
        dst_start,
    ) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(err) => b2nd_copy_buffer_error_code(err),
    }
}

/// Description of a rectangular region inside a dense row-major buffer.
struct DenseRegion<'a> {
    shape: &'a [i64],
    start: &'a [usize],
}

/// Copy an `extents`-shaped block of items from one dense row-major buffer
/// into another, given the source and destination regions.
fn copy_dense_region(
    src: &[u8],
    src_region: DenseRegion<'_>,
    dst: &mut [u8],
    dst_region: DenseRegion<'_>,
    extents: &[usize],
    typesize: usize,
) -> Result<(), Error> {
    if src_region.shape.len() != extents.len()
        || dst_region.shape.len() != extents.len()
        || src_region.start.len() != extents.len()
        || dst_region.start.len() != extents.len()
    {
        return Err(Error::Invalid("B2ND dense copy rank mismatch"));
    }
    let ndim = extents.len();
    let src_strides = &byte_strides_array(src_region.shape, typesize)?[..ndim];
    let dst_strides = &byte_strides_array(dst_region.shape, typesize)?[..ndim];
    let origin = &[0; B2ND_MAX_DIM][..ndim];
    let src_pos = dense_offset(src_region.start, origin, src_strides)?;
    let dst_pos = dense_offset(dst_region.start, origin, dst_strides)?;
    let src = Strided {
        data: src,
        start: src_pos,
        strides: src_strides,
    };
    let dst = Strided {
        data: dst,
        start: dst_pos,
        strides: dst_strides,
    };
    copy_box(src, dst, extents, typesize)
}

/// A box of items in a buffer: its first byte and the distance in bytes between
/// neighbours of each dimension. Items of the last one follow each other.
struct Strided<'a, T> {
    data: T,
    start: usize,
    strides: &'a [usize],
}

/// Number of bytes from the first to the last byte of a box that is not empty.
fn box_span(extents: &[usize], strides: &[usize], typesize: usize) -> Option<usize> {
    let dims = extents.iter().zip(strides);
    dims.into_iter()
        .try_fold(typesize, |span, (&extent, &stride)| {
            span.checked_add((extent - 1).checked_mul(stride)?)
        })
}

/// Call `f` with the two positions of each row of a box. With one row in a step of the
/// last dimension left in `extents`, this is every item of the dimensions in it.
#[inline(always)]
fn for_each_row(
    extents: &[usize],
    [strides_a, strides_b]: [&[usize]; 2],
    mut f: impl FnMut(usize, usize),
) {
    let Some((&count, outer)) = extents.split_last() else {
        return f(0, 0);
    };
    let (stride_a, stride_b) = (strides_a[outer.len()], strides_b[outer.len()]);
    let mut idx = [0usize; B2ND_MAX_DIM];
    let (mut a, mut b) = (0, 0);
    loop {
        for row in 0..count {
            f(a + row * stride_a, b + row * stride_b);
        }
        let mut dim = outer.len();
        loop {
            let Some(next) = dim.checked_sub(1) else {
                return;
            };
            dim = next;
            idx[dim] += 1;
            if idx[dim] < outer[dim] {
                a += strides_a[dim];
                b += strides_b[dim];
                break;
            }
            idx[dim] = 0;
            a -= (outer[dim] - 1) * strides_a[dim];
            b -= (outer[dim] - 1) * strides_b[dim];
        }
    }
}

/// A buffer in which several threads write different bytes.
struct SharedBytes<'a> {
    start: *mut u8,
    len: usize,
    borrowed: std::marker::PhantomData<&'a mut [u8]>,
}

// SAFETY: only `row` gives access to the bytes, and its callers use different ones.
unsafe impl Sync for SharedBytes<'_> {}

impl<'a> SharedBytes<'a> {
    fn new(bytes: &'a mut [u8]) -> Self {
        Self {
            start: bytes.as_mut_ptr(),
            len: bytes.len(),
            borrowed: std::marker::PhantomData,
        }
    }

    /// The bytes `at..at + len`. Panics if they are not all in the buffer, like a slice.
    ///
    /// # Safety
    /// As long as the result is used, nobody else may use any of these bytes.
    #[inline(always)]
    #[allow(clippy::mut_from_ref)]
    unsafe fn row(&self, at: usize, len: usize) -> &mut [u8] {
        assert!(at <= self.len && len <= self.len - at);
        // SAFETY: it is a part of the borrowed buffer, and the caller has it for itself.
        unsafe { std::slice::from_raw_parts_mut(self.start.add(at), len) }
    }
}

/// Copy a box of items. Dimensions that are contiguous in both buffers become one row,
/// and short rows are copied without a call for each of them, as in C.
fn copy_box(
    src: Strided<'_, &[u8]>,
    dst: Strided<'_, &mut [u8]>,
    extents: &[usize],
    typesize: usize,
) -> Result<(), Error> {
    let dst = Strided {
        data: &SharedBytes::new(dst.data),
        start: dst.start,
        strides: dst.strides,
    };
    // SAFETY: the buffer is borrowed for this call alone.
    unsafe { copy_box_to_shared(src, dst, extents, typesize) }
}

/// [`copy_box`] into a buffer that other threads write to as well.
///
/// # Safety
/// As for [`SharedBytes::row`]: nobody else may use the bytes of the items in the box.
unsafe fn copy_box_to_shared(
    src: Strided<'_, &[u8]>,
    dst: Strided<'_, &SharedBytes<'_>>,
    extents: &[usize],
    typesize: usize,
) -> Result<(), Error> {
    if extents.contains(&0) {
        return Ok(());
    }
    let part = |start: usize, strides| {
        let end = start.checked_add(box_span(extents, strides, typesize)?)?;
        Some(start..end)
    };
    let src_part = part(src.start, src.strides).ok_or(Error::Invalid("B2ND copy overflow"))?;
    let dst_part = part(dst.start, dst.strides).ok_or(Error::Invalid("B2ND copy overflow"))?;
    let strides = [src.strides, dst.strides];
    let src = src
        .data
        .get(src_part)
        .ok_or(Error::Invalid("B2ND source too small"))?;
    if dst_part.end > dst.data.len {
        return Err(Error::TooSmall("B2ND destination too small"));
    }
    // SAFETY: rows are parts of the box, which the caller has for itself, and each is used
    // up before the next one.
    let dst_row = |to: usize, len: usize| unsafe { dst.data.row(dst_part.start + to, len) };

    let mut row = typesize;
    let mut outer = extents;
    while let Some((&extent, rest)) = outer.split_last() {
        if extent != 1 && strides.iter().any(|strides| strides[rest.len()] != row) {
            break;
        }
        row *= extent;
        outer = rest;
    }

    /// Copy rows of `N..=2 * N` bytes as two parts, which may overlap.
    #[inline(always)]
    fn copy_short_rows<'a, const N: usize>(
        src: &[u8],
        dst_row: impl Fn(usize, usize) -> &'a mut [u8],
        row: usize,
        outer: &[usize],
        strides: [&[usize]; 2],
    ) {
        for_each_row(outer, strides, |from, to| {
            let src = &src[from..from + row];
            let dst = dst_row(to, row);
            let (Some(head), Some(tail)) = (src.first_chunk::<N>(), src.last_chunk::<N>()) else {
                return;
            };
            if let Some(dst) = dst.first_chunk_mut::<N>() {
                *dst = *head;
            }
            if let Some(dst) = dst.last_chunk_mut::<N>() {
                *dst = *tail;
            }
        });
    }
    match row {
        1 => copy_short_rows::<1>(src, dst_row, row, outer, strides),
        2..=3 => copy_short_rows::<2>(src, dst_row, row, outer, strides),
        4..=7 => copy_short_rows::<4>(src, dst_row, row, outer, strides),
        8..=15 => copy_short_rows::<8>(src, dst_row, row, outer, strides),
        16..=31 => copy_short_rows::<16>(src, dst_row, row, outer, strides),
        32..=64 => copy_short_rows::<32>(src, dst_row, row, outer, strides),
        _ => for_each_row(outer, strides, |from, to| {
            dst_row(to, row).copy_from_slice(&src[from..from + row]);
        }),
    }
    Ok(())
}

/// Fill a box of items with zeros.
fn zero_box(dst: Strided<'_, &mut [u8]>, extents: &[usize], typesize: usize) -> Result<(), Error> {
    if extents.contains(&0) {
        return Ok(());
    }
    let span = box_span(extents, dst.strides, typesize);
    let end = span.and_then(|span| dst.start.checked_add(span));
    let data = end.and_then(|end| dst.data.get_mut(dst.start..end));
    let data = data.ok_or(Error::TooSmall("B2ND destination too small"))?;
    let mut row = typesize;
    let mut outer = extents;
    while let Some((&extent, rest)) = outer.split_last() {
        if extent != 1 && dst.strides[rest.len()] != row {
            break;
        }
        row *= extent;
        outer = rest;
    }
    for_each_row(outer, [dst.strides; 2], |at, _| data[at..at + row].fill(0));
    Ok(())
}

/// Precomputed strides and block geometry shared by the chunk/dense copy
/// helpers.
struct B2ndLayout {
    data_strides: Vec<usize>,
    extchunkshape: Vec<i32>,
    blocks_in_chunk: Vec<usize>,
    block_nitems: usize,
    typesize: usize,
}

impl B2ndLayout {
    /// Build the layout cache for a given metadata and typesize.
    fn new(meta: &B2ndMeta, typesize: usize) -> Result<Self, Error> {
        let extchunkshape = extchunkshape(meta)?;
        let blocks_in_chunk = blocks_in_chunk(&extchunkshape, &meta.blockshape)?;
        Ok(Self {
            data_strides: byte_strides_i64(&meta.shape, typesize)?,
            extchunkshape,
            blocks_in_chunk,
            block_nitems: product_i32(&meta.blockshape)?,
            typesize,
        })
    }
}

/// Convert a linear C-order index into a multi-dimensional index.
fn unravel_index(mut index: usize, shape: &[usize]) -> Vec<usize> {
    let mut out = vec![0; shape.len()];
    for dim in (0..shape.len()).rev() {
        out[dim] = index % shape[dim];
        index /= shape[dim];
    }
    out
}

/// Convert a multi-dimensional index into a row-major linear index.
fn ravel_index(index: &[usize], shape: &[usize]) -> Result<usize, Error> {
    if index.len() != shape.len() {
        return Err(Error::Invalid("B2ND index rank mismatch"));
    }
    index
        .iter()
        .zip(shape)
        .try_fold(0usize, |acc, (&coord, &extent)| {
            if coord >= extent {
                return Err(Error::OutOfRange("B2ND chunk index out of range"));
            }
            acc.checked_mul(extent)
                .and_then(|value| value.checked_add(coord))
                .ok_or(Error::Invalid("B2ND chunk index overflow"))
        })
}

/// Copy the items belonging to chunk `chunk_index` out of a dense row-major
/// source buffer into the chunk's block-interleaved layout.
fn copy_dense_to_chunk(
    meta: &B2ndMeta,
    data: &[u8],
    layout: &B2ndLayout,
    chunk_index: &[usize],
    chunk: &mut [u8],
    nthreads: i16,
) -> Result<(), Error> {
    let (starts, extents) = chunk_logical_region(meta, chunk_index)?;
    copy_dense_region_to_chunk(
        meta,
        layout,
        data,
        &starts,
        &layout.data_strides,
        chunk,
        &vec![0; starts.len()],
        &extents,
        nthreads,
    )
}

/// Origin of a chunk in the array and its extents without the padding, in items.
fn chunk_logical_region(
    meta: &B2ndMeta,
    chunk_index: &[usize],
) -> Result<(Vec<usize>, Vec<usize>), Error> {
    let ndim = meta.ndim();
    let mut starts = vec![0usize; ndim];
    let mut extents = vec![0usize; ndim];
    for dim in 0..ndim {
        starts[dim] = chunk_index[dim]
            .checked_mul(meta.chunkshape[dim] as usize)
            .ok_or(Error::Invalid("B2ND chunk index overflow"))?;
        let stop = (starts[dim] + meta.chunkshape[dim] as usize).min(meta.shape[dim] as usize);
        extents[dim] = stop - starts[dim];
    }
    Ok((starts, extents))
}

/// Copy the chunk-local item region `local_start..local_start + extents` to
/// `dst_start` in a dense buffer.
#[allow(clippy::too_many_arguments)]
fn copy_chunk_region_to_dense(
    meta: &B2ndMeta,
    layout: &B2ndLayout,
    chunk: &ChunkBlocks,
    local_start: &[usize],
    extents: &[usize],
    out: &mut [u8],
    dst_start: &[usize],
    dst_strides: &[usize],
) -> Result<(), Error> {
    for_each_block_box(
        meta,
        layout,
        local_start,
        extents,
        dst_start,
        dst_strides,
        |src, block_strides, dst, extents| {
            let span = box_span(extents, block_strides, layout.typesize);
            let src = Strided {
                data: chunk.get(src..src + span.ok_or(Error::Invalid("B2ND copy overflow"))?)?,
                start: 0,
                strides: block_strides,
            };
            let dst = Strided {
                data: &mut *out,
                start: dst,
                strides: dst_strides,
            };
            copy_box(src, dst, extents, layout.typesize)
        },
    )
}

/// The part of the chunk-local region `local_start..local_start + extents` in one block: its
/// start in the chunk, its extents, and its start in a dense buffer that has the region at
/// `dense_start`. `None` if the block has nothing of the region.
fn part_in_block(
    meta: &B2ndMeta,
    layout: &B2ndLayout,
    nblock: usize,
    local_start: &[usize],
    extents: &[usize],
    dense_start: &[usize],
) -> Option<[[usize; B2ND_MAX_DIM]; 3]> {
    let mut start = [0; B2ND_MAX_DIM];
    let mut part = [0; B2ND_MAX_DIM];
    let mut dense = [0; B2ND_MAX_DIM];
    let mut rest = nblock;
    for dim in (0..extents.len()).rev() {
        let block = meta.blockshape[dim] as usize;
        let first = rest % layout.blocks_in_chunk[dim] * block;
        rest /= layout.blocks_in_chunk[dim];
        start[dim] = first.max(local_start[dim]);
        let stop = (first + block).min(local_start[dim] + extents[dim]);
        part[dim] = stop.checked_sub(start[dim]).filter(|&len| len > 0)?;
        dense[dim] = dense_start[dim] + start[dim] - local_start[dim];
    }
    Some([start, part, dense])
}

/// The part of [`copy_chunk_region_to_dense`] in one block.
///
/// # Safety
/// As for [`SharedBytes::row`]: nobody else may use the bytes of these items in `out`.
#[allow(clippy::too_many_arguments)]
unsafe fn copy_block_to_dense(
    meta: &B2ndMeta,
    layout: &B2ndLayout,
    (nblock, data): (usize, &[u8]),
    local_start: &[usize],
    extents: &[usize],
    out: &SharedBytes<'_>,
    dst_start: &[usize],
    dst_strides: &[usize],
) -> Result<(), Error> {
    let ndim = extents.len();
    let part = part_in_block(meta, layout, nblock, local_start, extents, dst_start);
    // Nothing of the slice if the mask was not used.
    let Some([start, part, dst]) = part else {
        return Ok(());
    };
    let block_at = nblock * layout.block_nitems * layout.typesize;
    for_each_block_box(
        meta,
        layout,
        &start[..ndim],
        &part[..ndim],
        &dst[..ndim],
        dst_strides,
        |src, block_strides, dst, extents| {
            let src = Strided {
                data,
                start: src - block_at,
                strides: block_strides,
            };
            let dst = Strided {
                data: out,
                start: dst,
                strides: dst_strides,
            };
            // SAFETY: the caller promises it.
            unsafe { copy_box_to_shared(src, dst, extents, layout.typesize) }
        },
    )
}

/// Copy the region at `src_start` in a dense buffer to the chunk-local item
/// region `local_start..local_start + extents`, with up to `nthreads` threads.
#[allow(clippy::too_many_arguments)]
fn copy_dense_region_to_chunk(
    meta: &B2ndMeta,
    layout: &B2ndLayout,
    data: &[u8],
    src_start: &[usize],
    src_strides: &[usize],
    chunk: &mut [u8],
    local_start: &[usize],
    extents: &[usize],
    nthreads: i16,
) -> Result<(), Error> {
    // `part` starts at byte `part_at` of the chunk.
    let copy = |part: &mut [u8], part_at, local_start: &_, extents: &_, src_start: &_| {
        for_each_block_box(
            meta,
            layout,
            local_start,
            extents,
            src_start,
            src_strides,
            |dst, block_strides, src, extents| {
                let src = Strided {
                    data,
                    start: src,
                    strides: src_strides,
                };
                let dst = Strided {
                    data: &mut *part,
                    start: dst - part_at,
                    strides: block_strides,
                };
                copy_box(src, dst, extents, layout.typesize)
            },
        )
    };

    let ndim = extents.len();
    let block_nbytes = layout.block_nitems * layout.typesize;
    let nbytes = extents.iter().product::<usize>() * layout.typesize;
    let is_in_chunk = (local_start.iter().zip(extents).zip(&layout.extchunkshape))
        .all(|((start, len), &chunk)| start + len <= chunk as usize);
    // Bad arguments get their error from the path for one thread.
    let pool = match nbytes >= MIN_THREADED_COPY && is_in_chunk && ndim <= B2ND_MAX_DIM {
        true => compress::thread_pool_for_jobs(nthreads, chunk.len() / block_nbytes),
        false => None,
    };
    let Some((pool, _)) = pool else {
        return copy(chunk, 0, local_start, extents, src_start);
    };
    // The other threads would wait for one to do this, before they can compress the chunk.
    pool.install(|| {
        chunk
            .par_chunks_mut(block_nbytes)
            .with_min_len((MIN_THREADED_COPY / 4).div_ceil(block_nbytes))
            .enumerate()
            .try_for_each(|(nblock, block)| {
                let part = part_in_block(meta, layout, nblock, local_start, extents, src_start);
                let Some([start, part, src]) = part else {
                    return Ok(());
                };
                let block_at = nblock * block_nbytes;
                copy(block, block_at, &start[..ndim], &part[..ndim], &src[..ndim])
            })
    })
}

/// Visit the chunk-local item region `local_start..local_start + extents` block by block.
/// The region starts at `dense_start` in a dense buffer. `visit` gets the byte offset in
/// the chunk of the first item in the block, the strides in the block, the byte offset
/// of the item in the dense buffer, and the extents of the part in the block.
fn for_each_block_box(
    meta: &B2ndMeta,
    layout: &B2ndLayout,
    local_start: &[usize],
    extents: &[usize],
    dense_start: &[usize],
    dense_strides: &[usize],
    mut visit: impl FnMut(usize, &[usize], usize, &[usize]) -> Result<(), Error>,
) -> Result<(), Error> {
    let ndim = extents.len();
    if ndim > B2ND_MAX_DIM {
        return Err(Error::Invalid("Invalid B2ND ndim"));
    }
    if extents.contains(&0) {
        return Ok(());
    }
    let mut block_strides = [0usize; B2ND_MAX_DIM];
    let mut stride = layout.typesize;
    for (out, &dim) in block_strides[..ndim].iter_mut().zip(&meta.blockshape).rev() {
        *out = stride;
        stride *= dim as usize;
    }
    let block_nbytes = stride;
    let mut first_block = [0usize; B2ND_MAX_DIM];
    let mut block_counts = [0usize; B2ND_MAX_DIM];
    for dim in 0..ndim {
        let stop = local_start[dim].checked_add(extents[dim]);
        let stop = stop.filter(|&stop| stop <= layout.extchunkshape[dim] as usize);
        let stop = stop.ok_or(Error::OutOfRange("B2ND chunk index out of range"))?;
        let block = meta.blockshape[dim] as usize;
        first_block[dim] = local_start[dim] / block;
        block_counts[dim] = (stop - 1) / block + 1 - first_block[dim];
    }

    let mut idx = [0usize; B2ND_MAX_DIM];
    let mut dense_offsets = [0usize; B2ND_MAX_DIM];
    let mut box_extents = [0usize; B2ND_MAX_DIM];
    loop {
        // The whole chunk fits in memory, so offsets inside it do not overflow.
        let mut nblock = 0;
        let mut inblock = 0;
        for dim in 0..ndim {
            let block = meta.blockshape[dim] as usize;
            let nth = first_block[dim] + idx[dim];
            nblock = nblock * layout.blocks_in_chunk[dim] + nth;
            let start = local_start[dim].max(nth * block);
            let stop = (local_start[dim] + extents[dim]).min((nth + 1) * block);
            inblock += (start - nth * block) * block_strides[dim];
            dense_offsets[dim] = start - local_start[dim];
            box_extents[dim] = stop - start;
        }
        let dense = dense_offset(dense_start, &dense_offsets[..ndim], dense_strides)?;
        visit(
            nblock * block_nbytes + inblock,
            &block_strides[..ndim],
            dense,
            &box_extents[..ndim],
        )?;
        let Some(dim) = (0..ndim)
            .rev()
            .find(|&dim| idx[dim] + 1 < block_counts[dim])
        else {
            return Ok(());
        };
        idx[dim] += 1;
        idx[dim + 1..].fill(0);
    }
}

fn copy_run(
    src: &[u8],
    src_pos: usize,
    dst: &mut [u8],
    dst_pos: usize,
    len: usize,
) -> Result<(), Error> {
    let src_run = src_pos
        .checked_add(len)
        .and_then(|end| src.get(src_pos..end))
        .ok_or(Error::Invalid("B2ND source too small"))?;
    let dst_run = dst_pos
        .checked_add(len)
        .and_then(|end| dst.get_mut(dst_pos..end))
        .ok_or(Error::TooSmall("B2ND destination too small"))?;
    dst_run.copy_from_slice(src_run);
    Ok(())
}

/// Visit the chunk-local item region `local_start..local_start + extents` in
/// runs that are contiguous both in the chunk and in a dense buffer, where the
/// region starts at `dense_start`: along the last axis up to the block border.
/// `visit` gets the byte offsets in the chunk and in the dense buffer, and the
/// length in bytes.
fn for_each_chunk_run(
    meta: &B2ndMeta,
    layout: &B2ndLayout,
    local_start: &[usize],
    extents: &[usize],
    dense_start: &[usize],
    dense_strides: &[usize],
    mut visit: impl FnMut(usize, usize, usize) -> Result<(), Error>,
) -> Result<(), Error> {
    let typesize = layout.typesize;
    let Some(last) = extents.len().checked_sub(1) else {
        return visit(0, 0, typesize);
    };
    for dim in 0..=last {
        let stop = local_start[dim].checked_add(extents[dim]);
        if stop.is_none_or(|stop| stop > layout.extchunkshape[dim] as usize) {
            return Err(Error::OutOfRange("B2ND chunk index out of range"));
        }
    }
    if extents.contains(&0) {
        return Ok(());
    }

    let row_block = meta.blockshape[last] as usize;
    let row_blocks = layout.blocks_in_chunk[last];
    let row_stop = local_start[last] + extents[last];
    let mut idx = vec![0usize; last];
    loop {
        // The whole chunk fits in memory, so offsets inside it do not overflow.
        let mut block_row = 0usize;
        let mut inblock_row = 0usize;
        for dim in 0..last {
            let block = meta.blockshape[dim] as usize;
            let local = local_start[dim] + idx[dim];
            block_row = block_row * layout.blocks_in_chunk[dim] + local / block;
            inblock_row = inblock_row * block + local % block;
        }
        block_row *= row_blocks;
        inblock_row *= row_block;
        let mut dense = dense_offset(&dense_start[..last], &idx, &dense_strides[..last])?
            .checked_add(dense_start[last] * typesize)
            .ok_or(Error::Invalid("B2ND dense offset overflow"))?;

        let mut local = local_start[last];
        while local < row_stop {
            let inblock = local % row_block;
            let run = (row_block - inblock).min(row_stop - local);
            let block_index = block_row + local / row_block;
            let item = block_index * layout.block_nitems + inblock_row + inblock;
            visit(item * typesize, dense, run * typesize)?;
            dense += run * typesize;
            local += run;
        }

        // Advance to the next row in C order.
        let Some(dim) = (0..last).rev().find(|&dim| idx[dim] + 1 < extents[dim]) else {
            return Ok(());
        };
        idx[dim] += 1;
        idx[dim + 1..].fill(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compress::{PostfilterParams, PrefilterParams};
    use crate::constants::{
        BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED, BLOSC2_MAX_FILTERS, BLOSC2_SPECIAL_NAN,
        BLOSC2_SPECIAL_UNINIT, BLOSC2_SPECIAL_VALUE, BLOSC2_SPECIAL_ZERO,
        BLOSC2_USER_DEFINED_CODECS_START, BLOSC2_USER_DEFINED_FILTERS_START,
        BLOSC2_VERSION_FORMAT_STABLE, BLOSC_BLOSCLZ, BLOSC_BLOSCLZ_VERSION_FORMAT, BLOSC_DELTA,
        BLOSC_DOBITSHUFFLE, BLOSC_DOSHUFFLE, BLOSC_EXTENDED_HEADER_LENGTH, BLOSC_LZ4,
        BLOSC_NEVER_SPLIT, BLOSC_NOFILTER, BLOSC_SHUFFLE, BLOSC_ZSTD,
    };
    use crate::{codecs, filters};
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    static ORTHOGONAL_POSTFILTER_CALLS: AtomicUsize = AtomicUsize::new(0);
    static CONTEXT_B2ND_FILTER_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    static CONTEXT_FORWARD_B2ND_BLOCK0: AtomicUsize = AtomicUsize::new(0);
    static CONTEXT_BACKWARD_B2ND_BLOCK0: AtomicUsize = AtomicUsize::new(0);
    static CONTEXT_B2ND_CODEC_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    static CONTEXT_COMPRESS_B2ND_BLOCK0: AtomicUsize = AtomicUsize::new(0);
    static CONTEXT_DECOMPRESS_B2ND_BLOCK0: AtomicUsize = AtomicUsize::new(0);
    static FAIL_PREFILTER_NCHUNK: AtomicI64 = AtomicI64::new(-1);

    fn count_orthogonal_postfilter(params: &mut PostfilterParams<'_>) -> i32 {
        ORTHOGONAL_POSTFILTER_CALLS.fetch_add(1, Ordering::SeqCst);
        params.output.copy_from_slice(params.input);
        0
    }

    fn fail_on_selected_chunk_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        if params.nchunk == FAIL_PREFILTER_NCHUNK.load(Ordering::SeqCst) {
            return 1;
        }
        params.output.copy_from_slice(params.input);
        0
    }

    fn always_fail_prefilter(_params: &mut PrefilterParams<'_>) -> i32 {
        1
    }

    fn add_one_postfilter(params: &mut PostfilterParams<'_>) -> i32 {
        for (out, input) in params.output.iter_mut().zip(params.input.iter()) {
            *out = input.wrapping_add(1);
        }
        0
    }

    fn xor_b2nd_plugin_filter(
        meta: u8,
        _typesize: usize,
        _block_offset: usize,
        src: &[u8],
        dest: &mut [u8],
    ) {
        for (out, byte) in dest.iter_mut().zip(src) {
            *out = *byte ^ meta;
        }
    }

    fn record_b2nd_context_filter(
        ctx: &mut filters::FilterCallbackContext<'_>,
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        if ctx.cparams.is_some() {
            CONTEXT_FORWARD_B2ND_BLOCK0.store(123, Ordering::SeqCst);
        }
        if ctx.dparams.is_some() {
            CONTEXT_BACKWARD_B2ND_BLOCK0.store(123, Ordering::SeqCst);
        }
        if let Some(bytes) = ctx.b2nd_metalayer {
            let block0 = B2ndMeta::deserialize(bytes)
                .ok()
                .and_then(|meta| meta.blockshape.first().copied())
                .unwrap_or(-1) as usize;
            if ctx.cparams.is_some() {
                CONTEXT_FORWARD_B2ND_BLOCK0.store(block0, Ordering::SeqCst);
            }
            if ctx.dparams.is_some() {
                CONTEXT_BACKWARD_B2ND_BLOCK0.store(block0, Ordering::SeqCst);
            }
        }
        dest.copy_from_slice(src);
        filters::PluginCallbackStatus::Success as i32
    }

    fn sequence_b2nd_plugin_codec_compress(
        _clevel: u8,
        meta: u8,
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        if src.len() < 2 || dest.len() < 3 {
            return -1;
        }
        dest[0] = src[0];
        dest[1] = src[1].wrapping_sub(src[0]);
        dest[2] = meta;
        3
    }

    fn sequence_b2nd_plugin_codec_decompress(meta: u8, src: &[u8], dest: &mut [u8]) -> i32 {
        if src.len() != 3 || src[2] != meta {
            return -1;
        }
        for (idx, byte) in dest.iter_mut().enumerate() {
            *byte = src[0].wrapping_add(src[1].wrapping_mul(idx as u8));
        }
        dest.len() as i32
    }

    fn record_b2nd_context_codec_compress(
        ctx: &mut codecs::CodecCallbackContext<'_>,
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        if let Some(bytes) = ctx.b2nd_metalayer {
            CONTEXT_COMPRESS_B2ND_BLOCK0.store(
                B2ndMeta::deserialize(bytes)
                    .ok()
                    .and_then(|meta| meta.blockshape.first().copied())
                    .unwrap_or(-1) as usize,
                Ordering::SeqCst,
            );
        }
        if src.len() < 2 || dest.len() < 3 {
            return -1;
        }
        dest[0] = src[0];
        dest[1] = src[1].wrapping_sub(src[0]);
        dest[2] = ctx.meta;
        3
    }

    fn record_b2nd_context_codec_decompress(
        ctx: &mut codecs::CodecCallbackContext<'_>,
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        if let Some(bytes) = ctx.b2nd_metalayer {
            CONTEXT_DECOMPRESS_B2ND_BLOCK0.store(
                B2ndMeta::deserialize(bytes)
                    .ok()
                    .and_then(|meta| meta.blockshape.first().copied())
                    .unwrap_or(-1) as usize,
                Ordering::SeqCst,
            );
        }
        if src.len() != 3 || src[2] != ctx.meta {
            return -1;
        }
        for (idx, byte) in dest.iter_mut().enumerate() {
            *byte = src[0].wrapping_add(src[1].wrapping_mul(idx as u8));
        }
        dest.len() as i32
    }

    fn assert_b2nd_frame_and_reopen_roundtrip(array: &B2ndArray, expected: &[u8]) {
        let frame = array.to_contiguous_frame().unwrap();
        let restored = B2ndArray::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.to_dense_buffer().unwrap(), expected);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plugin-roundtrip.b2frame");
        array.save(&path).unwrap();
        let reopened = B2ndArray::open(&path).unwrap();
        assert_eq!(reopened.to_dense_buffer().unwrap(), expected);
    }

    fn b2nd_string_shuffle_data(nitems: usize, string_len: usize) -> Vec<u8> {
        let mut data = Vec::with_capacity(nitems * string_len * std::mem::size_of::<u32>());
        for item in 0..nitems {
            for ch in 0..string_len {
                let value = (item * string_len + ch + 1) as u32;
                data.extend_from_slice(&value.to_le_bytes());
            }
        }
        data
    }

    fn b2nd_total_compressed_bytes(array: &B2ndArray) -> usize {
        (0..array.schunk.nchunks())
            .map(|nchunk| array.schunk.chunk_header(nchunk).unwrap().cbytes as usize)
            .sum()
    }

    #[test]
    fn test_copy_buffer2_copies_padded_item_region() {
        let itemsize = 2;
        let src_shape = [3, 4];
        let dst_shape = [4, 5];
        let mut src = vec![0u8; src_shape.iter().product::<i64>() as usize * itemsize];
        for item in 0..src.len() / itemsize {
            src[item * itemsize..item * itemsize + itemsize]
                .copy_from_slice(&(item as u16).to_le_bytes());
        }
        let mut dst = vec![0xff; dst_shape.iter().product::<i64>() as usize * itemsize];

        copy_buffer2(
            &src,
            &src_shape,
            &[1, 1],
            &[3, 4],
            &mut dst,
            &dst_shape,
            &[1, 2],
            itemsize,
        )
        .unwrap();

        for row in 0..2usize {
            for col in 0..3usize {
                let src_item = (row + 1) * 4 + (col + 1);
                let dst_item = (row + 1) * 5 + (col + 2);
                assert_eq!(
                    &dst[dst_item * itemsize..dst_item * itemsize + itemsize],
                    &src[src_item * itemsize..src_item * itemsize + itemsize]
                );
            }
        }
        assert_eq!(&dst[..7 * itemsize], vec![0xff; 14].as_slice());
        assert!(copy_buffer2(
            &src,
            &src_shape,
            &[2, 3],
            &[4, 4],
            &mut dst,
            &dst_shape,
            &[0, 0],
            itemsize,
        )
        .is_err());
    }

    #[test]
    fn test_b2nd_meta_default_dtype_matches_c_context() {
        for typesize in [1usize, 2, 255] {
            let meta = B2ndMeta::with_default_dtype(vec![2], vec![2], vec![1], typesize).unwrap();
            assert_eq!(meta.dtype, format!("|S{typesize}"));
            let restored = B2ndMeta::deserialize(&meta.serialize().unwrap()).unwrap();
            assert_eq!(restored, meta);
        }
        assert!(B2ndMeta::with_default_dtype(vec![2], vec![2], vec![1], 0).is_err());
    }

    #[test]
    fn test_b2nd_format_meta_includes_public_fields() {
        let meta = B2ndMeta::new(
            vec![2, 3],
            vec![2, 3],
            vec![1, 3],
            "<i2",
            DTYPE_NUMPY_FORMAT,
        )
        .unwrap();
        let array = B2ndArray::from_dense_buffer(
            meta,
            &[0u8; 12],
            CParams {
                typesize: 2,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();
        let formatted = array.format_meta();
        assert!(formatted.contains("shape: [2, 3]"));
        assert!(formatted.contains("chunkshape: [2, 3]"));
        assert!(formatted.contains("blockshape: [1, 3]"));
        assert!(formatted.contains("dtype: <i2"));
        assert!(formatted.contains("dtype_format: 0"));
        assert!(formatted.contains("typesize: 2"));
    }

    #[test]
    fn test_b2nd_plugin_registry_roundtrips_frame_and_reopen() {
        const FILTER_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 88;
        const CODEC_ID: u8 = BLOSC2_USER_DEFINED_CODECS_START + 88;

        filters::register_filter(FILTER_ID, xor_b2nd_plugin_filter, xor_b2nd_plugin_filter)
            .unwrap();
        codecs::register_codec(
            CODEC_ID,
            sequence_b2nd_plugin_codec_compress,
            sequence_b2nd_plugin_codec_decompress,
        )
        .unwrap();

        let filter_meta = B2ndMeta::new(
            vec![4, 3],
            vec![2, 3],
            vec![1, 3],
            "<u2",
            DTYPE_NUMPY_FORMAT,
        )
        .unwrap();
        let filter_data: Vec<u8> = (0..12u16).flat_map(u16::to_le_bytes).collect();
        let mut filter_ids = [0; BLOSC2_MAX_FILTERS];
        let mut filter_meta_bytes = [0; BLOSC2_MAX_FILTERS];
        filter_ids[BLOSC2_MAX_FILTERS - 1] = FILTER_ID;
        filter_meta_bytes[BLOSC2_MAX_FILTERS - 1] = 0xa5;
        let filter_array = B2ndArray::from_dense_buffer(
            filter_meta,
            &filter_data,
            CParams {
                compcode: BLOSC_LZ4,
                typesize: 2,
                filters: filter_ids,
                filters_meta: filter_meta_bytes,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();
        assert_eq!(filter_array.schunk.cparams.filters, filter_ids);
        assert_b2nd_frame_and_reopen_roundtrip(&filter_array, &filter_data);

        let codec_meta =
            B2ndMeta::new(vec![24], vec![24], vec![24], "|u1", DTYPE_NUMPY_FORMAT).unwrap();
        let codec_data: Vec<u8> = (0..24u8).collect();
        let codec_array = B2ndArray::from_dense_buffer(
            codec_meta,
            &codec_data,
            CParams {
                compcode: CODEC_ID,
                compcode_meta: 0x2a,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();
        assert_eq!(codec_array.schunk.cparams.compcode, CODEC_ID);
        assert_eq!(codec_array.schunk.cparams.compcode_meta, 0x2a);
        assert_b2nd_frame_and_reopen_roundtrip(&codec_array, &codec_data);
    }

    #[test]
    fn test_b2nd_context_filter_receives_b2nd_metalayer() {
        let _guard = CONTEXT_B2ND_FILTER_LOCK.lock().unwrap();
        const FILTER_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 89;
        filters::register_context_filter(
            FILTER_ID,
            record_b2nd_context_filter,
            record_b2nd_context_filter,
        )
        .unwrap();
        CONTEXT_FORWARD_B2ND_BLOCK0.store(0, Ordering::SeqCst);
        CONTEXT_BACKWARD_B2ND_BLOCK0.store(0, Ordering::SeqCst);

        let meta = B2ndMeta::new(vec![64, 64], vec![64, 64], vec![8, 8], "|u1", 0).unwrap();
        let data: Vec<u8> = (0..=255).cycle().take(4096).collect();
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        filters[BLOSC2_MAX_FILTERS - 1] = FILTER_ID;
        let array = B2ndArray::from_dense_buffer(
            meta,
            &data,
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                filters,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();

        assert_eq!(
            array.schunk.cparams.filters[BLOSC2_MAX_FILTERS - 1],
            FILTER_ID
        );
        assert_eq!(
            array.schunk.chunk_header(0).unwrap().filters[BLOSC2_MAX_FILTERS - 1],
            FILTER_ID
        );
        assert_eq!(CONTEXT_FORWARD_B2ND_BLOCK0.load(Ordering::SeqCst), 8);
        assert_eq!(array.to_dense_buffer().unwrap(), data);
        assert_eq!(CONTEXT_BACKWARD_B2ND_BLOCK0.load(Ordering::SeqCst), 8);
    }

    #[cfg(feature = "plugin-ndcell")]
    #[test]
    fn test_b2nd_reopened_orthogonal_selection_passes_b2nd_metalayer() {
        let meta = B2ndMeta::new(vec![4, 4], vec![2, 2], vec![1, 2], "|u1", 0).unwrap();
        let data: Vec<u8> = (0..16u8).collect();
        let mut filter_pipeline = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        filter_pipeline[BLOSC2_MAX_FILTERS - 1] = crate::constants::BLOSC_FILTER_NDCELL;
        let array = B2ndArray::from_dense_buffer(
            meta,
            &data,
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: filter_pipeline,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orthogonal-context.b2frame");
        array.save(&path).unwrap();
        let reopened = B2ndArray::open(&path).unwrap();

        assert_eq!(
            reopened
                .select_orthogonal(&[vec![1, 3], vec![0, 2]])
                .unwrap(),
            vec![4, 6, 12, 14]
        );
    }

    #[test]
    fn test_b2nd_context_codec_receives_b2nd_metalayer() {
        let _guard = CONTEXT_B2ND_CODEC_LOCK.lock().unwrap();
        const CODEC_ID: u8 = BLOSC2_USER_DEFINED_CODECS_START + 89;
        codecs::register_context_codec(
            CODEC_ID,
            record_b2nd_context_codec_compress,
            record_b2nd_context_codec_decompress,
        )
        .unwrap();
        CONTEXT_COMPRESS_B2ND_BLOCK0.store(0, Ordering::SeqCst);
        CONTEXT_DECOMPRESS_B2ND_BLOCK0.store(0, Ordering::SeqCst);

        let meta = B2ndMeta::new(vec![4096], vec![4096], vec![64], "|u1", 0).unwrap();
        let data: Vec<u8> = (0..=255).cycle().take(4096).collect();
        let array = B2ndArray::from_dense_buffer(
            meta,
            &data,
            CParams {
                compcode: CODEC_ID,
                compcode_meta: 7,
                clevel: 5,
                typesize: 1,
                filters: [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();

        assert_eq!(CONTEXT_COMPRESS_B2ND_BLOCK0.load(Ordering::SeqCst), 64);
        assert_eq!(array.to_dense_buffer().unwrap(), data);
        assert_eq!(CONTEXT_DECOMPRESS_B2ND_BLOCK0.load(Ordering::SeqCst), 64);
    }
    use crate::schunk::Schunk;

    #[test]
    fn test_b2nd_meta_matches_c_layout() {
        let meta = B2ndMeta::new(
            vec![10, 20],
            vec![4, 5],
            vec![2, 5],
            "<i4",
            DTYPE_NUMPY_FORMAT,
        )
        .unwrap();
        let encoded = meta.serialize().unwrap();
        assert_eq!(encoded[0], 0x97);
        assert_eq!(encoded[1], B2ND_METALAYER_VERSION);
        assert_eq!(encoded[2], 2);
        assert_eq!(b2nd_serialize_meta(&meta).unwrap(), encoded);
        let mut encoded_dest = vec![0u8; encoded.len()];
        assert_eq!(
            b2nd_serialize_meta_c(&meta, &mut encoded_dest),
            encoded.len() as i32
        );
        assert_eq!(encoded_dest, encoded);
        assert_eq!(
            b2nd_serialize_meta_c(&meta, &mut encoded_dest[..encoded.len() - 1]),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        let negative_dtype_format_meta = B2ndMeta {
            shape: vec![10, 20],
            chunkshape: vec![4, 5],
            blockshape: vec![2, 5],
            dtype: "<i4".to_string(),
            dtype_format: -1,
        };
        assert_eq!(
            b2nd_serialize_meta_c(&negative_dtype_format_meta, &mut encoded_dest),
            BLOSC2_ERROR_FAILURE
        );

        let decoded = B2ndMeta::deserialize(&encoded).unwrap();
        assert_eq!(decoded, meta);
        assert_eq!(b2nd_deserialize_meta(&encoded).unwrap(), meta);
        assert_eq!(
            b2nd_deserialize_meta_c(&encoded),
            (encoded.len() as i32, Some(meta.clone()))
        );
        let mut c_lenient_encoded = encoded.clone();
        c_lenient_encoded[0] = 0x91;
        c_lenient_encoded[1] = 127;
        assert_eq!(
            B2ndMeta::deserialize(&c_lenient_encoded).err(),
            Some(Error::Frame("B2ND metadata"))
        );
        assert_eq!(
            b2nd_deserialize_meta_c(&c_lenient_encoded),
            (c_lenient_encoded.len() as i32, Some(meta.clone()))
        );
        let mut invalid_ndim_encoded = encoded.clone();
        invalid_ndim_encoded[2] = (B2ND_MAX_DIM + 1) as u8;
        assert_eq!(
            b2nd_deserialize_meta_c(&invalid_ndim_encoded),
            (BLOSC2_ERROR_FAILURE, None)
        );
        let dtype_start = 3 + 1 + 2 * 9 + 1 + 2 * 5 + 1 + 2 * 5;
        let legacy_without_dtype = encoded[..dtype_start].to_vec();
        assert_eq!(
            B2ndMeta::deserialize(&legacy_without_dtype).err(),
            Some(Error::Frame("truncated B2ND metadata"))
        );
        let c_legacy_meta = B2ndMeta {
            shape: vec![10, 20],
            chunkshape: vec![4, 5],
            blockshape: vec![2, 5],
            dtype: String::new(),
            dtype_format: DTYPE_NUMPY_FORMAT,
        };
        assert_eq!(
            b2nd_deserialize_meta_c(&legacy_without_dtype),
            (legacy_without_dtype.len() as i32, Some(c_legacy_meta))
        );
        let mut c_raw_meta_encoded = encoded.clone();
        c_raw_meta_encoded[3 + 1 + 2 * 9] = 0x92;
        let chunk_start = 3 + 1 + 2 * 9 + 1;
        c_raw_meta_encoded[chunk_start] = 0xd2;
        c_raw_meta_encoded[chunk_start + 1..chunk_start + 5]
            .copy_from_slice(&(-4i32).to_be_bytes());
        let dtype_format_pos = dtype_start;
        c_raw_meta_encoded[dtype_format_pos] = 0xff;
        let dtype_payload_pos = dtype_format_pos + 1 + 1 + 4;
        c_raw_meta_encoded[dtype_payload_pos] = 0xff;
        assert!(B2ndMeta::deserialize(&c_raw_meta_encoded).is_err());
        let (raw_rc, raw_meta) = b2nd_deserialize_meta_c(&c_raw_meta_encoded);
        assert_eq!(raw_rc, c_raw_meta_encoded.len() as i32);
        let raw_meta = raw_meta.unwrap();
        assert_eq!(raw_meta.shape, vec![10, 20]);
        assert_eq!(raw_meta.chunkshape, vec![-4, 5]);
        assert_eq!(raw_meta.dtype_format, -1);
        assert!(raw_meta.dtype.starts_with('\u{fffd}'));
        let mut invalid_encoded = encoded.clone();
        invalid_encoded.push(0xff);
        assert_eq!(
            b2nd_deserialize_meta_c(&invalid_encoded),
            (encoded.len() as i32, Some(meta.clone()))
        );

        let default_dtype_encoded = b2nd_serialize_meta_parts(
            vec![10, 20],
            vec![4, 5],
            vec![2, 5],
            None,
            DTYPE_NUMPY_FORMAT,
        )
        .unwrap();
        assert_eq!(
            B2ndMeta::deserialize(&default_dtype_encoded).unwrap().dtype,
            "|u1"
        );
        let mut default_dtype_dest = vec![0u8; default_dtype_encoded.len()];
        assert_eq!(
            b2nd_serialize_meta_parts_c(
                vec![10, 20],
                vec![4, 5],
                vec![2, 5],
                None,
                DTYPE_NUMPY_FORMAT,
                &mut default_dtype_dest,
            ),
            default_dtype_encoded.len() as i32
        );
        assert_eq!(default_dtype_dest, default_dtype_encoded);
        let mut raw_dest = vec![0u8; 64];
        let raw_len = b2nd_serialize_meta_parts_c(
            vec![10],
            vec![-4],
            vec![0],
            Some("<i4"),
            DTYPE_NUMPY_FORMAT,
            &mut raw_dest,
        );
        assert!(raw_len > 0);
        let raw_meta = b2nd_deserialize_meta_c(&raw_dest[..raw_len as usize])
            .1
            .unwrap();
        assert_eq!(raw_meta.shape, vec![10]);
        assert_eq!(raw_meta.chunkshape, vec![-4]);
        assert_eq!(raw_meta.blockshape, vec![0]);
        assert_eq!(raw_meta.dtype, "<i4");
        let mut extra_dims_dest = vec![0u8; 128];
        let extra_dims_len = b2nd_serialize_meta_parts_c(
            vec![10],
            vec![4, 99],
            vec![2, 88],
            Some("<i4"),
            DTYPE_NUMPY_FORMAT,
            &mut extra_dims_dest,
        );
        assert!(extra_dims_len > 0);
        let extra_dims_meta = b2nd_deserialize_meta_c(&extra_dims_dest[..extra_dims_len as usize])
            .1
            .unwrap();
        assert_eq!(extra_dims_meta.shape, vec![10]);
        assert_eq!(extra_dims_meta.chunkshape, vec![4]);
        assert_eq!(extra_dims_meta.blockshape, vec![2]);
        assert_eq!(
            b2nd_serialize_meta_parts_c(
                vec![10, 20],
                vec![4, 5],
                vec![2, 5],
                Some("<i4"),
                -1,
                &mut default_dtype_dest,
            ),
            BLOSC2_ERROR_FAILURE
        );
        assert_eq!(
            B2ndMeta::with_default_dtype(vec![10, 20], vec![4, 5], vec![2, 5], 2)
                .unwrap()
                .dtype,
            "|S2"
        );
    }

    #[test]
    fn test_b2nd_meta_ignores_trailing_bytes_like_c() {
        let meta = B2ndMeta::new(vec![2], vec![2], vec![1], "|u1", 0).unwrap();
        let mut encoded = meta.serialize().unwrap();
        encoded.push(0xff);
        assert_eq!(B2ndMeta::deserialize(&encoded).unwrap(), meta);
        encoded.truncate(encoded.len() - 2);
        assert_eq!(
            B2ndMeta::deserialize(&encoded).err(),
            Some(Error::Frame("B2ND metadata length"))
        );
    }

    #[test]
    fn test_b2nd_meta_allows_scalar_empty_dtype_and_16d() {
        let scalar =
            B2ndMeta::new(Vec::new(), Vec::new(), Vec::new(), "", DTYPE_NUMPY_FORMAT).unwrap();
        let encoded = scalar.serialize().unwrap();
        assert_eq!(encoded[3], 0x90);
        assert_eq!(B2ndMeta::deserialize(&encoded).unwrap(), scalar);

        let meta16 = B2ndMeta::new(vec![1; 16], vec![1; 16], vec![1; 16], "", 0).unwrap();
        let encoded = meta16.serialize().unwrap();
        assert_eq!(encoded[3], 0xa0);
        assert_eq!(B2ndMeta::deserialize(&encoded).unwrap(), meta16);
    }

    #[test]
    fn test_b2nd_array_frame_roundtrip() {
        let meta = B2ndMeta::new(vec![5, 7], vec![3, 4], vec![3, 2], "<u2", 0).unwrap();
        let mut data: Vec<u8> = (0..35u16).flat_map(u16::to_le_bytes).collect();
        let expected = data.clone();
        data.extend_from_slice(b"trailing bytes ignored");
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let array =
            B2ndArray::from_dense_buffer(meta.clone(), &data, cparams, DParams::default()).unwrap();
        assert_eq!(
            array.schunk.metalayer(B2ND_METALAYER_NAME).unwrap(),
            meta.serialize().unwrap()
        );
        assert_eq!(array.to_dense_buffer().unwrap(), expected);

        let frame = array.to_contiguous_frame().unwrap();
        let restored = B2ndArray::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.meta, meta);
        assert_eq!(restored.to_dense_buffer().unwrap(), expected);
    }

    #[test]
    fn test_b2nd_string_shuffle_uses_filters_meta_character_size() {
        let string_len = 10usize;
        let charsize = std::mem::size_of::<u32>();
        let typesize = string_len * charsize;
        let cases: &[(Vec<i64>, Vec<i32>, Vec<i32>)] = &[
            (vec![40, 40], vec![20, 20], vec![10, 10]),
            (vec![40, 55, 23], vec![31, 5, 22], vec![4, 4, 4]),
            (vec![40, 0, 12], vec![31, 0, 12], vec![10, 0, 12]),
            (
                vec![50, 60, 31, 12],
                vec![25, 20, 20, 10],
                vec![5, 5, 5, 10],
            ),
            (
                vec![1, 1, 1024, 1, 1],
                vec![1, 1, 500, 1, 1],
                vec![1, 1, 200, 1, 1],
            ),
            (
                vec![5, 1, 50, 3, 1, 2],
                vec![5, 1, 50, 2, 1, 2],
                vec![2, 1, 20, 2, 1, 2],
            ),
            (
                vec![2, 3, 1, 1, 1, 1, 8, 1, 2, 2, 1, 1, 1, 1, 1, 2],
                vec![1, 2, 1, 1, 1, 2, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1],
                vec![1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
            ),
        ];

        for (shape, chunkshape, blockshape) in cases {
            let meta = B2ndMeta::new(
                shape.clone(),
                chunkshape.clone(),
                blockshape.clone(),
                format!("|S{typesize}"),
                DTYPE_NUMPY_FORMAT,
            )
            .unwrap();
            let nitems = meta.nitems().unwrap();
            let data = b2nd_string_shuffle_data(nitems, string_len);

            let mut charwise_cparams = CParams {
                compcode: BLOSC_BLOSCLZ,
                clevel: 5,
                typesize: typesize as i32,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                nthreads: 2,
                ..Default::default()
            };
            charwise_cparams.filters_meta[BLOSC2_MAX_FILTERS - 1] = charsize as u8;
            let charwise = B2ndArray::from_dense_buffer(
                meta.clone(),
                &data,
                charwise_cparams,
                DParams::default(),
            )
            .unwrap();
            assert_eq!(charwise.to_dense_buffer().unwrap(), data);
            assert_eq!(
                charwise.schunk.cparams.filters_meta[BLOSC2_MAX_FILTERS - 1],
                charsize as u8
            );
            let restored =
                B2ndArray::from_contiguous_frame(&charwise.to_contiguous_frame().unwrap()).unwrap();
            assert_eq!(restored.to_dense_buffer().unwrap(), data);
            assert_eq!(
                restored.schunk.cparams.filters_meta[BLOSC2_MAX_FILTERS - 1],
                charsize as u8
            );

            let stringwise = B2ndArray::from_dense_buffer(
                meta,
                &data,
                CParams {
                    compcode: BLOSC_BLOSCLZ,
                    clevel: 5,
                    typesize: typesize as i32,
                    splitmode: BLOSC_NEVER_SPLIT,
                    filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                    nthreads: 2,
                    ..Default::default()
                },
                DParams::default(),
            )
            .unwrap();
            assert_eq!(stringwise.to_dense_buffer().unwrap(), data);
            assert!(
                b2nd_total_compressed_bytes(&charwise) <= b2nd_total_compressed_bytes(&stringwise)
            );
        }
    }

    #[test]
    fn test_b2nd_open_offset_reads_embedded_frame() {
        let meta = B2ndMeta::new(vec![3, 4], vec![2, 3], vec![1, 3], "<u2", 0).unwrap();
        let data: Vec<u8> = (0..12u16).flat_map(u16::to_le_bytes).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let array =
            B2ndArray::from_dense_buffer(meta.clone(), &data, cparams, DParams::default()).unwrap();

        let prefix = b"application-prefix";
        let mut file_data = prefix.to_vec();
        file_data.extend_from_slice(&array.to_contiguous_frame().unwrap());
        file_data.extend_from_slice(b"trailer");

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("embedded-b2nd.b2frame");
        std::fs::write(&path, file_data).unwrap();

        let restored = B2ndArray::open_frame_at(&path, prefix.len() as u64).unwrap();
        let file_url = format!("file:///{}", path.display());
        let restored_from_url = B2ndArray::open_frame_at(&file_url, prefix.len() as u64).unwrap();
        assert_eq!(restored.meta, meta);
        assert_eq!(restored.to_dense_buffer().unwrap(), data);
        assert_eq!(restored_from_url.meta, meta);
        assert_eq!(restored_from_url.to_dense_buffer().unwrap(), data);
    }

    #[test]
    fn test_b2nd_open_offset_mutations_persist_and_preserve_following_frame() {
        let meta = B2ndMeta::new(vec![2, 3], vec![2, 3], vec![1, 3], "<u2", 0).unwrap();
        let first_data: Vec<u8> = (0..6u16).flat_map(u16::to_le_bytes).collect();
        let second_data: Vec<u8> = (10..16u16).flat_map(u16::to_le_bytes).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let first = B2ndArray::from_dense_buffer(
            meta.clone(),
            &first_data,
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        let second =
            B2ndArray::from_dense_buffer(meta.clone(), &second_data, cparams, DParams::default())
                .unwrap();

        let prefix = b"application-prefix";
        let first_offset = prefix.len() as u64;
        let mut file_data = prefix.to_vec();
        file_data.extend_from_slice(&first.to_contiguous_frame().unwrap());
        file_data.extend_from_slice(&second.to_contiguous_frame().unwrap());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("embedded-b2nd-mutation.b2frame");
        std::fs::write(&path, file_data).unwrap();

        let mut opened = B2ndArray::open_frame_at(&path, first_offset).unwrap();
        opened
            .set_slice(&[0, 0], &[1, 1], &99u16.to_le_bytes())
            .unwrap();

        let persisted = std::fs::read(&path).unwrap();
        assert_eq!(&persisted[..prefix.len()], prefix);
        let restored = B2ndArray::open_frame_at(&path, first_offset).unwrap();
        let mut expected = first_data.clone();
        expected[..2].copy_from_slice(&99u16.to_le_bytes());
        assert_eq!(restored.to_dense_buffer().unwrap(), expected);

        let second_offset = first_offset + restored.schunk.frame_len().unwrap() as u64;
        assert_eq!(
            B2ndArray::open_frame_at(&path, second_offset)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            second_data
        );
    }

    #[test]
    fn test_b2nd_sparse_nonzero_offset_mutations_persist_and_preserve_index_bytes() {
        let meta = B2ndMeta::new(vec![2, 3], vec![2, 3], vec![1, 3], "<u2", 0).unwrap();
        let data: Vec<u8> = (0..6u16).flat_map(u16::to_le_bytes).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let array =
            B2ndArray::from_dense_buffer(meta.clone(), &data, cparams, DParams::default()).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("embedded-sparse-b2nd.b2frame");
        array.save_sframe(&path).unwrap();

        let index_path = path.join("chunks.b2frame");
        let prefix = b"b2nd-sparse-prefix";
        let suffix = b"b2nd-sparse-suffix";
        let original_index = std::fs::read(&index_path).unwrap();
        let mut embedded_index = prefix.to_vec();
        embedded_index.extend_from_slice(&original_index);
        embedded_index.extend_from_slice(suffix);
        std::fs::write(&index_path, embedded_index).unwrap();

        let offset = prefix.len() as u64;
        let mut opened = B2ndArray::open_frame_at(&path, offset).unwrap();
        opened
            .set_slice(&[0, 0], &[1, 1], &99u16.to_le_bytes())
            .unwrap();

        let persisted_index = std::fs::read(&index_path).unwrap();
        assert_eq!(&persisted_index[..prefix.len()], prefix);
        assert!(persisted_index.ends_with(suffix));
        let restored = B2ndArray::open_frame_at(&path, offset).unwrap();
        let mut expected = data.clone();
        expected[..2].copy_from_slice(&99u16.to_le_bytes());
        assert_eq!(restored.meta, meta);
        assert_eq!(restored.to_dense_buffer().unwrap(), expected);
    }

    #[test]
    fn test_b2nd_save_append_returns_openable_offsets() {
        let meta = B2ndMeta::new(vec![2, 3], vec![2, 3], vec![1, 3], "<u2", 0).unwrap();
        let first_data: Vec<u8> = (0..6u16).flat_map(u16::to_le_bytes).collect();
        let second_data: Vec<u8> = (10..16u16).flat_map(u16::to_le_bytes).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let first = B2ndArray::from_dense_buffer(
            meta.clone(),
            &first_data,
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        let second =
            B2ndArray::from_dense_buffer(meta.clone(), &second_data, cparams, DParams::default())
                .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("append-b2nd.b2frame");
        let first_offset = first.save_append(&path).unwrap();
        let second_offset = second.save_append(&path).unwrap();

        assert_eq!(first_offset, 0);
        assert!(second_offset > first_offset);
        assert_eq!(
            B2ndArray::open_frame_at(&path, first_offset)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            first_data
        );
        assert_eq!(
            B2ndArray::open_frame_at(&path, second_offset)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            second_data
        );
    }

    #[test]
    fn test_b2nd_save_sframe_writes_sparse_directory() {
        let meta = B2ndMeta::new(vec![2, 2], vec![2, 2], vec![1, 2], "<u2", 0).unwrap();
        let data: Vec<u8> = (0..4u16).flat_map(u16::to_le_bytes).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let array =
            B2ndArray::from_dense_buffer(meta.clone(), &data, cparams, DParams::default()).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("array-sframe.b2frame");
        array.save_sframe(&path).unwrap();
        assert!(path.join("chunks.b2frame").is_file());
        let restored = B2ndArray::open(&path).unwrap();
        assert_eq!(restored.meta, meta);
        assert_eq!(restored.to_dense_buffer().unwrap(), data);
    }

    #[test]
    fn test_b2nd_save_preserves_opened_storage_kind() {
        let meta = B2ndMeta::new(vec![2, 2], vec![2, 2], vec![1, 2], "<u2", 0).unwrap();
        let data: Vec<u8> = (0..4u16).flat_map(u16::to_le_bytes).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let array =
            B2ndArray::from_dense_buffer(meta.clone(), &data, cparams.clone(), DParams::default())
                .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let contiguous_path = dir.path().join("array.b2frame");
        array.save(&contiguous_path).unwrap();
        assert!(contiguous_path.is_dir());
        assert_eq!(array.save(&contiguous_path), Err(DESTINATION_EXISTS));
        assert_eq!(
            B2ndArray::open(&contiguous_path)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            data
        );
        let url_path = dir.path().join("array-url.b2frame");
        array
            .save(format!("file:///{}", url_path.display()))
            .unwrap();
        assert!(url_path.is_dir());
        assert_eq!(
            B2ndArray::open(&url_path)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            data
        );

        let from_contiguous_frame =
            B2ndArray::from_contiguous_frame(&array.to_contiguous_frame().unwrap()).unwrap();
        let preserved_contiguous_path = dir.path().join("preserved-contiguous.b2frame");
        from_contiguous_frame
            .save(&preserved_contiguous_path)
            .unwrap();
        assert!(preserved_contiguous_path.is_file());
        assert_eq!(
            B2ndArray::open(&preserved_contiguous_path)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            data
        );

        let sparse_path = dir.path().join("array-sparse.b2frame");
        array.save_sframe(&sparse_path).unwrap();
        assert_eq!(
            B2ndArray::open_frame_at(&sparse_path, 0)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            data
        );
        let sparse = B2ndArray::open(&sparse_path).unwrap();
        let preserved_path = dir.path().join("preserved-sparse.b2frame");
        sparse.save(&preserved_path).unwrap();
        assert!(preserved_path.join("chunks.b2frame").is_file());
        let restored = B2ndArray::open(&preserved_path).unwrap();
        assert_eq!(restored.meta, meta);
        assert_eq!(restored.to_dense_buffer().unwrap(), data);
    }

    // The file system of macOS refuses such names.
    #[cfg(all(unix, not(target_os = "macos")))]
    #[test]
    fn test_b2nd_contiguous_paths_preserve_non_utf8_bytes() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let data: Vec<u8> = (0..16).collect();
        let meta = B2ndMeta::with_default_dtype(vec![16], vec![16], vec![8], 1).unwrap();
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
        array.schunk.set_storage(FrameStorage::Contiguous);

        let dir = tempfile::tempdir().unwrap();
        let path = dir
            .path()
            .join(OsString::from_vec(b"array-\xff.b2frame".to_vec()));
        array.save(&path).unwrap();

        let reopened = B2ndArray::open(&path).unwrap();
        assert_eq!(reopened.to_dense_buffer().unwrap(), data);
        assert!(path.is_file());
        assert!(!dir.path().join("array-\u{fffd}.b2frame").exists());
    }

    #[test]
    fn test_b2nd_rejects_chunks_larger_than_metadata() {
        let meta = B2ndMeta::with_default_dtype(vec![4], vec![4], vec![4], 1).unwrap();
        let data = [1u8, 2, 3, 4];
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
        let smaller_meta = B2ndMeta::with_default_dtype(vec![2], vec![2], vec![2], 1).unwrap();
        let encoded = smaller_meta.serialize().unwrap();
        array
            .schunk
            .update_metalayer(B2ND_METALAYER_NAME, &encoded)
            .unwrap();

        let frame = array.schunk.to_contiguous_frame().unwrap();
        assert!(B2ndArray::from_contiguous_frame(&frame).is_err());
        let reopened = array_of_any_schunk(array.schunk);
        assert_eq!(
            reopened.to_dense_buffer().unwrap_err(),
            Error::Frame("B2ND chunk size does not match metadata")
        );
        assert_eq!(
            reopened
                .orthogonal_selection_to_dense_buffer(&[vec![0, 1]], &[2])
                .unwrap_err(),
            Error::Frame("B2ND chunk size does not match metadata")
        );
    }

    #[test]
    fn test_b2nd_context_storage_urlpath_creates_requested_frame_kind() {
        let meta = B2ndMeta::new(vec![2, 3], vec![2, 3], vec![1, 3], "|u1", 0).unwrap();
        let data = vec![1, 2, 3, 4, 5, 6];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();

        let contiguous_path = dir.path().join("ctx-contiguous.b2frame");
        let (ctx_rc, ctx) = b2nd_create_ctx_with_storage_c(
            meta.clone(),
            cparams.clone(),
            DParams::default(),
            vec![("owner".to_string(), b"ctx-storage".to_vec())],
            B2ndStorage::contiguous_urlpath(format!("file:///{}", contiguous_path.display())),
        );
        assert_eq!(ctx_rc, BLOSC2_ERROR_SUCCESS);
        let ctx = ctx.unwrap();
        let (array_rc, array) = b2nd_from_cbuffer_ctx_c(&ctx, &data, data.len() as i64);
        assert_eq!(array_rc, BLOSC2_ERROR_SUCCESS);
        assert!(contiguous_path.is_file());
        let array = array.unwrap();
        assert_eq!(array.schunk.storage(), FrameStorage::Contiguous);
        assert_eq!(array.schunk.metalayer("owner"), Some(&b"ctx-storage"[..]));
        assert_eq!(array.to_dense_buffer().unwrap(), data);
        assert_eq!(
            B2ndArray::open(&contiguous_path)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            data
        );
        assert_eq!(
            b2nd_from_cbuffer_ctx_c(&ctx, &data, data.len() as i64).0,
            BLOSC2_ERROR_FILE_WRITE
        );

        let sparse_path = dir.path().join("ctx-sparse.b2frame");
        let sparse_ctx = b2nd_create_ctx_with_storage(
            meta,
            cparams,
            DParams::default(),
            Vec::new(),
            B2ndStorage::sparse_urlpath(&sparse_path),
        )
        .unwrap();
        let (sparse_rc, sparse) = b2nd_from_cbuffer_ctx_c(&sparse_ctx, &data, data.len() as i64);
        assert_eq!(sparse_rc, BLOSC2_ERROR_SUCCESS);
        assert!(sparse_path.join("chunks.b2frame").is_file());
        let sparse = sparse.unwrap();
        assert_eq!(sparse.schunk.storage(), FrameStorage::Sparse);
        assert_eq!(sparse.to_dense_buffer().unwrap(), data);
        assert_eq!(
            B2ndArray::open(&sparse_path)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            data
        );
    }

    #[test]
    fn test_b2nd_context_in_memory_storage_controls_later_save_kind() {
        let meta = B2ndMeta::new(vec![2, 2], vec![2, 2], vec![1, 2], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let ctx = b2nd_create_ctx_with_storage(
            meta,
            cparams,
            DParams::default(),
            Vec::new(),
            B2ndStorage::in_memory(true),
        )
        .unwrap();
        let (rc, array) = b2nd_zeros_ctx_c(&ctx);
        assert_eq!(rc, BLOSC2_ERROR_SUCCESS);
        let array = array.unwrap();
        assert_eq!(array.schunk.storage(), FrameStorage::Contiguous);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ctx-in-memory-contiguous.b2frame");
        array.save(&path).unwrap();
        assert!(path.is_file());
    }

    #[test]
    fn test_b2nd_context_default_storage_is_sparse_in_memory() {
        let meta = B2ndMeta::new(vec![2, 2], vec![2, 2], vec![1, 2], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let ctx = b2nd_create_ctx(meta, cparams, DParams::default(), Vec::new()).unwrap();
        assert_eq!(ctx.storage, Some(B2ndStorage::default()));

        let (rc, array) = b2nd_zeros_ctx_c(&ctx);
        assert_eq!(rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(array.unwrap().schunk.storage(), FrameStorage::Sparse);
    }

    #[test]
    fn test_b2nd_context_parts_storage_creates_special_file_backed_arrays() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();

        let zeros_path = dir.path().join("parts-zeros.b2frame");
        let (ctx_rc, ctx) = b2nd_create_ctx_parts_with_storage_c(
            vec![2, 2],
            vec![2, 2],
            vec![1, 2],
            None,
            DTYPE_NUMPY_FORMAT,
            cparams.clone(),
            DParams::default(),
            vec![("source".to_string(), b"parts".to_vec())],
            B2ndStorage::contiguous_urlpath(&zeros_path),
        );
        assert_eq!(ctx_rc, BLOSC2_ERROR_SUCCESS);
        let (zeros_rc, zeros) = b2nd_zeros_ctx_c(&ctx.unwrap());
        assert_eq!(zeros_rc, BLOSC2_ERROR_SUCCESS);
        assert!(zeros_path.is_file());
        let zeros = zeros.unwrap();
        assert_eq!(zeros.schunk.storage(), FrameStorage::Contiguous);
        assert_eq!(zeros.schunk.metalayer("source"), Some(&b"parts"[..]));
        assert_eq!(
            B2ndArray::open(&zeros_path)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            vec![0; 16]
        );

        let full_path = dir.path().join("parts-full-sparse.b2frame");
        let sparse_ctx = b2nd_create_ctx_with_storage(
            B2ndMeta::new(vec![2, 2], vec![2, 2], vec![1, 2], "<u4", 0).unwrap(),
            cparams,
            DParams::default(),
            Vec::new(),
            B2ndStorage::sparse_urlpath(&full_path),
        )
        .unwrap();
        let (full_rc, full) = b2nd_full_ctx_c(&sparse_ctx, &7u32.to_le_bytes(), 4);
        assert_eq!(full_rc, BLOSC2_ERROR_SUCCESS);
        assert!(full_path.join("chunks.b2frame").is_file());
        let expected = [7u32; 4]
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect::<Vec<_>>();
        assert_eq!(full.unwrap().to_dense_buffer().unwrap(), expected);
        assert_eq!(
            B2ndArray::open(&full_path)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            expected
        );
    }

    #[test]
    fn test_b2nd_scalar_empty_shape_and_caterva_fallback() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let scalar_meta = B2ndMeta::new(Vec::new(), Vec::new(), Vec::new(), "<u2", 0).unwrap();
        let scalar = B2ndArray::from_dense_buffer(
            scalar_meta.clone(),
            &[7, 0, 9],
            cparams,
            DParams::default(),
        )
        .unwrap();
        assert_eq!(scalar.to_dense_buffer().unwrap(), vec![7, 0]);
        assert_eq!(scalar.get_slice_nchunks(&[], &[]).unwrap(), vec![0]);

        let mut legacy = scalar.schunk.clone();
        let content = legacy.remove_metalayer(B2ND_METALAYER_NAME).unwrap();
        legacy
            .add_metalayer(CATERVA_METALAYER_NAME, &content)
            .unwrap();
        let restored = B2ndArray::from_schunk(legacy).unwrap();
        assert_eq!(restored.meta, scalar_meta);

        let mut legacy_content = content.clone();
        legacy_content[0] = 0x90 + 5;
        legacy_content.truncate(6);
        assert!(B2ndMeta::deserialize(&legacy_content).is_err());

        let mut legacy_no_dtype = scalar.schunk.clone();
        legacy_no_dtype
            .remove_metalayer(B2ND_METALAYER_NAME)
            .unwrap();
        legacy_no_dtype
            .add_metalayer(CATERVA_METALAYER_NAME, &legacy_content)
            .unwrap();
        let restored_no_dtype = B2ndArray::from_schunk(legacy_no_dtype).unwrap();
        assert_eq!(
            restored_no_dtype.meta,
            B2ndMeta::new(Vec::new(), Vec::new(), Vec::new(), B2ND_DEFAULT_DTYPE, 0).unwrap()
        );

        let mut content_with_trailer = content.clone();
        content_with_trailer.extend_from_slice(b"extra");
        assert_eq!(
            B2ndMeta::deserialize(&content_with_trailer).unwrap(),
            scalar_meta
        );

        let empty_meta = B2ndMeta::new(vec![0, 3], vec![2, 2], vec![1, 1], "", 0).unwrap();
        let empty = B2ndArray::from_dense_buffer(
            empty_meta.clone(),
            &[],
            CParams {
                typesize: 1,
                ..CParams::default()
            },
            DParams::default(),
        )
        .unwrap();
        assert_eq!(empty.schunk.nchunks(), 0);
        assert_eq!(empty.schunk.chunksize, 4);
        assert_eq!(empty.to_dense_buffer().unwrap(), Vec::<u8>::new());
        assert_eq!(
            B2ndArray::from_contiguous_frame(&empty.to_contiguous_frame().unwrap())
                .unwrap()
                .meta,
            empty_meta
        );
        assert_eq!(
            Schunk::from_contiguous_frame(&empty.to_contiguous_frame().unwrap())
                .unwrap()
                .chunksize,
            4
        );
    }

    #[test]
    fn test_b2nd_constructors_accept_fixed_metalayers() {
        let meta = B2ndMeta::new(vec![2, 3], vec![2, 3], vec![1, 3], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let extra = [("author", b"rust".as_slice()), ("revision", &[1, 2][..])];
        let array = B2ndArray::from_cbuffer_with_metalayers(
            meta.clone(),
            &[1, 2, 3, 4, 5, 6],
            cparams.clone(),
            DParams::default(),
            &extra,
        )
        .unwrap();
        assert_eq!(array.schunk.metalayer("author"), Some(&b"rust"[..]));
        assert_eq!(array.schunk.metalayer("revision"), Some(&[1, 2][..]));
        assert_eq!(
            b2nd_from_cbuffer(
                meta.clone(),
                &[1, 2, 3, 4, 5, 6],
                cparams.clone(),
                DParams::default()
            )
            .unwrap()
            .to_dense_buffer()
            .unwrap(),
            vec![1, 2, 3, 4, 5, 6]
        );
        assert!(b2nd_from_cbuffer(
            meta.clone(),
            &[1, 2, 3],
            cparams.clone(),
            DParams::default()
        )
        .is_err());
        assert_eq!(
            b2nd_zeros(meta.clone(), cparams.clone(), DParams::default())
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            vec![0; 6]
        );
        assert_eq!(
            b2nd_empty(meta.clone(), cparams.clone(), DParams::default())
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            vec![0; 6]
        );
        assert_eq!(
            b2nd_uninit(meta.clone(), cparams.clone(), DParams::default())
                .unwrap()
                .shape(),
            &[2, 3]
        );
        assert!(B2ndArray::zeros_with_metalayers(
            meta.clone(),
            cparams.clone(),
            DParams::default(),
            &[("b2nd", b"bad")]
        )
        .is_err());

        let full = B2ndArray::full_with_metalayers(
            meta.clone(),
            &[9],
            cparams.clone(),
            DParams::default(),
            &[("kind", b"repeat")],
        )
        .unwrap();
        assert_eq!(full.schunk.metalayer("kind"), Some(&b"repeat"[..]));
        assert_eq!(full.to_dense_buffer().unwrap(), vec![9; 6]);
        assert_eq!(
            b2nd_full(meta.clone(), &[7], cparams.clone(), DParams::default())
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            vec![7; 6]
        );

        let f32_meta = B2ndMeta::new(vec![2], vec![2], vec![1], "<f4", 0).unwrap();
        let f32_cparams = CParams {
            typesize: 4,
            ..cparams
        };
        assert_eq!(
            b2nd_nans(f32_meta, f32_cparams, DParams::default())
                .unwrap()
                .to_dense_buffer()
                .unwrap()
                .len(),
            8
        );
    }

    #[test]
    fn test_b2nd_copy_preserves_data_and_user_metalayers() {
        let meta = B2ndMeta::new(vec![2, 3], vec![2, 2], vec![1, 2], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array = B2ndArray::from_cbuffer_with_metalayers(
            meta,
            &[1, 2, 3, 4, 5, 6],
            cparams.clone(),
            DParams::default(),
            &[("fixed", b"metadata")],
        )
        .unwrap();
        array
            .schunk
            .add_vlmetalayer("variable", b"payload")
            .unwrap();

        let same_meta_copy = array.copy_array().unwrap();
        assert_eq!(same_meta_copy.meta, array.meta);
        assert_eq!(
            same_meta_copy.to_dense_buffer().unwrap(),
            array.to_dense_buffer().unwrap()
        );
        assert_eq!(
            same_meta_copy.schunk.vlmetalayer("variable"),
            Some(&b"payload"[..])
        );

        let raw_data = array.to_dense_buffer().unwrap();
        let first_chunk_data = array.schunk.decompress_chunk(0).unwrap();
        let replacement = compress::compress_chunk(
            &first_chunk_data,
            &CParams {
                compcode: BLOSC_ZSTD,
                clevel: 7,
                typesize: 1,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();
        array.schunk.update_chunk(0, &replacement).unwrap();
        let raw_copy = array.copy_array().unwrap();
        assert_eq!(raw_copy.schunk.chunk(0).unwrap(), replacement.as_slice());
        assert_eq!(raw_copy.to_dense_buffer().unwrap(), raw_data);
        let same_layout_threaded = array
            .copy_with_meta(
                array.meta.clone(),
                CParams {
                    nthreads: 4,
                    ..array.schunk.cparams.clone()
                },
                DParams::default(),
            )
            .unwrap();
        assert_eq!(
            same_layout_threaded.schunk.chunk(0).unwrap(),
            replacement.as_slice()
        );
        assert_eq!(same_layout_threaded.schunk.cparams.nthreads, 4);
        assert_eq!(same_layout_threaded.to_dense_buffer().unwrap(), raw_data);

        let dtype_only_changed = array
            .copy_with_meta(
                B2ndMeta::new(vec![0, 0], vec![2, 2], vec![1, 2], "|S1", 0).unwrap(),
                cparams.clone(),
                DParams::default(),
            )
            .unwrap();
        assert_eq!(dtype_only_changed.meta.dtype, "|S1");
        assert_eq!(
            dtype_only_changed.schunk.chunk(0).unwrap(),
            replacement.as_slice()
        );
        assert_eq!(dtype_only_changed.to_dense_buffer().unwrap(), raw_data);

        let reopened =
            B2ndArray::from_contiguous_frame(&dtype_only_changed.to_contiguous_frame().unwrap())
                .unwrap();
        assert_eq!(reopened.meta, dtype_only_changed.meta);
        let mut longer = array.meta.clone();
        longer.dtype = "uint8".into();
        let copied = array
            .copy_with_meta(longer.clone(), cparams.clone(), DParams::default())
            .unwrap();
        let encoded = longer.serialize().unwrap();
        assert_eq!(
            copied.schunk.cparams.b2nd_metalayer.as_ref(),
            Some(&encoded)
        );
        assert_eq!(
            copied.schunk.dparams.b2nd_metalayer.as_ref(),
            Some(&encoded)
        );
        let reopened =
            B2ndArray::from_contiguous_frame(&copied.to_contiguous_frame().unwrap()).unwrap();
        assert_eq!(reopened.meta, longer);
        assert_eq!(reopened.to_dense_buffer().unwrap(), raw_data);
        assert_eq!(reopened.schunk.metalayer("fixed"), Some(&b"metadata"[..]));

        let dst_meta = B2ndMeta::new(vec![99, 99], vec![1, 3], vec![1, 1], "|u1", 0).unwrap();
        let copied = array
            .copy_with_meta(dst_meta, cparams.clone(), DParams::default())
            .unwrap();

        assert_eq!(copied.shape(), &[2, 3]);
        assert_eq!(copied.chunkshape(), &[1, 3]);
        assert_eq!(copied.blockshape(), &[1, 1]);
        assert_eq!(copied.to_dense_buffer().unwrap(), vec![1, 2, 3, 4, 5, 6]);
        assert_eq!(copied.schunk.metalayer("fixed"), Some(&b"metadata"[..]));
        assert_eq!(copied.schunk.vlmetalayer("variable"), Some(&b"payload"[..]));

        let mut changed = copied.clone();
        changed.set_slice(&[0, 0], &[1, 1], &[99]).unwrap();
        assert_eq!(changed.to_dense_buffer().unwrap(), vec![99, 2, 3, 4, 5, 6]);
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 2, 3, 4, 5, 6]);

        let postfilter_meta = B2ndMeta::new(vec![4], vec![4], vec![2], "|u1", 0).unwrap();
        let postfilter_source = B2ndArray::from_dense_buffer(
            postfilter_meta.clone(),
            &[1, 2, 3, 4],
            cparams.clone(),
            DParams {
                postfilter: Some(add_one_postfilter),
                ..Default::default()
            },
        )
        .unwrap();
        let materialized_copy = postfilter_source
            .copy_with_meta(postfilter_meta, cparams, DParams::default())
            .unwrap();
        assert_eq!(
            postfilter_source.to_dense_buffer().unwrap(),
            vec![2, 3, 4, 5]
        );
        assert_eq!(
            materialized_copy.to_dense_buffer().unwrap(),
            vec![2, 3, 4, 5]
        );
    }

    #[test]
    fn test_b2nd_concatenate_preserves_first_user_metalayers() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let meta = B2ndMeta::new(vec![2, 2], vec![2, 2], vec![1, 2], "|u1", 0).unwrap();
        let mut first = B2ndArray::from_cbuffer_with_metalayers(
            meta.clone(),
            &[1, 2, 3, 4],
            cparams.clone(),
            DParams::default(),
            &[("origin", b"first")],
        )
        .unwrap();
        first
            .schunk
            .add_vlmetalayer("vlorigin", b"first-vl")
            .unwrap();
        let second =
            B2ndArray::from_dense_buffer(meta, &[5, 6, 7, 8], cparams.clone(), DParams::default())
                .unwrap();

        let axis0 = first.concatenate(&second, 0).unwrap();
        assert_eq!(axis0.shape(), &[4, 2]);
        assert_eq!(
            axis0.to_dense_buffer().unwrap(),
            vec![1, 2, 3, 4, 5, 6, 7, 8]
        );
        assert_eq!(axis0.schunk.metalayer("origin"), Some(&b"first"[..]));
        assert_eq!(axis0.schunk.vlmetalayer("vlorigin"), Some(&b"first-vl"[..]));

        let dst_meta = B2ndMeta::new(vec![0, 0], vec![2, 2], vec![1, 1], "|u1", 0).unwrap();
        let axis1 = first
            .concatenate_with_meta(&second, 1, dst_meta, cparams.clone(), DParams::default())
            .unwrap();
        assert_eq!(axis1.shape(), &[2, 4]);
        assert_eq!(axis1.blockshape(), &[1, 1]);
        assert_eq!(
            axis1.to_dense_buffer().unwrap(),
            vec![1, 2, 5, 6, 3, 4, 7, 8]
        );

        let mut in_place = first.clone();
        in_place.concatenate_in_place(&second, 1).unwrap();
        assert_eq!(in_place.shape(), &[2, 4]);
        assert_eq!(
            in_place.to_dense_buffer().unwrap(),
            first
                .concatenate(&second, 1)
                .unwrap()
                .to_dense_buffer()
                .unwrap()
        );
        assert_eq!(in_place.schunk.metalayer("origin"), Some(&b"first"[..]));
        assert_eq!(
            in_place.schunk.vlmetalayer("vlorigin"),
            Some(&b"first-vl"[..])
        );

        let mismatched_shape = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![3, 2], vec![2, 2], vec![1, 2], "|u1", 0).unwrap(),
            &[0; 6],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        assert_eq!(
            first.concatenate(&mismatched_shape, 1).err(),
            Some(Error::Invalid("B2ND concatenate shape mismatch"))
        );
        let mut failed_in_place = first.clone();
        assert_eq!(
            failed_in_place
                .concatenate_in_place(&mismatched_shape, 1)
                .err(),
            Some(Error::Invalid("B2ND concatenate shape mismatch"))
        );
        assert_eq!(failed_in_place.shape(), first.shape());
        assert_eq!(
            failed_in_place.to_dense_buffer().unwrap(),
            first.to_dense_buffer().unwrap()
        );
        assert_eq!(
            first.concatenate(&mismatched_shape, 2).err(),
            Some(Error::Invalid("B2ND concatenate rank mismatch"))
        );

        let mismatched_rank = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap(),
            &[0; 4],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        assert_eq!(
            first.concatenate(&mismatched_rank, 0).err(),
            Some(Error::Invalid("B2ND concatenate rank mismatch"))
        );

        let mismatched_type = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![2, 2], vec![2, 2], vec![1, 2], "<u2", 0).unwrap(),
            &[0; 8],
            CParams {
                typesize: 2,
                ..cparams.clone()
            },
            DParams::default(),
        )
        .unwrap();
        assert_eq!(
            first.concatenate(&mismatched_type, 0).err(),
            Some(Error::Invalid("B2ND concatenate typesize mismatch"))
        );

        let scalar = B2ndArray::from_dense_buffer(
            B2ndMeta::new(Vec::new(), Vec::new(), Vec::new(), "|u1", 0).unwrap(),
            &[1],
            cparams,
            DParams::default(),
        )
        .unwrap();
        assert_eq!(
            scalar.concatenate(&scalar, 0).err(),
            Some(Error::Invalid(
                "B2ND concatenation does not support scalar arrays"
            ))
        );
    }

    #[test]
    fn test_b2nd_concatenate_preserves_aligned_1d_raw_chunks() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let meta = B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap();
        let first = B2ndArray::from_dense_buffer(
            meta.clone(),
            &[1, 2, 3, 4],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        let mut second =
            B2ndArray::from_dense_buffer(meta, &[5, 6, 7, 8], cparams.clone(), DParams::default())
                .unwrap();
        let first_tail = first.schunk.chunk(1).unwrap().to_vec();
        let replacement = replace_raw_chunk(&mut second, 0, &[5, 6]);

        let combined = first.concatenate(&second, 0).unwrap();
        assert_eq!(
            combined.to_dense_buffer().unwrap(),
            vec![1, 2, 3, 4, 5, 6, 7, 8]
        );
        assert_eq!(combined.schunk.chunk(1).unwrap(), first_tail);
        assert_eq!(combined.schunk.chunk(2).unwrap(), replacement);
        assert_eq!(
            combined.schunk.chunk(3).unwrap(),
            second.schunk.chunk(1).unwrap()
        );

        let meta_2d = B2ndMeta::new(vec![2, 2], vec![2, 2], vec![2, 2], "|u1", 0).unwrap();
        let left = B2ndArray::from_dense_buffer(
            meta_2d.clone(),
            &[1, 2, 3, 4],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        let mut right =
            B2ndArray::from_dense_buffer(meta_2d, &[5, 6, 7, 8], cparams, DParams::default())
                .unwrap();
        let raw_right = replace_raw_chunk(&mut right, 0, &[5, 6, 7, 8]);
        let out = left.concatenate(&right, 0).unwrap();
        assert_eq!(out.shape(), &[4, 2]);
        assert_eq!(out.to_dense_buffer().unwrap(), vec![1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(out.schunk.chunk(1).unwrap(), raw_right);
    }

    #[test]
    fn test_b2nd_special_constructors_and_full() {
        let meta = B2ndMeta::new(vec![3, 5], vec![2, 3], vec![2, 2], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let zeros = B2ndArray::zeros(meta.clone(), cparams.clone(), DParams::default()).unwrap();
        assert_eq!(zeros.schunk.nchunks(), 4);
        assert_eq!(zeros.schunk.chunksize, 8);
        assert_eq!(zeros.to_dense_buffer().unwrap(), vec![0; 15]);
        let zero_header = zeros.schunk.chunk_header(0).unwrap();
        assert_eq!(zero_header.special_type(), BLOSC2_SPECIAL_ZERO);

        let uninit = B2ndArray::empty(meta.clone(), cparams.clone(), DParams::default()).unwrap();
        let empty_header = uninit.schunk.chunk_header(0).unwrap();
        assert_eq!(empty_header.special_type(), BLOSC2_SPECIAL_ZERO);
        assert_eq!(uninit.to_dense_buffer().unwrap(), vec![0; 15]);

        let uninit = B2ndArray::uninit(meta.clone(), cparams.clone(), DParams::default()).unwrap();
        let uninit_header = uninit.schunk.chunk_header(0).unwrap();
        assert_eq!(uninit_header.special_type(), BLOSC2_SPECIAL_UNINIT);
        assert_eq!(uninit.to_dense_buffer().unwrap().len(), 15);

        let full =
            B2ndArray::full(meta.clone(), &[7], cparams.clone(), DParams::default()).unwrap();
        assert_eq!(full.to_dense_buffer().unwrap(), vec![7; 15]);
        let full_header = full.schunk.chunk_header(0).unwrap();
        assert_eq!(full_header.special_type(), BLOSC2_SPECIAL_VALUE);
        assert!(B2ndArray::full(meta, &[7, 8], cparams, DParams::default()).is_err());
    }

    #[test]
    fn test_b2nd_rejects_blocks_above_the_format_limit() {
        let nbytes = BLOSC2_MAXBLOCKSIZE as i32 + 1;
        let meta = B2ndMeta::new(vec![nbytes as i64], vec![nbytes], vec![nbytes], "|u1", 0);
        let meta = meta.unwrap();
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let result = B2ndArray::zeros(meta.clone(), cparams.clone(), DParams::default());
        assert_eq!(result.err(), Some(Error::Invalid("B2ND block too large")));
        let result = b2nd_create_ctx(meta, cparams, DParams::default(), Vec::new());
        assert_eq!(result.err(), Some(Error::Invalid("B2ND block too large")));
    }

    #[test]
    fn test_b2nd_nans_constructor() {
        let _lock = compress::tests::BLOSC_ENV_LOCK
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let meta = B2ndMeta::new(vec![3], vec![2], vec![1], "<f4", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let nans = B2ndArray::nans(meta.clone(), cparams.clone(), DParams::default()).unwrap();
        let header = nans.schunk.chunk_header(0).unwrap();
        assert_eq!(header.special_type(), BLOSC2_SPECIAL_NAN);
        for item in nans.to_dense_buffer().unwrap().chunks_exact(4) {
            assert!(f32::from_le_bytes(item.try_into().unwrap()).is_nan());
        }

        let bad = B2ndMeta::new(vec![3], vec![2], vec![1], "|u1", 0).unwrap();
        assert_eq!(
            B2ndArray::nans(
                bad,
                CParams {
                    typesize: 1,
                    ..cparams
                },
                DParams::default(),
            )
            .err(),
            Some(Error::Chunk("NaN special only valid for 4 or 8 byte types"))
        );

        let bad = B2ndMeta::new(vec![3], vec![2], vec![1], "|u2", 0).unwrap();
        assert_eq!(
            B2ndArray::nans(
                bad,
                CParams {
                    typesize: 2,
                    ..CParams::default()
                },
                DParams::default(),
            )
            .err(),
            Some(Error::Chunk("NaN special only valid for 4 or 8 byte types"))
        );

        let nans64 = B2ndArray::nans(
            B2ndMeta::new(vec![2], vec![2], vec![1], "<f8", 0).unwrap(),
            CParams {
                typesize: 8,
                ..CParams::default()
            },
            DParams::default(),
        )
        .unwrap();
        for item in nans64.to_dense_buffer().unwrap().chunks_exact(8) {
            assert!(f64::from_le_bytes(item.try_into().unwrap()).is_nan());
        }

        let direct_bad_chunk = compress::blosc2_chunk_nans_with_cparams(
            6,
            &CParams {
                typesize: 2,
                ..CParams::default()
            },
        )
        .unwrap();
        assert_eq!(
            compress::decompress_chunk(&direct_bad_chunk),
            Err("NaN special only valid for 4 or 8 byte types")
        );
    }

    #[test]
    fn test_b2nd_expand_and_squeeze_views() {
        let meta = B2ndMeta::new(
            vec![1, 3, 1, 2],
            vec![1, 3, 1, 2],
            vec![1, 1, 1, 1],
            "|u1",
            0,
        )
        .unwrap();
        let data: Vec<u8> = (0..6u8).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &data, cparams.clone(), DParams::default()).unwrap();
        array.schunk.add_vlmetalayer("vkeep", b"variable").unwrap();

        let squeezed = array.squeeze_view().unwrap();
        assert_eq!(squeezed.shape(), &[3, 2]);
        assert_eq!(squeezed.chunkshape(), &[3, 2]);
        assert_eq!(squeezed.blockshape(), &[1, 1]);
        assert_eq!(squeezed.to_dense_buffer().unwrap(), data);
        assert_eq!(squeezed.schunk.vlmetalayer("vkeep"), Some(&b"variable"[..]));

        let expanded = squeezed
            .expand_dims_view(&[true, false, true, false])
            .unwrap();
        assert_eq!(expanded.meta, array.meta);
        assert_eq!(expanded.to_dense_buffer().unwrap(), data);

        let squeezed_one = expanded
            .squeeze_index_view(&[true, false, false, false])
            .unwrap();
        assert_eq!(squeezed_one.shape(), &[3, 1, 2]);
        assert_eq!(squeezed_one.to_dense_buffer().unwrap(), data);

        assert!(expanded
            .expand_dims_view(&[true, false, false, false])
            .is_err());
        assert!(expanded
            .squeeze_index_view(&[false, true, false, false])
            .is_err());

        let scalar_meta = B2ndMeta::new(Vec::new(), Vec::new(), Vec::new(), "|u1", 0).unwrap();
        let scalar =
            B2ndArray::from_dense_buffer(scalar_meta, &[42], cparams, DParams::default()).unwrap();
        let scalar_expanded = scalar.expand_dims_view(&[true, true]).unwrap();
        assert_eq!(scalar_expanded.shape(), &[1, 1]);
        assert_eq!(scalar_expanded.to_dense_buffer().unwrap(), vec![42]);

        let axes16 = vec![true; B2ND_MAX_DIM];
        assert_eq!(scalar.expand_dims_view(&axes16).unwrap().shape(), &[1; 16]);
        let axes17 = vec![true; B2ND_MAX_DIM + 1];
        assert_eq!(
            scalar.expand_dims_view(&axes17).err(),
            Some(Error::Invalid("Invalid B2ND ndim"))
        );
    }

    #[test]
    fn test_b2nd_expand_and_squeeze_views_share_backing() {
        let meta = B2ndMeta::new(vec![1, 4], vec![1, 2], vec![1, 1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default()).unwrap();
        let mut squeezed = array.squeeze_view().unwrap();
        let mut expanded = squeezed.expand_dims_view(&[true, false]).unwrap();

        array.set_slice(&[0, 0], &[1, 1], &[99]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), vec![99, 2, 3, 4]);
        assert_eq!(squeezed.to_dense_buffer().unwrap(), vec![99, 2, 3, 4]);
        assert_eq!(expanded.to_dense_buffer().unwrap(), vec![99, 2, 3, 4]);

        squeezed.set_slice(&[1], &[2], &[88]).unwrap();
        assert_eq!(
            array.select_orthogonal(&[vec![0], vec![1, 2]]).unwrap(),
            vec![88, 3]
        );
        expanded.set_slice(&[0, 2], &[1, 3], &[77]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), vec![99, 88, 77, 4]);
        assert_eq!(squeezed.to_dense_buffer().unwrap(), vec![99, 88, 77, 4]);
        assert_eq!(expanded.to_dense_buffer().unwrap(), vec![99, 88, 77, 4]);
    }

    #[test]
    fn test_b2nd_view_owned_schunk_metadata_is_independent_and_chunks_are_shared() {
        let meta = B2ndMeta::new(vec![1, 4], vec![1, 2], vec![1, 1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta.clone(), &[1, 2, 3, 4], cparams, DParams::default())
                .unwrap();
        let mut squeezed = array.squeeze_view().unwrap();

        assert_eq!(array.shape(), &[1, 4]);
        assert_eq!(squeezed.shape(), &[4]);
        assert_eq!(
            B2ndMeta::deserialize(array.schunk.metalayer(B2ND_METALAYER_NAME).unwrap()).unwrap(),
            meta
        );
        assert_eq!(
            B2ndMeta::deserialize(squeezed.schunk.metalayer(B2ND_METALAYER_NAME).unwrap())
                .unwrap()
                .shape,
            vec![4]
        );

        array.set_slice(&[0, 0], &[1, 1], &[99]).unwrap();
        squeezed.set_slice(&[1], &[2], &[88]).unwrap();

        assert_eq!(array.to_dense_buffer().unwrap(), vec![99, 88, 3, 4]);
        assert_eq!(squeezed.to_dense_buffer().unwrap(), vec![99, 88, 3, 4]);
        assert_eq!(array.shape(), &[1, 4]);
        assert_eq!(squeezed.shape(), &[4]);
    }

    #[test]
    fn test_b2nd_public_chunk_mutation_syncs_with_shared_views_at_api_boundary() {
        let meta = B2ndMeta::new(vec![1, 4], vec![1, 2], vec![1, 1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array = B2ndArray::from_dense_buffer(
            meta.clone(),
            &[1, 2, 3, 4],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        let mut squeezed = array.squeeze_view().unwrap();
        let replacement =
            B2ndArray::from_dense_buffer(meta, &[9, 8, 7, 6], cparams, DParams::default())
                .unwrap()
                .schunk
                .chunk(0)
                .unwrap();
        array.schunk.update_chunk(0, &replacement).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), vec![9, 8, 3, 4]);
        assert_eq!(squeezed.to_dense_buffer().unwrap(), vec![9, 8, 3, 4]);

        squeezed.set_slice(&[2], &[3], &[44]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), vec![9, 8, 44, 4]);
        assert_eq!(squeezed.to_dense_buffer().unwrap(), vec![9, 8, 44, 4]);
    }

    #[test]
    fn test_b2nd_expand_and_squeeze_views_should_share_backing_like_c() {
        let meta = B2ndMeta::new(vec![1, 4], vec![1, 2], vec![1, 1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default()).unwrap();
        let mut squeezed = array.squeeze_view().unwrap();
        let mut expanded = squeezed.expand_dims_view(&[true, false]).unwrap();

        array.set_slice(&[0, 1], &[1, 2], &[22]).unwrap();
        assert_eq!(squeezed.to_dense_buffer().unwrap(), vec![1, 22, 3, 4]);
        assert_eq!(expanded.to_dense_buffer().unwrap(), vec![1, 22, 3, 4]);

        squeezed.set_slice(&[2], &[3], &[33]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 22, 33, 4]);
        assert_eq!(expanded.to_dense_buffer().unwrap(), vec![1, 22, 33, 4]);

        expanded.set_slice(&[0, 3], &[1, 4], &[44]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 22, 33, 44]);
        assert_eq!(squeezed.to_dense_buffer().unwrap(), vec![1, 22, 33, 44]);
    }

    #[test]
    fn test_b2nd_views_reject_extra_fixed_metalayers_and_padded_singletons() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let meta = B2ndMeta::new(vec![1, 2], vec![1, 2], vec![1, 1], "|u1", 0).unwrap();
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2], cparams.clone(), DParams::default())
                .unwrap();
        array.schunk.add_metalayer("keep", b"fixed").unwrap();
        assert_eq!(
            array.squeeze_view().err(),
            Some(Error::NotAllowed(
                "Cannot create a B2ND view with non-b2nd metalayers"
            ))
        );

        let padded_meta = B2ndMeta::new(vec![1, 2], vec![2, 2], vec![1, 1], "|u1", 0).unwrap();
        let padded =
            B2ndArray::from_dense_buffer(padded_meta, &[1, 2], cparams, DParams::default())
                .unwrap();
        // Dropping a padded dimension changes the item layout of the shared chunks.
        assert_eq!(
            padded.squeeze_index_view(&[true, false]).err(),
            Some(Error::Invalid("B2ND view metadata is not chunk-compatible"))
        );

        let non_leading_padded =
            B2ndMeta::new(vec![2, 1], vec![2, 2], vec![1, 1], "|u1", 0).unwrap();
        let array = B2ndArray::from_dense_buffer(
            non_leading_padded,
            &[11, 22],
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();
        assert!(b2nd_squeeze(&array).is_err());
        assert!(b2nd_squeeze_index(&array, &[false, true]).is_err());
        assert_eq!(b2nd_squeeze_c(&array).0, BLOSC2_ERROR_INVALID_PARAM);
        // Dropping a trailing dimension through expand_dims is the same problem.
        assert!(b2nd_expand_dims(&array, &[false]).is_err());

        // A rechunked copy has no padding in the singleton and can be squeezed.
        let mut meta = array.meta.clone();
        meta.chunkshape = vec![2, 1];
        let column = array
            .slice_with_meta(
                &[0, 0],
                &[2, 1],
                meta,
                array.schunk.cparams.clone(),
                DParams::default(),
            )
            .unwrap();
        let squeezed = column.squeeze_view().unwrap();
        assert_eq!(squeezed.shape(), &[2]);
        assert_eq!(squeezed.to_dense_buffer().unwrap(), vec![11, 22]);
    }

    fn audit_array(shape: &[i64], chunk: &[i32], block: &[i32], cparams: &CParams) -> B2ndArray {
        let typesize = cparams.typesize as usize;
        let meta =
            B2ndMeta::with_default_dtype(shape.to_vec(), chunk.to_vec(), block.to_vec(), typesize)
                .unwrap();
        let data: Vec<u8> = (0..meta.nitems().unwrap() * typesize)
            .map(|idx| (idx / 3 % 251) as u8)
            .collect();
        B2ndArray::from_dense_buffer(meta, &data, cparams.clone(), DParams::default()).unwrap()
    }

    #[test]
    fn test_b2nd_partial_reads_decode_delta_reference_block() {
        for typesize in [1, 4, 8] {
            for nthreads in [1, 4] {
                let cparams = CParams {
                    typesize,
                    nthreads,
                    filters: [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
                    ..Default::default()
                };
                let array = audit_array(&[100, 100], &[50, 50], &[10, 10], &cparams);
                let dense = array.to_dense_buffer().unwrap();
                let ts = typesize as usize;
                let at = |row: usize, col: usize| (row * 100 + col) * ts;
                let mut expected = Vec::new();
                for row in 20..63 {
                    expected.extend_from_slice(&dense[at(row, 27)..at(row, 81)]);
                }
                assert_eq!(array.get_slice(&[20, 27], &[63, 81]).unwrap(), expected);
                assert_eq!(
                    array.select_orthogonal(&[vec![33], vec![44]]).unwrap(),
                    dense[at(33, 44)..at(33, 45)]
                );
            }
        }
    }

    #[test]
    fn test_b2nd_special_arrays_with_typesize_above_255() {
        for typesize in [255usize, 256, 300] {
            let cparams = CParams {
                typesize: typesize as i32,
                ..Default::default()
            };
            let meta = B2ndMeta::with_default_dtype(vec![10], vec![4], vec![2], typesize).unwrap();
            let mut zeros =
                B2ndArray::zeros(meta.clone(), cparams.clone(), DParams::default()).unwrap();
            assert_eq!(zeros.schunk.nchunks(), 3);
            assert_eq!(zeros.to_dense_buffer().unwrap(), vec![0; 10 * typesize]);

            let value: Vec<u8> = (0..typesize).map(|idx| (1 + idx % 250) as u8).collect();
            zeros.set_slice(&[5], &[6], &value).unwrap();
            assert_eq!(zeros.get_slice(&[5], &[6]).unwrap(), value);

            let full =
                B2ndArray::full(meta.clone(), &value, cparams.clone(), DParams::default()).unwrap();
            assert_eq!(full.to_dense_buffer().unwrap(), value.repeat(10));
            assert_eq!(full.get_slice(&[3], &[5]).unwrap(), value.repeat(2));
            let reopened =
                B2ndArray::from_contiguous_frame(&full.to_contiguous_frame().unwrap()).unwrap();
            assert_eq!(reopened.to_dense_buffer().unwrap(), value.repeat(10));

            let data = value.repeat(10);
            let (code, array) =
                b2nd_from_cbuffer_c(meta, &data, data.len() as i64, cparams, DParams::default());
            assert_eq!(code, BLOSC2_ERROR_SUCCESS);
            assert_eq!(array.unwrap().to_dense_buffer().unwrap(), data);
        }
    }

    #[test]
    fn test_b2nd_hostile_chunk_metadata_is_rejected_before_allocating() {
        let array = audit_array(
            &[4],
            &[4],
            &[4],
            &CParams {
                typesize: 1,
                ..Default::default()
            },
        );
        for (shape, chunk, block) in [
            (vec![1i64 << 30, 1], vec![1i32 << 30, 1], vec![1i32; 2]),
            (vec![1i64 << 30], vec![1i32 << 30], vec![1i32]),
        ] {
            let ndim = shape.len();
            let meta = B2ndMeta::new(shape, chunk, block, "|u1", 0).unwrap();
            let mut schunk = array.schunk.clone();
            schunk.remove_metalayer(B2ND_METALAYER_NAME);
            schunk
                .add_metalayer(B2ND_METALAYER_NAME, &meta.serialize().unwrap())
                .unwrap();
            let frame = schunk.to_contiguous_frame().unwrap();
            assert!(B2ndArray::from_contiguous_frame(&frame).is_err());
            let mut hostile = array_of_any_schunk(schunk);
            let (zero, one) = (vec![0i64; ndim], vec![1i64; ndim]);
            assert!(hostile.to_dense_buffer().is_err());
            assert!(hostile.get_slice(&zero, &one).is_err());
            assert!(hostile.get_slice(&zero, &meta.shape).is_err());
            assert!(hostile.select_orthogonal(&vec![vec![0]; ndim]).is_err());
            assert!(hostile.set_slice(&zero, &one, &[1]).is_err());
        }
    }

    #[test]
    fn test_b2nd_destination_typesize_mismatch_is_an_error() {
        let array = audit_array(
            &[6],
            &[4],
            &[2],
            &CParams {
                typesize: 4,
                ..Default::default()
            },
        );
        let cparams = CParams {
            typesize: 2,
            ..Default::default()
        };
        let same = B2ndMeta::with_default_dtype(vec![6], vec![4], vec![2], 2).unwrap();
        let rechunked = B2ndMeta::with_default_dtype(vec![6], vec![3], vec![3], 2).unwrap();
        for meta in [same, rechunked] {
            let dparams = DParams::default();
            assert!(array
                .slice_with_meta(&[0], &[6], meta.clone(), cparams.clone(), dparams.clone())
                .is_err());
            assert!(array
                .copy_with_meta(meta.clone(), cparams.clone(), dparams.clone())
                .is_err());
            assert!(array
                .concatenate_with_meta(&array, 0, meta, cparams.clone(), dparams)
                .is_err());
        }
    }

    #[test]
    fn test_b2nd_resize_across_chunks_zero_fills_stale_tail() {
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let mut array = audit_array(&[10], &[5], &[5], &cparams);
        array.resize(vec![7]).unwrap();
        array.resize(vec![12]).unwrap();
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            vec![0, 0, 0, 1, 1, 1, 2, 0, 0, 0, 0, 0]
        );

        // One axis crosses a chunk border, the other grows inside its chunk.
        let mut array = audit_array(&[6, 4], &[3, 4], &[2, 2], &cparams);
        let old = array.to_dense_buffer().unwrap();
        array.resize(vec![5, 2]).unwrap();
        array.resize(vec![9, 4]).unwrap();
        let mut expected = vec![0u8; 36];
        for row in 0..5 {
            expected[row * 4..row * 4 + 2].copy_from_slice(&old[row * 4..row * 4 + 2]);
        }
        assert_eq!(array.to_dense_buffer().unwrap(), expected);
    }

    static RESIZE_DECODED_BLOCKS: AtomicUsize = AtomicUsize::new(0);

    fn count_decoded_block(_: u8, _: usize, _: usize, src: &[u8], dest: &mut [u8]) {
        RESIZE_DECODED_BLOCKS.fetch_add(1, Ordering::SeqCst);
        dest.copy_from_slice(src);
    }

    #[test]
    fn test_b2nd_resize_only_decodes_blocks_with_new_cells() {
        fn forward(_: u8, _: usize, _: usize, src: &[u8], dest: &mut [u8]) {
            dest.copy_from_slice(src);
        }
        const FILTER_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 55;
        filters::register_filter(FILTER_ID, forward, count_decoded_block).unwrap();
        let decoded = |resize: &mut dyn FnMut()| {
            RESIZE_DECODED_BLOCKS.store(0, Ordering::SeqCst);
            resize();
            RESIZE_DECODED_BLOCKS.load(Ordering::SeqCst)
        };
        let mut filters = [0; BLOSC2_MAX_FILTERS];
        filters[BLOSC2_MAX_FILTERS - 1] = FILTER_ID;
        let cparams = CParams {
            typesize: 1,
            filters,
            ..Default::default()
        };
        // Two chunks of 4 x 4 blocks, which hold 128 x 100 items.
        let meta =
            B2ndMeta::with_default_dtype(vec![256, 100], vec![128, 128], vec![32, 32], 1).unwrap();
        let data: Vec<u8> = (0..25600).map(|i| 1 + (i / 100 % 200) as u8).collect();
        let mut array =
            B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
        let chunks = array.schunk.stored_chunks();
        assert!(chunks.iter().all(|chunk| chunk.len() < 100 * 128));

        // The padding is zero: only the last column of blocks is looked at.
        assert_eq!(decoded(&mut || array.resize(vec![256, 110]).unwrap()), 8);
        assert_eq!(array.schunk.stored_chunks(), chunks);
        assert_eq!(array.resize(vec![256, 60]), Ok(()));
        // Old items are left in three columns. The new ones need whole chunks.
        assert_eq!(
            decoded(&mut || array.resize(vec![256, 100]).unwrap()),
            24 + 32
        );
        assert!((0..2).all(|idx| array.schunk.stored_chunks()[idx] != chunks[idx]));
        let mut expected = data;
        for row in expected.chunks_mut(100) {
            row[60..].fill(0);
        }
        assert_eq!(array.to_dense_buffer().unwrap(), expected);
    }

    #[test]
    fn test_b2nd_resize_clears_stale_cells_in_all_layouts() {
        fn hide_low_values(params: &mut PostfilterParams<'_>) -> i32 {
            for (out, &value) in params.output.iter_mut().zip(params.input) {
                *out = if value < 100 { 0 } else { value };
            }
            0
        }
        // Chunk and block shape; in the first two every block gets new cells.
        let layouts = [
            ([6, 5, 8], [6, 5, 8]),
            ([3, 2, 4], [1, 2, 4]),
            ([6, 5, 8], [2, 2, 3]),
            ([4, 6, 7], [3, 1, 2]),
        ];
        let old: Vec<u8> = (0..6 * 5 * 8).map(|i| 1 + (i * 37 % 250) as u8).collect();
        for (chunk, block) in layouts {
            for (slot, filter) in [(4, BLOSC_DELTA), (5, BLOSC_DELTA), (5, BLOSC_SHUFFLE)] {
                for nthreads in [1, 2] {
                    let mut cparams = CParams {
                        typesize: 1,
                        nthreads,
                        ..Default::default()
                    };
                    cparams.filters = [0; BLOSC2_MAX_FILTERS];
                    cparams.filters[slot] = filter;
                    let mut array = audit_array(&[6, 5, 8], &chunk, &block, &cparams);
                    array.set_slice(&[0; 3], &[6, 5, 8], &old).unwrap();
                    array.schunk.dparams.nthreads = nthreads;
                    // Must not make old items look like zeros.
                    array.schunk.dparams.postfilter = Some(hide_low_values);
                    let view = array.expand_dims_view(&[true, false, false, false]);
                    array.resize(vec![5, 3, 6]).unwrap();
                    array.resize(vec![6, 5, 8]).unwrap();
                    // Views got outdated by the resize, or keep their old items.
                    let view = view.unwrap().to_dense_buffer();
                    assert!(view.is_err() || view.unwrap().len() == old.len());

                    array.schunk.dparams.postfilter = None;
                    let mut expected = old.clone();
                    for (idx, value) in expected.iter_mut().enumerate() {
                        if idx / 40 >= 5 || idx / 8 % 5 >= 3 || idx % 8 >= 6 {
                            *value = 0;
                        }
                    }
                    assert_eq!(array.to_dense_buffer().unwrap(), expected);
                }
            }
        }
    }

    #[test]
    fn test_b2nd_changed_dtype_is_stored_in_the_old_space() {
        let dir = tempfile::tempdir().unwrap();
        for sparse in [false, true] {
            let path = dir.path().join(format!("array-{sparse}"));
            let old_dtype = "[('a', '<i4')]";
            let meta = B2ndMeta::new(vec![8], vec![4], vec![2], old_dtype, 0).unwrap();
            let cparams = CParams {
                typesize: 4,
                ..Default::default()
            };
            let array =
                B2ndArray::from_dense_buffer(meta, &[3; 32], cparams, DParams::default()).unwrap();
            match sparse {
                true => array.save_sframe(&path).unwrap(),
                false => array.schunk.to_file(path.to_str().unwrap()).unwrap(),
            }
            let mut array = B2ndArray::open(&path).unwrap();
            let layer = array.schunk.metalayer(B2ND_METALAYER_NAME).unwrap();
            let layer_len = layer.len();

            array.meta.dtype = format!("{old_dtype} ");
            let expected = Err(Error::Invalid(
                "B2ND dtype is longer than the stored one, copy the array instead",
            ));
            assert_eq!(array.resize(vec![9]), expected);
            assert_eq!(array.append(0, &[4], &[1; 16]), expected);
            assert_eq!(array.shape(), [8]);
            let stored = B2ndArray::open(&path).unwrap();
            assert_eq!((stored.shape(), &*stored.meta.dtype), (&[8][..], old_dtype));

            array.meta.dtype = "<i4".to_string();
            array.resize(vec![9]).unwrap();
            array.append(0, &[1], &[7; 4]).unwrap();
            let layer = array.schunk.metalayer(B2ND_METALAYER_NAME).unwrap();
            assert_eq!(layer.len(), layer_len);
            assert!(layer.ends_with(&[0; 11]));
            let view = array.expand_dims_view(&[true, false]).unwrap();
            // Nothing changes, so the view stays valid.
            array.resize(vec![10]).unwrap();
            let expected = [&[3; 32][..], &[0; 4], &[7; 4]].concat();
            assert_eq!(view.to_dense_buffer().unwrap(), expected);
            let stored = B2ndArray::open(&path).unwrap();
            assert_eq!(stored.meta, array.meta);
            assert_eq!(stored.to_dense_buffer().unwrap(), expected);
        }
    }

    #[cfg(feature = "plugin-zfp")]
    #[test]
    fn test_b2nd_zfp_array_works_after_a_shorter_dtype() {
        let meta = B2ndMeta::new(vec![16], vec![8], vec![8], "[('a', '<f4')]", 0).unwrap();
        let data: Vec<u8> = (0..16).flat_map(|i| (i as f32).to_ne_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_CODEC_ZFP_FIXED_RATE,
            compcode_meta: 60,
            typesize: 4,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
        array.meta.dtype = "<f4".to_string();
        array.resize(vec![12]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap().len(), 48);
        array.set_slice(&[0], &[8], &data[..32]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap().len(), 48);
    }

    #[test]
    fn test_b2nd_failed_resize_leaves_the_array_alone() {
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let mut array = audit_array(&[2, 200], &[1, 200], &[1, 50], &cparams);
        array.resize(vec![2, 150]).unwrap();
        let chunk = array.schunk.chunk(1).unwrap().len();
        array
            .schunk
            .damage_chunk(1, |bytes| bytes.truncate(chunk - 1));
        let (chunks, meta) = (array.schunk.stored_chunks(), array.meta.clone());
        // The first chunk has been changed by then.
        assert!(array.resize(vec![2, 200]).is_err());
        assert_eq!(array.schunk.stored_chunks(), chunks);
        assert_eq!(array.meta, meta);
    }

    #[test]
    fn test_b2nd_slices_of_vl_block_chunks() {
        // Four VL blocks of three bytes, while the array has three blocks of four.
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        let data: Vec<u8> = (1..13).collect();
        let blocks: Vec<&[u8]> = data.chunks(3).collect();
        schunk.append_vlblocks(&blocks).unwrap();
        let meta = B2ndMeta::with_default_dtype(vec![12], vec![12], vec![4], 1).unwrap();
        schunk
            .add_metalayer(B2ND_METALAYER_NAME, &meta.serialize().unwrap())
            .unwrap();
        let array =
            B2ndArray::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), data);
        assert_eq!(array.get_slice(&[5], &[7]).unwrap(), data[5..7]);
        assert_eq!(array.select_orthogonal(&[vec![11]]).unwrap(), [12]);
    }

    fn add_one_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        for (out, value) in params.output.iter_mut().zip(params.input) {
            *out = value.wrapping_add(1);
        }
        0
    }

    fn fail_on_second_chunk_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        params.output.copy_from_slice(params.input);
        i32::from(params.nchunk == 1)
    }

    #[test]
    fn test_b2nd_resize_does_not_run_user_filters_on_kept_items() {
        for (prefilter, postfilter) in [(true, false), (false, true), (true, true)] {
            let cparams = CParams {
                typesize: 1,
                prefilter: prefilter.then_some(add_one_prefilter as crate::compress::PrefilterFn),
                ..Default::default()
            };
            let mut array = audit_array(&[7], &[4], &[2], &cparams);
            array.schunk.dparams.postfilter = postfilter.then_some(add_one_postfilter);
            let old = array.to_dense_buffer().unwrap();
            array.resize(vec![5]).unwrap();
            for len in [6usize, 9] {
                array.resize(vec![len as i64]).unwrap();
                let mut expected = vec![u8::from(postfilter); len];
                expected[..5].copy_from_slice(&old[..5]);
                assert_eq!(array.to_dense_buffer().unwrap(), expected);
            }
            assert_eq!(array.schunk.cparams.prefilter.is_some(), prefilter);
            assert_eq!(array.schunk.dparams.postfilter.is_some(), postfilter);
        }
    }

    #[test]
    fn test_b2nd_view_writes_reach_the_file_of_the_parent() {
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();
        for sparse in [false, true] {
            let path = dir.path().join(format!("parent-{sparse}"));
            let mut source = audit_array(&[4, 4], &[2, 2], &[2, 2], &cparams);
            source.schunk.add_vlmetalayer("user", b"kept").unwrap();
            let mut offset = 0;
            if sparse {
                source.save_sframe(&path).unwrap();
            } else {
                std::fs::write(&path, b"prefix").unwrap();
                offset = source.save_append(&path).unwrap();
                source.save_append(&path).unwrap();
            }
            let mut expected = source.to_dense_buffer().unwrap();
            let reopen = || B2ndArray::open_frame_at(&path, offset).unwrap();

            let parent = reopen();
            let mut view = parent.expand_dims_view(&[true, false, false]).unwrap();
            view.set_slice(&[0, 0, 0], &[1, 4, 1], &[91, 92, 93, 94])
                .unwrap();
            for row in 0..4 {
                expected[row * 4] = 91 + row as u8;
            }
            // A view of the view, used after the other two are gone.
            let mut nested = view.squeeze_view().unwrap();
            drop((parent, view));
            nested
                .set_orthogonal_selection(&[vec![1, 3], vec![2]], &[71, 73])
                .unwrap();
            expected[4 + 2] = 71;
            expected[3 * 4 + 2] = 73;
            let file = reopen();
            assert_eq!(file.shape(), &[4, 4]);
            assert_eq!(file.to_dense_buffer().unwrap(), expected);
            assert_eq!(file.schunk.vlmetalayer("user").unwrap(), b"kept");
            if !sparse {
                let bytes = std::fs::read(&path).unwrap();
                assert!(bytes.starts_with(b"prefix"));
                let next = offset + file.schunk.frame_len().unwrap() as u64;
                assert_eq!(
                    B2ndArray::open_frame_at(&path, next)
                        .unwrap()
                        .to_dense_buffer()
                        .unwrap(),
                    source.to_dense_buffer().unwrap()
                );
            }

            // What cannot be stored in the file is refused before anything changes.
            assert!(nested.resize(vec![4, 3]).is_err());
            assert!(nested.resize(vec![8, 4]).is_err());
            assert!(nested.delete(0, 2, 2).is_err());
            assert!(nested.append(0, &[2, 4], &[1; 8]).is_err());
            assert!(b2nd_append(&mut nested, &[1; 4], 0).is_err());
            assert!(nested.schunk.append_buffer(&[1; 4]).is_err());
            assert!(nested.schunk.delete_chunk(0).is_err());
            assert!(nested.schunk.add_vlmetalayer("other", b"x").is_err());
            assert_eq!(nested.shape(), &[4, 4]);
            assert_eq!(nested.to_dense_buffer().unwrap(), expected);
            assert_eq!(reopen().to_dense_buffer().unwrap(), expected);

            // A failure in the second chunk also undoes the first one in the file.
            nested.schunk.cparams.prefilter = Some(fail_on_second_chunk_prefilter);
            assert!(nested.set_slice(&[0, 0], &[1, 4], &[5; 4]).is_err());
            assert_eq!(nested.to_dense_buffer().unwrap(), expected);
            assert_eq!(reopen().to_dense_buffer().unwrap(), expected);

            // Without the file nothing can be saved, so nothing may change.
            nested.schunk.cparams.prefilter = None;
            if sparse {
                std::fs::remove_dir_all(&path).unwrap();
            } else {
                std::fs::remove_file(&path).unwrap();
            }
            assert!(nested.set_slice(&[0, 0], &[1, 1], &[5]).is_err());
            // An open file can still be read, but the chunks of a sparse frame are gone.
            match sparse {
                true => assert!(nested.to_dense_buffer().is_err()),
                false => assert_eq!(nested.to_dense_buffer().unwrap(), expected),
            }
        }
    }

    #[test]
    fn test_b2nd_append_to_zero_sized_chunks_adds_no_chunk() {
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let mut array = audit_array(&[4, 0], &[2, 0], &[2, 0], &cparams);
        array.append(0, &[2, 0], &[]).unwrap();
        assert_eq!(array.shape(), &[6, 0]);
        assert_eq!(array.schunk.nchunks(), 0);
        array.resize(vec![3, 0]).unwrap();
    }

    #[test]
    fn test_b2nd_get_slice_nchunks_with_hostile_shape_returns() {
        let mut array = audit_array(
            &[4],
            &[4],
            &[4],
            &CParams {
                typesize: 1,
                ..Default::default()
            },
        );
        assert_eq!(array.get_slice_nchunks(&[1], &[3]).unwrap(), vec![0]);
        array.meta = B2ndMeta::new(vec![1 << 62], vec![1], vec![1], "|u1", 0).unwrap();
        assert!(array.get_slice_nchunks(&[1 << 61], &[1 << 62]).is_err());
    }

    #[test]
    fn test_b2nd_file_backed_context_keeps_user_params() {
        let dir = tempfile::tempdir().unwrap();
        for contiguous in [false, true] {
            let path = dir.path().join(format!("params-{contiguous}"));
            let storage = if contiguous {
                B2ndStorage::contiguous_urlpath(&path)
            } else {
                B2ndStorage::sparse_urlpath(&path)
            };
            let cparams = CParams {
                typesize: 1,
                prefilter: Some(add_one_prefilter),
                ..Default::default()
            };
            let dparams = DParams {
                postfilter: Some(add_one_postfilter),
                ..Default::default()
            };
            let meta = B2ndMeta::new(vec![5], vec![4], vec![2], "|u1", 0).unwrap();
            let ctx =
                b2nd_create_ctx_with_storage(meta, cparams, dparams, vec![], storage).unwrap();
            let (code, array) = b2nd_from_cbuffer_ctx_c(&ctx, &[1, 2, 3, 4, 5], 5);
            assert_eq!(code, BLOSC2_ERROR_SUCCESS);
            let mut array = array.unwrap();
            assert_eq!(array.to_dense_buffer().unwrap(), [3, 4, 5, 6, 7]);
            array.set_slice(&[0], &[4], &[10; 4]).unwrap();
            assert_eq!(array.to_dense_buffer().unwrap(), [12, 12, 12, 12, 7]);
            // The parameters belong to the open array, not to the file.
            assert_eq!(
                B2ndArray::open(&path).unwrap().to_dense_buffer().unwrap(),
                [11, 11, 11, 11, 6]
            );
        }
    }

    #[test]
    fn test_b2nd_copy_with_meta_uses_blockshape_blocksize() {
        let mut cparams = CParams {
            typesize: 4,
            ..Default::default()
        };
        let array = audit_array(&[64, 64], &[32, 32], &[8, 8], &cparams);
        cparams.blocksize = 512;
        let copy = array
            .copy_with_meta(array.meta.clone(), cparams, DParams::default())
            .unwrap();
        assert_eq!(copy.schunk.cparams.blocksize, 256);
        assert_eq!(
            copy.get_slice(&[3, 4], &[40, 50]).unwrap(),
            array.get_slice(&[3, 4], &[40, 50]).unwrap()
        );
    }

    #[test]
    fn test_b2nd_zero_dimension_ignores_other_large_dimensions() {
        assert_eq!(product_i64(&[1 << 40, 1 << 40, 0]), Ok(0));
        assert!(product_i64(&[1 << 40, 1 << 40, 0, -1]).is_err());
        let meta = B2ndMeta::new(vec![1 << 40, 1 << 40, 0], vec![2; 3], vec![1; 3], "|u1", 0);
        let array = B2ndArray::zeros(
            meta.unwrap(),
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();
        assert!(array.to_dense_buffer().unwrap().is_empty());
    }

    /// Small deterministic model test: random operations on an array are compared
    /// with the same operations on a plain dense buffer.
    #[test]
    fn test_b2nd_random_operations_match_dense_model() {
        struct Model {
            shape: Vec<usize>,
            typesize: usize,
            data: Vec<u8>,
        }
        impl Model {
            fn indexes(shape: &[usize]) -> Vec<Vec<usize>> {
                let count = shape.iter().product();
                (0..count).map(|idx| unravel_index(idx, shape)).collect()
            }
            fn item(&self, idx: &[usize]) -> std::ops::Range<usize> {
                let start = ravel_index(idx, &self.shape).unwrap() * self.typesize;
                start..start + self.typesize
            }
            /// New model whose items come from `source`, or are zero.
            fn map(
                &self,
                shape: Vec<usize>,
                source: impl Fn(&[usize]) -> Option<Vec<usize>>,
            ) -> Self {
                let data = Self::indexes(&shape)
                    .iter()
                    .flat_map(|idx| match source(idx) {
                        Some(from) => self.data[self.item(&from)].to_vec(),
                        None => vec![0; self.typesize],
                    })
                    .collect();
                Self {
                    shape,
                    typesize: self.typesize,
                    data,
                }
            }
        }
        fn as_i64(values: &[usize]) -> Vec<i64> {
            values.iter().map(|&value| value as i64).collect()
        }

        for seed in 1..=120u64 {
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut below = |limit: usize| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 11) as usize % limit
            };
            let ndim = 1 + below(3);
            let typesize = [1, 3, 4, 8, 256, 300][below(6)];
            let max = [30, 11, 6][ndim - 1];
            let shape: Vec<usize> = (0..ndim).map(|_| below(max + 1)).collect();
            let chunk: Vec<i32> = (0..ndim).map(|_| 1 + below(max) as i32).collect();
            let block: Vec<i32> = chunk
                .iter()
                .map(|&c| 1 + below(c as usize) as i32)
                .collect();
            let cparams = CParams {
                typesize: typesize as i32,
                filters: [
                    0,
                    0,
                    0,
                    0,
                    [BLOSC_NOFILTER, BLOSC_DELTA][below(2)],
                    [BLOSC_NOFILTER, BLOSC_SHUFFLE, BLOSC_BITSHUFFLE][below(3)],
                ],
                ..Default::default()
            };
            let len = shape.iter().product::<usize>() * typesize;
            let mut model = Model {
                data: (0..len).map(|idx| (idx / typesize % 40) as u8).collect(),
                shape,
                typesize,
            };
            let meta =
                B2ndMeta::with_default_dtype(as_i64(&model.shape), chunk, block, typesize).unwrap();
            let mut array =
                B2ndArray::from_dense_buffer(meta, &model.data, cparams, DParams::default())
                    .unwrap();

            for step in 0..6 {
                let axis = below(ndim);
                let op = below(4);
                match op {
                    0 => {
                        let shape: Vec<usize> = (0..ndim).map(|_| below(max + 4)).collect();
                        array.resize(as_i64(&shape)).unwrap();
                        let old = model.shape.clone();
                        model = model.map(shape, |idx| {
                            let kept = idx.iter().zip(&old).all(|(a, b)| a < b);
                            kept.then(|| idx.to_vec())
                        });
                    }
                    1 => {
                        let mut shape = model.shape.clone();
                        let old = shape[axis];
                        shape[axis] += 1 + below(5);
                        let mut grown =
                            model.map(shape.clone(), |idx| (idx[axis] < old).then(|| idx.to_vec()));
                        shape[axis] -= old;
                        let mut data = Vec::new();
                        for idx in Model::indexes(&shape) {
                            let mut at = idx.clone();
                            at[axis] += old;
                            let item = vec![1 + below(200) as u8; typesize];
                            let range = grown.item(&at);
                            grown.data[range].copy_from_slice(&item);
                            data.extend_from_slice(&item);
                        }
                        array.append(axis, &as_i64(&shape), &data).unwrap();
                        model = grown;
                    }
                    2 => {
                        let len = below(model.shape[axis] + 1);
                        let start = model.shape[axis] - len;
                        array.delete(axis, start as i64, len as i64).unwrap();
                        let mut shape = model.shape.clone();
                        shape[axis] = start;
                        model = model.map(shape, |idx| Some(idx.to_vec()));
                    }
                    _ => {
                        if model.data.is_empty() {
                            continue;
                        }
                        let selection: Vec<Vec<usize>> = model
                            .shape
                            .iter()
                            .map(|&dim| (0..3).map(|_| below(dim)).collect())
                            .collect();
                        let picked = model.map(vec![3; ndim], |idx| {
                            Some(idx.iter().zip(&selection).map(|(&i, s)| s[i]).collect())
                        });
                        let selection: Vec<Vec<i64>> =
                            selection.iter().map(|dim| as_i64(dim)).collect();
                        assert_eq!(array.select_orthogonal(&selection).unwrap(), picked.data);
                    }
                }
                assert_eq!(
                    array.to_dense_buffer().unwrap(),
                    model.data,
                    "seed {seed} step {step} op {op}"
                );
                let start: Vec<usize> = model.shape.iter().map(|&dim| below(dim + 1)).collect();
                let extents: Vec<usize> = model
                    .shape
                    .iter()
                    .zip(&start)
                    .map(|(&dim, &start)| below(dim - start + 1))
                    .collect();
                let stop: Vec<usize> = start.iter().zip(&extents).map(|(a, b)| a + b).collect();
                let slice = model.map(extents, |idx| {
                    Some(idx.iter().zip(&start).map(|(a, b)| a + b).collect())
                });
                assert_eq!(
                    array.get_slice(&as_i64(&start), &as_i64(&stop)).unwrap(),
                    slice.data,
                    "seed {seed} step {step} slice"
                );
            }
        }
    }

    #[test]
    fn test_b2nd_orthogonal_read_of_empty_array_ignores_huge_chunkshape() {
        let dims = vec![0, i32::MAX, i32::MAX, i32::MAX];
        let meta = B2ndMeta::new(vec![0, 1, 1, 1], dims.clone(), dims, "|u1", 0).unwrap();
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk
            .add_metalayer(B2ND_METALAYER_NAME, &meta.serialize().unwrap())
            .unwrap();
        let mut array =
            B2ndArray::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
        let typesize = array.schunk.cparams.typesize as usize;
        let selection = vec![vec![0]; 4];
        let mut dest = vec![7u8; typesize];
        assert_eq!(
            b2nd_get_orthogonal_selection_cbuffer_c(
                &array,
                &selection,
                &mut dest,
                &[1; 4],
                typesize as i64
            ),
            BLOSC2_ERROR_INVALID_INDEX
        );
        assert_eq!(dest, vec![7u8; typesize]);
        assert_eq!(
            b2nd_set_orthogonal_selection_cbuffer_c(
                &mut array,
                &selection,
                &[1; 4],
                &dest,
                typesize as i64
            ),
            BLOSC2_ERROR_INVALID_INDEX
        );
        let nothing = vec![vec![]; 4];
        assert_eq!(array.select_orthogonal(&nothing), Ok(vec![]));
        assert_eq!(array.set_orthogonal_selection(&nothing, &[]), Ok(()));
        // The other functions that work with the chunk layout.
        assert_eq!(array.to_dense_buffer(), Ok(Vec::new()));
        assert_eq!(array.get_slice(&[0; 4], &[0, 1, 1, 1]), Ok(Vec::new()));
        assert_eq!(array.get_slice_nchunks(&[0; 4], &[0, 1, 1, 1]), Ok(vec![]));
        assert!(array.set_slice(&[0; 4], &[0, 1, 1, 1], &[]).is_ok());
        let axes = [true, false, false, false, false];
        assert!(array.expand_dims_view(&axes).is_ok());
        assert!(array.copy_array().is_ok());
        assert!(array.resize(vec![1, 1, 1, 1]).is_err());
        assert!(array.append(0, &[1; 4], &dest).is_err());
        assert!(array.resize(vec![0, 2, 1, 1]).is_ok());
        assert!(array.resize(vec![0; 4]).is_ok());
    }

    #[test]
    fn test_b2nd_empty_dimension_allows_zero_chunk_and_block_shape() {
        let meta = B2ndMeta::new(vec![20, 0], vec![7, 0], vec![3, 0], "<u2", 0).unwrap();
        assert_eq!(meta.nitems().unwrap(), 0);
        assert_eq!(meta.chunk_nitems().unwrap(), 0);

        let oversized = B2ndMeta::new(
            vec![i64::from(i32::MAX)],
            vec![i32::MAX],
            vec![i32::MAX - 1],
            "|u1",
            0,
        )
        .unwrap();
        assert_eq!(
            extchunk_nitems(&oversized),
            Err(Error::TooLarge("B2ND chunk too large"))
        );

        let oversized_payload = B2ndMeta::new(
            vec![i64::from(BLOSC2_MAX_BUFFERSIZE) + 1],
            vec![BLOSC2_MAX_BUFFERSIZE + 1],
            vec![1],
            "|u1",
            0,
        )
        .unwrap();
        assert_eq!(
            B2ndArray::zeros(
                oversized_payload,
                CParams {
                    typesize: 1,
                    ..Default::default()
                },
                DParams::default()
            )
            .err(),
            Some(Error::TooLarge("B2ND chunk too large"))
        );

        assert!(B2ndMeta::new(vec![20, 1], vec![7, 0], vec![3, 0], "<u2", 0).is_err());
        assert!(B2ndMeta::new(vec![20, 0], vec![7, 1], vec![3, 0], "<u2", 0).is_err());
        // Damaged metadata, on which C divided by zero before 3.1.
        assert!(B2ndMeta::new(vec![20, 0], vec![7, 5], vec![0, 5], "<u2", 0).is_err());
        let no_chunks = B2ndMeta::new(vec![20, 0], vec![7, 0], vec![3, 4], "<u2", 0).unwrap();
        let cparams = CParams {
            typesize: 2,
            ..Default::default()
        };
        let array =
            B2ndArray::zeros(no_chunks.clone(), cparams.clone(), DParams::default()).unwrap();
        let mut array =
            B2ndArray::from_contiguous_frame(&array.to_contiguous_frame().unwrap()).unwrap();
        assert_eq!(array.meta, no_chunks);
        assert_eq!(array.to_dense_buffer(), Ok(vec![]));
        assert_eq!(array.get_slice(&[1, 0], &[5, 0]), Ok(vec![]));
        assert_eq!(array.select_orthogonal(&[vec![0, 1], vec![]]), Ok(vec![]));
        assert_eq!(array.set_slice(&[1, 0], &[5, 0], &[]), Ok(()));
        assert_eq!(array.copy_array().unwrap().meta, no_chunks);
        array.resize(vec![30, 0]).unwrap();
        assert!(array.resize(vec![30, 1]).is_err());
        assert!(array.append_dense_buffer(1, &[0; 60]).is_err());
        assert_eq!(array.meta.shape, [30, 0]);

        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let array =
            B2ndArray::from_dense_buffer(meta.clone(), &[], cparams, DParams::default()).unwrap();
        assert_eq!(array.schunk.nchunks(), 0);
        assert_eq!(array.schunk.chunksize, 0);
        assert_eq!(array.to_dense_buffer().unwrap(), Vec::<u8>::new());

        let restored =
            B2ndArray::from_contiguous_frame(&array.to_contiguous_frame().unwrap()).unwrap();
        assert_eq!(restored.meta, meta);
        assert_eq!(restored.to_dense_buffer().unwrap(), Vec::<u8>::new());
    }

    #[test]
    fn test_b2nd_empty_special_constructors_preserve_declared_chunksize() {
        let meta = B2ndMeta::new(vec![0, 3], vec![2, 2], vec![1, 1], "|u2", 0).unwrap();
        let cparams = CParams {
            typesize: 2,
            ..Default::default()
        };

        let zeros = B2ndArray::zeros(meta.clone(), cparams.clone(), DParams::default()).unwrap();
        assert_eq!(zeros.schunk.chunksize, 8);

        let full = B2ndArray::full(meta, &[7, 0], cparams, DParams::default()).unwrap();
        assert_eq!(full.schunk.chunksize, 8);
    }

    #[test]
    fn test_b2nd_rejects_invalid_cparams_typesize_before_casts() {
        let meta = B2ndMeta::new(vec![2, 3], vec![2, 3], vec![1, 3], "|u1", 0).unwrap();
        let empty_meta = B2ndMeta::new(vec![0, 3], vec![2, 2], vec![1, 1], "|u1", 0).unwrap();

        for typesize in [-1, 0] {
            let cparams = CParams {
                typesize,
                ..Default::default()
            };
            assert_eq!(
                B2ndArray::from_dense_buffer(
                    meta.clone(),
                    &[],
                    cparams.clone(),
                    DParams::default()
                )
                .err(),
                Some(Error::Invalid("Invalid typesize"))
            );
            assert_eq!(
                B2ndArray::zeros(empty_meta.clone(), cparams.clone(), DParams::default()).err(),
                Some(Error::Invalid("Invalid typesize"))
            );
            assert_eq!(
                B2ndArray::empty(empty_meta.clone(), cparams.clone(), DParams::default()).err(),
                Some(Error::Invalid("Invalid typesize"))
            );
            assert_eq!(
                b2nd_create_ctx_parts_c(
                    vec![2, 3],
                    vec![2, 3],
                    vec![1, 3],
                    None,
                    DTYPE_NUMPY_FORMAT,
                    cparams,
                    DParams::default(),
                    Vec::new(),
                )
                .0,
                BLOSC2_ERROR_INVALID_PARAM
            );
        }
    }

    fn u16_bytes(values: &[u16]) -> Vec<u8> {
        values
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect()
    }

    fn replace_raw_chunk(array: &mut B2ndArray, nchunk: usize, data: &[u8]) -> Vec<u8> {
        let alt_cparams = CParams {
            compcode: BLOSC_BLOSCLZ,
            clevel: 0,
            typesize: array.schunk.cparams.typesize,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let replacement = crate::compress::compress_chunk(data, &alt_cparams).unwrap();
        array
            .schunk
            .update_chunk(nchunk as i64, &replacement)
            .unwrap();
        replacement
    }

    fn row_major_strides(shape: &[usize]) -> Vec<usize> {
        let mut stride = 1usize;
        let mut strides = vec![0; shape.len()];
        for axis in (0..shape.len()).rev() {
            strides[axis] = stride;
            stride *= shape[axis];
        }
        strides
    }

    fn unravel_row_major(mut linear: usize, shape: &[usize]) -> Vec<usize> {
        let strides = row_major_strides(shape);
        let mut idx = vec![0; shape.len()];
        for axis in 0..shape.len() {
            idx[axis] = linear / strides[axis];
            linear %= strides[axis];
        }
        idx
    }

    fn ravel_row_major(idx: &[usize], shape: &[usize]) -> usize {
        let strides = row_major_strides(shape);
        idx.iter()
            .zip(strides)
            .map(|(&idx, stride)| idx * stride)
            .sum()
    }

    fn insert_axis_expected(
        original: &[u8],
        shape: &[usize],
        axis: usize,
        start: usize,
        inserted_extent: usize,
        inserted: &[u8],
    ) -> Vec<u8> {
        let mut new_shape = shape.to_vec();
        new_shape[axis] += inserted_extent;
        let mut inserted_shape = shape.to_vec();
        inserted_shape[axis] = inserted_extent;
        let mut out = vec![0; new_shape.iter().product()];
        for (linear, byte) in out.iter_mut().enumerate() {
            let idx = unravel_row_major(linear, &new_shape);
            if (start..start + inserted_extent).contains(&idx[axis]) {
                let mut insert_idx = idx.clone();
                insert_idx[axis] -= start;
                *byte = inserted[ravel_row_major(&insert_idx, &inserted_shape)];
            } else {
                let mut source_idx = idx;
                if source_idx[axis] >= start + inserted_extent {
                    source_idx[axis] -= inserted_extent;
                }
                *byte = original[ravel_row_major(&source_idx, shape)];
            }
        }
        out
    }

    fn delete_axis_expected(
        original: &[u8],
        shape: &[usize],
        axis: usize,
        start: usize,
        len: usize,
    ) -> Vec<u8> {
        let mut new_shape = shape.to_vec();
        new_shape[axis] -= len;
        let mut out = vec![0; new_shape.iter().product()];
        for (linear, byte) in out.iter_mut().enumerate() {
            let mut source_idx = unravel_row_major(linear, &new_shape);
            if source_idx[axis] >= start {
                source_idx[axis] += len;
            }
            *byte = original[ravel_row_major(&source_idx, shape)];
        }
        out
    }

    #[test]
    fn test_b2nd_slice_set_and_resize_helpers() {
        let meta = B2ndMeta::new(vec![5, 7], vec![3, 4], vec![3, 2], "<u2", 0).unwrap();
        let values: Vec<u16> = (0..35u16).collect();
        let data = u16_bytes(&values);
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta.clone(), &data, cparams, DParams::default()).unwrap();
        array
            .schunk
            .add_metalayer(CATERVA_METALAYER_NAME, &meta.serialize().unwrap())
            .unwrap();
        array.schunk.add_metalayer("keep", b"fixed").unwrap();
        array.schunk.add_vlmetalayer("vkeep", b"variable").unwrap();
        assert_eq!(array.shape(), &[5, 7]);
        assert_eq!(array.chunkshape(), &[3, 4]);
        assert_eq!(array.blockshape(), &[3, 2]);

        let slice = array.get_slice(&[1, 2], &[4, 6]).unwrap();
        let mut expected_slice = Vec::new();
        for row in 1..4 {
            for col in 2..6 {
                expected_slice.push(values[row * 7 + col]);
            }
        }
        assert_eq!(slice, u16_bytes(&expected_slice));
        assert_eq!(array.get_slice_nchunks(&[0, 0], &[2, 3]).unwrap(), vec![0]);
        assert_eq!(
            array.get_slice_nchunks(&[0, 4], &[5, 7]).unwrap(),
            vec![1, 3]
        );
        assert_eq!(
            array.get_slice_nchunks(&[1, 2], &[4, 6]).unwrap(),
            vec![0, 1, 2, 3]
        );
        for (start, stop) in [
            ([1, 2], [1, 2]),
            ([4, 5], [4, 5]),
            ([1, 0], [1, 7]),
            ([3, 4], [3, 4]),
            ([4, 5], [3, 6]),
            ([5, 7], [5, 7]),
            ([5, 0], [6, 1]),
        ] {
            assert_eq!(array.get_slice_nchunks(&start, &stop), Ok(vec![]));
        }
        assert_eq!(
            array.get_slice_nchunks(&[3, 0], &[6, i64::MAX]),
            Ok(vec![2, 3])
        );
        assert!(array.get_slice_nchunks(&[-1, 0], &[6, 1]).is_err());
        assert!(array.get_slice_nchunks(&[0, 0], &[1, -1]).is_err());

        let replacement: Vec<u16> = (1000..1012).collect();
        array
            .set_slice(&[1, 2], &[4, 6], &u16_bytes(&replacement))
            .unwrap();
        assert!(array.schunk.metalayer(CATERVA_METALAYER_NAME).is_some());
        assert_eq!(array.schunk.metalayer("keep"), Some(&b"fixed"[..]));
        assert_eq!(array.schunk.vlmetalayer("vkeep"), Some(&b"variable"[..]));
        let mut expected = values.clone();
        for (idx, value) in replacement.iter().enumerate() {
            let row = 1 + idx / 4;
            let col = 2 + idx % 4;
            expected[row * 7 + col] = *value;
        }
        assert_eq!(array.to_dense_buffer().unwrap(), u16_bytes(&expected));

        array.resize(vec![6, 4]).unwrap();
        assert!(array.schunk.metalayer(CATERVA_METALAYER_NAME).is_some());
        assert_eq!(array.schunk.metalayer("keep"), Some(&b"fixed"[..]));
        assert_eq!(array.schunk.vlmetalayer("vkeep"), Some(&b"variable"[..]));
        assert_eq!(array.shape(), &[6, 4]);
        let mut resized = vec![0u16; 6 * 4];
        for row in 0..5 {
            for col in 0..4 {
                resized[row * 4 + col] = expected[row * 7 + col];
            }
        }
        assert_eq!(array.to_dense_buffer().unwrap(), u16_bytes(&resized));

        array.resize(vec![2, 3]).unwrap();
        let mut shrunk = Vec::new();
        for row in 0..2 {
            for col in 0..3 {
                shrunk.push(resized[row * 4 + col]);
            }
        }
        assert_eq!(array.to_dense_buffer().unwrap(), u16_bytes(&shrunk));
        let before_empty_insert = array.to_dense_buffer().unwrap();
        array.insert(0, 1, &[0, 3], &[]).unwrap();
        assert_eq!(array.shape(), &[2, 3]);
        assert_eq!(array.to_dense_buffer().unwrap(), before_empty_insert);
        array
            .insert_dense_buffer(1, 3, &u16_bytes(&[700, 701, 702, 703]))
            .unwrap();
        assert_eq!(array.shape(), &[2, 5]);
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            u16_bytes(&[
                shrunk[0], shrunk[1], shrunk[2], 700, 701, shrunk[3], shrunk[4], shrunk[5], 702,
                703
            ])
        );
        array
            .append_dense_buffer(0, &u16_bytes(&[800, 801, 802, 803, 804]))
            .unwrap();
        assert_eq!(array.shape(), &[3, 5]);
        assert!(array.append_dense_buffer(1, &[1]).is_err());
        assert!(array.get_slice(&[0, 0], &[0, 1]).unwrap().is_empty());
        let padded = array
            .slice_to_dense_buffer(&[0, 1], &[2, 3], &[2, 3])
            .unwrap();
        assert_eq!(
            padded,
            u16_bytes(&[shrunk[1], shrunk[2], 0, shrunk[4], shrunk[5], 0])
        );

        let slice_array = array.slice(&[0, 1], &[2, 3]).unwrap();
        assert_eq!(slice_array.shape(), &[2, 2]);
        assert_eq!(slice_array.chunkshape(), &[3, 4]);
        assert_eq!(slice_array.blockshape(), &[3, 2]);
        assert_eq!(
            slice_array.to_dense_buffer().unwrap(),
            u16_bytes(&[shrunk[1], shrunk[2], shrunk[4], shrunk[5]])
        );
        assert!(array
            .slice(&[0, 0], &[0, 1])
            .unwrap()
            .to_dense_buffer()
            .unwrap()
            .is_empty());
        let alt_meta = B2ndMeta::new(vec![999, 999], vec![1, 2], vec![1, 1], "<u2", 0).unwrap();
        let alt = array
            .slice_with_meta(
                &[0, 1],
                &[2, 3],
                alt_meta,
                CParams {
                    compcode: BLOSC_BLOSCLZ,
                    clevel: 5,
                    typesize: 2,
                    splitmode: BLOSC_NEVER_SPLIT,
                    filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
                    ..Default::default()
                },
                DParams::default(),
            )
            .unwrap();
        assert_eq!(alt.shape(), &[2, 2]);
        assert_eq!(alt.chunkshape(), &[1, 2]);
        assert_eq!(alt.blockshape(), &[1, 1]);
        assert_eq!(
            alt.to_dense_buffer().unwrap(),
            u16_bytes(&[shrunk[1], shrunk[2], shrunk[4], shrunk[5]])
        );
        let alt_meta = B2ndMeta::new(vec![999, 999], vec![1, 2], vec![1, 1], "<u2", 0).unwrap();
        let alt_with_meta = array
            .slice_with_meta_and_metalayers(
                &[0, 1],
                &[2, 3],
                alt_meta,
                CParams {
                    compcode: BLOSC_BLOSCLZ,
                    clevel: 5,
                    typesize: 2,
                    splitmode: BLOSC_NEVER_SPLIT,
                    filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
                    ..Default::default()
                },
                DParams::default(),
                &[("slice", b"meta")],
            )
            .unwrap();
        assert_eq!(alt_with_meta.shape(), &[2, 2]);
        assert_eq!(alt_with_meta.schunk.metalayer("slice"), Some(&b"meta"[..]));
        assert_eq!(
            alt_with_meta.to_dense_buffer().unwrap(),
            u16_bytes(&[shrunk[1], shrunk[2], shrunk[4], shrunk[5]])
        );

        let before_empty_set = array.to_dense_buffer().unwrap();
        array.set_slice(&[0, 0], &[0, 1], &[]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), before_empty_set);
        assert!(array.set_slice(&[0, 0], &[1, 1], &[1]).is_err());
        assert!(array.delete(0, i64::MAX, 1).is_err());
    }

    #[test]
    fn test_b2nd_resize_clears_retained_tail_padding() {
        let meta = B2ndMeta::new(vec![5], vec![3], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.chunksize = 3;
        schunk
            .add_metalayer(B2ND_METALAYER_NAME, &meta.serialize().unwrap())
            .unwrap();
        schunk.append_buffer(&[1, 1, 1]).unwrap();
        schunk.append_buffer(&[1, 1, 1]).unwrap();
        let mut array = B2ndArray::from_schunk(schunk).unwrap();

        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 1, 1, 1, 1]);
        array.resize(vec![10]).unwrap();
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            vec![1, 1, 1, 1, 1, 0, 0, 0, 0, 0]
        );
    }

    #[test]
    fn test_b2nd_c_name_slice_aliases() {
        let meta = B2ndMeta::new(vec![4, 6], vec![2, 3], vec![1, 3], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let data: Vec<u8> = (0..24).collect();
        let array =
            b2nd_from_cbuffer(meta.clone(), &data, cparams.clone(), DParams::default()).unwrap();
        assert_eq!(
            b2nd_zeros_c(meta.clone(), cparams.clone(), DParams::default()).0,
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_empty_c(meta.clone(), cparams.clone(), DParams::default()).0,
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_uninit_c(meta.clone(), cparams.clone(), DParams::default()).0,
            BLOSC2_ERROR_SUCCESS
        );
        let (nans_u1_rc, nans_u1) = b2nd_nans_c(meta.clone(), cparams.clone(), DParams::default());
        assert_eq!(nans_u1_rc, BLOSC2_ERROR_DATA);
        let nans_u1 = nans_u1.unwrap();
        assert_eq!(nans_u1.meta, meta);
        assert_eq!(
            nans_u1.schunk.chunk_header(0).unwrap().special_type(),
            BLOSC2_SPECIAL_NAN
        );
        let oversized_meta =
            B2ndMeta::new(vec![1], vec![i32::MAX], vec![1], "|u1", DTYPE_NUMPY_FORMAT).unwrap();
        let oversized_cparams = CParams {
            typesize: 1,
            ..cparams.clone()
        };
        assert_eq!(
            b2nd_nans_c(
                oversized_meta.clone(),
                oversized_cparams.clone(),
                DParams::default()
            )
            .0,
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );
        assert_eq!(
            b2nd_from_cbuffer_c(
                oversized_meta.clone(),
                &[1],
                1,
                oversized_cparams.clone(),
                DParams::default()
            )
            .0,
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );
        let (full_rc, full) = b2nd_full_c(
            meta.clone(),
            &[7, 99],
            2,
            cparams.clone(),
            DParams::default(),
        );
        assert_eq!(full_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(full.unwrap().to_dense_buffer().unwrap(), vec![7; 24]);
        let (ctx_rc, ctx) = b2nd_create_ctx_c(
            meta.clone(),
            cparams.clone(),
            DParams::default(),
            vec![("owner".to_string(), b"ctx".to_vec())],
        );
        assert_eq!(ctx_rc, BLOSC2_ERROR_SUCCESS);
        let mut ctx = ctx.unwrap();
        assert_eq!(ctx.cparams.blocksize, 3);
        let parts_cparams = CParams {
            typesize: 2,
            ..cparams.clone()
        };
        let (parts_ctx_rc, parts_ctx) = b2nd_create_ctx_parts_c(
            vec![2, 3],
            vec![2, 3],
            vec![1, 3],
            None,
            DTYPE_NUMPY_FORMAT,
            parts_cparams,
            DParams::default(),
            Vec::new(),
        );
        assert_eq!(parts_ctx_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(parts_ctx.unwrap().meta.dtype, "|S2");
        let (invalid_parts_ctx_rc, invalid_parts_ctx) = b2nd_create_ctx_parts_c(
            vec![2],
            vec![2],
            vec![-2],
            Some("|u1"),
            -1,
            cparams.clone(),
            DParams::default(),
            Vec::new(),
        );
        assert_eq!(invalid_parts_ctx_rc, BLOSC2_ERROR_INVALID_PARAM);
        assert!(invalid_parts_ctx.is_none());
        let (invalid_storage_ctx_rc, invalid_storage_ctx) = b2nd_create_ctx_parts_with_storage_c(
            vec![2],
            vec![2],
            vec![1],
            Some("|u1"),
            -1,
            cparams.clone(),
            DParams::default(),
            Vec::new(),
            B2ndStorage::in_memory(true),
        );
        assert_eq!(invalid_storage_ctx_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(invalid_storage_ctx.unwrap().meta.dtype_format, -1);
        let (invalid_meta_ctx_rc, invalid_meta_ctx) = b2nd_create_ctx_c(
            B2ndMeta {
                shape: vec![2],
                chunkshape: vec![2],
                blockshape: vec![-1],
                dtype: String::new(),
                dtype_format: -1,
            },
            cparams.clone(),
            DParams::default(),
            Vec::new(),
        );
        assert_eq!(invalid_meta_ctx_rc, BLOSC2_ERROR_INVALID_PARAM);
        assert!(invalid_meta_ctx.is_none());
        let (ctx_zeros_rc, ctx_zeros) = b2nd_zeros_ctx_c(&ctx);
        assert_eq!(ctx_zeros_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            ctx_zeros.unwrap().schunk.metalayer("owner"),
            Some(&b"ctx"[..])
        );
        let (ctx_nans_rc, ctx_nans) = b2nd_nans_ctx_c(&ctx);
        assert_eq!(ctx_nans_rc, BLOSC2_ERROR_DATA);
        let ctx_nans = ctx_nans.unwrap();
        assert_eq!(ctx_nans.schunk.metalayer("owner"), Some(&b"ctx"[..]));
        assert_eq!(
            ctx_nans.schunk.chunk_header(0).unwrap().special_type(),
            BLOSC2_SPECIAL_NAN
        );
        let (ctx_full_rc, ctx_full) = b2nd_full_ctx_c(&ctx, &[7, 99], 2);
        assert_eq!(ctx_full_rc, BLOSC2_ERROR_SUCCESS);
        let ctx_full = ctx_full.unwrap();
        assert_eq!(ctx_full.to_dense_buffer().unwrap(), vec![7; 24]);
        assert_eq!(ctx_full.schunk.metalayer("owner"), Some(&b"ctx"[..]));
        let (short_from_cbuffer_rc, short_from_cbuffer) = b2nd_from_cbuffer_c(
            meta.clone(),
            &data,
            (data.len() - 1) as i64,
            cparams.clone(),
            DParams::default(),
        );
        assert_eq!(short_from_cbuffer_rc, BLOSC2_ERROR_INVALID_PARAM);
        assert_eq!(
            b2nd_to_cbuffer_vec(&short_from_cbuffer.unwrap()).unwrap(),
            vec![0; data.len()]
        );
        let (short_ctx_from_cbuffer_rc, short_ctx_from_cbuffer) =
            b2nd_from_cbuffer_ctx_c(&ctx, &data, (data.len() - 1) as i64);
        assert_eq!(short_ctx_from_cbuffer_rc, BLOSC2_ERROR_INVALID_PARAM);
        let short_ctx_from_cbuffer = short_ctx_from_cbuffer.unwrap();
        assert_eq!(
            b2nd_to_cbuffer_vec(&short_ctx_from_cbuffer).unwrap(),
            vec![0; data.len()]
        );
        assert_eq!(
            short_ctx_from_cbuffer.schunk.metalayer("owner"),
            Some(&b"ctx"[..])
        );
        let (oversized_ctx_rc, oversized_ctx) = b2nd_create_ctx_c(
            oversized_meta,
            oversized_cparams,
            DParams::default(),
            Vec::new(),
        );
        assert_eq!(oversized_ctx_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            b2nd_nans_ctx_c(&oversized_ctx.unwrap()).0,
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );
        let (dup_ctx_rc, dup_ctx) = b2nd_create_ctx_c(
            meta.clone(),
            cparams.clone(),
            DParams::default(),
            vec![
                ("dup".to_string(), b"a".to_vec()),
                ("dup".to_string(), b"b".to_vec()),
            ],
        );
        assert_eq!(dup_ctx_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            b2nd_empty_ctx_c(&dup_ctx.unwrap()).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        let (reserved_ctx_rc, reserved_ctx) = b2nd_create_ctx_c(
            meta.clone(),
            cparams.clone(),
            DParams::default(),
            vec![("b2nd".to_string(), b"dup".to_vec())],
        );
        assert_eq!(reserved_ctx_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            b2nd_zeros_ctx_c(&reserved_ctx.unwrap()).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        let too_many_metalayers: Vec<_> = (0..BLOSC2_MAX_METALAYERS)
            .map(|idx| (format!("m{idx}"), vec![idx as u8]))
            .collect();
        assert!(b2nd_create_ctx(
            meta.clone(),
            cparams.clone(),
            DParams::default(),
            too_many_metalayers.clone()
        )
        .is_err());
        let (too_many_ctx_rc, too_many_ctx) = b2nd_create_ctx_c(
            meta.clone(),
            cparams.clone(),
            DParams::default(),
            too_many_metalayers.clone(),
        );
        assert_eq!(too_many_ctx_rc, BLOSC2_ERROR_INVALID_PARAM);
        assert!(too_many_ctx.is_none());
        let (too_many_parts_rc, too_many_parts) = b2nd_create_ctx_parts_c(
            vec![2, 3],
            vec![2, 3],
            vec![1, 3],
            Some("|u1"),
            DTYPE_NUMPY_FORMAT,
            cparams.clone(),
            DParams::default(),
            too_many_metalayers,
        );
        assert_eq!(too_many_parts_rc, BLOSC2_ERROR_INVALID_PARAM);
        assert!(too_many_parts.is_none());
        assert_eq!(b2nd_free_ctx_c(Some(ctx.clone())), BLOSC2_ERROR_SUCCESS);

        let mut zfp_cparams = CParams {
            compcode: BLOSC_CODEC_ZFP_FIXED_RATE,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..cparams.clone()
        };
        assert_eq!(
            b2nd_create_ctx_c(
                meta.clone(),
                zfp_cparams.clone(),
                DParams::default(),
                Vec::new()
            )
            .0,
            BLOSC2_ERROR_SUCCESS
        );
        zfp_cparams.filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_SHUFFLE;
        assert_eq!(
            b2nd_create_ctx_c(
                meta.clone(),
                zfp_cparams.clone(),
                DParams::default(),
                Vec::new()
            )
            .0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert!(
            b2nd_create_ctx(meta.clone(), zfp_cparams, DParams::default(), Vec::new()).is_err()
        );

        assert_eq!(b2nd_to_cbuffer_vec(&array).unwrap(), data);
        let mut dense_dest = vec![0u8; data.len()];
        assert_eq!(
            b2nd_to_cbuffer(&array, &mut dense_dest),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(dense_dest, data);
        dense_dest.fill(0);
        assert_eq!(
            b2nd_to_cbuffer_c(&array, &mut dense_dest, data.len() as i64),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(dense_dest, data);
        let mut oversized_dense_dest = vec![0xff; data.len() + 2];
        assert_eq!(
            b2nd_to_cbuffer_c(&array, &mut oversized_dense_dest, (data.len() + 2) as i64),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(&oversized_dense_dest[..data.len()], data.as_slice());
        assert_eq!(&oversized_dense_dest[data.len()..], &[0, 0]);
        assert_eq!(
            b2nd_to_cbuffer_c(&array, &mut dense_dest, -1),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_to_cbuffer_c(&array, &mut dense_dest, (data.len() - 1) as i64),
            BLOSC2_ERROR_INVALID_PARAM
        );
        let (from_cbuffer_rc, from_cbuffer_c) = b2nd_from_cbuffer_c(
            meta.clone(),
            &[data.as_slice(), &[99]].concat(),
            data.len() as i64,
            cparams.clone(),
            DParams::default(),
        );
        assert_eq!(from_cbuffer_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(b2nd_to_cbuffer_vec(&from_cbuffer_c.unwrap()).unwrap(), data);
        let (from_ctx_rc, from_ctx) = b2nd_from_cbuffer_ctx_c(
            &ctx,
            [data.as_slice(), &[99]].concat().as_slice(),
            data.len() as i64,
        );
        assert_eq!(from_ctx_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(b2nd_to_cbuffer_vec(&from_ctx.unwrap()).unwrap(), data);
        assert_eq!(
            b2nd_from_cbuffer_c(meta.clone(), &data, -1, cparams.clone(), DParams::default()).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_from_cbuffer_c(
                meta.clone(),
                &data,
                (data.len() + 1) as i64,
                cparams.clone(),
                DParams::default()
            )
            .0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_to_cbuffer(&array, &mut dense_dest[..data.len() - 1]),
            BLOSC2_ERROR_INVALID_PARAM
        );
        let frame = b2nd_to_cframe(&array).unwrap();
        let (frame_rc, frame_c, frame_len, needs_free) = b2nd_to_cframe_c(&array);
        assert_eq!(frame_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(frame_c.as_ref().unwrap(), &frame);
        assert_eq!(frame_len, frame.len() as i64);
        assert!(needs_free);
        let from_contiguous_frame = b2nd_from_cframe(&frame, true).unwrap();
        assert_eq!(from_contiguous_frame.meta, meta);
        assert_eq!(b2nd_to_cbuffer_vec(&from_contiguous_frame).unwrap(), data);
        match b2nd_from_cframe(&frame, false) {
            Ok(_) => panic!("borrowed copy=false frame should be rejected"),
            Err(err) => assert_eq!(
                err,
                Error::Invalid("copy=false requires owned frame buffer")
            ),
        }
        let (from_frame_rc, from_frame_c) =
            b2nd_from_cframe_c(&[frame.as_slice(), &[0]].concat(), frame.len() as i64, true);
        assert_eq!(from_frame_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(b2nd_to_cbuffer_vec(&from_frame_c.unwrap()).unwrap(), data);
        assert_eq!(b2nd_from_cframe_c(&frame, -1, true).0, BLOSC2_ERROR_FAILURE);
        assert_eq!(
            b2nd_from_cframe_c(&frame, (frame.len() + 1) as i64, true).0,
            BLOSC2_ERROR_FAILURE
        );
        let alias_cparams = CParams {
            clevel: 0,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..cparams.clone()
        };
        let alias_data: Vec<u8> = (10..34).collect();
        let alias_array =
            b2nd_from_cbuffer(meta.clone(), &alias_data, alias_cparams, DParams::default())
                .unwrap();
        let alias_frame = b2nd_to_cframe(&alias_array).unwrap();
        let copied = b2nd_from_cframe(&alias_frame, true).unwrap();
        assert_eq!(b2nd_to_cbuffer_vec(&copied).unwrap(), alias_data);
        match b2nd_from_cframe(&alias_frame, false) {
            Ok(_) => panic!("borrowed copy=false frame should be rejected"),
            Err(err) => assert_eq!(
                err,
                Error::Invalid("copy=false requires owned frame buffer")
            ),
        }

        let (from_frame_view_rc, from_frame_view_c) =
            b2nd_from_cframe_c(&frame, frame.len() as i64, false);
        assert_eq!(from_frame_view_rc, BLOSC2_ERROR_INVALID_PARAM);
        assert!(from_frame_view_c.is_none());
        assert_eq!(b2nd_free_option_c(None), BLOSC2_ERROR_NULL_POINTER);
        assert_eq!(
            b2nd_free_option_c(Some(array.clone())),
            BLOSC2_ERROR_SUCCESS
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("array.b2frame");
        assert_eq!(b2nd_save(&array, &path), BLOSC2_ERROR_SUCCESS);
        assert!(path.is_dir());
        assert!(b2nd_save(&array, &path) < 0);
        assert_eq!(b2nd_open(&path).unwrap().to_dense_buffer().unwrap(), data);
        let append_path = dir.path().join("array-append.b2frame");
        let offset = b2nd_save_append(&array, &append_path);
        assert!(offset >= 0);
        assert!(b2nd_open_offset(&path, -1).is_err());
        assert_eq!(
            b2nd_open_offset(&append_path, offset)
                .unwrap()
                .to_dense_buffer()
                .unwrap(),
            data
        );
        assert_eq!(b2nd_open_c(&path).0, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            b2nd_open_c(dir.path().join("missing.b2frame")).0,
            BLOSC2_ERROR_FAILURE
        );
        let opened_negative_offset = b2nd_open_offset_c(&append_path, -1);
        assert_eq!(opened_negative_offset.0, BLOSC2_ERROR_FAILURE);
        assert!(opened_negative_offset.1.is_none());
        assert_eq!(
            b2nd_open_offset_c(dir.path().join("missing.b2frame"), 0).0,
            BLOSC2_ERROR_FAILURE
        );
        assert_eq!(
            b2nd_open_offset_c(&append_path, offset).0,
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_save(&array, dir.path().join("missing/array.b2frame")),
            BLOSC2_ERROR_FILE_OPEN
        );
        assert_eq!(
            b2nd_save_append(&array, dir.path().join("missing/array.b2frame")),
            i64::from(BLOSC2_ERROR_FILE_OPEN)
        );
        let from_schunk = b2nd_from_schunk(array.schunk.clone()).unwrap();
        assert_eq!(from_schunk.meta, meta);
        assert_eq!(
            b2nd_from_schunk_c(array.schunk.clone()).0,
            BLOSC2_ERROR_SUCCESS
        );
        let mut invalid_ndim_schunk = Schunk::new(cparams.clone(), DParams::default());
        let mut invalid_ndim_meta = meta.serialize().unwrap();
        invalid_ndim_meta[2] = (B2ND_MAX_DIM + 1) as u8;
        invalid_ndim_schunk
            .add_metalayer(B2ND_METALAYER_NAME, &invalid_ndim_meta)
            .unwrap();
        let (invalid_ndim_schunk_rc, invalid_ndim_schunk_array) =
            b2nd_from_schunk_c(invalid_ndim_schunk);
        assert_eq!(invalid_ndim_schunk_rc, BLOSC2_ERROR_FAILURE);
        assert!(invalid_ndim_schunk_array.is_none());
        assert_eq!(
            b2nd_get_slice_nchunks_vec(&array, &[1, 2], &[4, 6]).unwrap(),
            vec![0, 1, 2, 3]
        );
        assert_eq!(
            b2nd_get_slice_nchunks(&array, &[1, 2], &[4, 6]),
            (4, Some(vec![0, 1, 2, 3]))
        );
        assert_eq!(b2nd_get_slice_nchunks(&array, &[0, 0], &[0, 0]), (0, None));
        assert_eq!(b2nd_get_slice_nchunks(&array, &[1, 2], &[1, 2]), (0, None));
        assert_eq!(b2nd_get_slice_nchunks(&array, &[3, 4], &[3, 4]), (0, None));
        assert_eq!(b2nd_get_slice_nchunks(&array, &[2, 3], &[2, 3]), (0, None));
        assert_eq!(b2nd_get_slice_nchunks(&array, &[4, 6], &[4, 6]), (0, None));
        let empty_array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![0, 5], vec![0, 5], vec![0, 1], "|u1", 0).unwrap(),
            &[],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        assert_eq!(
            b2nd_get_slice_nchunks(&empty_array, &[0, 100], &[0, 101]),
            (0, None)
        );
        assert_eq!(
            b2nd_get_slice_nchunks(&empty_array, &[0, 0], &[0, 5]),
            (0, None)
        );

        let slice = b2nd_get_slice_cbuffer_vec(&array, &[1, 2], &[4, 6], &[3, 5]).unwrap();
        assert_eq!(
            slice,
            vec![8, 9, 10, 11, 0, 14, 15, 16, 17, 0, 20, 21, 22, 23, 0]
        );
        let mut slice_dest = vec![0u8; slice.len() + 2];
        assert_eq!(
            b2nd_get_slice_cbuffer(&array, &[1, 2], &[4, 6], &mut slice_dest, &[3, 5]),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_get_slice_cbuffer_c(
                &array,
                &[1, 2],
                &[4, 6],
                &mut slice_dest,
                &[3, 5],
                slice.len() as i64
            ),
            BLOSC2_ERROR_SUCCESS
        );
        slice_dest.fill(0xff);
        let slice_dest_len = slice_dest.len();
        assert_eq!(
            b2nd_get_slice_cbuffer_c(
                &array,
                &[1, 2],
                &[4, 6],
                &mut slice_dest,
                &[3, 5],
                slice_dest_len as i64
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(&slice_dest[..slice.len()], slice.as_slice());
        assert_eq!(&slice_dest[slice.len()..], &[0, 0]);
        let mut padded_slice_dest = vec![0xff; 5];
        assert_eq!(
            b2nd_get_slice_cbuffer_c(&array, &[0, 0], &[2, 2], &mut padded_slice_dest, &[2, 3], 5),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(padded_slice_dest, vec![0, 1, 0, 6, 7]);
        assert_eq!(
            b2nd_get_slice_cbuffer_c(&array, &[1, 2], &[4, 6], &mut slice_dest, &[3, 5], 13),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(&slice_dest[..slice.len()], slice.as_slice());
        assert_eq!(
            b2nd_get_slice_cbuffer(
                &array,
                &[1, 2],
                &[4, 6],
                &mut slice_dest[..slice.len() - 1],
                &[3, 5]
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );

        let dst_meta = B2ndMeta::new(vec![99, 99], vec![3, 2], vec![1, 1], "|u1", 0).unwrap();
        let slice_array = b2nd_get_slice(
            &array,
            &[1, 2],
            &[4, 6],
            dst_meta.clone(),
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        assert_eq!(
            b2nd_get_slice_c(
                &array,
                &[1, 2],
                &[4, 6],
                dst_meta.clone(),
                cparams.clone(),
                DParams::default(),
            )
            .0,
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(slice_array.shape(), &[3, 4]);
        assert_eq!(slice_array.chunkshape(), &[3, 2]);
        assert_eq!(
            slice_array.to_dense_buffer().unwrap(),
            vec![8, 9, 10, 11, 14, 15, 16, 17, 20, 21, 22, 23]
        );
        let (ctx_slice_rc, ctx_slice) = b2nd_get_slice_ctx_c(&mut ctx, &array, &[1, 2], &[4, 6]);
        assert_eq!(ctx_slice_rc, BLOSC2_ERROR_SUCCESS);
        let ctx_slice = ctx_slice.unwrap();
        assert_eq!(ctx.meta.shape, vec![3, 4]);
        assert_eq!(ctx_slice.shape(), &[3, 4]);
        assert_eq!(
            ctx_slice.to_dense_buffer().unwrap(),
            vec![8, 9, 10, 11, 14, 15, 16, 17, 20, 21, 22, 23]
        );
        assert_eq!(ctx_slice.schunk.metalayer("owner"), Some(&b"ctx"[..]));
        assert_eq!(
            b2nd_get_slice_ctx_c(&mut ctx, &array, &[3, 5], &[5, 7]).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(ctx.meta.shape, vec![2, 2]);
        let mut source_ctx_array = array.clone();
        source_ctx_array
            .schunk
            .add_metalayer("owner", b"src")
            .expect("source fixed metalayer");
        source_ctx_array
            .schunk
            .add_vlmetalayer("source-vl", b"payload")
            .expect("source VL metalayer");
        let (ctx_copy_rc, ctx_copy) = b2nd_copy_ctx_c(&mut ctx, &source_ctx_array);
        assert_eq!(ctx_copy_rc, BLOSC2_ERROR_SUCCESS);
        let ctx_copy = ctx_copy.unwrap();
        assert_eq!(ctx.meta.shape, vec![4, 6]);
        assert_eq!(ctx_copy.shape(), &[4, 6]);
        assert_eq!(b2nd_to_cbuffer_vec(&ctx_copy).unwrap(), data);
        assert_eq!(ctx_copy.schunk.metalayer("owner"), Some(&b"src"[..]));
        assert_eq!(
            ctx_copy.schunk.vlmetalayer("source-vl"),
            Some(&b"payload"[..])
        );
        let existing_ctx_path = dir.path().join("ctx-existing.b2frame");
        std::fs::write(&existing_ctx_path, b"exists").unwrap();
        ctx.meta.shape = vec![1, 1];
        ctx.storage = Some(B2ndStorage::contiguous_urlpath(&existing_ctx_path));
        assert_eq!(
            b2nd_copy_ctx_c(&mut ctx, &source_ctx_array).0,
            BLOSC2_ERROR_FILE_WRITE
        );
        assert_eq!(ctx.meta.shape, vec![4, 6]);
        assert_eq!(
            b2nd_get_slice_ctx_c(&mut ctx, &array, &[0, 0], &[0, 5]).0,
            BLOSC2_ERROR_FILE_WRITE
        );
        assert_eq!(ctx.meta.shape, vec![0, 5]);
        let mut storage_fail_concat_left = source_ctx_array.clone();
        assert_eq!(
            b2nd_concatenate_ctx_c(&mut ctx, &mut storage_fail_concat_left, &array, 0, true).0,
            BLOSC2_ERROR_FILE_WRITE
        );
        assert_eq!(ctx.meta.shape, vec![4, 6]);
        ctx.storage = None;
        let mut concat_left = source_ctx_array.clone();
        let (ctx_concat_rc, ctx_concat) =
            b2nd_concatenate_ctx_c(&mut ctx, &mut concat_left, &array, 0, true);
        assert_eq!(ctx_concat_rc, BLOSC2_ERROR_SUCCESS);
        let ctx_concat = ctx_concat.unwrap();
        assert_eq!(ctx.meta.shape, vec![4, 6]);
        assert_eq!(ctx_concat.shape(), &[8, 6]);
        assert_eq!(
            b2nd_to_cbuffer_vec(&ctx_concat).unwrap(),
            [data.as_slice(), data.as_slice()].concat()
        );
        assert_eq!(ctx_concat.schunk.metalayer("owner"), Some(&b"src"[..]));
        assert_eq!(
            ctx_concat.schunk.vlmetalayer("source-vl"),
            Some(&b"payload"[..])
        );
        let mut ctx_concat_in_place_left = source_ctx_array.clone();
        let (ctx_concat_in_place_rc, ctx_concat_in_place) =
            b2nd_concatenate_ctx_c(&mut ctx, &mut ctx_concat_in_place_left, &array, 0, false);
        assert_eq!(ctx_concat_in_place_rc, BLOSC2_ERROR_SUCCESS);
        let ctx_concat_in_place = ctx_concat_in_place.unwrap();
        assert_eq!(ctx_concat_in_place.shape(), &[8, 6]);
        assert_eq!(
            b2nd_to_cbuffer_vec(&ctx_concat_in_place).unwrap(),
            [data.as_slice(), data.as_slice()].concat()
        );
        assert_eq!(
            b2nd_to_cbuffer_vec(&ctx_concat_in_place_left).unwrap(),
            [data.as_slice(), data.as_slice()].concat()
        );
        let mut ctx_concat_axis_left = source_ctx_array.clone();
        let (ctx_concat_axis_rc, ctx_concat_axis) =
            b2nd_concatenate_ctx_axis_c(&mut ctx, &mut ctx_concat_axis_left, &array, 0, false);
        assert_eq!(ctx_concat_axis_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(ctx_concat_axis.unwrap().shape(), &[8, 6]);
        let previous_ctx_shape = ctx.meta.shape.clone();
        let incompatible_meta =
            B2ndMeta::new(vec![4, 5], vec![2, 3], vec![1, 3], "|u1", 0).unwrap();
        let incompatible = b2nd_from_cbuffer(
            incompatible_meta,
            &(0..20).collect::<Vec<u8>>(),
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        assert_eq!(
            b2nd_concatenate_ctx_c(&mut ctx, &mut concat_left, &incompatible, 0, true).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(ctx.meta.shape, previous_ctx_shape);
        assert_eq!(
            b2nd_concatenate_ctx_axis_c(&mut ctx, &mut concat_left, &array, -1, true).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(ctx.meta.shape, previous_ctx_shape);
        assert_eq!(
            b2nd_concatenate_axis_c(
                &mut concat_left,
                &array,
                -1,
                true,
                meta.clone(),
                cparams.clone(),
                DParams::default()
            )
            .0,
            BLOSC2_ERROR_INVALID_PARAM
        );

        let mut target = b2nd_zeros(meta, cparams.clone(), DParams::default()).unwrap();
        assert_eq!(
            b2nd_set_slice_cbuffer(&slice, &[3, 5], &[1, 2], &[4, 6], &mut target),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_set_slice_cbuffer_c(
                &slice,
                slice.len() as i64,
                &[3, 5],
                &[1, 2],
                &[4, 6],
                &mut target
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_set_slice_cbuffer_c(&slice, -1, &[3, 5], &[1, 2], &[4, 6], &mut target),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_set_slice_cbuffer(
                &slice[..slice.len() - 4],
                &[3, 4],
                &[1, 2],
                &[4, 6],
                &mut target
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        let mut expected = vec![0; 24];
        for row in 1..4 {
            for col in 2..6 {
                expected[row * 6 + col] = data[row * 6 + col];
            }
        }
        assert_eq!(target.to_dense_buffer().unwrap(), expected);

        let selected = b2nd_get_orthogonal_selection(&array, &[vec![0, 2], vec![1, 3]]).unwrap();
        assert_eq!(selected, vec![1, 3, 13, 15]);
        let selected_padded =
            b2nd_get_orthogonal_selection_cbuffer(&array, &[vec![0, 2], vec![1, 3]], &[2, 2])
                .unwrap();
        assert_eq!(selected_padded, vec![1, 3, 13, 15]);
        let mut selected_dest = vec![0u8; 4];
        assert_eq!(
            b2nd_get_orthogonal_selection_cbuffer_c(
                &array,
                &[vec![0, 2], vec![1, 3]],
                &mut selected_dest,
                &[2, 2],
                4,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(selected_dest, vec![1, 3, 13, 15]);
        let mut selected_dest_wide = vec![0xff; 6];
        assert_eq!(
            b2nd_get_orthogonal_selection_cbuffer_c(
                &array,
                &[vec![0, 2], vec![1, 3]],
                &mut selected_dest_wide,
                &[2, 2],
                6,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(selected_dest_wide, vec![1, 3, 13, 15, 0xff, 0xff]);
        selected_dest_wide.fill(0xff);
        assert_eq!(
            b2nd_get_orthogonal_selection_count_c(
                &array,
                &[vec![0, 2], vec![1, 3], vec![99]],
                2,
                &mut selected_dest_wide,
                &[2, 2],
                6,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(selected_dest_wide, vec![1, 3, 13, 15, 0xff, 0xff]);
        assert_eq!(
            b2nd_get_orthogonal_selection_count_c(
                &array,
                &[vec![0, 2], vec![1, 3]],
                3,
                &mut selected_dest_wide,
                &[2, 2],
                6,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        let rows_with_extra = [0, 2, 99];
        let cols_with_extra = [1, 3, 99];
        assert_eq!(
            b2nd_get_orthogonal_selection_c_sizes_c(
                &array,
                &[&rows_with_extra, &cols_with_extra],
                &[2, 2],
                &mut selected_dest,
                &[2, 2],
                4,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(selected_dest, vec![1, 3, 13, 15]);
        selected_dest.fill(0);
        assert_eq!(
            b2nd_get_orthogonal_selection_c(
                &array,
                &[&rows_with_extra, &cols_with_extra],
                &[2, 2],
                &mut selected_dest,
                &[2, 2],
                4,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(selected_dest, vec![1, 3, 13, 15]);
        assert_eq!(
            b2nd_get_orthogonal_selection_c_sizes_c(
                &array,
                &[&rows_with_extra, &cols_with_extra],
                &[4, 2],
                &mut selected_dest,
                &[2, 2],
                4,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_get_orthogonal_selection_cbuffer_c(
                &array,
                &[vec![0, 2], vec![1, 3]],
                &mut selected_dest,
                &[2, 2],
                3,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(selected_dest, vec![1, 3, 13, 15]);
        let padded_array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![3, 4], vec![2, 2], vec![1, 2], "|u1", 0).unwrap(),
            &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();
        let mut padded_dest = vec![0xaa; 6];
        for (buffersize, code) in [
            (4, BLOSC2_ERROR_INVALID_PARAM),
            (5, BLOSC2_ERROR_SUCCESS),
            (6, BLOSC2_ERROR_SUCCESS),
        ] {
            padded_dest.fill(0xaa);
            let rc = b2nd_get_orthogonal_selection_cbuffer_c(
                &padded_array,
                &[vec![0, 1], vec![0, 1]],
                &mut padded_dest,
                &[2, 3],
                buffersize,
            );
            assert_eq!(rc, code);
            let expected = match code {
                BLOSC2_ERROR_SUCCESS => [1, 2, 0xaa, 5, 6, 0xaa],
                _ => [0xaa; 6],
            };
            assert_eq!(padded_dest, expected);
        }
        let mut small_dest = vec![0u8; 2];
        assert_eq!(
            b2nd_get_orthogonal_selection_cbuffer_c(
                &padded_array,
                &[vec![0], vec![0, 1]],
                &mut small_dest,
                &[1, 2],
                1,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(small_dest, vec![0, 0]);
        b2nd_set_orthogonal_selection(&mut target, &[vec![0, 2], vec![1, 3]], &[90, 91, 92, 93])
            .unwrap();
        assert_eq!(
            b2nd_set_orthogonal_selection_cbuffer_c(
                &mut target,
                &[vec![0, 2], vec![1, 3]],
                &[2, 2],
                &[80, 81, 82, 83],
                4,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_set_orthogonal_selection_count_c(
                &mut target,
                &[vec![0, 2], vec![1, 3], vec![99]],
                2,
                &[2, 2],
                &[70, 71, 72, 73],
                4,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_set_orthogonal_selection_c_sizes_c(
                &mut target,
                &[&rows_with_extra, &cols_with_extra],
                &[2, 2],
                &[2, 2],
                &[60, 61, 62, 63],
                4,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_set_orthogonal_selection_c(
                &mut target,
                &[&rows_with_extra, &cols_with_extra],
                &[2, 2],
                &[2, 2],
                &[50, 51, 52, 53],
                4,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_set_orthogonal_selection_count_c(
                &mut target,
                &[vec![0, 2], vec![1, 3]],
                3,
                &[2, 2],
                &[1, 2, 3, 4],
                4,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_set_orthogonal_selection_cbuffer_c(
                &mut target,
                &[vec![0, 2], vec![1, 3]],
                &[2, 2],
                &[1, 2, 3],
                -1,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        let target_dense = b2nd_to_cbuffer_vec(&target).unwrap();
        assert_eq!(target_dense[1], 50);
        assert_eq!(target_dense[3], 51);
        assert_eq!(target_dense[13], 52);
        assert_eq!(target_dense[15], 53);

        let mut padded_target = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![3, 4], vec![2, 2], vec![1, 2], "|u1", 0).unwrap(),
            &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();
        let src = vec![9, 8, 0xaa, 7, 6, 0xaa];
        assert_eq!(
            b2nd_set_orthogonal_selection_cbuffer_c(
                &mut padded_target,
                &[vec![0, 1], vec![0, 1]],
                &[2, 3],
                &src,
                5,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_set_orthogonal_selection_cbuffer_c(
                &mut padded_target,
                &[vec![0, 1], vec![0, 1]],
                &[2, 2],
                &[9, 8, 7, 6],
                4,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_set_orthogonal_selection_cbuffer_c(
                &mut padded_target,
                &[vec![0, 1], vec![0, 1]],
                &[2, 3],
                &src,
                6,
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            padded_target.to_dense_buffer().unwrap(),
            vec![9, 8, 3, 4, 7, 6, 7, 8, 9, 10, 11, 12]
        );
        let before = padded_target.to_dense_buffer().unwrap();
        assert_eq!(
            b2nd_set_orthogonal_selection_cbuffer_c(
                &mut padded_target,
                &[vec![3], vec![0]],
                &[1, 1],
                &[99],
                1,
            ),
            BLOSC2_ERROR_INVALID_INDEX
        );
        assert_eq!(padded_target.to_dense_buffer().unwrap(), before);

        let mut edge_target = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![4, 2], vec![2, 2], vec![1, 2], "|u1", 0).unwrap(),
            &[1, 2, 3, 4, 5, 6, 7, 8],
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();
        let mut edge_dest = vec![0xff; 1];
        assert_eq!(
            b2nd_get_orthogonal_selection_cbuffer_c(
                &edge_target,
                &[vec![4], vec![0]],
                &mut edge_dest,
                &[1, 1],
                1,
            ),
            BLOSC2_ERROR_INVALID_INDEX
        );
        assert_eq!(edge_dest, vec![0xff]);
        let edge_before = edge_target.to_dense_buffer().unwrap();
        assert_eq!(
            b2nd_set_orthogonal_selection_cbuffer_c(
                &mut edge_target,
                &[vec![4], vec![0]],
                &[1, 1],
                &[99],
                1,
            ),
            BLOSC2_ERROR_INVALID_INDEX
        );
        assert_eq!(edge_target.to_dense_buffer().unwrap(), edge_before);

        let expanded = b2nd_expand_dims_final_c(&array, &[true, false, false], 3)
            .1
            .unwrap();
        assert_eq!(expanded.shape(), &[1, 4, 6]);
        // Leaving out trailing dimensions would give a view whose chunks have
        // another layout. C returns such a view, but it cannot be read.
        assert_eq!(
            b2nd_expand_dims_final_c(&array, &[true, false], 2).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert!(b2nd_expand_dims(&array, &[true, false]).is_err());
        assert_eq!(
            b2nd_expand_dims_c(&array, &[true, false]).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_expand_dims_final_c(&array, &[true, false, false, true], 3).0,
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_expand_dims_final_c(&array, &[false], 1).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_expand_dims_final_c(&array, &[true, false], 3).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_expand_dims_final_c(&array, &[false, false, false], 3).0,
            BLOSC2_ERROR_INVALID_PARAM
        );

        let copy_meta = B2ndMeta::new(vec![0, 0], vec![2, 3], vec![1, 3], "|u1", 0).unwrap();
        let copied = b2nd_copy(&array, copy_meta, cparams.clone(), DParams::default()).unwrap();
        assert_eq!(copied.shape(), array.shape());
        assert_eq!(b2nd_to_cbuffer_vec(&copied).unwrap(), data);
        assert_eq!(
            b2nd_copy_c(
                &array,
                B2ndMeta::new(vec![0, 0], vec![2, 3], vec![1, 3], "|u1", 0).unwrap(),
                cparams.clone(),
                DParams::default()
            )
            .0,
            BLOSC2_ERROR_SUCCESS
        );

        let one_d_meta = B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap();
        let mut concat_left = b2nd_from_cbuffer(
            one_d_meta.clone(),
            &[1, 2, 3, 4],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        let concat_right = b2nd_from_cbuffer(
            one_d_meta.clone(),
            &[5, 6, 7, 8],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        let (concat_rc, concat_result) = b2nd_concatenate_c(
            &mut concat_left,
            &concat_right,
            0,
            false,
            one_d_meta.clone(),
            cparams.clone(),
            DParams::default(),
        );
        assert_eq!(concat_rc, BLOSC2_ERROR_SUCCESS);
        let concat_result = concat_result.unwrap();
        assert_eq!(
            b2nd_to_cbuffer_vec(&concat_result).unwrap(),
            vec![1, 2, 3, 4, 5, 6, 7, 8]
        );
        assert_eq!(
            b2nd_to_cbuffer_vec(&concat_left).unwrap(),
            vec![1, 2, 3, 4, 5, 6, 7, 8]
        );
        let mut concat_alias_left = b2nd_from_cbuffer(
            one_d_meta.clone(),
            &[1, 2, 3, 4],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        let concat_alias_result = b2nd_concatenate(
            &mut concat_alias_left,
            &concat_right,
            0,
            false,
            one_d_meta.clone(),
            cparams.clone(),
            DParams::default(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            b2nd_to_cbuffer_vec(&concat_alias_result).unwrap(),
            vec![1, 2, 3, 4, 5, 6, 7, 8]
        );

        let mut one_d = b2nd_from_cbuffer(
            one_d_meta.clone(),
            &[1, 2, 3, 4],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        b2nd_insert(&mut one_d, &[9, 8], 0, 2).unwrap();
        assert_eq!(b2nd_to_cbuffer_vec(&one_d).unwrap(), vec![1, 2, 9, 8, 3, 4]);
        assert_eq!(
            b2nd_append_c(&mut one_d, &[7, 6, 99], 2, 0),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_to_cbuffer_vec(&one_d).unwrap(),
            vec![1, 2, 9, 8, 3, 4, 7, 6]
        );
        assert_eq!(
            b2nd_append_c(&mut one_d, &[1], -1, 0),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_append_axis_c(&mut one_d, &[1], 1, -1),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_append_c(&mut one_d, &[1], 2, 0),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(b2nd_delete_c(&mut one_d, 0, 2, 2), BLOSC2_ERROR_SUCCESS);
        assert_eq!(b2nd_to_cbuffer_vec(&one_d).unwrap(), vec![1, 2, 3, 4, 7, 6]);
        assert_eq!(
            b2nd_insert_c(&mut one_d, &[5, 6, 99], 2, 0, 4),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_to_cbuffer_vec(&one_d).unwrap(),
            vec![1, 2, 3, 4, 5, 6, 7, 6]
        );
        assert_eq!(
            b2nd_insert_c(&mut one_d, &[1], -1, 0, 0),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_insert_axis_c(&mut one_d, &[1], 1, -1, 0),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_insert_c(&mut one_d, &[1], 2, 0, 0),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(b2nd_delete_c(&mut one_d, 0, 4, 2), BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            b2nd_delete_axis_c(&mut one_d, -1, 0, 1),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_delete_c(&mut one_d, 0, -1, 1),
            BLOSC2_ERROR_INVALID_PARAM
        );
        // C-Blosc2 made the array larger before 3.4.2.
        assert_eq!(
            b2nd_delete_c(&mut one_d, 0, 6, -2),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_resize_c(&mut one_d, vec![4], None),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_resize_c(&mut one_d, vec![-1], None),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(b2nd_to_cbuffer_vec(&one_d).unwrap(), vec![1, 2, 3, 4]);

        let singleton_meta = B2ndMeta::new(vec![1, 4], vec![1, 2], vec![1, 1], "|u1", 0).unwrap();
        let singleton = b2nd_from_cbuffer(
            singleton_meta,
            &[1, 2, 3, 4],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        let squeezed = b2nd_squeeze(&singleton).unwrap();
        assert_eq!(squeezed.shape(), &[4]);
        let expanded = b2nd_expand_dims(&squeezed, &[true, false]).unwrap();
        assert_eq!(expanded.shape(), &[1, 4]);
        assert_eq!(
            b2nd_squeeze_index(&expanded, &[true, false])
                .unwrap()
                .shape(),
            &[4]
        );
        assert_eq!(
            b2nd_squeeze_index(&expanded, &[true, false, true])
                .unwrap()
                .shape(),
            &[4]
        );
        assert_eq!(
            b2nd_squeeze_index_c(&expanded, &[true, false, true]).0,
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_squeeze_index_c(&expanded, &[true]).0,
            BLOSC2_ERROR_INVALID_PARAM
        );

        let mut copied_region = vec![0u8; 9];
        assert_eq!(
            b2nd_copy_buffer2(
                2,
                1,
                &data,
                &[4, 6],
                &[1, 1],
                &[3, 4],
                &mut copied_region,
                &[3, 3],
                &[0, 0],
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(copied_region, vec![7, 8, 9, 13, 14, 15, 0, 0, 0]);
        assert!(b2nd_copy_buffer2_result(
            2,
            1,
            &data,
            &[4, 6],
            &[1, 1],
            &[3, 4],
            &mut copied_region,
            &[3, 3],
            &[0, 0],
        )
        .is_ok());
        assert_eq!(
            b2nd_copy_buffer2(
                1,
                1,
                &data,
                &[4, 6],
                &[1, 1],
                &[3, 4],
                &mut copied_region,
                &[3, 3],
                &[0, 0],
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_copy_buffer2(
                2,
                1,
                &data,
                &[4, 6],
                &[1, 1],
                &[3, 4],
                &mut copied_region[..5],
                &[3, 3],
                &[0, 0],
            ),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            b2nd_copy_buffer2(
                2,
                1,
                &data[..8],
                &[4, 6],
                &[1, 1],
                &[3, 4],
                &mut copied_region,
                &[3, 3],
                &[0, 0],
            ),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert!(b2nd_copy_buffer2_result(
            1,
            1,
            &data,
            &[4, 6],
            &[1, 1],
            &[3, 4],
            &mut copied_region,
            &[3, 3],
            &[0, 0],
        )
        .is_err());
        let mut copied_region_deprecated = vec![0u8; 9];
        assert_eq!(
            b2nd_copy_buffer(
                2,
                1,
                &data,
                &[4, 6],
                &[1, 1],
                &[3, 4],
                &mut copied_region_deprecated,
                &[3, 3],
                &[0, 0],
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(copied_region_deprecated, copied_region);
        assert!(b2nd_print_meta(&array).contains("shape: [4, 6]"));
        assert_eq!(b2nd_print_meta_c(&array), BLOSC2_ERROR_SUCCESS);
        let mut meta_dest = vec![0u8; 128];
        let meta_len = b2nd_print_meta_to_buffer_c(&array, &mut meta_dest, 128);
        assert!(meta_len > 0);
        let meta_text = std::str::from_utf8(&meta_dest[..meta_len as usize]).unwrap();
        assert!(meta_text.contains("b2nd metalayer parameters:"));
        assert!(meta_text.contains("Ndim:       2"));
        assert!(meta_text.contains("shape:      4, 6"));
        assert!(meta_text.contains("dtype: |u1"));
        assert!(!meta_text.contains("dtype_format"));
        let mut legacy_no_dtype = array.clone();
        let legacy_content = legacy_no_dtype
            .schunk
            .remove_metalayer(B2ND_METALAYER_NAME)
            .unwrap();
        let dtype_start = legacy_content.len() - (1 + 1 + 4 + array.meta.dtype.len());
        legacy_no_dtype
            .schunk
            .add_metalayer(CATERVA_METALAYER_NAME, &legacy_content[..dtype_start])
            .unwrap();
        let legacy_meta_len = b2nd_print_meta_to_buffer_c(&legacy_no_dtype, &mut meta_dest, 128);
        assert!(legacy_meta_len > 0);
        let legacy_meta_text = std::str::from_utf8(&meta_dest[..legacy_meta_len as usize]).unwrap();
        assert!(!legacy_meta_text.contains("dtype:"));
        assert!(legacy_meta_text.contains("blockshape: 1, 3"));
        let mut no_meta = array.clone();
        no_meta.schunk.remove_metalayer(B2ND_METALAYER_NAME);
        assert_eq!(
            b2nd_print_meta_c(&no_meta),
            crate::constants::BLOSC2_ERROR_METALAYER_NOT_FOUND
        );

        let scalar_meta = B2ndMeta::new(Vec::new(), Vec::new(), Vec::new(), "|u1", 0).unwrap();
        let scalar = b2nd_from_cbuffer(
            scalar_meta.clone(),
            &[7],
            CParams {
                typesize: 1,
                ..CParams::default()
            },
            DParams::default(),
        )
        .unwrap();
        let mut scalar_meta_dest = vec![0u8; 128];
        let scalar_meta_len = b2nd_print_meta_to_buffer_c(&scalar, &mut scalar_meta_dest, 128);
        assert!(scalar_meta_len > 0);
        let scalar_meta_text =
            std::str::from_utf8(&scalar_meta_dest[..scalar_meta_len as usize]).unwrap();
        assert!(scalar_meta_text.contains("Ndim:       0"));
        assert!(scalar_meta_text.contains("shape:      1"));
        assert!(scalar_meta_text.contains("chunkshape: 1"));
        assert!(scalar_meta_text.contains("blockshape: 1"));
        assert_eq!(
            b2nd_get_slice(
                &scalar,
                &[],
                &[],
                scalar_meta,
                CParams {
                    typesize: 1,
                    ..CParams::default()
                },
                DParams::default()
            )
            .unwrap()
            .to_dense_buffer()
            .unwrap(),
            vec![7]
        );
    }

    #[test]
    fn test_b2nd_resize_same_chunk_grid_zero_fills_new_cells() {
        let meta = B2ndMeta::new(vec![5], vec![3], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4, 5], cparams, DParams::default())
                .unwrap();
        let saved_head = array.schunk.chunk(0).unwrap().to_vec();
        let saved = replace_raw_chunk(&mut array, 1, &[4, 5, 9]);

        array.resize(vec![6]).unwrap();
        assert_eq!(array.schunk.chunk(0).unwrap(), saved_head);
        assert_ne!(array.schunk.chunk(1).unwrap(), saved.as_slice());
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 2, 3, 4, 5, 0]);
    }

    #[test]
    fn test_b2nd_resize_same_chunk_grid_zero_fills_multi_axis_growth() {
        let meta = B2ndMeta::new(vec![2, 2], vec![4, 4], vec![2, 2], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.chunksize = 16;
        schunk
            .add_metalayer(B2ND_METALAYER_NAME, &meta.serialize().unwrap())
            .unwrap();
        schunk
            .append_buffer(&[1, 2, 3, 4, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9])
            .unwrap();
        let mut array = B2ndArray::from_schunk(schunk).unwrap();

        array.resize(vec![3, 3]).unwrap();
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            vec![1, 2, 0, 3, 4, 0, 0, 0, 0]
        );
    }

    #[test]
    fn test_b2nd_resize_does_not_expose_block_only_padding() {
        let meta = B2ndMeta::new(vec![5], vec![5], vec![3], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.chunksize = 6;
        schunk
            .add_metalayer(B2ND_METALAYER_NAME, &meta.serialize().unwrap())
            .unwrap();
        schunk.append_buffer(&[1, 1, 1, 1, 1, 1]).unwrap();
        let mut array = B2ndArray::from_schunk(schunk).unwrap();

        array.resize(vec![6]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 1, 1, 1, 1, 0]);
    }

    #[test]
    fn test_b2nd_set_slice_then_resize_zero_fills_new_tail_cell() {
        let meta = B2ndMeta::new(vec![5], vec![3], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.chunksize = 3;
        schunk
            .add_metalayer(B2ND_METALAYER_NAME, &meta.serialize().unwrap())
            .unwrap();
        schunk.append_buffer(&[1, 2, 3]).unwrap();
        schunk.append_buffer(&[4, 5, 9]).unwrap();
        let mut array = B2ndArray::from_schunk(schunk).unwrap();

        array.set_slice(&[0], &[1], &[7]).unwrap();
        array.resize(vec![6]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), vec![7, 2, 3, 4, 5, 0]);
    }

    #[test]
    fn test_b2nd_set_slice_full_tail_chunk_clears_old_padding() {
        let meta = B2ndMeta::new(vec![5], vec![3], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.chunksize = 3;
        schunk
            .add_metalayer(B2ND_METALAYER_NAME, &meta.serialize().unwrap())
            .unwrap();
        schunk.append_buffer(&[1, 2, 3]).unwrap();
        schunk.append_buffer(&[4, 5, 9]).unwrap();
        let mut array = B2ndArray::from_schunk(schunk).unwrap();

        array.set_slice(&[3], &[5], &[7, 8]).unwrap();
        array.resize(vec![6]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 2, 3, 7, 8, 0]);
    }

    #[test]
    fn test_b2nd_set_slice_preserves_raw_untouched_chunks() {
        let meta = B2ndMeta::new(vec![6], vec![3], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4, 5, 6], cparams, DParams::default())
                .unwrap();
        let saved = replace_raw_chunk(&mut array, 1, &[4, 5, 6]);

        array.set_slice(&[0], &[1], &[9]).unwrap();
        assert_eq!(array.schunk.chunk(1).unwrap(), saved.as_slice());
        assert_eq!(array.to_dense_buffer().unwrap(), vec![9, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn test_b2nd_orthogonal_selection_cbuffer_and_bounds() {
        let meta = B2ndMeta::new(vec![3, 4], vec![2, 2], vec![1, 2], "<u2", 0).unwrap();
        let values: Vec<u16> = (0..12u16).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &u16_bytes(&values), cparams, DParams::default())
                .unwrap();
        array.schunk.add_metalayer("keep", b"fixed").unwrap();

        let selection = vec![vec![2, 0], vec![3, 1]];
        assert_eq!(
            array.select_orthogonal(&selection).unwrap(),
            u16_bytes(&[11, 9, 3, 1])
        );
        assert_eq!(
            array
                .orthogonal_selection_to_dense_buffer(&selection, &[2, 2])
                .unwrap(),
            u16_bytes(&[11, 9, 3, 1])
        );
        // Like in C, the buffer may be larger than the selection.
        assert_eq!(
            array
                .orthogonal_selection_to_dense_buffer(&selection, &[3, 3])
                .unwrap(),
            u16_bytes(&[11, 9, 0, 3, 1, 0, 0, 0, 0])
        );

        array
            .set_orthogonal_selection_from_dense_buffer(
                &selection,
                &[2, 2],
                &u16_bytes(&[100, 101, 102, 103]),
            )
            .unwrap();
        let mut expected = values.clone();
        expected[2 * 4 + 3] = 100;
        expected[2 * 4 + 1] = 101;
        expected[3] = 102;
        expected[1] = 103;
        assert_eq!(array.to_dense_buffer().unwrap(), u16_bytes(&expected));
        assert_eq!(array.schunk.metalayer("keep"), Some(&b"fixed"[..]));

        assert!(array.select_orthogonal(&[vec![-1], vec![0]]).is_err());
        assert!(array.select_orthogonal(&[vec![3], vec![0]]).is_err());
        assert!(array
            .orthogonal_selection_to_dense_buffer(&selection, &[1, 3])
            .is_err());
        for padded in [&[100, 101, 0, 102, 103, 0][..], &[100, 101, 0, 102, 103]] {
            array
                .set_orthogonal_selection_from_dense_buffer(&selection, &[2, 3], &u16_bytes(padded))
                .unwrap();
            assert_eq!(array.to_dense_buffer().unwrap(), u16_bytes(&expected));
        }
        assert!(array
            .set_orthogonal_selection_from_dense_buffer(
                &selection,
                &[2, 3],
                &u16_bytes(&[100, 101, 0, 102]),
            )
            .is_err());
        assert!(array
            .set_orthogonal_selection_from_dense_buffer(
                &selection,
                &[2, 2],
                &u16_bytes(&[100, 101, 102, 103, 104]),
            )
            .is_err());

        let before = array.to_dense_buffer().unwrap();
        assert_eq!(
            array
                .orthogonal_selection_to_dense_buffer(&[Vec::new(), vec![0]], &[0, 2])
                .unwrap(),
            Vec::<u8>::new()
        );
        array
            .set_orthogonal_selection(&[Vec::new(), vec![0]], &[])
            .unwrap();
        assert!(array
            .set_orthogonal_selection_from_dense_buffer(&[Vec::new(), vec![0]], &[0, 1], &[1, 2])
            .is_err());
        assert_eq!(array.to_dense_buffer().unwrap(), before);
    }

    #[test]
    fn test_b2nd_orthogonal_selection_copies_long_pieces() {
        let pieces = |blockshape: [i32; 3], channels: i64| {
            let meta = B2ndMeta::with_default_dtype(
                vec![16, 24, 4],
                vec![16, 24, 4],
                blockshape.into(),
                1,
            )
            .unwrap();
            let layout = B2ndLayout::new(&meta, 1).unwrap();
            let coords = [16, 24, channels].map(|len| (0..len as usize).collect::<Vec<_>>());
            let strides = byte_strides_i64(&[16, 24, channels], 1).unwrap();
            let plan = OrthogonalPlan::new(&meta, &layout, &coords, &strides).unwrap();
            let mut lengths = Vec::new();
            plan.for_each_chunk(&[1; 3], |_, runs| {
                plan.for_each_run(runs, |_, _, len| {
                    lengths.push(len);
                    Ok(())
                })
            })
            .unwrap();
            assert_eq!(lengths.iter().sum::<usize>(), 16 * 24 * channels as usize);
            lengths.dedup();
            lengths
        };
        // Rows of 8 pixels in a block, one block, and pixels without their last channel.
        assert_eq!(pieces([8, 8, 4], 4), [32]);
        assert_eq!(pieces([16, 24, 4], 4), [16 * 24 * 4]);
        assert_eq!(pieces([8, 24, 4], 4), [8 * 24 * 4]);
        assert_eq!(pieces([16, 24, 4], 3), [3]);
    }

    #[test]
    fn test_b2nd_orthogonal_selection_masks_untouched_blocks() {
        let meta = B2ndMeta::new(vec![4, 4], vec![4, 4], vec![2, 2], "|u1", 0).unwrap();
        let values: Vec<u8> = (0..16u8).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let dparams = DParams {
            postfilter: Some(count_orthogonal_postfilter),
            ..Default::default()
        };
        let array = B2ndArray::from_dense_buffer(meta, &values, cparams, dparams).unwrap();

        ORTHOGONAL_POSTFILTER_CALLS.store(0, Ordering::SeqCst);
        assert_eq!(
            array.select_orthogonal(&[vec![1], vec![1]]).unwrap(),
            vec![5]
        );
        assert_eq!(ORTHOGONAL_POSTFILTER_CALLS.load(Ordering::SeqCst), 1);

        ORTHOGONAL_POSTFILTER_CALLS.store(0, Ordering::SeqCst);
        assert_eq!(
            array
                .slice_to_dense_buffer(&[1, 1], &[2, 2], &[1, 1])
                .unwrap(),
            vec![5]
        );
        assert_eq!(ORTHOGONAL_POSTFILTER_CALLS.load(Ordering::SeqCst), 1);

        ORTHOGONAL_POSTFILTER_CALLS.store(0, Ordering::SeqCst);
        assert_eq!(
            array.select_orthogonal(&[vec![1, 3], vec![1, 3]]).unwrap(),
            vec![5, 7, 13, 15]
        );
        assert_eq!(ORTHOGONAL_POSTFILTER_CALLS.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn test_b2nd_orthogonal_set_preserves_raw_untouched_chunks() {
        let meta = B2ndMeta::new(vec![4, 4], vec![2, 2], vec![2, 2], "|u1", 0).unwrap();
        let values: Vec<u8> = (0..16u8).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &values, cparams, DParams::default()).unwrap();
        let saved = replace_raw_chunk(&mut array, 3, &[10, 11, 14, 15]);

        array
            .set_orthogonal_selection(&[vec![0], vec![0]], &[99])
            .unwrap();
        assert_eq!(array.schunk.chunk(3).unwrap(), saved.as_slice());

        let mut expected = values;
        expected[0] = 99;
        assert_eq!(array.to_dense_buffer().unwrap(), expected);
    }

    #[test]
    fn test_b2nd_resize_at_middle_insertion() {
        let meta = B2ndMeta::new(vec![4, 6], vec![2, 3], vec![1, 3], "<u2", 0).unwrap();
        let values: Vec<u16> = (0..24u16).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &u16_bytes(&values), cparams, DParams::default())
                .unwrap();

        array.resize_with_start(vec![6, 6], Some(&[2, 0])).unwrap();

        let mut expected = vec![0u16; 36];
        for row in 0..2 {
            for col in 0..6 {
                expected[row * 6 + col] = values[row * 6 + col];
            }
        }
        for row in 2..4 {
            for col in 0..6 {
                expected[(row + 2) * 6 + col] = values[row * 6 + col];
            }
        }
        assert_eq!(array.shape(), &[6, 6]);
        assert_eq!(array.to_dense_buffer().unwrap(), u16_bytes(&expected));
    }

    #[test]
    fn test_b2nd_resize_at_middle_insertion_preserves_surviving_raw_chunks() {
        let meta = B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default()).unwrap();
        let saved_tail = replace_raw_chunk(&mut array, 1, &[3, 4]);

        array.resize_with_start(vec![6], Some(&[2])).unwrap();

        assert_eq!(array.shape(), &[6]);
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 2, 0, 0, 3, 4]);
        let inserted = array.schunk.chunk_header(1).unwrap();
        assert_eq!(inserted.version, BLOSC2_VERSION_FORMAT_STABLE);
        assert_eq!(inserted.versionlz, BLOSC_BLOSCLZ_VERSION_FORMAT);
        assert_eq!(inserted.flags, BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE);
        assert_eq!(inserted.special_type(), BLOSC2_SPECIAL_ZERO);
        assert_eq!(inserted.cbytes as usize, BLOSC_EXTENDED_HEADER_LENGTH);
        assert_eq!(inserted.nbytes, 2);
        assert_eq!(array.schunk.chunk(2).unwrap(), saved_tail.as_slice());
    }

    #[test]
    fn test_b2nd_resize_at_middle_deletion_preserves_surviving_raw_chunks() {
        let meta = B2ndMeta::new(vec![6], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4, 5, 6], cparams, DParams::default())
                .unwrap();
        let saved_tail = replace_raw_chunk(&mut array, 2, &[5, 6]);

        array.resize_with_start(vec![4], Some(&[2])).unwrap();

        assert_eq!(array.shape(), &[4]);
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 2, 5, 6]);
        assert_eq!(array.schunk.chunk(1).unwrap(), saved_tail.as_slice());
    }

    /// Chunks of 2x2 items in a grid of the given shape.
    fn array_of_small_chunks(rows: i64, cols: i64) -> B2ndArray {
        let shape = vec![2 * rows, 2 * cols];
        let meta = B2ndMeta::new(shape, vec![2, 2], vec![1, 2], "|u1", 0).unwrap();
        let data: Vec<u8> = (0..4 * rows * cols).map(|i| i as u8).collect();
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap()
    }

    #[test]
    fn test_b2nd_resize_of_an_inner_axis_does_not_look_at_other_chunks() {
        // Of the 5 columns, the one that goes, if any. The last chunk is looked at too.
        for (cols, start, deleted) in [(4, 4, Some(2)), (4, 8, Some(4)), (6, 4, None)] {
            let mut array = array_of_small_chunks(6, 5);
            let mut places = Vec::new();
            for idx in 0..30 {
                if deleted == Some(idx % 5) {
                    continue;
                }
                if idx < 28 {
                    // Looking at it gives an error.
                    array.schunk.damage_chunk(idx, |bytes| bytes.truncate(3));
                }
                places.push(array.schunk.chunk(idx as i64).unwrap().as_ptr());
            }
            array
                .resize_with_start(vec![12, 2 * cols], Some(&[0, start]))
                .unwrap();
            assert_eq!(array.schunk.nbytes, 6 * cols * 4);
            let chunks = array.schunk.stored_chunks();
            let chunks = chunks.iter().enumerate();
            let kept = chunks.filter(|(idx, _)| deleted.is_some() || idx % 6 != 2);
            assert!(kept.map(|(_, chunk)| chunk.as_ptr()).eq(places));
        }
    }

    #[test]
    fn test_b2nd_random_resizes_keep_the_totals_right() {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut below = |limit: i64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 8) as i64 % limit
        };
        for _ in 0..40 {
            let mut array = array_of_small_chunks(1 + below(6), 1 + below(6));
            for _ in 0..12 {
                let mut shape = array.shape().to_vec();
                let axis = below(2) as usize;
                let old = shape[axis];
                shape[axis] = match below(3) {
                    0 => below(14),
                    1 => old + 2 * below(4),
                    _ => (old - 2 * below(4)).max(0),
                };
                // Anywhere, if whole chunks come or go there.
                let delta = (shape[axis] - old).abs();
                let last = old.min(shape[axis]) / 2;
                let mut start = [0, 0];
                start[axis] = 2 * below(last + 1);
                let is_whole = old % 2 == 0 && delta % 2 == 0 && shape[axis] > 0 && old > 0;
                let start = (is_whole && delta > 0).then_some(&start[..]);
                array.resize_with_start(shape.clone(), start).unwrap();

                let schunk = &array.schunk;
                let cbytes: usize = schunk.chunks().map(|c| c.unwrap().len()).sum();
                let count = (shape[0] + 1) / 2 * ((shape[1] + 1) / 2);
                assert_eq!(schunk.nchunks(), count);
                assert_eq!((schunk.nbytes, schunk.cbytes), (4 * count, cbytes as i64));
                let data = array.to_dense_buffer().unwrap();
                let frame = array.to_contiguous_frame().unwrap();
                let reopened =
                    B2ndArray::from_schunk(Schunk::from_contiguous_frame(&frame).unwrap());
                assert_eq!(reopened.unwrap().to_dense_buffer().unwrap(), data);
            }
        }
    }

    #[test]
    fn test_b2nd_resize_to_the_same_shape_does_nothing() {
        let mut array = array_of_small_chunks(3, 3);
        for idx in 0..9 {
            array.schunk.damage_chunk(idx, |bytes| bytes.truncate(3));
        }
        array.resize(vec![6, 6]).unwrap();
        array.resize_with_start(vec![6, 6], Some(&[2, 0])).unwrap();
        assert!(array.resize(vec![6, 6, 1]).is_err());

        // A file is not written again.
        let dir = tempfile::tempdir().unwrap();
        for sparse in [false, true] {
            let path = dir.path().join(format!("{sparse}"));
            let source = array_of_small_chunks(3, 3);
            match sparse {
                true => source.schunk.write_sparse_frame_dir(&path).unwrap(),
                false => source.schunk.to_file(path.to_str().unwrap()).unwrap(),
            }
            let modified = || std::fs::metadata(&path).unwrap().modified().unwrap();
            let before = modified();
            let mut array = B2ndArray::open(&path).unwrap();
            array.resize(vec![6, 6]).unwrap();
            assert_eq!(modified(), before);
        }
    }

    #[test]
    fn test_b2nd_insert_preserves_surviving_raw_chunks() {
        let meta = B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default()).unwrap();
        let saved_tail = replace_raw_chunk(&mut array, 1, &[3, 4]);

        array.insert(0, 2, &[2], &[7, 8]).unwrap();

        assert_eq!(array.shape(), &[6]);
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 2, 7, 8, 3, 4]);
        assert_eq!(array.schunk.chunk(2).unwrap(), saved_tail.as_slice());
    }

    #[test]
    fn test_b2nd_delete_preserves_surviving_raw_chunks() {
        let meta = B2ndMeta::new(vec![6], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4, 5, 6], cparams, DParams::default())
                .unwrap();
        let saved_tail = replace_raw_chunk(&mut array, 2, &[5, 6]);

        array.delete(0, 2, 2).unwrap();

        assert_eq!(array.shape(), &[4]);
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 2, 5, 6]);
        assert_eq!(array.schunk.chunk(1).unwrap(), saved_tail.as_slice());
    }

    #[test]
    fn test_b2nd_insert_invalid_buffer_len_is_atomic() {
        let meta = B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default()).unwrap();
        let before_shape = array.shape().to_vec();
        let before_data = array.to_dense_buffer().unwrap();
        let before_nchunks = array.schunk.nchunks();

        assert_eq!(
            array.insert(0, 2, &[2], &[7]).err(),
            Some(Error::Invalid(
                "B2ND insert buffer size does not match buffer shape and typesize"
            ))
        );

        assert_eq!(array.shape(), before_shape.as_slice());
        assert_eq!(array.to_dense_buffer().unwrap(), before_data);
        assert_eq!(array.schunk.nchunks(), before_nchunks);
    }

    #[test]
    fn test_b2nd_set_slice_multi_chunk_write_failure_is_atomic() {
        let _guard = CONTEXT_B2ND_FILTER_LOCK.lock().unwrap();
        let meta = B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default()).unwrap();
        let before_data = array.to_dense_buffer().unwrap();
        let before_chunks = array.schunk.chunks().collect::<Vec<_>>();
        array.schunk.cparams.prefilter = Some(fail_on_selected_chunk_prefilter);
        FAIL_PREFILTER_NCHUNK.store(1, Ordering::SeqCst);

        assert_eq!(
            array.set_slice(&[0], &[4], &[9, 9, 8, 8]).err(),
            Some(Error::Chunk("Execution of prefilter function failed"))
        );

        FAIL_PREFILTER_NCHUNK.store(-1, Ordering::SeqCst);
        array.schunk.cparams.prefilter = None;
        assert_eq!(array.to_dense_buffer().unwrap(), before_data);
        assert_eq!(array.schunk.chunks().collect::<Vec<_>>(), before_chunks);
    }

    #[test]
    fn test_b2nd_set_orthogonal_selection_multi_chunk_write_failure_is_atomic() {
        let _guard = CONTEXT_B2ND_FILTER_LOCK.lock().unwrap();
        let meta = B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default()).unwrap();
        let before_data = array.to_dense_buffer().unwrap();
        let before_chunks = array.schunk.chunks().collect::<Vec<_>>();
        array.schunk.cparams.prefilter = Some(fail_on_selected_chunk_prefilter);
        FAIL_PREFILTER_NCHUNK.store(1, Ordering::SeqCst);

        assert_eq!(
            array
                .set_orthogonal_selection(&[vec![0, 1, 2, 3]], &[9, 9, 8, 8])
                .err(),
            Some(Error::Chunk("Execution of prefilter function failed"))
        );

        FAIL_PREFILTER_NCHUNK.store(-1, Ordering::SeqCst);
        array.schunk.cparams.prefilter = None;
        assert_eq!(array.to_dense_buffer().unwrap(), before_data);
        assert_eq!(array.schunk.chunks().collect::<Vec<_>>(), before_chunks);
    }

    #[test]
    fn test_b2nd_insert_write_failure_after_resize_is_atomic() {
        let meta = B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default()).unwrap();
        let before_shape = array.shape().to_vec();
        let before_data = array.to_dense_buffer().unwrap();
        let before_chunks = array.schunk.chunks().collect::<Vec<_>>();
        let before_nchunks = array.schunk.nchunks();
        array.schunk.cparams.prefilter = Some(always_fail_prefilter);

        assert_eq!(
            array.insert(0, 2, &[2], &[7, 8]).err(),
            Some(Error::Chunk("Execution of prefilter function failed"))
        );

        array.schunk.cparams.prefilter = None;
        assert_eq!(array.shape(), before_shape.as_slice());
        assert_eq!(array.to_dense_buffer().unwrap(), before_data);
        assert_eq!(array.schunk.nchunks(), before_nchunks);
        assert_eq!(array.schunk.chunks().collect::<Vec<_>>(), before_chunks);
    }

    #[test]
    fn test_b2nd_failed_insert_keeps_the_frame_after_it() {
        let meta = B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default()).unwrap();
        let frame = array.schunk.to_contiguous_frame().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("two.b2frame");
        std::fs::write(&path, [&frame[..], b"after"].concat()).unwrap();

        let mut opened = B2ndArray::open_frame_at(&path, 0).unwrap();
        opened.schunk.cparams.prefilter = Some(always_fail_prefilter);
        assert!(opened.insert(0, 2, &[2], &[7, 8]).is_err());
        assert_eq!(opened.to_dense_buffer().unwrap(), [1, 2, 3, 4]);
        let restored = B2ndArray::open_frame_at(&path, 0).unwrap();
        assert_eq!(restored.to_dense_buffer().unwrap(), [1, 2, 3, 4]);
        assert!(std::fs::read(&path).unwrap().ends_with(b"after"));
    }

    #[test]
    fn test_b2nd_view_changes_reach_the_frame_with_a_chunk_delete() {
        let meta = B2ndMeta::new(vec![1, 12], vec![1, 4], vec![1, 4], "|u1", 0).unwrap();
        let data: Vec<u8> = (0..12).collect();
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let array = B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("view.b2frame");
        array.schunk.to_file(path.to_str().unwrap()).unwrap();

        let mut opened = B2ndArray::open_frame_at(&path, 0).unwrap();
        let mut view = opened.squeeze_view().unwrap();
        view.set_slice(&[4], &[8], &[200; 4]).unwrap();
        opened.schunk.delete_chunk(0).unwrap();
        let expected = [200, 200, 200, 200, 8, 9, 10, 11];
        assert_eq!(opened.schunk.decompress_all().unwrap(), expected);
        let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(reopened.decompress_all().unwrap(), expected);
    }

    #[test]
    fn test_b2nd_c_zero_item_slice_returns_before_source_bounds() {
        let meta = B2ndMeta::new(vec![0, 5], vec![0, 5], vec![0, 1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta.clone(), &[], cparams.clone(), DParams::default())
                .unwrap();
        let mut dest = vec![0xff; 4];
        let mut dense_dest = vec![0xff; 4];

        assert_eq!(
            b2nd_to_cbuffer(&array, &mut dense_dest),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(dense_dest, vec![0xff; 4]);
        assert_eq!(
            b2nd_to_cbuffer_c(&array, &mut dense_dest, 4),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(dense_dest, vec![0xff; 4]);

        assert_eq!(
            b2nd_get_slice_cbuffer_c(&array, &[0, 100], &[0, 101], &mut dest, &[0, 1], 4),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(dest, vec![0; 4]);
        dest.fill(0xff);
        assert_eq!(
            b2nd_get_slice_cbuffer_c(&array, &[0, 0], &[0, 5], &mut dest, &[0, 5], 4),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(dest, vec![0; 4]);
        assert_eq!(
            b2nd_set_slice_cbuffer_c(&[], 0, &[0, 1], &[0, 100], &[0, 101], &mut array),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_set_slice_cbuffer_c(&[], -1, &[0, 1], &[0, 100], &[0, 101], &mut array),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            b2nd_set_slice_cbuffer_c(&[], 0, &[0, 5], &[0, 0], &[0, 5], &mut array),
            BLOSC2_ERROR_SUCCESS
        );

        let (ctx_rc, ctx) = b2nd_create_ctx_c(
            meta,
            cparams,
            DParams::default(),
            vec![("owner".to_string(), b"ctx".to_vec())],
        );
        assert_eq!(ctx_rc, BLOSC2_ERROR_SUCCESS);
        let mut ctx = ctx.unwrap();
        let (slice_rc, slice) = b2nd_get_slice_ctx_c(&mut ctx, &array, &[0, 100], &[0, 101]);
        assert_eq!(slice_rc, BLOSC2_ERROR_SUCCESS);
        let slice = slice.unwrap();
        assert_eq!(ctx.meta.shape, vec![0, 1]);
        assert_eq!(slice.shape(), &[0, 1]);
        assert_eq!(slice.to_dense_buffer().unwrap(), Vec::<u8>::new());
        assert_eq!(slice.schunk.metalayer("owner"), Some(&b"ctx"[..]));

        let (slice_rc, slice) = b2nd_get_slice_ctx_c(&mut ctx, &array, &[0, 0], &[0, 5]);
        assert_eq!(slice_rc, BLOSC2_ERROR_SUCCESS);
        let slice = slice.unwrap();
        assert_eq!(ctx.meta.shape, vec![0, 5]);
        assert_eq!(slice.shape(), &[0, 5]);
        assert_eq!(slice.to_dense_buffer().unwrap(), Vec::<u8>::new());
        assert_eq!(slice.schunk.metalayer("owner"), Some(&b"ctx"[..]));
    }

    #[test]
    fn test_b2nd_c_zero_item_slice_on_nonempty_array_returns_before_source_bounds() {
        let meta = B2ndMeta::new(vec![4, 6], vec![2, 3], vec![1, 3], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let data: Vec<u8> = (0..24).collect();
        let mut array =
            B2ndArray::from_dense_buffer(meta.clone(), &data, cparams.clone(), DParams::default())
                .unwrap();
        let before = array.to_dense_buffer().unwrap();
        let start = [0, 100];
        let stop = [0, 101];
        let buffershape = [0, 1];

        let mut dest = vec![0xff; 4];
        assert_eq!(
            b2nd_get_slice_cbuffer_c(&array, &start, &stop, &mut dest, &buffershape, 4),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(dest, vec![0; 4]);
        dest.fill(0xff);
        assert_eq!(
            b2nd_get_slice_cbuffer(&array, &start, &stop, &mut dest, &buffershape),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(dest, vec![0; 4]);

        assert_eq!(
            b2nd_set_slice_cbuffer(&[], &buffershape, &start, &stop, &mut array),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            b2nd_set_slice_cbuffer_c(&[], 0, &buffershape, &start, &stop, &mut array),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(array.to_dense_buffer().unwrap(), before);

        let slice_meta = B2ndMeta::new(vec![99, 99], vec![2, 3], vec![1, 3], "|u1", 0).unwrap();
        let slice = b2nd_get_slice(
            &array,
            &start,
            &stop,
            slice_meta.clone(),
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        assert_eq!(slice.shape(), &[0, 1]);
        assert_eq!(slice.to_dense_buffer().unwrap(), Vec::<u8>::new());
        let (slice_rc, slice) = b2nd_get_slice_c(
            &array,
            &start,
            &stop,
            slice_meta,
            cparams.clone(),
            DParams::default(),
        );
        assert_eq!(slice_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(slice.unwrap().shape(), &[0, 1]);

        let (ctx_rc, ctx) = b2nd_create_ctx_c(meta, cparams, DParams::default(), Vec::new());
        assert_eq!(ctx_rc, BLOSC2_ERROR_SUCCESS);
        let mut ctx = ctx.unwrap();
        let (ctx_slice_rc, ctx_slice) = b2nd_get_slice_ctx_c(&mut ctx, &array, &start, &stop);
        assert_eq!(ctx_slice_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(ctx.meta.shape, vec![0, 1]);
        assert_eq!(ctx_slice.unwrap().shape(), &[0, 1]);
    }

    #[test]
    fn test_b2nd_append_invalid_buffer_len_is_atomic() {
        let meta = B2ndMeta::new(vec![4], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default()).unwrap();
        let before_shape = array.shape().to_vec();
        let before_data = array.to_dense_buffer().unwrap();
        let before_nchunks = array.schunk.nchunks();

        assert_eq!(
            array.append(0, &[2], &[9]).err(),
            Some(Error::Invalid(
                "B2ND insert buffer size does not match buffer shape and typesize"
            ))
        );

        assert_eq!(array.shape(), before_shape.as_slice());
        assert_eq!(array.to_dense_buffer().unwrap(), before_data);
        assert_eq!(array.schunk.nchunks(), before_nchunks);
    }

    #[test]
    fn test_b2nd_append_cbuffer_mirrors_c_full_chunk_path_with_extra_tail_chunk() {
        let meta = B2ndMeta::new(vec![2, 5], vec![2, 3], vec![2, 3], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array = B2ndArray::from_dense_buffer(
            meta,
            &(0..10u8).collect::<Vec<_>>(),
            cparams,
            DParams::default(),
        )
        .unwrap();

        assert_eq!(
            b2nd_append_c(&mut array, &[10, 11, 12, 13, 14, 15], 6, 0),
            BLOSC2_ERROR_SUCCESS
        );

        assert_eq!(array.shape(), &[4, 5]);
        assert_eq!(array.schunk.nchunks(), 5);
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
        );
    }

    #[test]
    fn test_b2nd_attached_full_chunk_append_failure_is_atomic() {
        let meta = B2ndMeta::new(vec![2], vec![2], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2], cparams, DParams::default()).unwrap();
        array.schunk.set_storage(FrameStorage::Contiguous);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached.b2frame");
        array.save(&path).unwrap();
        let mut opened = B2ndArray::open(&path).unwrap();
        let before_shape = opened.shape().to_vec();
        let before_data = opened.to_dense_buffer().unwrap();
        let before_nchunks = opened.schunk.nchunks();
        let moved = dir.path().join("moved.b2frame");
        std::fs::rename(&path, &moved).unwrap();
        std::fs::create_dir(&path).unwrap();

        assert!(matches!(
            opened.append(0, &[2], &[3, 4]),
            Err(Error::Io {
                what: "Failed to open the attached frame",
                ..
            })
        ));
        assert_eq!(opened.shape(), before_shape.as_slice());
        assert_eq!(opened.to_dense_buffer().unwrap(), before_data);
        assert_eq!(opened.schunk.nchunks(), before_nchunks);

        std::fs::remove_dir(&path).unwrap();
        // A file that is gone is not made again.
        assert!(opened.schunk.update_buffer(0, &[7, 8]).is_err());
        assert!(!path.exists());

        std::fs::rename(&moved, &path).unwrap();
        opened.schunk.update_buffer(0, &[7, 8]).unwrap();
        let reopened = B2ndArray::open(&path).unwrap();
        assert_eq!(reopened.to_dense_buffer().unwrap(), vec![7, 8]);
        opened.append(0, &[2], &[3, 4]).unwrap();
        let reopened = B2ndArray::open(&path).unwrap();
        assert_eq!(reopened.to_dense_buffer().unwrap(), vec![7, 8, 3, 4]);
    }

    #[test]
    fn dense_append_fills_partial_tail_before_starting_a_new_chunk() {
        let mut array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![3], vec![2], vec![1], "|u1", 0).unwrap(),
            &[1, 2, 3],
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();
        array.append(0, &[2], &[4, 5]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), [1, 2, 3, 4, 5]);
        array.append_dense_buffer(0, &[6, 7]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), [1, 2, 3, 4, 5, 6, 7]);
    }

    #[test]
    fn test_b2nd_append_full_chunk_uses_direct_chunk_path() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![2, 3], vec![2, 3], vec![2, 3], "|u1", 0).unwrap(),
            &[1, 2, 3, 4, 5, 6],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        let first_raw = array.schunk.chunk(0).unwrap().to_vec();
        let appended = [7, 8, 9, 10, 11, 12];

        array.append(0, &[2, 3], &appended).unwrap();

        let mut expected = Schunk::new(cparams, DParams::default());
        expected.append_chunk(&first_raw).unwrap();
        expected.append_buffer(&appended).unwrap();
        assert_eq!(array.shape(), &[4, 3]);
        assert_eq!(array.schunk.nchunks(), 2);
        assert_eq!(array.schunk.chunk(0).unwrap(), first_raw);
        assert_eq!(array.schunk.chunk(1).unwrap(), expected.chunk(1).unwrap());
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
        );
    }

    #[test]
    fn test_b2nd_insert_c_shape_cases() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let shape = [12usize, 10, 14];
        let data: Vec<u8> = (0..shape.iter().product::<usize>())
            .map(|idx| (idx % 251) as u8)
            .collect();
        let inserted_shape = [12usize, 10, 18];
        let inserted: Vec<u8> = (0..inserted_shape.iter().product::<usize>())
            .map(|idx| (idx % 253) as u8)
            .collect();
        let mut array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![12, 10, 14], vec![3, 5, 9], vec![3, 4, 4], "|u1", 0).unwrap(),
            &data,
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        array.insert(2, 9, &[12, 10, 18], &inserted).unwrap();
        assert_eq!(array.shape(), &[12, 10, 32]);
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            insert_axis_expected(&data, &shape, 2, 9, 18, &inserted)
        );
        assert_eq!(
            array
                .slice_to_dense_buffer(&[0, 0, 9], &[12, 10, 27], &[12, 10, 18])
                .unwrap(),
            inserted
        );

        let shape = [10usize, 10, 5, 5];
        let data: Vec<u8> = (0..shape.iter().product::<usize>())
            .map(|idx| (idx % 251) as u8)
            .collect();
        let inserted_shape = [10usize, 10, 5, 30];
        let inserted: Vec<u8> = (0..inserted_shape.iter().product::<usize>())
            .map(|idx| (idx % 253) as u8)
            .collect();
        let mut array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(
                vec![10, 10, 5, 5],
                vec![5, 7, 3, 3],
                vec![2, 2, 1, 1],
                "|u1",
                0,
            )
            .unwrap(),
            &data,
            cparams,
            DParams::default(),
        )
        .unwrap();
        array.insert(3, 3, &[10, 10, 5, 30], &inserted).unwrap();
        assert_eq!(array.shape(), &[10, 10, 5, 35]);
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            insert_axis_expected(&data, &shape, 3, 3, 30, &inserted)
        );
    }

    #[test]
    fn test_b2nd_delete_c_shape_cases() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let mut array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![10], vec![3], vec![2], "|u1", 0).unwrap(),
            &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        array.delete(0, 5, 5).unwrap();
        assert_eq!(array.shape(), &[5]);
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 2, 3, 4, 5]);
        assert_eq!(array.schunk.nchunks(), 2);

        let shape = [12usize, 10, 32];
        let data: Vec<u8> = (0..shape.iter().product::<usize>())
            .map(|idx| (idx % 251) as u8)
            .collect();
        let mut array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![12, 10, 32], vec![3, 5, 9], vec![3, 4, 4], "|u1", 0).unwrap(),
            &data,
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        array.delete(2, 9, 18).unwrap();
        assert_eq!(array.shape(), &[12, 10, 14]);
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            delete_axis_expected(&data, &shape, 2, 9, 18)
        );

        let shape = [10usize, 10, 5, 35];
        let data: Vec<u8> = (0..shape.iter().product::<usize>())
            .map(|idx| (idx % 251) as u8)
            .collect();
        let mut array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(
                vec![10, 10, 5, 35],
                vec![5, 7, 3, 3],
                vec![2, 2, 1, 1],
                "|u1",
                0,
            )
            .unwrap(),
            &data,
            cparams,
            DParams::default(),
        )
        .unwrap();
        array.delete(3, 3, 30).unwrap();
        assert_eq!(array.shape(), &[10, 10, 5, 5]);
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            delete_axis_expected(&data, &shape, 3, 3, 30)
        );
    }

    #[test]
    fn test_b2nd_append_empty_c_shape_cases() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let data: Vec<u8> = (0..13u8).collect();
        let mut array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![0], vec![3], vec![3], "|u1", 0).unwrap(),
            &[],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        array.append(0, &[13], &data).unwrap();
        assert_eq!(array.shape(), &[13]);
        assert_eq!(array.to_dense_buffer().unwrap(), data);

        for (chunkshape, blockshape) in [
            (vec![6, 6], vec![6, 6]),
            (vec![6, 6], vec![3, 6]),
            (vec![6, 6], vec![4, 6]),
        ] {
            let data: Vec<u8> = (0..(13 * 6)).map(|idx| (idx % 251) as u8).collect();
            let mut array = B2ndArray::from_dense_buffer(
                B2ndMeta::new(vec![0, 6], chunkshape, blockshape, "|u1", 0).unwrap(),
                &[],
                cparams.clone(),
                DParams::default(),
            )
            .unwrap();
            array.append(0, &[13, 6], &data).unwrap();
            assert_eq!(array.shape(), &[13, 6]);
            assert_eq!(array.to_dense_buffer().unwrap(), data);
        }

        let mut array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![4, 2], vec![2, 3], vec![2, 3], "|u1", 0).unwrap(),
            &[1, 2, 3, 4, 5, 6, 7, 8],
            cparams.clone(),
            DParams::default(),
        )
        .unwrap();
        assert_eq!(
            b2nd_append_c(&mut array, &[9, 10, 0, 11, 12, 0], 6, 0),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(array.shape(), &[6, 2]);
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
        );

        let mut unaligned = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![3, 2], vec![2, 3], vec![2, 3], "|u1", 0).unwrap(),
            &[1, 2, 3, 4, 5, 6],
            cparams,
            DParams::default(),
        )
        .unwrap();
        assert_eq!(
            b2nd_append_c(&mut unaligned, &[7, 8, 0, 9, 10, 0], 6, 0),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(unaligned.shape(), &[5, 2]);
        assert_eq!(
            unaligned.to_dense_buffer().unwrap(),
            vec![1, 2, 3, 4, 5, 6, 0, 0, 7, 8]
        );

        let mut zero_extent = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![2, 2], vec![2, 2], vec![1, 1], "|u1", 0).unwrap(),
            &[1, 2, 3, 4],
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();
        assert!(zero_extent.append(0, &[0, 2], &[9, 9]).is_err());
        assert!(zero_extent.insert(1, 1, &[2, 0], &[9, 9]).is_err());
        zero_extent.append(0, &[0, 2], &[]).unwrap();
        assert_eq!(zero_extent.to_dense_buffer().unwrap(), vec![1, 2, 3, 4]);
    }

    #[test]
    fn test_b2nd_tail_insert_delete_matches_resize_without_start() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let shape = [5usize, 3];
        let data: Vec<u8> = (0..shape.iter().product::<usize>())
            .map(|idx| (idx + 1) as u8)
            .collect();
        let inserted_shape = [2usize, 3];
        let inserted: Vec<u8> = (100..106u8).collect();
        let mut array = B2ndArray::from_dense_buffer(
            B2ndMeta::new(vec![5, 3], vec![3, 2], vec![2, 1], "|u1", 0).unwrap(),
            &data,
            cparams,
            DParams::default(),
        )
        .unwrap();

        array.insert(0, 5, &[2, 3], &inserted).unwrap();
        assert_eq!(array.shape(), &[7, 3]);
        assert_eq!(
            array.to_dense_buffer().unwrap(),
            insert_axis_expected(&data, &shape, 0, 5, 2, &inserted)
        );
        assert_eq!(array.schunk.nchunks(), 6);

        array.delete(0, 5, 2).unwrap();
        assert_eq!(array.shape(), &[5, 3]);
        assert_eq!(array.to_dense_buffer().unwrap(), data);
        assert_eq!(inserted_shape.iter().product::<usize>(), inserted.len());
    }

    #[test]
    fn test_b2nd_resize_tail_append_preserves_partial_tail_chunk() {
        let meta = B2ndMeta::new(vec![5], vec![3], vec![1], "|u1", 0).unwrap();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4, 5], cparams, DParams::default())
                .unwrap();
        let saved_tail = replace_raw_chunk(&mut array, 1, &[4, 5, 0]);

        array.resize(vec![7]).unwrap();

        assert_eq!(array.shape(), &[7]);
        assert_eq!(array.to_dense_buffer().unwrap(), vec![1, 2, 3, 4, 5, 0, 0]);
        assert_eq!(array.schunk.chunk(1).unwrap(), saved_tail.as_slice());
        assert_eq!(array.schunk.nchunks(), 3);
    }

    #[test]
    fn test_b2nd_resize_multi_axis_chunk_predicate() {
        let meta = B2ndMeta::new(vec![4, 4], vec![2, 2], vec![1, 1], "|u1", 0).unwrap();
        let values: Vec<u8> = (0..16u8).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &values, cparams, DParams::default()).unwrap();
        let saved_bottom_right = replace_raw_chunk(&mut array, 3, &[10, 11, 14, 15]);

        array.resize_with_start(vec![6, 6], Some(&[2, 2])).unwrap();

        let mut expected = vec![0u8; 36];
        for row in 0..2 {
            for col in 0..2 {
                expected[row * 6 + col] = values[row * 4 + col];
            }
            for col in 2..4 {
                expected[row * 6 + col + 2] = values[row * 4 + col];
            }
        }
        for row in 2..4 {
            for col in 0..2 {
                expected[(row + 2) * 6 + col] = values[row * 4 + col];
            }
            for col in 2..4 {
                expected[(row + 2) * 6 + col + 2] = values[row * 4 + col];
            }
        }

        assert_eq!(array.shape(), &[6, 6]);
        assert_eq!(array.to_dense_buffer().unwrap(), expected);
        assert_eq!(
            array.schunk.chunk(8).unwrap(),
            saved_bottom_right.as_slice()
        );
    }

    #[test]
    fn test_b2nd_resize_at_middle_deletion_and_validation() {
        let meta = B2ndMeta::new(vec![6, 6], vec![2, 3], vec![1, 3], "<u2", 0).unwrap();
        let values: Vec<u16> = (0..36u16).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &u16_bytes(&values), cparams, DParams::default())
                .unwrap();

        assert!(array.resize_with_start(vec![8, 6], Some(&[1, 0])).is_err());
        assert!(array.resize_with_start(vec![8, 6], Some(&[-2, 0])).is_err());
        assert!(array.resize_with_start(vec![8, 6], Some(&[2])).is_err());
        assert!(array.resize_with_start(vec![8], Some(&[2, 0])).is_err());

        array.resize_with_start(vec![4, 6], Some(&[2, 0])).unwrap();

        let mut expected = Vec::new();
        for row in 0..2 {
            for col in 0..6 {
                expected.push(values[row * 6 + col]);
            }
        }
        for row in 4..6 {
            for col in 0..6 {
                expected.push(values[row * 6 + col]);
            }
        }
        assert_eq!(array.shape(), &[4, 6]);
        assert_eq!(array.to_dense_buffer().unwrap(), u16_bytes(&expected));
    }

    /// Like [`B2ndArray::from_schunk`], without the check that all chunks fit the metadata.
    /// Users can make such an array by changing its public fields.
    fn array_of_any_schunk(schunk: Schunk) -> B2ndArray {
        B2ndArray::from_parts(meta_of_schunk(&schunk).unwrap(), schunk)
    }

    /// Three chunks of four items whose metadata claims `shape`.
    fn array_with_wrong_shape(shape: i64) -> B2ndArray {
        let meta = B2ndMeta::with_default_dtype(vec![12], vec![4], vec![2], 1).unwrap();
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let data: Vec<u8> = (1..=12).collect();
        let mut array =
            B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
        array.schunk.metalayers[0].content[5..13].copy_from_slice(&shape.to_be_bytes());
        let schunk = Schunk::from_contiguous_frame(&array.to_contiguous_frame().unwrap()).unwrap();
        array_of_any_schunk(schunk)
    }

    #[test]
    fn test_b2nd_append_checks_chunk_count() {
        for shape in [8, 16, 1 << 40, 1 << 62] {
            let mut array = array_with_wrong_shape(shape);
            let before = array.to_contiguous_frame().unwrap();
            assert_eq!(
                array.append(0, &[4], &[99; 4]),
                Err(Error::Invalid("B2ND chunk count does not match shape"))
            );
            assert!(array.append_dense_buffer(0, &[99; 4]).is_err());
            // Like in C, raw chunks may follow surplus ones, but nothing is missing.
            if shape > 12 {
                assert!(b2nd_append(&mut array, &[99; 4], 0).is_err());
            }
            assert_eq!(array.to_contiguous_frame().unwrap(), before);
        }
        let mut array = array_with_wrong_shape(12);
        array.append(0, &[4], &[99; 4]).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap()[12..], [99; 4]);
    }

    #[test]
    fn test_b2nd_resize_rejects_too_many_chunks() {
        let mut array = array_with_wrong_shape(12);
        assert_eq!(
            array.resize(vec![1 << 62]),
            Err(Error::TooLarge("Too many chunks"))
        );
        assert_eq!(array.shape(), &[12]);

        let meta = B2ndMeta::with_default_dtype(vec![0, 1 << 60], vec![4, 4], vec![2, 4], 1);
        let mut array =
            B2ndArray::zeros(meta.unwrap(), array.schunk.cparams, DParams::default()).unwrap();
        assert_eq!(
            array.resize(vec![1, 1 << 60]),
            Err(Error::TooLarge("Too many chunks"))
        );
        assert_eq!(
            b2nd_append(&mut array, &[1; 16], 0),
            Err(Error::TooLarge("Too many chunks"))
        );
    }

    #[test]
    fn test_b2nd_empty_and_joined_arrays_keep_chunksize_and_storage() {
        let create = |rows: i64| {
            let meta = B2ndMeta::with_default_dtype(vec![rows, 4], vec![2, 4], vec![2, 2], 1);
            let cparams = CParams {
                typesize: 1,
                ..Default::default()
            };
            let data = vec![1; rows as usize * 4];
            B2ndArray::from_dense_buffer(meta.unwrap(), &data, cparams, DParams::default()).unwrap()
        };
        for rows in [0, 3, 4] {
            let array = create(rows);
            for new in [
                array.copy_array().unwrap(),
                array.concatenate(&array, 0).unwrap(),
            ] {
                assert_eq!(new.schunk.chunksize, 8, "{rows}");
                assert_eq!(new.schunk.storage(), FrameStorage::Sparse, "{rows}");
                // C uses the size in the frame header to add chunks.
                let frame = new.to_contiguous_frame().unwrap();
                let mut opened = B2ndArray::from_contiguous_frame(&frame).unwrap();
                assert_eq!(opened.schunk.chunksize, 8, "{rows}");
                let shape = [2, 4];
                opened.append(0, &shape, &[7; 8]).unwrap();
                let end = opened.shape()[0];
                assert_eq!(opened.get_slice(&[end - 2, 0], &[end, 4]).unwrap(), [7; 8]);
            }
        }
    }

    static ORTHOGONAL_OPEN_CHUNKS: AtomicI64 = AtomicI64::new(0);
    static ORTHOGONAL_MOST_OPEN_CHUNKS: AtomicI64 = AtomicI64::new(0);

    fn count_opened_chunk(params: &mut PostfilterParams<'_>) -> i32 {
        params.output.copy_from_slice(params.input);
        let open = ORTHOGONAL_OPEN_CHUNKS.fetch_add(1, Ordering::SeqCst) + 1;
        ORTHOGONAL_MOST_OPEN_CHUNKS.fetch_max(open, Ordering::SeqCst);
        0
    }

    fn count_closed_chunk(params: &mut PrefilterParams<'_>) -> i32 {
        params.output.copy_from_slice(params.input);
        ORTHOGONAL_OPEN_CHUNKS.fetch_sub(1, Ordering::SeqCst);
        0
    }

    #[test]
    fn test_b2nd_orthogonal_set_holds_one_chunk_at_a_time() {
        let meta = B2ndMeta::with_default_dtype(vec![16, 64], vec![2, 64], vec![2, 64], 1).unwrap();
        let cparams = CParams {
            typesize: 1,
            nthreads: 1,
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[3; 1024], cparams, DParams::default()).unwrap();
        array.schunk.dparams.nthreads = 1;
        array.schunk.dparams.postfilter = Some(count_opened_chunk);
        array.schunk.cparams.prefilter = Some(count_closed_chunk);
        let rows: Vec<i64> = (0..16).rev().collect();
        let data: Vec<u8> = (100..116).collect();
        array
            .set_orthogonal_selection(&[rows.clone(), vec![5]], &data)
            .unwrap();
        assert_eq!(ORTHOGONAL_MOST_OPEN_CHUNKS.load(Ordering::SeqCst), 1);
        array.schunk.dparams.postfilter = None;
        assert_eq!(
            array.select_orthogonal(&[rows, vec![5]]).unwrap(),
            data.as_slice()
        );
    }

    /// Repeated and unordered coordinates over chunk and block borders, for any
    /// number of dimensions, against the items picked one by one.
    #[test]
    fn test_b2nd_orthogonal_selection_matches_single_items() {
        let shape = [5i64, 7, 9];
        for ndim in 0..=3usize {
            let shape = &shape[3 - ndim..];
            let nitems = shape.iter().product::<i64>() as usize;
            let data: Vec<u8> = (0..nitems * 3).map(|i| (i * 7 % 251) as u8).collect();
            let meta = B2ndMeta::with_default_dtype(
                shape.to_vec(),
                vec![5, 5, 4][3 - ndim..].to_vec(),
                vec![2, 3, 4][3 - ndim..].to_vec(),
                3,
            )
            .unwrap();
            let cparams = CParams {
                typesize: 3,
                ..Default::default()
            };
            let mut array =
                B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
            let selection: Vec<Vec<i64>> = [
                vec![4, 0, 4],
                vec![6, 1, 2, 3, 1],
                vec![0, 1, 2, 3, 4, 5, 8, 8, 7],
            ][3 - ndim..]
                .to_vec();

            // Position of every selected item in the array, in order.
            let mut items = vec![0usize];
            for (coords, &dim) in selection.iter().zip(shape) {
                items = items
                    .iter()
                    .flat_map(|&item| {
                        coords
                            .iter()
                            .map(move |&coord| item * dim as usize + coord as usize)
                    })
                    .collect();
            }
            let expected: Vec<u8> = items
                .iter()
                .flat_map(|&item| &data[item * 3..][..3])
                .copied()
                .collect();
            assert_eq!(array.select_orthogonal(&selection).unwrap(), expected);

            let new: Vec<u8> = (0..expected.len()).map(|i| (i % 241) as u8).collect();
            array.set_orthogonal_selection(&selection, &new).unwrap();
            let mut dense = data;
            for (&item, new) in items.iter().zip(new.chunks(3)) {
                dense[item * 3..][..3].copy_from_slice(new);
            }
            assert_eq!(array.to_dense_buffer().unwrap(), dense);
        }
    }

    /// Looking at all chunks for every append took hundreds of times as long as
    /// appending to a plain schunk.
    #[test]
    fn test_b2nd_append_costs_as_much_as_the_new_chunk() {
        const NCHUNKS: usize = 6000;
        let cparams = CParams {
            typesize: 1,
            nthreads: 1,
            ..Default::default()
        };
        let time = |work: &dyn Fn()| {
            let run = || {
                let start = std::time::Instant::now();
                work();
                start.elapsed()
            };
            run().min(run())
        };
        let plain = time(&|| {
            let mut schunk = Schunk::new(cparams.clone(), DParams::default());
            for _ in 0..NCHUNKS {
                schunk.append_buffer(&[7; 64]).unwrap();
            }
        });
        // Appends that fill a chunk, half a chunk, and one and a half.
        for rows in [64usize, 32, 96] {
            let array = time(&|| {
                let meta = B2ndMeta::with_default_dtype(vec![0], vec![64], vec![64], 1).unwrap();
                let mut array =
                    B2ndArray::zeros(meta, cparams.clone(), DParams::default()).unwrap();
                let mut appended = 0;
                while array.schunk.nchunks() < NCHUNKS as i64 {
                    array.append(0, &[rows as i64], &vec![7; rows]).unwrap();
                    appended += rows;
                }
                assert_eq!(array.shape(), [appended as i64]);
                assert!(array.to_dense_buffer().unwrap() == vec![7; appended]);
                let chunks = array.schunk.stored_chunks();
                let cbytes: usize = chunks.iter().map(|chunk| chunk.len()).sum();
                assert_eq!(array.schunk.cbytes, cbytes as i64);
                assert_eq!(array.schunk.nbytes, chunks.len() as i64 * 64);
                assert_eq!(array.schunk.chunksize, 64);
            });
            assert!(array < plain * 25, "{rows}: {array:?} against {plain:?}");
        }

        // The same for writing single items to an array with many chunks.
        let meta = B2ndMeta::with_default_dtype(vec![64 * NCHUNKS as i64], vec![64], vec![64], 1);
        let array = B2ndArray::zeros(meta.unwrap(), cparams.clone(), DParams::default()).unwrap();
        let written = time(&|| {
            let mut array = array.copy_array().unwrap();
            for item in (5..64 * NCHUNKS as i64).step_by(64) {
                array.set_slice(&[item], &[item + 1], &[9]).unwrap();
            }
            let chunks = array.schunk.stored_chunks();
            let cbytes: usize = chunks.iter().map(|chunk| chunk.len()).sum();
            assert_eq!(array.schunk.cbytes, cbytes as i64);
            assert_eq!(array.schunk.nbytes, array.shape()[0]);
        });
        assert!(written < plain * 25, "{written:?} against {plain:?}");
    }

    #[test]
    fn test_b2nd_set_slice_checks_chunks_of_unknown_size() {
        let mut array = array_with_wrong_shape(4);
        let claimed = B2ndMeta::with_default_dtype(vec![4], vec![4], vec![1 << 26], 1).unwrap();
        array.schunk.metalayers[0].content = claimed.serialize().unwrap();
        let mut frame = array.to_contiguous_frame().unwrap();
        assert_eq!(frame[57..62], [0xd2, 0, 0, 0, 4]);
        frame[61] = 0;
        let mut array = B2ndArray::from_contiguous_frame(&frame).unwrap();
        assert_eq!(array.schunk.chunksize, 0);
        assert_eq!(
            array.set_slice(&[0], &[4], &[9; 4]),
            Err(CHUNK_SIZE_MISMATCH)
        );
    }
}
