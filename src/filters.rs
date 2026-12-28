//! Filters that pre-process a block of data before it is fed to the codec.
//!
//! Filters do not compress data on their own; they rearrange or transform it so
//! that the downstream codec can compress it more efficiently. Each filter has a
//! forward variant (applied at compression time) and a backward variant
//! (applied at decompression time). The pipeline supports up to
//! [`BLOSC2_MAX_FILTERS`] filters and is applied left-to-right when encoding,
//! right-to-left when decoding.
//!
//! Built-in filters:
//! - **shuffle**: byte-wise transpose within each element, grouping bytes of
//!   equal positional significance together.
//! - **bitshuffle**: bit-wise transpose within elements (after a byte
//!   transpose), grouping bits of equal positional significance.
//! - **delta**: XOR each element against a reference, exposing redundancy
//!   across consecutive blocks or elements.
//! - **trunc_prec**: zero out least-significant mantissa bits of IEEE-754
//!   floats, trading precision for compressibility.
//!
//! Users can register custom filters via [`register_filter`]; global plugin
//! filters can be registered separately via [`register_global_filter`].

#![allow(clippy::needless_range_loop)]

use crate::constants::*;
use std::cell::Cell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr};
use std::sync::{OnceLock, RwLock};

mod simd;

/// Forward (encoding-side) callback signature for a user-defined filter.
pub type FilterForwardFn =
    fn(meta: u8, typesize: usize, block_offset: usize, src: &[u8], dest: &mut [u8]);
/// Backward (decoding-side) callback signature for a user-defined filter.
pub type FilterBackwardFn =
    fn(meta: u8, typesize: usize, block_offset: usize, src: &[u8], dest: &mut [u8]);
/// Fallible forward callback signature for a user-defined filter.
///
/// Return `0` on success and a non-zero value to fail the filter pipeline,
/// matching C-Blosc2 plugin callback conventions.
pub type FallibleFilterForwardFn =
    fn(meta: u8, typesize: usize, block_offset: usize, src: &[u8], dest: &mut [u8]) -> i32;
/// Fallible backward callback signature for a user-defined filter.
///
/// Return `0` on success and a non-zero value to fail the filter pipeline,
/// matching C-Blosc2 plugin callback conventions.
pub type FallibleFilterBackwardFn =
    fn(meta: u8, typesize: usize, block_offset: usize, src: &[u8], dest: &mut [u8]) -> i32;

/// C-compatible callback return codes used by richer plugin callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum PluginCallbackStatus {
    Success = 0,
    Failure = BLOSC2_ERROR_FAILURE,
}

/// Compression-parameter snapshot exposed to filter plugin callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilterCParamsContext {
    pub compcode: u8,
    pub compcode_meta: u8,
    pub clevel: u8,
    pub use_dict: bool,
    pub typesize: i32,
    pub blocksize: i32,
    pub splitmode: i32,
    pub filters: [u8; BLOSC2_MAX_FILTERS],
    pub filters_meta: [u8; BLOSC2_MAX_FILTERS],
    pub nthreads: i16,
    pub nchunk: i64,
    pub user_data: usize,
    pub preparams: usize,
    pub tuner_id: i32,
    pub instr_codec: bool,
    pub codec_params: usize,
}

impl FilterCParamsContext {
    /// Return the associated super-chunk handle from the per-block callback context.
    ///
    /// The value is an opaque id. C-ABI callbacks receive a null `cparams.schunk`.
    pub fn schunk(self, chunk: FilterChunkContext) -> usize {
        chunk.schunk
    }
}

/// Decompression-parameter snapshot exposed to filter plugin callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilterDParamsContext {
    pub nthreads: i16,
    pub typesize: i32,
    pub nchunk: i64,
    pub user_data: usize,
    pub postparams: usize,
}

impl FilterDParamsContext {
    /// Return the associated super-chunk handle from the per-block callback context.
    ///
    /// The value is an opaque id. C-ABI callbacks receive a null `dparams.schunk`.
    pub fn schunk(self, chunk: FilterChunkContext) -> usize {
        chunk.schunk
    }
}

/// Per-block context exposed to C-compatible filter plugin callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilterChunkContext {
    pub schunk: usize,
    pub nchunk: i64,
    pub nblock: i32,
    pub block_offset: usize,
    pub blocksize: usize,
    pub bsize: usize,
}

/// Rich filter callback parameters, modeled after C-Blosc2 plugin callbacks.
#[derive(Debug, Clone, Copy)]
pub struct FilterCallbackContext<'a> {
    pub filter_id: u8,
    pub filter_slot: usize,
    pub meta: u8,
    pub typesize: usize,
    pub cparams: Option<&'a FilterCParamsContext>,
    pub dparams: Option<&'a FilterDParamsContext>,
    pub chunk: FilterChunkContext,
    pub b2nd_metalayer: Option<&'a [u8]>,
    pub user_data: usize,
}

/// Rich forward callback signature for C-compatible filters.
pub type ContextFilterForwardFn =
    for<'a> fn(&mut FilterCallbackContext<'a>, src: &[u8], dest: &mut [u8]) -> i32;
/// Rich backward callback signature for C-compatible filters.
pub type ContextFilterBackwardFn =
    for<'a> fn(&mut FilterCallbackContext<'a>, src: &[u8], dest: &mut [u8]) -> i32;

/// C-ABI compression parameters passed to raw `blosc2_filter` callbacks.
///
/// `schunk` is always null, as in C for a chunk without a super-chunk: a
/// [`Schunk`](crate::schunk::Schunk) does not have the layout of `blosc2_schunk`.
/// `codec_params` is the caller's own value and may be anything. All other
/// pointers are null.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Blosc2CParams {
    pub compcode: u8,
    pub compcode_meta: u8,
    pub clevel: u8,
    pub use_dict: i32,
    pub typesize: i32,
    pub nthreads: i16,
    pub blocksize: i32,
    pub splitmode: i32,
    pub schunk: *mut c_void,
    pub filters: [u8; BLOSC2_MAX_FILTERS],
    pub filters_meta: [u8; BLOSC2_MAX_FILTERS],
    pub prefilter: *mut c_void,
    pub preparams: *mut c_void,
    pub tuner_params: *mut c_void,
    pub tuner_id: i32,
    pub instr_codec: bool,
    pub codec_params: *mut c_void,
    pub filter_params: [*mut c_void; BLOSC2_MAX_FILTERS],
}

impl Blosc2CParams {
    fn from_context(ctx: &FilterCParamsContext) -> Self {
        Self {
            compcode: ctx.compcode,
            compcode_meta: ctx.compcode_meta,
            clevel: ctx.clevel,
            use_dict: i32::from(ctx.use_dict),
            typesize: ctx.typesize,
            nthreads: ctx.nthreads,
            blocksize: ctx.blocksize,
            splitmode: ctx.splitmode,
            schunk: std::ptr::null_mut(),
            filters: ctx.filters,
            filters_meta: ctx.filters_meta,
            // Rust prefilter callbacks and user data are not ABI-compatible with
            // C-Blosc2 prefilter pointers, so expose no raw prefilter state.
            prefilter: std::ptr::null_mut(),
            preparams: std::ptr::null_mut(),
            tuner_params: std::ptr::null_mut(),
            tuner_id: ctx.tuner_id,
            instr_codec: ctx.instr_codec,
            codec_params: ctx.codec_params as *mut c_void,
            filter_params: [std::ptr::null_mut(); BLOSC2_MAX_FILTERS],
        }
    }

    fn from_pipeline(
        ctx: &FilterCallbackContext<'_>,
        typesize: usize,
        filters: &[u8; BLOSC2_MAX_FILTERS],
        filters_meta: &[u8; BLOSC2_MAX_FILTERS],
    ) -> Self {
        ctx.cparams.map_or_else(
            || Self {
                compcode: 0,
                compcode_meta: 0,
                clevel: 0,
                use_dict: 0,
                typesize: i32::try_from(typesize).unwrap_or(i32::MAX),
                nthreads: 1,
                blocksize: i32::try_from(ctx.chunk.blocksize).unwrap_or(i32::MAX),
                splitmode: 0,
                schunk: std::ptr::null_mut(),
                filters: *filters,
                filters_meta: *filters_meta,
                prefilter: std::ptr::null_mut(),
                preparams: std::ptr::null_mut(),
                tuner_params: std::ptr::null_mut(),
                tuner_id: 0,
                instr_codec: false,
                codec_params: std::ptr::null_mut(),
                filter_params: [std::ptr::null_mut(); BLOSC2_MAX_FILTERS],
            },
            Self::from_context,
        )
    }
}

/// C-ABI decompression parameters passed to raw `blosc2_filter` callbacks.
///
/// `schunk` is always null, as in C for a chunk without a super-chunk: a
/// [`Schunk`](crate::schunk::Schunk) does not have the layout of `blosc2_schunk`.
/// The other pointers are null too.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Blosc2DParams {
    pub nthreads: i16,
    pub schunk: *mut c_void,
    pub postfilter: *mut c_void,
    pub postparams: *mut c_void,
    pub typesize: i32,
}

impl Blosc2DParams {
    fn from_context(ctx: &FilterDParamsContext) -> Self {
        Self {
            nthreads: ctx.nthreads,
            schunk: std::ptr::null_mut(),
            // Rust postfilter callbacks and user data are not ABI-compatible with
            // C-Blosc2 postfilter pointers, so expose no raw postfilter state.
            postfilter: std::ptr::null_mut(),
            postparams: std::ptr::null_mut(),
            typesize: ctx.typesize,
        }
    }

    fn from_pipeline(ctx: &FilterCallbackContext<'_>, typesize: usize) -> Self {
        ctx.dparams.map_or_else(
            || Self {
                nthreads: 1,
                schunk: std::ptr::null_mut(),
                postfilter: std::ptr::null_mut(),
                postparams: std::ptr::null_mut(),
                typesize: i32::try_from(typesize).unwrap_or(i32::MAX),
            },
            Self::from_context,
        )
    }
}

/// Raw C-ABI forward callback signature for a `blosc2_filter`.
pub type Blosc2FilterForwardCb = unsafe extern "C" fn(
    input: *const u8,
    output: *mut u8,
    length: i32,
    meta: u8,
    cparams: *mut Blosc2CParams,
    id: u8,
) -> i32;
/// Raw C-ABI backward callback signature for a `blosc2_filter`.
pub type Blosc2FilterBackwardCb = unsafe extern "C" fn(
    input: *const u8,
    output: *mut u8,
    length: i32,
    meta: u8,
    dparams: *mut Blosc2DParams,
    id: u8,
) -> i32;

/// C-shaped user filter descriptor for source-level `blosc2_filter` parity.
#[derive(Clone, Copy)]
pub struct Blosc2Filter {
    pub id: u8,
    pub name: &'static str,
    pub version: u8,
    pub forward: FallibleFilterForwardFn,
    pub backward: FallibleFilterBackwardFn,
}

/// Raw C-shaped `blosc2_filter` descriptor.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Blosc2FilterAbi {
    pub id: u8,
    pub name: *const c_char,
    pub version: u8,
    pub forward: Option<Blosc2FilterForwardCb>,
    pub backward: Option<Blosc2FilterBackwardCb>,
}

#[derive(Clone, Copy)]
enum UserFilterForward {
    Infallible(FilterForwardFn),
    Fallible(FallibleFilterForwardFn),
    Context(ContextFilterForwardFn),
    CAbi(Option<Blosc2FilterForwardCb>),
}

impl UserFilterForward {
    fn same_callback(self, other: Self) -> bool {
        match (self, other) {
            (Self::Infallible(a), Self::Infallible(b)) => a as usize == b as usize,
            (Self::Fallible(a), Self::Fallible(b)) => a as usize == b as usize,
            (Self::Context(a), Self::Context(b)) => a as usize == b as usize,
            (Self::CAbi(a), Self::CAbi(b)) => {
                a.map(|callback| callback as usize) == b.map(|callback| callback as usize)
            }
            _ => false,
        }
    }

    fn run(
        self,
        ctx: &mut FilterCallbackContext<'_>,
        meta: u8,
        typesize: usize,
        block_offset: usize,
        filters: &[u8; BLOSC2_MAX_FILTERS],
        filters_meta: &[u8; BLOSC2_MAX_FILTERS],
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        match self {
            UserFilterForward::Infallible(callback) => {
                callback(meta, typesize, block_offset, src, dest);
                0
            }
            UserFilterForward::Fallible(callback) => {
                callback(meta, typesize, block_offset, src, dest)
            }
            UserFilterForward::Context(callback) => callback(ctx, src, dest),
            UserFilterForward::CAbi(Some(callback)) => {
                let Ok(length) = i32::try_from(src.len()) else {
                    return 1;
                };
                let mut cparams =
                    Blosc2CParams::from_pipeline(ctx, typesize, filters, filters_meta);
                // SAFETY: the contract of the ABI registration functions covers the
                // callback; the pointers and lengths come from live slices.
                unsafe {
                    callback(
                        src.as_ptr(),
                        dest.as_mut_ptr(),
                        length,
                        meta,
                        &mut cparams,
                        ctx.filter_id,
                    )
                }
            }
            UserFilterForward::CAbi(None) => missing_dynamic_filter_callback(),
        }
    }
}

#[derive(Clone, Copy)]
enum UserFilterBackward {
    Infallible(FilterBackwardFn),
    Fallible(FallibleFilterBackwardFn),
    Context(ContextFilterBackwardFn),
    CAbi(Option<Blosc2FilterBackwardCb>),
}

impl UserFilterBackward {
    fn same_callback(self, other: Self) -> bool {
        match (self, other) {
            (Self::Infallible(a), Self::Infallible(b)) => a as usize == b as usize,
            (Self::Fallible(a), Self::Fallible(b)) => a as usize == b as usize,
            (Self::Context(a), Self::Context(b)) => a as usize == b as usize,
            (Self::CAbi(a), Self::CAbi(b)) => {
                a.map(|callback| callback as usize) == b.map(|callback| callback as usize)
            }
            _ => false,
        }
    }

    fn run(
        self,
        ctx: &mut FilterCallbackContext<'_>,
        meta: u8,
        typesize: usize,
        block_offset: usize,
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        match self {
            UserFilterBackward::Infallible(callback) => {
                callback(meta, typesize, block_offset, src, dest);
                0
            }
            UserFilterBackward::Fallible(callback) => {
                callback(meta, typesize, block_offset, src, dest)
            }
            UserFilterBackward::Context(callback) => callback(ctx, src, dest),
            UserFilterBackward::CAbi(Some(callback)) => {
                let Ok(length) = i32::try_from(src.len()) else {
                    return 1;
                };
                let mut dparams = Blosc2DParams::from_pipeline(ctx, typesize);
                // SAFETY: the contract of the ABI registration functions covers the
                // callback; the pointers and lengths come from live slices.
                unsafe {
                    callback(
                        src.as_ptr(),
                        dest.as_mut_ptr(),
                        length,
                        meta,
                        &mut dparams,
                        ctx.filter_id,
                    )
                }
            }
            UserFilterBackward::CAbi(None) => missing_dynamic_filter_callback(),
        }
    }
}

fn missing_dynamic_filter_callback() -> i32 {
    // C-Blosc2 may resolve null callbacks through plugin dynamic loading at
    // invocation time. This crate does not currently have a filter dynamic
    // loader, so preserve the null callback and fail explicitly when invoked.
    BLOSC2_ERROR_FAILURE
}

#[derive(Clone, Copy)]
struct UserFilter {
    name: Option<&'static str>,
    version: Option<u8>,
    forward: UserFilterForward,
    backward: UserFilterBackward,
}

#[derive(Clone, Copy)]
struct KnownGlobalFilter {
    filter_id: u8,
    name: &'static str,
    version: u8,
}

const KNOWN_GLOBAL_FILTERS: &[KnownGlobalFilter] = &[
    KnownGlobalFilter {
        filter_id: BLOSC_FILTER_NDCELL,
        name: "ndcell",
        version: 1,
    },
    KnownGlobalFilter {
        filter_id: BLOSC_FILTER_NDMEAN,
        name: "ndmean",
        version: 1,
    },
    KnownGlobalFilter {
        filter_id: BLOSC_FILTER_BYTEDELTA_BUGGY,
        name: "bytedelta_buggy",
        version: 1,
    },
    KnownGlobalFilter {
        filter_id: BLOSC_FILTER_BYTEDELTA,
        name: "bytedelta",
        version: 1,
    },
    KnownGlobalFilter {
        filter_id: BLOSC_FILTER_INT_TRUNC,
        name: "int_trunc",
        version: 1,
    },
];

impl UserFilter {
    fn same_callbacks(self, other: Self) -> bool {
        self.name == other.name
            && self.version == other.version
            && self.forward.same_callback(other.forward)
            && self.backward.same_callback(other.backward)
    }
}

static USER_FILTERS: OnceLock<RwLock<HashMap<u8, UserFilter>>> = OnceLock::new();
static KNOWN_GLOBAL_FILTERS_REGISTERED: OnceLock<()> = OnceLock::new();

fn user_filters() -> &'static RwLock<HashMap<u8, UserFilter>> {
    USER_FILTERS.get_or_init(|| RwLock::new(HashMap::new()))
}

fn unsupported_known_global_filter(
    _meta: u8,
    _typesize: usize,
    _block_offset: usize,
    _src: &[u8],
    _dest: &mut [u8],
) -> i32 {
    1
}

/// The part of the b2nd metalayer that the plugins need for every block.
#[cfg(any(
    test,
    feature = "plugin-ndcell",
    feature = "plugin-ndmean",
    feature = "plugin-ndlz",
    feature = "plugin-zfp"
))]
#[derive(Debug)]
pub(crate) struct B2ndFilterMeta {
    pub(crate) ndim: usize,
    pub(crate) blockshape: Vec<usize>,
}

#[cfg(any(
    test,
    feature = "plugin-ndcell",
    feature = "plugin-ndmean",
    feature = "plugin-ndlz",
    feature = "plugin-zfp"
))]
fn read_b2nd_fixint(data: &[u8], pos: &mut usize) -> Option<u8> {
    let value = *data.get(*pos)?;
    if value > 0x7f {
        return None;
    }
    *pos += 1;
    Some(value)
}

#[cfg(any(
    test,
    feature = "plugin-ndcell",
    feature = "plugin-ndmean",
    feature = "plugin-ndlz",
    feature = "plugin-zfp"
))]
fn read_b2nd_array_header(data: &[u8], pos: &mut usize) -> Option<usize> {
    let value = *data.get(*pos)?;
    *pos += 1;
    match value {
        0x90..=0x9f => Some((value - 0x90) as usize),
        0xdc => {
            let bytes: [u8; 2] = data.get(*pos..*pos + 2)?.try_into().ok()?;
            *pos += 2;
            Some(u16::from_be_bytes(bytes) as usize)
        }
        0xdd => {
            let bytes: [u8; 4] = data.get(*pos..*pos + 4)?.try_into().ok()?;
            *pos += 4;
            usize::try_from(u32::from_be_bytes(bytes)).ok()
        }
        _ => None,
    }
}

#[cfg(any(
    test,
    feature = "plugin-ndcell",
    feature = "plugin-ndmean",
    feature = "plugin-ndlz",
    feature = "plugin-zfp"
))]
fn skip_b2nd_i64_array(data: &[u8], pos: &mut usize, len: usize) -> Option<()> {
    if read_b2nd_array_header(data, pos)? != len {
        return None;
    }
    for _ in 0..len {
        if *data.get(*pos)? != 0xd3 {
            return None;
        }
        *pos += 1 + std::mem::size_of::<i64>();
        if *pos > data.len() {
            return None;
        }
    }
    Some(())
}

#[cfg(any(
    test,
    feature = "plugin-ndcell",
    feature = "plugin-ndmean",
    feature = "plugin-ndlz",
    feature = "plugin-zfp"
))]
fn read_b2nd_i32_array(data: &[u8], pos: &mut usize, len: usize) -> Option<Vec<usize>> {
    if read_b2nd_array_header(data, pos)? != len {
        return None;
    }
    let mut values = Vec::with_capacity(len);
    for _ in 0..len {
        if *data.get(*pos)? != 0xd2 {
            return None;
        }
        *pos += 1;
        let bytes: [u8; 4] = data.get(*pos..*pos + 4)?.try_into().ok()?;
        *pos += 4;
        let value = i32::from_be_bytes(bytes);
        if value <= 0 {
            return None;
        }
        values.push(value as usize);
    }
    Some(values)
}

/// Read only the shapes, like C: the dtype after them can be long.
#[cfg(any(
    test,
    feature = "plugin-ndcell",
    feature = "plugin-ndmean",
    feature = "plugin-ndlz",
    feature = "plugin-zfp"
))]
pub(crate) fn parse_b2nd_filter_meta(data: &[u8]) -> Option<B2ndFilterMeta> {
    let mut pos = 0usize;
    let fields = read_b2nd_array_header(data, &mut pos)?;
    if fields != 7 && fields != 5 {
        return None;
    }
    if read_b2nd_fixint(data, &mut pos)? != 0 {
        return None;
    }
    let ndim = read_b2nd_fixint(data, &mut pos)? as usize;
    if ndim == 0 || ndim > 8 {
        return None;
    }
    skip_b2nd_i64_array(data, &mut pos, ndim)?;
    let _chunkshape = read_b2nd_i32_array(data, &mut pos, ndim)?;
    let blockshape = read_b2nd_i32_array(data, &mut pos, ndim)?;
    Some(B2ndFilterMeta { ndim, blockshape })
}

#[cfg(any(test, feature = "plugin-ndcell", feature = "plugin-ndmean"))]
fn product_checked(values: &[usize]) -> Option<usize> {
    values
        .iter()
        .try_fold(1usize, |acc, &value| acc.checked_mul(value))
}

#[cfg(any(test, feature = "plugin-ndcell", feature = "plugin-ndmean"))]
fn unidim_to_multidim(mut index: usize, shape: &[usize], dest: &mut [usize]) {
    for dim in (0..shape.len()).rev() {
        let width = shape[dim];
        dest[dim] = index % width;
        index /= width;
    }
}

#[cfg(any(test, feature = "plugin-ndcell", feature = "plugin-ndmean"))]
fn ndcell_layout(
    meta: u8,
    typesize: usize,
    bsize: usize,
    b2nd_metalayer: Option<&[u8]>,
    clamp_to_blockshape: bool,
) -> Option<(B2ndFilterMeta, Vec<usize>, Vec<usize>)> {
    let b2nd = parse_b2nd_filter_meta(b2nd_metalayer?)?;
    // C reads the size of an NDMEAN cell, which is limited to the block, as signed.
    if meta == 0 || typesize == 0 || (clamp_to_blockshape && i8::try_from(meta).is_err()) {
        return None;
    }
    let cell_shape = usize::from(meta);
    let cellshape: Vec<usize> = b2nd
        .blockshape
        .iter()
        .map(|&block_dim| {
            if clamp_to_blockshape {
                cell_shape.min(block_dim)
            } else {
                cell_shape
            }
        })
        .collect();
    let block_items = product_checked(&b2nd.blockshape).filter(|&items| items > 0)?;
    let blocksize = block_items.checked_mul(typesize)?;
    let cell_items = product_checked(&cellshape)?;
    if bsize != blocksize || bsize < cell_items.checked_mul(typesize)? {
        return None;
    }
    let index_shape: Vec<usize> = b2nd
        .blockshape
        .iter()
        .zip(&cellshape)
        .map(|(&block_dim, &cell_dim)| block_dim.div_ceil(cell_dim))
        .collect();
    Some((b2nd, cellshape, index_shape))
}

#[cfg(any(test, feature = "plugin-ndcell"))]
fn ndcell_copy_forward(
    src: &[u8],
    dest: &mut [u8],
    typesize: usize,
    b2nd: &B2ndFilterMeta,
    cellshape: &[usize],
    index_shape: &[usize],
) -> Option<()> {
    let ncells = product_checked(index_shape)?;
    let mut op = 0usize;
    let mut ii = vec![0usize; b2nd.ndim];
    let mut kk = vec![0usize; b2nd.ndim.saturating_sub(1)];
    for cell_ind in 0..ncells {
        unidim_to_multidim(cell_ind, index_shape, &mut ii);
        let mut orig = 0usize;
        let mut nd_aux = cellshape[0];
        for dim in (0..b2nd.ndim).rev() {
            orig = orig.checked_add(ii[dim].checked_mul(nd_aux)?)?;
            nd_aux = nd_aux.checked_mul(b2nd.blockshape[dim])?;
        }

        let mut pad_shape = vec![0usize; b2nd.ndim];
        for dim in 0..b2nd.ndim {
            let remainder = b2nd.blockshape[dim] % cellshape[dim];
            pad_shape[dim] = if remainder != 0 && ii[dim] == index_shape[dim] - 1 {
                remainder
            } else {
                cellshape[dim]
            };
        }
        let ncopies = product_checked(&pad_shape[..b2nd.ndim.saturating_sub(1)])?;
        for copy_ind in 0..ncopies {
            unidim_to_multidim(copy_ind, &pad_shape[..b2nd.ndim - 1], &mut kk);
            let mut ind = orig;
            nd_aux = b2nd.blockshape[b2nd.ndim - 1];
            for dim in (0..b2nd.ndim - 1).rev() {
                ind = ind.checked_add(kk[dim].checked_mul(nd_aux)?)?;
                nd_aux = nd_aux.checked_mul(b2nd.blockshape[dim])?;
            }
            let bytes = pad_shape[b2nd.ndim - 1].checked_mul(typesize)?;
            let src_start = ind.checked_mul(typesize)?;
            let src_end = src_start.checked_add(bytes)?;
            let dest_end = op.checked_add(bytes)?;
            dest.get_mut(op..dest_end)?
                .copy_from_slice(src.get(src_start..src_end)?);
            op = dest_end;
        }
    }
    (op == src.len()).then_some(())
}

#[cfg(any(test, feature = "plugin-ndcell", feature = "plugin-ndmean"))]
fn ndcell_copy_backward(
    src: &[u8],
    dest: &mut [u8],
    typesize: usize,
    b2nd: &B2ndFilterMeta,
    cellshape: &[usize],
    index_shape: &[usize],
) -> Option<()> {
    let ncells = product_checked(index_shape)?;
    let mut ip = 0usize;
    let mut final_ind = 0usize;
    let mut final_last_dim = 0usize;
    let mut ii = vec![0usize; b2nd.ndim];
    let mut kk = vec![0usize; b2nd.ndim.saturating_sub(1)];
    for cell_ind in 0..ncells {
        unidim_to_multidim(cell_ind, index_shape, &mut ii);
        let mut orig = 0usize;
        let mut nd_aux = cellshape[0];
        for dim in (0..b2nd.ndim).rev() {
            orig = orig.checked_add(ii[dim].checked_mul(nd_aux)?)?;
            nd_aux = nd_aux.checked_mul(b2nd.blockshape[dim])?;
        }

        let mut pad_shape = vec![0usize; b2nd.ndim];
        for dim in 0..b2nd.ndim {
            let remainder = b2nd.blockshape[dim] % cellshape[dim];
            pad_shape[dim] = if remainder != 0 && ii[dim] == index_shape[dim] - 1 {
                remainder
            } else {
                cellshape[dim]
            };
        }
        let ncopies = product_checked(&pad_shape[..b2nd.ndim.saturating_sub(1)])?;
        for copy_ind in 0..ncopies {
            unidim_to_multidim(copy_ind, &pad_shape[..b2nd.ndim - 1], &mut kk);
            let mut ind = orig;
            nd_aux = b2nd.blockshape[b2nd.ndim - 1];
            for dim in (0..b2nd.ndim - 1).rev() {
                ind = ind.checked_add(kk[dim].checked_mul(nd_aux)?)?;
                nd_aux = nd_aux.checked_mul(b2nd.blockshape[dim])?;
            }
            let bytes = pad_shape[b2nd.ndim - 1].checked_mul(typesize)?;
            let dest_start = ind.checked_mul(typesize)?;
            let dest_end = dest_start.checked_add(bytes)?;
            let src_end = ip.checked_add(bytes)?;
            dest.get_mut(dest_start..dest_end)?
                .copy_from_slice(src.get(ip..src_end)?);
            ip = src_end;
            final_ind = ind;
            final_last_dim = pad_shape[b2nd.ndim - 1];
        }
    }
    (ip == src.len() && final_ind + final_last_dim == src.len() / typesize).then_some(())
}

#[cfg(any(test, feature = "plugin-ndcell"))]
fn apply_ndcell_filter(ctx: &mut FilterCallbackContext<'_>, src: &[u8], dest: &mut [u8]) -> i32 {
    let Some((b2nd, cellshape, index_shape)) =
        ndcell_layout(ctx.meta, ctx.typesize, src.len(), ctx.b2nd_metalayer, false)
    else {
        return BLOSC2_ERROR_FAILURE;
    };
    ndcell_copy_forward(src, dest, ctx.typesize, &b2nd, &cellshape, &index_shape)
        .map(|()| 0)
        .unwrap_or(BLOSC2_ERROR_FAILURE)
}

#[cfg(any(test, feature = "plugin-ndcell"))]
fn undo_ndcell_filter(ctx: &mut FilterCallbackContext<'_>, src: &[u8], dest: &mut [u8]) -> i32 {
    let Some((b2nd, cellshape, index_shape)) =
        ndcell_layout(ctx.meta, ctx.typesize, src.len(), ctx.b2nd_metalayer, false)
    else {
        return BLOSC2_ERROR_FAILURE;
    };
    ndcell_copy_backward(src, dest, ctx.typesize, &b2nd, &cellshape, &index_shape)
        .map(|()| 0)
        .unwrap_or(BLOSC2_ERROR_FAILURE)
}

/// Error for a block shape that NDMEAN cannot restore.
pub(crate) const NDMEAN_BLOCKSHAPE_ERROR: &str = "NDMEAN filter cannot restore this B2ND block shape: the first dimension is smaller than the cell size and a later one is larger";

/// Whether NDMEAN writes a block of this shape that its backward filter cannot restore.
///
/// Cells are limited to the block in each dimension, but C places them in steps of the first
/// cell dimension only. If the block is smaller than the cell in the first dimension and larger
/// in a later one, that step is wrong: the backward filter fails, in C too.
/// Deliberate difference from C, which writes such blocks.
#[cfg(any(test, feature = "plugin-ndmean"))]
fn ndmean_blockshape_is_unreadable(meta: u8, blockshape: &[usize]) -> bool {
    let cell = usize::from(meta);
    match blockshape {
        [first, later @ ..] => *first < cell && later.iter().any(|&dim| dim > cell),
        [] => false,
    }
}

/// Whether the backward filter may give something else than the input of the forward one.
///
/// Registered filters are user code, so nothing is known about them.
pub(crate) fn filter_can_be_lossy(filter: u8) -> bool {
    !matches!(
        filter,
        BLOSC_NOFILTER
            | BLOSC_SHUFFLE
            | BLOSC_BITSHUFFLE
            | BLOSC_DELTA
            | BLOSC_FILTER_NDCELL
            | BLOSC_FILTER_BYTEDELTA
            | BLOSC_FILTER_BYTEDELTA_BUGGY
    )
}

/// Check that the backward filters will accept what the forward filters gave.
///
/// Only matters for chunks that are decoded through the filters: raw chunks and chunks of a
/// special value can be read whatever the block shape.
pub(crate) fn check_filters_can_be_undone(
    filters: &[u8],
    filters_meta: &[u8],
    b2nd_metalayer: Option<&[u8]>,
) -> Result<(), &'static str> {
    #[cfg(any(test, feature = "plugin-ndmean"))]
    for (_, &meta) in filters
        .iter()
        .zip(filters_meta)
        .filter(|(&filter, _)| filter == BLOSC_FILTER_NDMEAN)
    {
        let b2nd = b2nd_metalayer.and_then(parse_b2nd_filter_meta);
        if b2nd.is_some_and(|b2nd| ndmean_blockshape_is_unreadable(meta, &b2nd.blockshape)) {
            return Err(NDMEAN_BLOCKSHAPE_ERROR);
        }
    }
    #[cfg(not(any(test, feature = "plugin-ndmean")))]
    let _ = (filters, filters_meta, b2nd_metalayer);
    Ok(())
}

#[cfg(any(test, feature = "plugin-ndmean"))]
fn apply_ndmean_filter(ctx: &mut FilterCallbackContext<'_>, src: &[u8], dest: &mut [u8]) -> i32 {
    if !matches!(ctx.typesize, 4 | 8) {
        return BLOSC2_ERROR_FAILURE;
    }
    let Some((b2nd, cellshape, index_shape)) =
        ndcell_layout(ctx.meta, ctx.typesize, src.len(), ctx.b2nd_metalayer, true)
    else {
        return BLOSC2_ERROR_FAILURE;
    };
    let Some(ncells) = product_checked(&index_shape) else {
        return BLOSC2_ERROR_FAILURE;
    };

    let mut op = 0usize;
    let mut ii = vec![0usize; b2nd.ndim];
    let mut kk = vec![0usize; b2nd.ndim.saturating_sub(1)];
    for cell_ind in 0..ncells {
        unidim_to_multidim(cell_ind, &index_shape, &mut ii);
        let mut orig = 0usize;
        let mut nd_aux = cellshape[0];
        for dim in (0..b2nd.ndim).rev() {
            let Some(addend) = ii[dim].checked_mul(nd_aux) else {
                return BLOSC2_ERROR_FAILURE;
            };
            let Some(next_orig) = orig.checked_add(addend) else {
                return BLOSC2_ERROR_FAILURE;
            };
            orig = next_orig;
            let Some(next_aux) = nd_aux.checked_mul(b2nd.blockshape[dim]) else {
                return BLOSC2_ERROR_FAILURE;
            };
            nd_aux = next_aux;
        }

        let mut pad_shape = vec![0usize; b2nd.ndim];
        for dim in 0..b2nd.ndim {
            let remainder = b2nd.blockshape[dim] % cellshape[dim];
            pad_shape[dim] = if remainder != 0 && ii[dim] == index_shape[dim] - 1 {
                remainder
            } else {
                cellshape[dim]
            };
        }
        let Some(ncopies) = product_checked(&pad_shape[..b2nd.ndim.saturating_sub(1)]) else {
            return BLOSC2_ERROR_FAILURE;
        };
        let mut f32_sum = 0f32;
        let mut f64_sum = 0f64;
        for copy_ind in 0..ncopies {
            unidim_to_multidim(copy_ind, &pad_shape[..b2nd.ndim - 1], &mut kk);
            let mut ind = orig;
            nd_aux = b2nd.blockshape[b2nd.ndim - 1];
            for dim in (0..b2nd.ndim - 1).rev() {
                let Some(addend) = kk[dim].checked_mul(nd_aux) else {
                    return BLOSC2_ERROR_FAILURE;
                };
                let Some(next_ind) = ind.checked_add(addend) else {
                    return BLOSC2_ERROR_FAILURE;
                };
                ind = next_ind;
                let Some(next_aux) = nd_aux.checked_mul(b2nd.blockshape[dim]) else {
                    return BLOSC2_ERROR_FAILURE;
                };
                nd_aux = next_aux;
            }
            for i in 0..pad_shape[b2nd.ndim - 1] {
                let Some(item) = ind.checked_add(i) else {
                    return BLOSC2_ERROR_FAILURE;
                };
                let Some(byte_start) = item.checked_mul(ctx.typesize) else {
                    return BLOSC2_ERROR_FAILURE;
                };
                match ctx.typesize {
                    4 => {
                        let Some(bytes) = src.get(byte_start..byte_start + 4) else {
                            return BLOSC2_ERROR_FAILURE;
                        };
                        f32_sum += f32::from_ne_bytes(bytes.try_into().unwrap());
                    }
                    8 => {
                        let Some(bytes) = src.get(byte_start..byte_start + 8) else {
                            return BLOSC2_ERROR_FAILURE;
                        };
                        f64_sum += f64::from_ne_bytes(bytes.try_into().unwrap());
                    }
                    _ => unreachable!("typesize checked above"),
                }
            }
        }
        let Some(cell_len) = ncopies.checked_mul(pad_shape[b2nd.ndim - 1]) else {
            return BLOSC2_ERROR_FAILURE;
        };
        match ctx.typesize {
            4 => {
                let mean = (f32_sum / cell_len as f32).to_ne_bytes();
                for _ in 0..cell_len {
                    let Some(end) = op.checked_add(4) else {
                        return BLOSC2_ERROR_FAILURE;
                    };
                    let Some(slot) = dest.get_mut(op..end) else {
                        return BLOSC2_ERROR_FAILURE;
                    };
                    slot.copy_from_slice(&mean);
                    op = end;
                }
            }
            8 => {
                let mean = (f64_sum / cell_len as f64).to_ne_bytes();
                for _ in 0..cell_len {
                    let Some(end) = op.checked_add(8) else {
                        return BLOSC2_ERROR_FAILURE;
                    };
                    let Some(slot) = dest.get_mut(op..end) else {
                        return BLOSC2_ERROR_FAILURE;
                    };
                    slot.copy_from_slice(&mean);
                    op = end;
                }
            }
            _ => unreachable!("typesize checked above"),
        }
    }

    if op == src.len() {
        0
    } else {
        BLOSC2_ERROR_FAILURE
    }
}

#[cfg(any(test, feature = "plugin-ndmean"))]
fn undo_ndmean_filter(ctx: &mut FilterCallbackContext<'_>, src: &[u8], dest: &mut [u8]) -> i32 {
    let Some((b2nd, cellshape, index_shape)) =
        ndcell_layout(ctx.meta, ctx.typesize, src.len(), ctx.b2nd_metalayer, true)
    else {
        return BLOSC2_ERROR_FAILURE;
    };
    ndcell_copy_backward(src, dest, ctx.typesize, &b2nd, &cellshape, &index_shape)
        .map(|()| 0)
        .unwrap_or(BLOSC2_ERROR_FAILURE)
}

#[cfg(feature = "plugin-bytedelta")]
fn bytedelta_typesize(meta: u8) -> Option<usize> {
    let typesize = usize::from(meta);
    (1..=BLOSC2_MAXTYPESIZE)
        .contains(&typesize)
        .then_some(typesize)
}

#[cfg(feature = "plugin-bytedelta")]
fn bytedelta_context_typesize(ctx: &FilterCallbackContext<'_>) -> Option<usize> {
    if ctx.meta == 0 {
        if ctx.chunk.schunk == 0 {
            return None;
        }
        (1..=BLOSC2_MAXTYPESIZE)
            .contains(&ctx.typesize)
            .then_some(ctx.typesize)
    } else {
        bytedelta_typesize(ctx.meta)
    }
}

/// Store every byte plane of `src` as byte deltas, for Blizz. Both have the same length.
pub(crate) fn bytedelta_forward(typesize: usize, src: &[u8], dest: &mut [u8]) {
    bytedelta_forward_core(typesize, src, dest);
}

/// The other direction of [`bytedelta_forward`].
pub(crate) fn bytedelta_backward(typesize: usize, src: &[u8], dest: &mut [u8]) {
    bytedelta_backward_core(typesize, src, dest);
}

/// [`shuffle`] and [`bytedelta_forward`] in one pass, which is about twice as fast. `src` and
/// `dest` have the same length. Returns `false` and does nothing if there is no such pass for
/// the typesize. There is one for 2, 4 and 8.
pub(crate) fn shuffle_bytedelta(typesize: usize, src: &[u8], dest: &mut [u8]) -> bool {
    simd::shuffle_bytedelta(typesize, src, dest)
}

/// The other direction of [`shuffle_bytedelta`].
pub(crate) fn unshuffle_bytedelta(typesize: usize, src: &[u8], dest: &mut [u8]) -> bool {
    simd::unshuffle_bytedelta(typesize, src, dest)
}

fn bytedelta_forward_core(typesize: usize, src: &[u8], dest: &mut [u8]) -> i32 {
    if dest.len() < src.len() || !(1..=BLOSC2_MAXTYPESIZE).contains(&typesize) {
        return 1;
    }

    let stream_len = src.len() / typesize;
    for channel in 0..typesize {
        let base = channel * stream_len;
        let (src, dest) = (
            &src[base..base + stream_len],
            &mut dest[base..base + stream_len],
        );
        let (Some(&first), Some(dest_first)) = (src.first(), dest.first_mut()) else {
            break;
        };
        *dest_first = first;
        for ((dest, value), previous) in dest[1..].iter_mut().zip(&src[1..]).zip(src) {
            *dest = value.wrapping_sub(*previous);
        }
    }

    // The bytes after the last whole element belong to no plane.
    let tail_start = stream_len * typesize;
    dest[tail_start..src.len()].copy_from_slice(&src[tail_start..]);
    0
}

fn bytedelta_backward_core(typesize: usize, src: &[u8], dest: &mut [u8]) -> i32 {
    if dest.len() < src.len() || !(1..=BLOSC2_MAXTYPESIZE).contains(&typesize) {
        return 1;
    }

    let stream_len = src.len() / typesize;
    for channel in 0..typesize {
        let base = channel * stream_len;
        let stream = base..base + stream_len;
        simd::undo_byte_delta(&src[stream.clone()], &mut dest[stream]);
    }

    // The bytes after the last whole element belong to no plane.
    let tail_start = stream_len * typesize;
    dest[tail_start..src.len()].copy_from_slice(&src[tail_start..]);
    0
}

#[cfg(feature = "plugin-bytedelta")]
fn apply_bytedelta_filter(ctx: &mut FilterCallbackContext<'_>, src: &[u8], dest: &mut [u8]) -> i32 {
    let Some(typesize) = bytedelta_context_typesize(ctx) else {
        return BLOSC2_ERROR_FAILURE;
    };
    bytedelta_forward_core(typesize, src, dest)
}

#[cfg(feature = "plugin-bytedelta")]
fn undo_bytedelta_filter(ctx: &mut FilterCallbackContext<'_>, src: &[u8], dest: &mut [u8]) -> i32 {
    let Some(typesize) = bytedelta_context_typesize(ctx) else {
        return BLOSC2_ERROR_FAILURE;
    };
    bytedelta_backward_core(typesize, src, dest)
}

#[cfg(any(test, feature = "plugin-bytedelta"))]
fn bytedelta_buggy_forward_core(typesize: usize, src: &[u8], dest: &mut [u8]) -> i32 {
    bytedelta_buggy_forward_core_with_simd(
        typesize,
        src,
        dest,
        bytedelta_buggy_simd_path_available(),
    )
}

#[cfg(any(test, feature = "plugin-bytedelta"))]
fn bytedelta_buggy_forward_core_with_simd(
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
    simd_available: bool,
) -> i32 {
    if dest.len() < src.len() || !(1..=BLOSC2_MAXTYPESIZE).contains(&typesize) {
        return 1;
    }
    if !simd_available {
        return bytedelta_forward_core(typesize, src, dest);
    }

    // C-SIMD parity: the legacy plugin restarts the byte-delta predictor at
    // the scalar tail after each 16-byte vectorized stream segment.
    let stream_len = src.len() / typesize;
    for channel in 0..typesize {
        let base = channel * stream_len;
        let vectorizable_len = stream_len - (stream_len % 16);
        let mut previous = 0u8;
        for i in 0..vectorizable_len {
            let value = src[base + i];
            dest[base + i] = value.wrapping_sub(previous);
            previous = value;
        }

        previous = 0;
        for i in vectorizable_len..stream_len {
            let value = src[base + i];
            dest[base + i] = value.wrapping_sub(previous);
            previous = value;
        }
    }

    // C leaves these bytes unwritten in this old filter, so they are lost there.
    let tail_start = stream_len * typesize;
    dest[tail_start..src.len()].copy_from_slice(&src[tail_start..]);
    0
}

#[cfg(any(test, feature = "plugin-bytedelta"))]
fn bytedelta_buggy_backward_core(typesize: usize, src: &[u8], dest: &mut [u8]) -> i32 {
    bytedelta_buggy_backward_core_with_simd(
        typesize,
        src,
        dest,
        bytedelta_buggy_simd_path_available(),
    )
}

#[cfg(any(test, feature = "plugin-bytedelta"))]
fn bytedelta_buggy_backward_core_with_simd(
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
    simd_available: bool,
) -> i32 {
    if dest.len() < src.len() || !(1..=BLOSC2_MAXTYPESIZE).contains(&typesize) {
        return 1;
    }
    if !simd_available {
        return bytedelta_backward_core(typesize, src, dest);
    }

    // C-SIMD parity: keep the same predictor reset at the scalar tail so
    // compressed chunks from the legacy buggy plugin round-trip.
    let stream_len = src.len() / typesize;
    for channel in 0..typesize {
        let base = channel * stream_len;
        let vectorizable_len = stream_len - (stream_len % 16);
        let (main, tail) = (
            base..base + vectorizable_len,
            base + vectorizable_len..base + stream_len,
        );
        simd::undo_byte_delta(&src[main.clone()], &mut dest[main]);
        simd::undo_byte_delta(&src[tail.clone()], &mut dest[tail]);
    }

    // C leaves these bytes unwritten in this old filter, so they are lost there.
    let tail_start = stream_len * typesize;
    dest[tail_start..src.len()].copy_from_slice(&src[tail_start..]);
    0
}

#[cfg(any(test, feature = "plugin-bytedelta"))]
fn bytedelta_buggy_simd_path_available() -> bool {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        return std::arch::is_x86_feature_detected!("ssse3");
    }
    #[cfg(target_arch = "aarch64")]
    {
        return true;
    }
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64", target_arch = "aarch64")))]
    {
        false
    }
}

#[cfg(feature = "plugin-bytedelta")]
fn bytedelta_buggy_forward_impl(
    ctx: &mut FilterCallbackContext<'_>,
    src: &[u8],
    dest: &mut [u8],
) -> i32 {
    let Some(typesize) = bytedelta_context_typesize(ctx) else {
        return BLOSC2_ERROR_FAILURE;
    };
    bytedelta_buggy_forward_core(typesize, src, dest)
}

#[cfg(feature = "plugin-bytedelta")]
fn bytedelta_buggy_backward_impl(
    ctx: &mut FilterCallbackContext<'_>,
    src: &[u8],
    dest: &mut [u8],
) -> i32 {
    let Some(typesize) = bytedelta_context_typesize(ctx) else {
        return BLOSC2_ERROR_FAILURE;
    };
    bytedelta_buggy_backward_core(typesize, src, dest)
}

#[cfg(feature = "plugin-int-trunc")]
fn int_trunc_forward_core(meta: u8, typesize: usize, src: &[u8], dest: &mut [u8]) -> i32 {
    if dest.len() < src.len() || !matches!(typesize, 1 | 2 | 4 | 8) {
        return 1;
    }

    let max_prec_bits = (typesize * 8) as i16;
    let prec_bits = meta as i8 as i16;
    let zeroed_bits = if prec_bits >= 0 {
        max_prec_bits - prec_bits
    } else {
        -prec_bits
    };
    if zeroed_bits < 0 || zeroed_bits >= max_prec_bits {
        return 1;
    }

    let mask = !((1u64 << zeroed_bits) - 1);
    let nelems = src.len() / typesize;
    let main_len = nelems * typesize;
    macro_rules! truncate {
        ($int:ty) => {{
            const SIZE: usize = std::mem::size_of::<$int>();
            let elements = src[..main_len].chunks_exact(SIZE);
            for (input, output) in elements.zip(dest[..main_len].chunks_exact_mut(SIZE)) {
                let value = <$int>::from_ne_bytes(input.try_into().unwrap()) & mask as $int;
                output.copy_from_slice(&value.to_ne_bytes());
            }
        }};
    }
    match typesize {
        1 => truncate!(u8),
        2 => truncate!(u16),
        4 => truncate!(u32),
        8 => truncate!(u64),
        _ => unreachable!("typesize was checked above"),
    }
    // C leaves the bytes after the last whole element unwritten.
    dest[main_len..src.len()].copy_from_slice(&src[main_len..]);
    0
}

#[cfg(feature = "plugin-int-trunc")]
fn apply_int_trunc_filter(ctx: &mut FilterCallbackContext<'_>, src: &[u8], dest: &mut [u8]) -> i32 {
    let typesize = ctx
        .cparams
        .and_then(|cparams| usize::try_from(cparams.typesize).ok())
        .unwrap_or(ctx.typesize);
    match int_trunc_forward_core(ctx.meta, typesize, src, dest) {
        0 => 0,
        _ => BLOSC2_ERROR_FAILURE,
    }
}

#[cfg(feature = "plugin-int-trunc")]
fn undo_int_trunc_filter(_ctx: &mut FilterCallbackContext<'_>, src: &[u8], dest: &mut [u8]) -> i32 {
    if dest.len() < src.len() {
        return BLOSC2_ERROR_FAILURE;
    }
    dest[..src.len()].copy_from_slice(src);
    0
}

fn known_global_filter_by_id(filter_id: u8) -> Option<KnownGlobalFilter> {
    KNOWN_GLOBAL_FILTERS
        .iter()
        .copied()
        .find(|filter| filter.filter_id == filter_id)
}

fn known_global_filter_descriptor(filter_id: u8) -> Option<UserFilter> {
    let filter = known_global_filter_by_id(filter_id)?;
    let (forward, backward) = match filter.filter_id {
        #[cfg(feature = "plugin-ndcell")]
        BLOSC_FILTER_NDCELL => (
            UserFilterForward::Context(apply_ndcell_filter),
            UserFilterBackward::Context(undo_ndcell_filter),
        ),
        #[cfg(feature = "plugin-ndmean")]
        BLOSC_FILTER_NDMEAN => (
            UserFilterForward::Context(apply_ndmean_filter),
            UserFilterBackward::Context(undo_ndmean_filter),
        ),
        #[cfg(feature = "plugin-bytedelta")]
        BLOSC_FILTER_BYTEDELTA_BUGGY => (
            UserFilterForward::Context(bytedelta_buggy_forward_impl),
            UserFilterBackward::Context(bytedelta_buggy_backward_impl),
        ),
        #[cfg(feature = "plugin-bytedelta")]
        BLOSC_FILTER_BYTEDELTA => (
            UserFilterForward::Context(apply_bytedelta_filter),
            UserFilterBackward::Context(undo_bytedelta_filter),
        ),
        #[cfg(feature = "plugin-int-trunc")]
        BLOSC_FILTER_INT_TRUNC => (
            UserFilterForward::Context(apply_int_trunc_filter),
            UserFilterBackward::Context(undo_int_trunc_filter),
        ),
        _ => (
            UserFilterForward::Fallible(unsupported_known_global_filter),
            UserFilterBackward::Fallible(unsupported_known_global_filter),
        ),
    };
    Some(UserFilter {
        name: Some(filter.name),
        version: Some(filter.version),
        forward,
        backward,
    })
}

pub fn is_static_global_filter_enabled(filter_id: u8) -> bool {
    match filter_id {
        BLOSC_FILTER_NDCELL => cfg!(feature = "plugin-ndcell"),
        BLOSC_FILTER_NDMEAN => cfg!(feature = "plugin-ndmean"),
        BLOSC_FILTER_BYTEDELTA_BUGGY | BLOSC_FILTER_BYTEDELTA => cfg!(feature = "plugin-bytedelta"),
        BLOSC_FILTER_INT_TRUNC => cfg!(feature = "plugin-int-trunc"),
        _ => false,
    }
}

fn ensure_known_global_filters_registered() {
    KNOWN_GLOBAL_FILTERS_REGISTERED.get_or_init(|| {
        for filter in KNOWN_GLOBAL_FILTERS {
            let Some(descriptor) = known_global_filter_descriptor(filter.filter_id) else {
                continue;
            };
            let _ = register_named_filter_inner(
                filter.filter_id,
                descriptor,
                BLOSC2_GLOBAL_REGISTERED_FILTERS_START..=BLOSC2_GLOBAL_REGISTERED_FILTERS_STOP,
                "Global plugin filter IDs must be in 32..=159",
                "Global plugin filter ID already registered",
            );
        }
    });
}

/// Returns `true` for C-Blosc2 global plugin filter IDs known by this crate.
///
/// These entries provide C-compatible IDs and metadata. They do not imply that
/// the filter implementation has been ported.
pub fn is_known_global_filter(filter_id: u8) -> bool {
    known_global_filter_by_id(filter_id).is_some()
}

/// Returns `true` for global plugin filters that require live B2ND metadata.
///
/// These filters read the owning schunk's `"b2nd"` metalayer in C-Blosc2 to
/// recover ndim, shape, chunkshape, and blockshape. Rust callbacks receive the
/// same raw metalayer through [`FilterCallbackContext::b2nd_metalayer`].
pub fn global_filter_requires_b2nd_metadata(filter_id: u8) -> bool {
    matches!(filter_id, BLOSC_FILTER_NDCELL | BLOSC_FILTER_NDMEAN)
}

/// Return the C-shaped name/version descriptor for a known global plugin filter.
pub fn known_global_filter_info(filter_id: u8) -> Option<(&'static str, u8)> {
    let filter = known_global_filter_by_id(filter_id)?;
    Some((filter.name, filter.version))
}

/// Register a user-defined filter under `filter_id`.
///
/// `filter_id` must be at least [`BLOSC2_USER_DEFINED_FILTERS_START`]; lower IDs
/// are reserved for built-in and globally registered C-Blosc2 filters.
/// Re-registering an existing ID is rejected so existing chunks do not change
/// behavior after accidental callback replacement.
///
/// If the filter comes before `BLOSC_DELTA` in the pipeline, compressing a chunk also calls
/// both callbacks for its first block, to get the data that DELTA is undone against. The
/// backward callback must then give the same result as when the chunk is read.
pub fn register_filter(
    filter_id: u8,
    forward: FilterForwardFn,
    backward: FilterBackwardFn,
) -> Result<(), &'static str> {
    register_filter_inner(
        filter_id,
        UserFilter {
            name: None,
            version: None,
            forward: UserFilterForward::Infallible(forward),
            backward: UserFilterBackward::Infallible(backward),
        },
        BLOSC2_USER_DEFINED_FILTERS_START..=u8::MAX,
        "User-defined filter IDs must be >= 160",
        "User-defined filter ID already registered",
    )
}

/// Register a fallible user-defined filter under `filter_id`.
///
/// The callbacks return `0` on success and non-zero on failure, mirroring
/// C-Blosc2's plugin callback convention. Existing infallible callbacks should
/// keep using [`register_filter`].
pub fn register_fallible_filter(
    filter_id: u8,
    forward: FallibleFilterForwardFn,
    backward: FallibleFilterBackwardFn,
) -> Result<(), &'static str> {
    register_filter_inner(
        filter_id,
        UserFilter {
            name: None,
            version: None,
            forward: UserFilterForward::Fallible(forward),
            backward: UserFilterBackward::Fallible(backward),
        },
        BLOSC2_USER_DEFINED_FILTERS_START..=u8::MAX,
        "User-defined filter IDs must be >= 160",
        "User-defined filter ID already registered",
    )
}

/// Register a user-defined filter with C-compatible contextual callbacks.
///
/// The backward callback is also called while writing: for the first block if the filter
/// comes before `BLOSC_DELTA` (see [`register_filter`]), and for blocks that are replaced
/// partly. As `user_data` it then gets
/// [`DParams::postfilter_user_data`](crate::compress::DParams::postfilter_user_data) of the
/// super-chunk. Functions without decompression parameters, like
/// [`compress`](crate::compress::compress), pass
/// [`CParams::prefilter_user_data`](crate::compress::CParams::prefilter_user_data) instead.
///
/// If the filter depends on `user_data`, a chunk must be read with the value that was used
/// for this when it was written. Otherwise its data can be wrong without an error.
pub fn register_context_filter(
    filter_id: u8,
    forward: ContextFilterForwardFn,
    backward: ContextFilterBackwardFn,
) -> Result<(), &'static str> {
    register_filter_inner(
        filter_id,
        UserFilter {
            name: None,
            version: None,
            forward: UserFilterForward::Context(forward),
            backward: UserFilterBackward::Context(backward),
        },
        BLOSC2_USER_DEFINED_FILTERS_START..=u8::MAX,
        "User-defined filter IDs must be >= 160",
        "User-defined filter ID already registered",
    )
}

/// Register a Rust-shaped C-Blosc2 filter descriptor.
pub fn register_blosc2_filter(filter: &Blosc2Filter) -> i32 {
    register_blosc2_filter_c(Some(filter))
}

/// Nullable wrapper for [`register_blosc2_filter`].
pub fn register_blosc2_filter_c(filter: Option<&Blosc2Filter>) -> i32 {
    let Some(filter) = filter else {
        return BLOSC2_ERROR_INVALID_PARAM;
    };
    match register_blosc2_filter_impl(filter) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err("User-defined filter IDs must be >= 160") => BLOSC2_ERROR_FAILURE,
        Err("User-defined filter ID already registered") => BLOSC2_ERROR_FAILURE,
        Err(_) => BLOSC2_ERROR_FAILURE,
    }
}

/// C-name registration wrapper for raw `blosc2_filter` descriptors.
///
/// This accepts the C callback shape:
/// `(input, output, length, meta, cparams/dparams, id)`.
///
/// # Safety
///
/// `filter` must be null or point to a valid, initialized [`Blosc2FilterAbi`].
/// Its `name` must be null or point to a NUL-terminated string that stays valid
/// for the duration of this call. The callbacks, when present, must have the
/// declared signatures, stay callable for the rest of the process, be callable
/// from any thread, and read and write no more than `length` bytes of the
/// buffers they are given. They may read the fields of the `cparams` or `dparams`
/// struct during the call, but may not dereference the pointers in it:
/// `schunk` is null (it is never a C `blosc2_schunk`), and `codec_params` can be
/// set to any value by safe code, so it may only be dereferenced if the whole
/// program is known to set it to a valid pointer.
///
/// Safe code cannot call it:
///
/// ```compile_fail,E0133
/// blosc2_pure_rs::blosc2_register_filter(std::ptr::null());
/// ```
pub unsafe fn blosc2_register_filter(filter: *const Blosc2FilterAbi) -> i32 {
    if filter.is_null() {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    // SAFETY: not null, and the caller promises that it is valid.
    let filter = unsafe { &*filter };
    // SAFETY: the caller promises that the name is null or NUL-terminated.
    match unsafe { register_blosc2_filter_abi_impl(filter) } {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err("User-defined filter IDs must be >= 160") => BLOSC2_ERROR_FAILURE,
        Err("User-defined filter ID already registered") => BLOSC2_ERROR_FAILURE,
        Err(_) => BLOSC2_ERROR_FAILURE,
    }
}

/// Backward-compatible alias for the raw C-shaped registration wrapper.
///
/// # Safety
///
/// Same requirements as [`blosc2_register_filter`].
pub unsafe fn blosc2_register_filter_abi(filter: *const Blosc2FilterAbi) -> i32 {
    // SAFETY: the same contract.
    unsafe { blosc2_register_filter(filter) }
}

fn register_blosc2_filter_impl(filter: &Blosc2Filter) -> Result<(), &'static str> {
    if filter.id < BLOSC2_USER_DEFINED_FILTERS_START {
        return Err("User-defined filter IDs must be >= 160");
    }
    let mut filters = user_filters()
        .write()
        .map_err(|_| "Filter registry poisoned")?;
    if let Some(existing) = filters.get(&filter.id) {
        return if existing.name == Some(filter.name) {
            Ok(())
        } else {
            Err("User-defined filter ID already registered")
        };
    }
    filters.insert(
        filter.id,
        UserFilter {
            name: Some(filter.name),
            version: Some(filter.version),
            forward: UserFilterForward::Fallible(filter.forward),
            backward: UserFilterBackward::Fallible(filter.backward),
        },
    );
    Ok(())
}

/// # Safety
///
/// `name` must be null or point to a valid NUL-terminated string.
unsafe fn blosc2_filter_abi_name(name: *const c_char) -> Option<String> {
    if name.is_null() {
        return None;
    }
    // SAFETY: not null, so NUL-terminated by this function's contract.
    let c_name = unsafe { CStr::from_ptr(name) };
    Some(match c_name.to_str() {
        Ok(name) => name.to_owned(),
        Err(_) => c_name
            .to_bytes()
            .iter()
            .map(|&byte| char::from(byte))
            .collect(),
    })
}

/// # Safety
///
/// `filter.name` must be null or point to a valid NUL-terminated string.
unsafe fn register_blosc2_filter_abi_impl(filter: &Blosc2FilterAbi) -> Result<(), &'static str> {
    if filter.id < BLOSC2_USER_DEFINED_FILTERS_START {
        return Err("User-defined filter IDs must be >= 160");
    }
    // SAFETY: the same contract for the name.
    let name = unsafe { blosc2_filter_abi_name(filter.name) };
    let mut filters = user_filters()
        .write()
        .map_err(|_| "Filter registry poisoned")?;
    if let Some(existing) = filters.get(&filter.id) {
        return if name.is_some() && existing.name == name.as_deref() {
            Ok(())
        } else {
            Err("User-defined filter ID already registered")
        };
    }
    filters.insert(
        filter.id,
        UserFilter {
            // Leaked only for a new entry, so repeated registration does not grow.
            name: name.map(|name| &*Box::leak(name.into_boxed_str())),
            version: Some(filter.version),
            forward: UserFilterForward::CAbi(filter.forward),
            backward: UserFilterBackward::CAbi(filter.backward),
        },
    );
    Ok(())
}

fn register_filter_inner(
    filter_id: u8,
    filter: UserFilter,
    valid_range: std::ops::RangeInclusive<u8>,
    range_error: &'static str,
    duplicate_error: &'static str,
) -> Result<(), &'static str> {
    if !valid_range.contains(&filter_id) {
        return Err(range_error);
    }
    if let Some(known_filter) = known_global_filter_descriptor(filter_id) {
        return if known_filter.same_callbacks(filter) {
            Ok(())
        } else {
            Err(duplicate_error)
        };
    }
    let mut filters = user_filters()
        .write()
        .map_err(|_| "Filter registry poisoned")?;
    if let Some(existing) = filters.get(&filter_id) {
        return if existing.same_callbacks(filter) {
            Ok(())
        } else {
            Err(duplicate_error)
        };
    }
    filters.insert(filter_id, filter);
    Ok(())
}

fn register_named_filter_inner(
    filter_id: u8,
    filter: UserFilter,
    valid_range: std::ops::RangeInclusive<u8>,
    range_error: &'static str,
    duplicate_error: &'static str,
) -> Result<(), &'static str> {
    if !valid_range.contains(&filter_id) {
        return Err(range_error);
    }
    if let Some(known_filter) = known_global_filter_descriptor(filter_id) {
        if filter.name != known_filter.name {
            return Err(duplicate_error);
        }
        let mut filters = user_filters()
            .write()
            .map_err(|_| "Filter registry poisoned")?;
        filters.entry(filter_id).or_insert(known_filter);
        return Ok(());
    }
    let mut filters = user_filters()
        .write()
        .map_err(|_| "Filter registry poisoned")?;
    if let Some(existing) = filters.get(&filter_id) {
        return if filter.name.is_some() && existing.name == filter.name {
            Ok(())
        } else if filter.name.is_some() && existing.name != filter.name {
            Err(duplicate_error)
        } else if existing.same_callbacks(filter) {
            Ok(())
        } else {
            Err(duplicate_error)
        };
    }
    filters.insert(filter_id, filter);
    Ok(())
}

/// Register a global plugin filter under `filter_id`.
///
/// This mirrors C-Blosc2's internal plugin registration path: IDs 32..=159 are
/// accepted for globally registered plugins, while user-defined IDs still use
/// [`register_filter`]. Duplicate IDs are rejected because this Rust registry
/// has no separate plugin name to distinguish an idempotent re-registration from
/// an accidental replacement.
pub fn register_global_filter(
    filter_id: u8,
    forward: FilterForwardFn,
    backward: FilterBackwardFn,
) -> Result<(), &'static str> {
    register_filter_inner(
        filter_id,
        UserFilter {
            name: None,
            version: None,
            forward: UserFilterForward::Infallible(forward),
            backward: UserFilterBackward::Infallible(backward),
        },
        BLOSC2_GLOBAL_REGISTERED_FILTERS_START..=BLOSC2_GLOBAL_REGISTERED_FILTERS_STOP,
        "Global plugin filter IDs must be in 32..=159",
        "Global plugin filter ID already registered",
    )
}

/// Register a named global plugin filter under `filter_id`.
pub fn register_named_global_filter(
    filter_id: u8,
    name: &'static str,
    forward: FilterForwardFn,
    backward: FilterBackwardFn,
) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("Global plugin filter name cannot be empty");
    }
    register_named_filter_inner(
        filter_id,
        UserFilter {
            name: Some(name),
            version: None,
            forward: UserFilterForward::Infallible(forward),
            backward: UserFilterBackward::Infallible(backward),
        },
        BLOSC2_GLOBAL_REGISTERED_FILTERS_START..=BLOSC2_GLOBAL_REGISTERED_FILTERS_STOP,
        "Global plugin filter IDs must be in 32..=159",
        "Global plugin filter ID already registered",
    )
}

/// Register a named global plugin filter with C-style metadata.
pub fn register_global_filter_with_metadata(
    filter_id: u8,
    name: &'static str,
    version: u8,
    forward: FilterForwardFn,
    backward: FilterBackwardFn,
) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("Global plugin filter name cannot be empty");
    }
    register_named_filter_inner(
        filter_id,
        UserFilter {
            name: Some(name),
            version: Some(version),
            forward: UserFilterForward::Infallible(forward),
            backward: UserFilterBackward::Infallible(backward),
        },
        BLOSC2_GLOBAL_REGISTERED_FILTERS_START..=BLOSC2_GLOBAL_REGISTERED_FILTERS_STOP,
        "Global plugin filter IDs must be in 32..=159",
        "Global plugin filter ID already registered",
    )
}

/// Register a fallible global plugin filter under `filter_id`.
///
/// The callbacks return `0` on success and non-zero on failure, mirroring
/// C-Blosc2's plugin callback convention.
pub fn register_global_fallible_filter(
    filter_id: u8,
    forward: FallibleFilterForwardFn,
    backward: FallibleFilterBackwardFn,
) -> Result<(), &'static str> {
    register_filter_inner(
        filter_id,
        UserFilter {
            name: None,
            version: None,
            forward: UserFilterForward::Fallible(forward),
            backward: UserFilterBackward::Fallible(backward),
        },
        BLOSC2_GLOBAL_REGISTERED_FILTERS_START..=BLOSC2_GLOBAL_REGISTERED_FILTERS_STOP,
        "Global plugin filter IDs must be in 32..=159",
        "Global plugin filter ID already registered",
    )
}

/// Register a global plugin filter with C-compatible contextual callbacks.
pub fn register_global_context_filter(
    filter_id: u8,
    forward: ContextFilterForwardFn,
    backward: ContextFilterBackwardFn,
) -> Result<(), &'static str> {
    register_filter_inner(
        filter_id,
        UserFilter {
            name: None,
            version: None,
            forward: UserFilterForward::Context(forward),
            backward: UserFilterBackward::Context(backward),
        },
        BLOSC2_GLOBAL_REGISTERED_FILTERS_START..=BLOSC2_GLOBAL_REGISTERED_FILTERS_STOP,
        "Global plugin filter IDs must be in 32..=159",
        "Global plugin filter ID already registered",
    )
}

/// Register a named fallible global plugin filter under `filter_id`.
pub fn register_named_global_fallible_filter(
    filter_id: u8,
    name: &'static str,
    forward: FallibleFilterForwardFn,
    backward: FallibleFilterBackwardFn,
) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("Global plugin filter name cannot be empty");
    }
    register_named_filter_inner(
        filter_id,
        UserFilter {
            name: Some(name),
            version: None,
            forward: UserFilterForward::Fallible(forward),
            backward: UserFilterBackward::Fallible(backward),
        },
        BLOSC2_GLOBAL_REGISTERED_FILTERS_START..=BLOSC2_GLOBAL_REGISTERED_FILTERS_STOP,
        "Global plugin filter IDs must be in 32..=159",
        "Global plugin filter ID already registered",
    )
}

/// Register a named global plugin filter with C-compatible contextual callbacks.
pub fn register_named_global_context_filter(
    filter_id: u8,
    name: &'static str,
    forward: ContextFilterForwardFn,
    backward: ContextFilterBackwardFn,
) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("Global plugin filter name cannot be empty");
    }
    register_named_filter_inner(
        filter_id,
        UserFilter {
            name: Some(name),
            version: None,
            forward: UserFilterForward::Context(forward),
            backward: UserFilterBackward::Context(backward),
        },
        BLOSC2_GLOBAL_REGISTERED_FILTERS_START..=BLOSC2_GLOBAL_REGISTERED_FILTERS_STOP,
        "Global plugin filter IDs must be in 32..=159",
        "Global plugin filter ID already registered",
    )
}

/// Register a named fallible global plugin filter with C-style metadata.
pub fn register_global_fallible_filter_with_metadata(
    filter_id: u8,
    name: &'static str,
    version: u8,
    forward: FallibleFilterForwardFn,
    backward: FallibleFilterBackwardFn,
) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("Global plugin filter name cannot be empty");
    }
    register_named_filter_inner(
        filter_id,
        UserFilter {
            name: Some(name),
            version: Some(version),
            forward: UserFilterForward::Fallible(forward),
            backward: UserFilterBackward::Fallible(backward),
        },
        BLOSC2_GLOBAL_REGISTERED_FILTERS_START..=BLOSC2_GLOBAL_REGISTERED_FILTERS_STOP,
        "Global plugin filter IDs must be in 32..=159",
        "Global plugin filter ID already registered",
    )
}

/// Register a named global plugin filter with C-style metadata and contextual callbacks.
pub fn register_global_context_filter_with_metadata(
    filter_id: u8,
    name: &'static str,
    version: u8,
    forward: ContextFilterForwardFn,
    backward: ContextFilterBackwardFn,
) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("Global plugin filter name cannot be empty");
    }
    register_named_filter_inner(
        filter_id,
        UserFilter {
            name: Some(name),
            version: Some(version),
            forward: UserFilterForward::Context(forward),
            backward: UserFilterBackward::Context(backward),
        },
        BLOSC2_GLOBAL_REGISTERED_FILTERS_START..=BLOSC2_GLOBAL_REGISTERED_FILTERS_STOP,
        "Global plugin filter IDs must be in 32..=159",
        "Global plugin filter ID already registered",
    )
}

/// Return `true` if a user-defined filter has been registered under `filter_id`.
pub fn is_registered_filter(filter_id: u8) -> bool {
    ensure_known_global_filters_registered();
    user_filters()
        .read()
        .is_ok_and(|filters| filters.contains_key(&filter_id))
}

/// Return the name/version descriptor for a C-shaped registered filter.
pub fn registered_filter_info(filter_id: u8) -> Option<(&'static str, u8)> {
    ensure_known_global_filters_registered();
    user_filters().read().ok().and_then(|filters| {
        let filter = filters.get(&filter_id)?;
        Some((filter.name?, filter.version?))
    })
}

/// Look up a previously [`register_filter`]-ed callback pair by ID.
fn registered_filter(filter_id: u8) -> Option<UserFilter> {
    ensure_known_global_filters_registered();
    user_filters()
        .read()
        .ok()
        .and_then(|filters| filters.get(&filter_id).copied())
}

fn is_blosc_defined_filter(filter_id: u8) -> bool {
    (BLOSC2_DEFINED_FILTERS_START..=BLOSC2_DEFINED_FILTERS_STOP).contains(&filter_id)
}

/// Apply byte-wise shuffle: transpose bytes within elements of size `typesize`.
///
/// For each byte position `j` in `0..typesize`, all `j`-th bytes of the
/// elements are written contiguously into `dest`. This groups bytes of equal
/// positional significance, which typically improves the compressibility of
/// numerical data. Trailing bytes that do not form a complete element are
/// copied through unchanged.
///
/// Does nothing if `dest` is shorter than `src`.
///
/// Uses the vector instructions of the CPU.
pub fn shuffle(typesize: usize, src: &[u8], dest: &mut [u8]) {
    let blocksize = src.len();
    if dest.len() < blocksize {
        return;
    }
    if typesize <= 1 || typesize > blocksize {
        dest[..blocksize].copy_from_slice(&src[..blocksize]);
        return;
    }
    simd::shuffle(typesize, src, &mut dest[..blocksize]);
}

/// Reverse byte-wise shuffle: untranspose bytes back into element-order.
///
/// Inverse of [`shuffle`]. `typesize` must match the value used at encode
/// time. Trailing bytes that do not form a complete element are copied
/// through unchanged. Does nothing if `dest` is shorter than `src`.
pub fn unshuffle(typesize: usize, src: &[u8], dest: &mut [u8]) {
    let blocksize = src.len();
    if dest.len() < blocksize {
        return;
    }
    if typesize <= 1 || typesize > blocksize {
        dest[..blocksize].copy_from_slice(&src[..blocksize]);
        return;
    }
    simd::unshuffle(typesize, src, &mut dest[..blocksize]);
}

fn validate_raw_shuffle_filter_args(
    typesize: i32,
    blocksize: i32,
    src_len: usize,
    dest_len: usize,
) -> Result<usize, i32> {
    if !(1..=256).contains(&typesize) || blocksize < 0 {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    let blocksize = blocksize as usize;
    if src_len < blocksize || dest_len < blocksize {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    Ok(blocksize)
}

fn validate_raw_bitshuffle_filter_args(
    typesize: i32,
    blocksize: i32,
    src_len: usize,
    dest_len: usize,
) -> Result<usize, i32> {
    if !(1..=256).contains(&typesize) || blocksize < 0 {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    let blocksize = blocksize as usize;
    if src_len < blocksize || dest_len < blocksize {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    Ok(blocksize)
}

fn validate_raw_bitunshuffle_filter_args(
    typesize: i32,
    blocksize: i32,
    src_len: usize,
    dest_len: usize,
) -> Result<usize, i32> {
    if typesize < 1 || blocksize < 0 {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    let blocksize = blocksize as usize;
    if src_len < blocksize || dest_len < blocksize {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    Ok(blocksize)
}

/// C-style raw shuffle wrapper: returns `blocksize` on success or a negative
/// `BLOSC2_ERROR_*` code on invalid parameters.
pub fn blosc2_shuffle(typesize: i32, blocksize: i32, src: &[u8], dest: &mut [u8]) -> i32 {
    let blocksize =
        match validate_raw_shuffle_filter_args(typesize, blocksize, src.len(), dest.len()) {
            Ok(blocksize) => blocksize,
            Err(code) => return code,
        };
    shuffle(typesize as usize, &src[..blocksize], &mut dest[..blocksize]);
    blocksize as i32
}

/// C-style raw unshuffle wrapper: returns `blocksize` on success or a negative
/// `BLOSC2_ERROR_*` code on invalid parameters.
pub fn blosc2_unshuffle(typesize: i32, blocksize: i32, src: &[u8], dest: &mut [u8]) -> i32 {
    let blocksize =
        match validate_raw_shuffle_filter_args(typesize, blocksize, src.len(), dest.len()) {
            Ok(blocksize) => blocksize,
            Err(code) => return code,
        };
    unshuffle(typesize as usize, &src[..blocksize], &mut dest[..blocksize]);
    blocksize as i32
}

/// Pure-scalar bitshuffle used as a reference implementation in tests so that
/// SIMD output can be cross-checked against it.
#[cfg(test)]
fn bitshuffle_scalar_with_scratch(
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
    scratch: Option<&mut [u8]>,
) -> i64 {
    let blocksize = src.len();
    if typesize == 0 || blocksize == 0 || dest.len() < blocksize {
        return 0;
    }

    let size = blocksize / typesize;
    let size8 = size - (size % 8);
    let nbyte8 = size8 * typesize;

    if size8 > 0 {
        let mut owned_tmp;
        let tmp = if let Some(s) = scratch {
            if s.len() < nbyte8 {
                return 0;
            }
            &mut s[..nbyte8]
        } else {
            owned_tmp = vec![0u8; nbyte8];
            &mut owned_tmp[..]
        };

        trans_byte_elem(&src[..nbyte8], dest, size8, typesize);
        trans_bit_byte(&dest[..nbyte8], tmp, size8, typesize);
        trans_bitrow_eight(&tmp[..nbyte8], dest, size8, typesize);
    }

    if nbyte8 < blocksize {
        dest[nbyte8..blocksize].copy_from_slice(&src[nbyte8..blocksize]);
    }

    blocksize as i64
}

/// Pure-scalar bitunshuffle used as a reference implementation in tests.
#[cfg(test)]
fn bitunshuffle_scalar_with_scratch(
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
    scratch: Option<&mut [u8]>,
) -> i64 {
    let blocksize = src.len();
    if typesize == 0 || blocksize == 0 || dest.len() < blocksize {
        return 0;
    }

    let size = blocksize / typesize;
    let size8 = size - (size % 8);
    let nbyte8 = size8 * typesize;

    if size8 > 0 {
        let mut owned_tmp;
        let tmp = if let Some(s) = scratch {
            if s.len() < nbyte8 {
                return 0;
            }
            &mut s[..nbyte8]
        } else {
            owned_tmp = vec![0u8; nbyte8];
            &mut owned_tmp[..]
        };

        trans_byte_bitrow(&src[..nbyte8], tmp, size8, typesize);
        shuffle_bit_eightelem(&tmp[..nbyte8], dest, size8, typesize);
    }

    if nbyte8 < blocksize {
        dest[nbyte8..blocksize].copy_from_slice(&src[nbyte8..blocksize]);
    }

    blocksize as i64
}

/// Transpose bytes within elements (step 1 of bitshuffle).
#[cfg(test)]
fn trans_byte_elem(src: &[u8], dest: &mut [u8], size: usize, elem_size: usize) {
    let mut ii = 0;
    while ii + 7 < size {
        for jj in 0..elem_size {
            let dest_base = jj * size + ii;
            let src_base = ii * elem_size + jj;
            for kk in 0..8 {
                dest[dest_base + kk] = src[src_base + kk * elem_size];
            }
        }
        ii += 8;
    }
    while ii < size {
        for jj in 0..elem_size {
            dest[jj * size + ii] = src[ii * elem_size + jj];
        }
        ii += 1;
    }
}

/// Transpose 8x8 bit matrix packed in a u64 (little-endian).
#[inline]
fn trans_bit_8x8(mut x: u64) -> u64 {
    let mut t: u64;
    t = (x ^ (x >> 7)) & 0x00AA00AA00AA00AA;
    x = x ^ t ^ (t << 7);
    t = (x ^ (x >> 14)) & 0x0000CCCC0000CCCC;
    x = x ^ t ^ (t << 14);
    t = (x ^ (x >> 28)) & 0x00000000F0F0F0F0;
    x ^ t ^ (t << 28)
}

/// Big-endian counterpart of [`trans_bit_8x8`], matching C-Blosc2's scalar path.
#[inline]
#[cfg(all(test, target_endian = "big"))]
fn trans_bit_8x8_be(mut x: u64) -> u64 {
    let mut t: u64;
    t = (x ^ (x >> 9)) & 0x0055005500550055;
    x = x ^ t ^ (t << 9);
    t = (x ^ (x >> 18)) & 0x0000333300003333;
    x = x ^ t ^ (t << 18);
    t = (x ^ (x >> 36)) & 0x000000000F0F0F0F;
    x ^ t ^ (t << 36)
}

#[inline]
#[cfg(test)]
fn trans_bit_8x8_native(x: u64) -> u64 {
    #[cfg(target_endian = "little")]
    {
        trans_bit_8x8(x)
    }
    #[cfg(target_endian = "big")]
    {
        trans_bit_8x8_be(x)
    }
}

/// Transpose bits within bytes (step 2 of bitshuffle).
#[cfg(test)]
fn trans_bit_byte(src: &[u8], dest: &mut [u8], size: usize, elem_size: usize) {
    let nbyte = elem_size * size;
    let nbyte_bitrow = nbyte / 8;

    for ii in 0..nbyte_bitrow {
        let x_bytes = &src[ii * 8..(ii + 1) * 8];
        let mut x = trans_bit_8x8_native(u64::from_ne_bytes(x_bytes.try_into().unwrap()));

        for kk in 0..8usize {
            let row = if cfg!(target_endian = "little") {
                kk
            } else {
                7 - kk
            };
            dest[row * nbyte_bitrow + ii] = (x & 0xFF) as u8;
            x >>= 8;
        }
    }
}

/// Transpose rows of shuffled bits within groups of 8 (step 3 of bitshuffle).
#[cfg(test)]
fn trans_bitrow_eight(src: &[u8], dest: &mut [u8], size: usize, elem_size: usize) {
    let nbyte_row = size / 8;

    // General transpose: (8, elem_size) blocks of nbyte_row bytes
    for ii in 0..8usize {
        for jj in 0..elem_size {
            let src_off = (ii * elem_size + jj) * nbyte_row;
            let dst_off = (jj * 8 + ii) * nbyte_row;
            dest[dst_off..dst_off + nbyte_row].copy_from_slice(&src[src_off..src_off + nbyte_row]);
        }
    }
}

/// Larger scratch buffers are not kept.
const MAX_KEPT_SCRATCH: usize = 1 << 20;

/// Run `f` with the first `len` bytes of `given`, or of a buffer of this thread, because a
/// new one for every block is slow. The content is left over from earlier uses.
///
/// Returns `false` without a call if `given` is too short.
fn with_scratch(given: Option<&mut [u8]>, len: usize, f: impl FnOnce(&mut [u8])) -> bool {
    thread_local! {
        static SCRATCH: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
    }
    if let Some(given) = given {
        let Some(scratch) = given.get_mut(..len) else {
            return false;
        };
        f(scratch);
        return true;
    }
    // There is no buffer any more in code that runs while the thread ends.
    let mut scratch = SCRATCH.try_with(Cell::take).unwrap_or_default();
    if scratch.len() < len {
        scratch = vec![0; len];
    }
    f(&mut scratch[..len]);
    if scratch.len() <= MAX_KEPT_SCRATCH {
        let _ = SCRATCH.try_with(|kept| kept.set(scratch));
    }
    true
}

/// Apply bit-wise shuffle to a block of `typesize`-sized elements.
///
/// Bits of equal positional significance across all elements are grouped
/// together, which typically improves compression for typed binary data.
/// Operates in three steps internally: byte-transpose within elements, then
/// transpose bits within each byte, then transpose bit-rows within groups of
/// eight elements. Trailing elements that do not form a complete group of 8
/// are copied through unchanged.
///
/// Returns the number of bytes processed.
pub fn bitshuffle(typesize: usize, src: &[u8], dest: &mut [u8]) -> i64 {
    bitshuffle_with_scratch(typesize, src, dest, None)
}

/// Like [`bitshuffle`], but accepts a caller-provided scratch buffer to avoid
/// per-call allocation. The scratch slice must be at least as large as the
/// number of bytes that form complete 8-element groups (`(src.len() /
/// typesize / 8) * 8 * typesize`).
pub fn bitshuffle_with_scratch(
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
    scratch: Option<&mut [u8]>,
) -> i64 {
    let blocksize = src.len();
    if typesize == 0 || blocksize == 0 || dest.len() < blocksize {
        return 0;
    }

    let size8 = blocksize / typesize / 8 * 8;
    let nbyte8 = size8 * typesize;
    let (main, rest) = src.split_at(nbyte8);
    let (dest_main, dest_rest) = dest[..blocksize].split_at_mut(nbyte8);

    // C transposes the bytes of the elements, then the bits of the bytes, and then moves
    // the bit rows to their place. Here the last two steps are one, for each byte plane.
    if !with_scratch(scratch, nbyte8, |scratch| {
        if nbyte8 == 0 {
            return;
        }
        let planes = if typesize == 1 {
            main
        } else {
            simd::shuffle(typesize, main, scratch);
            scratch
        };
        let planes = planes.chunks_exact(size8);
        for (plane, rows) in planes.zip(dest_main.chunks_exact_mut(size8)) {
            simd::plane_to_bitrows(plane, rows);
        }
    }) {
        return 0;
    }
    dest_rest.copy_from_slice(rest);

    blocksize as i64
}

/// Transpose bytes for each bit row (step 1 of untranspose).
#[cfg(test)]
fn trans_byte_bitrow(src: &[u8], dest: &mut [u8], size: usize, elem_size: usize) {
    let nbyte_row = size / 8;

    for jj in 0..elem_size {
        for ii in 0..nbyte_row {
            for kk in 0..8usize {
                dest[ii * 8 * elem_size + jj * 8 + kk] = src[(jj * 8 + kk) * nbyte_row + ii];
            }
        }
    }
}

/// Shuffle bits within eight-element groups (step 2 of untranspose).
#[cfg(test)]
fn shuffle_bit_eightelem(src: &[u8], dest: &mut [u8], size: usize, elem_size: usize) {
    let nbyte = elem_size * size;

    for jj in (0..8 * elem_size).step_by(8) {
        let mut ii = 0;
        while ii + 8 * elem_size - 1 < nbyte {
            let x_bytes = &src[ii + jj..ii + jj + 8];
            let mut x = trans_bit_8x8_native(u64::from_ne_bytes(x_bytes.try_into().unwrap()));

            for kk in 0..8usize {
                let elem = if cfg!(target_endian = "little") {
                    kk
                } else {
                    7 - kk
                };
                let out_index = ii + jj / 8 + elem * elem_size;
                dest[out_index] = (x & 0xFF) as u8;
                x >>= 8;
            }
            ii += 8 * elem_size;
        }
    }
}

/// Reverse bit-wise shuffle.
///
/// Inverse of [`bitshuffle`]; `typesize` must match the value used to encode.
/// Returns the number of bytes processed.
pub fn bitunshuffle(typesize: usize, src: &[u8], dest: &mut [u8]) -> i64 {
    bitunshuffle_with_format_version(typesize, src, dest, BLOSC2_VERSION_FORMAT)
}

/// C-style raw bitshuffle wrapper: returns `blocksize` on success or a
/// negative `BLOSC2_ERROR_*` code on invalid parameters.
pub fn blosc2_bitshuffle(typesize: i32, blocksize: i32, src: &[u8], dest: &mut [u8]) -> i32 {
    let blocksize =
        match validate_raw_bitshuffle_filter_args(typesize, blocksize, src.len(), dest.len()) {
            Ok(blocksize) => blocksize,
            Err(code) => return code,
        };
    if bitshuffle(typesize as usize, &src[..blocksize], &mut dest[..blocksize]) == blocksize as i64
    {
        blocksize as i32
    } else {
        BLOSC2_ERROR_INVALID_PARAM
    }
}

/// C-style raw bitunshuffle wrapper: returns `blocksize` on success or a
/// negative `BLOSC2_ERROR_*` code on invalid parameters.
pub fn blosc2_bitunshuffle(typesize: i32, blocksize: i32, src: &[u8], dest: &mut [u8]) -> i32 {
    let blocksize =
        match validate_raw_bitunshuffle_filter_args(typesize, blocksize, src.len(), dest.len()) {
            Ok(blocksize) => blocksize,
            Err(code) => return code,
        };
    if bitunshuffle(typesize as usize, &src[..blocksize], &mut dest[..blocksize])
        == blocksize as i64
    {
        blocksize as i32
    } else {
        BLOSC2_ERROR_INVALID_PARAM
    }
}

/// Like [`bitunshuffle`], but accepts a caller-provided scratch buffer to
/// avoid per-call allocation.
pub fn bitunshuffle_with_scratch(
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
    scratch: Option<&mut [u8]>,
) -> i64 {
    bitunshuffle_with_scratch_and_format_version(
        typesize,
        src,
        dest,
        scratch,
        BLOSC2_VERSION_FORMAT,
    )
}

/// Bitunshuffle that honors the legacy Blosc 1 format quirk: for
/// `format_version == BLOSC1_VERSION_FORMAT`, blocks whose element count is
/// not a multiple of 8 are passed through unshuffled.
pub fn bitunshuffle_with_format_version(
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
    format_version: u8,
) -> i64 {
    bitunshuffle_with_scratch_and_format_version(typesize, src, dest, None, format_version)
}

/// Common implementation backing [`bitunshuffle`] and its variants: optional
/// scratch buffer plus format-version-aware handling of partial trailing
/// groups.
fn bitunshuffle_with_scratch_and_format_version(
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
    scratch: Option<&mut [u8]>,
    format_version: u8,
) -> i64 {
    let blocksize = src.len();
    if typesize == 0 || blocksize == 0 || dest.len() < blocksize {
        return 0;
    }

    let size = blocksize / typesize;
    if format_version == BLOSC1_VERSION_FORMAT && !size.is_multiple_of(8) {
        dest[..blocksize].copy_from_slice(src);
        return blocksize as i64;
    }
    let size8 = size - (size % 8);
    let nbyte8 = size8 * typesize;
    let (main, rest) = src.split_at(nbyte8);
    let (dest_main, dest_rest) = dest[..blocksize].split_at_mut(nbyte8);

    if !with_scratch(scratch, nbyte8, |scratch| {
        if nbyte8 == 0 {
            return;
        }
        if typesize == 1 {
            simd::bitrows_to_plane(main, dest_main);
        } else {
            for (rows, plane) in main
                .chunks_exact(size8)
                .zip(scratch.chunks_exact_mut(size8))
            {
                simd::bitrows_to_plane(rows, plane);
            }
            simd::unshuffle(typesize, scratch, dest_main);
        }
    }) {
        return 0;
    }
    dest_rest.copy_from_slice(rest);

    blocksize as i64
}

/// Apply the delta filter to a block.
///
/// Replaces each element with the XOR of itself and a reference element,
/// exposing redundancy across nearby blocks or elements. When
/// `offset == 0` the block is treated as the reference block and is encoded
/// against its own preceding element; for later blocks the reference is the
/// corresponding element in `dref`. This filter can never fail.
///
/// Only element widths 1, 2, 4, and 8 are encoded element-wise; other widths
/// fall back to 8-byte (if a multiple of 8) or single-byte XORs, mirroring
/// the original C encoder so that output stays interoperable.
pub fn delta_encode(
    dref: &[u8],
    offset: usize,
    nbytes: usize,
    typesize: usize,
    src: &[u8],
    dest: &mut [u8],
) {
    if typesize == 0 || src.len() < nbytes || dest.len() < nbytes {
        return;
    }
    // Match C delta_encoder: 1, 2, 4, 8 use that element width; everything else
    // degrades to 8 (when a multiple of 8) or 1. Using the requested typesize
    // directly would produce output incompatible with the C library.
    let effective_typesize = match typesize {
        1 | 2 | 4 | 8 => typesize,
        n if n % 8 == 0 => 8,
        _ => 1,
    };
    let main_len = if effective_typesize == 1 {
        nbytes
    } else {
        nbytes - (nbytes % effective_typesize)
    };

    if offset == 0 {
        // Reference block: delta against previous elements in dref.
        if main_len == 0 {
            return;
        }
        let head = effective_typesize;
        if dref.len() < main_len.max(head) {
            return;
        }
        dest[..head].copy_from_slice(&dref[..head]);
        for i in effective_typesize..main_len {
            dest[i] = src[i] ^ dref[i - effective_typesize];
        }
    } else {
        // Non-reference block: delta against dref.
        if dref.len() < main_len {
            return;
        }
        for i in 0..main_len {
            dest[i] = src[i] ^ dref[i];
        }
    }
}

/// Number of leading bytes of a block that the delta filter works on, and so
/// the length its reference must have.
fn delta_main_len(nbytes: usize, typesize: usize) -> usize {
    match typesize {
        2 | 4 | 8 => nbytes - (nbytes % typesize),
        n if n != 0 && n % 8 == 0 => nbytes - (nbytes % 8),
        _ => nbytes,
    }
}

/// Reverse the delta filter in place over `dest`.
///
/// For `offset == 0` (the reference block), each element XORs against the
/// previous element in `dref`, matching C's `delta_decoder`. Passing `None`
/// uses `dest` as that reference, which is the in-place reference-block path.
/// For later blocks, each element XORs against the corresponding entry in
/// `dref`.
pub fn delta_decode(
    dref: Option<&[u8]>,
    offset: usize,
    nbytes: usize,
    typesize: usize,
    dest: &mut [u8],
) {
    if typesize == 0 || dest.len() < nbytes {
        return;
    }
    let effective_typesize = match typesize {
        1 | 2 | 4 | 8 => typesize,
        n if n % 8 == 0 => 8,
        _ => 1,
    };
    let main_len = if effective_typesize == 1 {
        nbytes
    } else {
        nbytes - (nbytes % effective_typesize)
    };

    if offset == 0 {
        // Reference block: C uses the dref pointer. In the normal in-place
        // path dref aliases dest, so keep that behavior when no dref is passed.
        if let Some(dref) = dref {
            if dref.len() < main_len {
                return;
            }
            for i in effective_typesize..main_len {
                dest[i] ^= dref[i - effective_typesize];
            }
        } else {
            macro_rules! undo {
                ($int:ty) => {{
                    let mut previous: $int = 0;
                    for item in dest[..main_len].chunks_exact_mut(std::mem::size_of::<$int>()) {
                        previous ^= <$int>::from_ne_bytes((&*item).try_into().unwrap());
                        item.copy_from_slice(&previous.to_ne_bytes());
                    }
                }};
            }
            match effective_typesize {
                1 => undo!(u8),
                2 => undo!(u16),
                4 => undo!(u32),
                _ => undo!(u64),
            }
        }
    } else if let Some(dref) = dref {
        // Non-reference block: undo delta against dref
        if dref.len() < main_len {
            return;
        }
        for i in 0..main_len {
            dest[i] ^= dref[i];
        }
    }
}

/// Plugin context for one block, passed on to the filter callbacks.
#[derive(Debug, Clone, Copy)]
pub struct FilterPipelineContext<'a> {
    pub cparams: Option<&'a FilterCParamsContext>,
    pub dparams: Option<&'a FilterDParamsContext>,
    pub chunk: FilterChunkContext,
    pub b2nd_metalayer: Option<&'a [u8]>,
    pub user_data: usize,
}

/// Apply the configured filter pipeline to one block in encode order.
///
/// The caller provides two working buffers `buf1` and `buf2`; filters are
/// applied left-to-right and ping-pong between them so no extra allocation is
/// needed. `src` is read directly by the first active filter to avoid a copy.
///
/// `filters` is the array of filter IDs (e.g. `BLOSC_SHUFFLE`,
/// `BLOSC_BITSHUFFLE`, `BLOSC_DELTA`, `BLOSC_TRUNC_PREC`, or a user-defined
/// ID) and `filters_meta` carries the per-filter metadata byte. `dref` is the
/// reference block used by the delta filter (defaulting to `src`).
///
/// Returns the index (1 or 2) of the buffer holding the final output, or 1
/// after a no-op copy when no filters are active. Returns 0 on failure, such as
/// buffers or a delta reference that are too short.
#[allow(clippy::too_many_arguments)]
pub fn apply_filter_pipeline_for_compression(
    src: &[u8],
    buf1: &mut [u8],
    buf2: &mut [u8],
    filters: &[u8; BLOSC2_MAX_FILTERS],
    filters_meta: &[u8; BLOSC2_MAX_FILTERS],
    typesize: usize,
    block_offset: usize,
    dref: Option<&[u8]>,
) -> usize {
    apply_filter_pipeline_for_compression_with_context(
        src,
        buf1,
        buf2,
        filters,
        filters_meta,
        typesize,
        block_offset,
        dref,
        None,
    )
}

/// Apply the configured filter pipeline in encode order with plugin context.
#[allow(clippy::too_many_arguments)]
pub fn apply_filter_pipeline_for_compression_with_context(
    src: &[u8],
    buf1: &mut [u8],
    buf2: &mut [u8],
    filters: &[u8; BLOSC2_MAX_FILTERS],
    filters_meta: &[u8; BLOSC2_MAX_FILTERS],
    typesize: usize,
    block_offset: usize,
    dref: Option<&[u8]>,
    context: Option<FilterPipelineContext<'_>>,
) -> usize {
    apply_filter_pipeline_for_compression_with_schunk_typesize(
        src,
        buf1,
        buf2,
        filters,
        filters_meta,
        typesize,
        block_offset,
        dref,
        context,
        None,
    )
}

/// Typesize seen by a plugin filter callback.
///
/// BYTEDELTA with meta 0 takes its stream count from the schunk in C, which is
/// not capped to one byte like the chunk typesize. `schunk_typesize` is given
/// only when the two differ.
fn plugin_filter_typesize(
    filter: u8,
    meta: u8,
    typesize: usize,
    schunk_typesize: Option<usize>,
) -> usize {
    match (filter, schunk_typesize) {
        (BLOSC_FILTER_BYTEDELTA | BLOSC_FILTER_BYTEDELTA_BUGGY, Some(schunk_typesize))
            if meta == 0 =>
        {
            schunk_typesize
        }
        _ => typesize,
    }
}

/// The bytes that the SHUFFLE in a slot groups: its meta, or else the typesize.
fn shuffle_size(meta: u8, typesize: usize) -> usize {
    if meta == 0 {
        typesize
    } else {
        usize::from(meta)
    }
}

/// Whether a filter of the pipeline leaves the block as it is in both directions.
fn is_identity(filter: u8, meta: u8, typesize: usize) -> bool {
    filter == BLOSC_NOFILTER || filter == BLOSC_SHUFFLE && shuffle_size(meta, typesize) == 1
}

/// The size of the elements if [`shuffle_bytedelta`] can do the filters in `slot` and the
/// one after it. In all other cases they run one by one, and give their own errors.
fn fused_shuffle_size(
    filters: &[u8; BLOSC2_MAX_FILTERS],
    filters_meta: &[u8; BLOSC2_MAX_FILTERS],
    slot: usize,
    typesize: usize,
    in_schunk: bool,
    schunk_typesize: Option<usize>,
) -> Option<usize> {
    if !cfg!(feature = "plugin-bytedelta")
        || filters[slot] != BLOSC_SHUFFLE
        || filters.get(slot + 1) != Some(&BLOSC_FILTER_BYTEDELTA)
    {
        return None;
    }
    let size = shuffle_size(filters_meta[slot], typesize);
    let delta_size = match filters_meta[slot + 1] {
        // ByteDelta fails without a schunk.
        0 if !in_schunk => return None,
        0 => schunk_typesize.unwrap_or(typesize),
        meta => usize::from(meta),
    };
    (size == delta_size && matches!(size, 2 | 4 | 8)).then_some(size)
}

/// A pipeline that one function undoes from one buffer to another, so that the block can be
/// decoded straight to its place. A single SHUFFLE is one too, but has its own path.
#[derive(Clone, Copy)]
pub(crate) enum SinglePass {
    ShuffleByteDelta(usize),
    Bitshuffle(usize),
}

impl SinglePass {
    pub(crate) fn new(
        filters: &[u8; BLOSC2_MAX_FILTERS],
        filters_meta: &[u8; BLOSC2_MAX_FILTERS],
        typesize: usize,
        in_schunk: bool,
        schunk_typesize: Option<usize>,
    ) -> Option<Self> {
        let is_active = |&i: &usize| !is_identity(filters[i], filters_meta[i], typesize);
        let mut active = (0..BLOSC2_MAX_FILTERS).filter(is_active);
        let (first, second, third) = (active.next()?, active.next(), active.next());
        if second.is_none() {
            return (filters[first] == BLOSC_BITSHUFFLE && (1..=256).contains(&typesize))
                .then_some(Self::Bitshuffle(typesize));
        }
        if third.is_some() {
            return None;
        }
        // The second one is then the ByteDelta in the next slot.
        fused_shuffle_size(
            filters,
            filters_meta,
            first,
            typesize,
            in_schunk,
            schunk_typesize,
        )
        .map(Self::ShuffleByteDelta)
    }

    /// Undo the filters. `src` and `dest` have the same length.
    pub(crate) fn undo(self, src: &[u8], dest: &mut [u8], format_version: u8) {
        match self {
            Self::ShuffleByteDelta(size) => {
                unshuffle_bytedelta(size, src, dest);
            }
            Self::Bitshuffle(typesize) => {
                bitunshuffle_with_format_version(typesize, src, dest, format_version);
            }
        }
    }
}

/// Forward pipeline that also knows the uncapped typesize of the owning schunk.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_filter_pipeline_for_compression_with_schunk_typesize(
    src: &[u8],
    buf1: &mut [u8],
    buf2: &mut [u8],
    filters: &[u8; BLOSC2_MAX_FILTERS],
    filters_meta: &[u8; BLOSC2_MAX_FILTERS],
    typesize: usize,
    block_offset: usize,
    dref: Option<&[u8]>,
    context: Option<FilterPipelineContext<'_>>,
    schunk_typesize: Option<usize>,
) -> usize {
    let bsize = src.len();
    if buf1.len() < bsize || buf2.len() < bsize {
        return 0;
    }
    let base_context = context.unwrap_or(FilterPipelineContext {
        cparams: None,
        dparams: None,
        chunk: FilterChunkContext {
            schunk: 0,
            nchunk: -1,
            nblock: -1,
            block_offset,
            blocksize: bsize,
            bsize,
        },
        b2nd_metalayer: None,
        user_data: 0,
    });

    // Track current data location: 0 = src (read-only), 1 = buf1, 2 = buf2.
    // Match C's apply_filter_pipeline_for_compression: first active filter writes to dest (buf1),
    // then the destination cycles through the temporary buffer.
    let mut current = 0u8;
    let mut done_before = false;

    for i in 0..BLOSC2_MAX_FILTERS {
        let filter = filters[i];
        if std::mem::take(&mut done_before) || is_identity(filter, filters_meta[i], typesize) {
            continue;
        }

        // Determine input and output buffers.
        // Input: src (0), buf1 (1), or buf2 (2)
        // Output: first active filter writes buf1, then alternates.
        let out_buf = if current == 1 { 2u8 } else { 1u8 };

        let (inp, out) = match (current, out_buf) {
            (0, 1) => (&src[..bsize], &mut buf1[..bsize]),
            (0, 2) => (&src[..bsize], &mut buf2[..bsize]),
            (1, 2) => (&buf1[..bsize], &mut buf2[..bsize]),
            (2, 1) => (&buf2[..bsize], &mut buf1[..bsize]),
            _ => unreachable!("filter pipeline cannot read and write the same buffer"),
        };

        if let Some(size) = fused_shuffle_size(
            filters,
            filters_meta,
            i,
            typesize,
            base_context.chunk.schunk != 0,
            schunk_typesize,
        ) {
            shuffle_bytedelta(size, inp, out);
            done_before = true;
            current = out_buf;
            continue;
        }

        match filter {
            BLOSC_SHUFFLE => {
                let ts = shuffle_size(filters_meta[i], typesize);
                let Ok(ts_i32) = i32::try_from(ts) else {
                    return 0;
                };
                let Ok(bsize_i32) = i32::try_from(bsize) else {
                    return 0;
                };
                if blosc2_shuffle(ts_i32, bsize_i32, inp, out) < 0 {
                    return 0;
                }
            }
            BLOSC_BITSHUFFLE => {
                let Ok(typesize_i32) = i32::try_from(typesize) else {
                    return 0;
                };
                let Ok(bsize_i32) = i32::try_from(bsize) else {
                    return 0;
                };
                if blosc2_bitshuffle(typesize_i32, bsize_i32, inp, out) < 0 {
                    return 0;
                }
            }
            BLOSC_DELTA => {
                // The decoder undoes the reference block in place, so its reference
                // is the input of this filter.
                let actual_dref = if block_offset == 0 {
                    inp
                } else {
                    dref.unwrap_or(src)
                };
                if typesize == 0 || actual_dref.len() < delta_main_len(bsize, typesize) {
                    return 0;
                }
                delta_encode(actual_dref, block_offset, bsize, typesize, inp, out);
                let effective_typesize = match typesize {
                    1 | 2 | 4 | 8 => typesize,
                    n if n != 0 && n % 8 == 0 => 8,
                    _ => 1,
                };
                if effective_typesize > 1 {
                    let main_len = bsize - (bsize % effective_typesize);
                    out[main_len..bsize].copy_from_slice(&inp[main_len..bsize]);
                }
            }
            BLOSC_TRUNC_PREC => {
                // C treats filters_meta as int8_t — negative values have Python-style
                // "drop this many mantissa bits" semantics.
                let prec = filters_meta[i] as i8;
                if !trunc_prec_forward(inp, out, typesize, prec) {
                    return 0;
                }
            }
            _ if is_blosc_defined_filter(filter) => {
                return 0;
            }
            _ => {
                if let Some(user_filter) = registered_filter(filter) {
                    let mut callback_context = FilterCallbackContext {
                        filter_id: filter,
                        filter_slot: i,
                        meta: filters_meta[i],
                        typesize: plugin_filter_typesize(
                            filter,
                            filters_meta[i],
                            typesize,
                            schunk_typesize,
                        ),
                        cparams: base_context.cparams,
                        dparams: base_context.dparams,
                        chunk: FilterChunkContext {
                            block_offset,
                            bsize,
                            ..base_context.chunk
                        },
                        b2nd_metalayer: base_context.b2nd_metalayer,
                        user_data: base_context.user_data,
                    };
                    if user_filter.forward.run(
                        &mut callback_context,
                        filters_meta[i],
                        typesize,
                        block_offset,
                        filters,
                        filters_meta,
                        inp,
                        out,
                    ) != 0
                    {
                        return 0;
                    }
                } else {
                    return 0;
                }
            }
        }

        current = out_buf;
    }

    // If no filters were active, copy src to buf1
    if current == 0 {
        buf1[..bsize].copy_from_slice(src);
        return 1;
    }

    current as usize
}

/// Apply the configured filter pipeline in decode order.
///
/// Filters are applied in reverse, ping-ponging between `buf1` and `buf2`.
/// `current_buf` (1 or 2) specifies which buffer initially holds the filtered
/// data. `format_version` is forwarded to the bitunshuffle to preserve
/// Blosc 1 compatibility, and `dref` provides the reference block for the
/// delta filter.
///
/// Returns the index (1 or 2) of the buffer holding the decoded output, or 0
/// on failure, such as a missing or too short delta reference.
#[allow(clippy::too_many_arguments)]
pub fn apply_filter_pipeline_for_decompression(
    buf1: &mut [u8],
    buf2: &mut [u8],
    bsize: usize,
    filters: &[u8; BLOSC2_MAX_FILTERS],
    filters_meta: &[u8; BLOSC2_MAX_FILTERS],
    format_version: u8,
    typesize: usize,
    block_offset: usize,
    dref: Option<&[u8]>,
    current_buf: usize,
) -> usize {
    apply_filter_pipeline_for_decompression_with_context(
        buf1,
        buf2,
        bsize,
        filters,
        filters_meta,
        format_version,
        typesize,
        block_offset,
        dref,
        current_buf,
        None,
    )
}

/// Apply the configured filter pipeline in decode order with plugin context.
#[allow(clippy::too_many_arguments)]
pub fn apply_filter_pipeline_for_decompression_with_context(
    buf1: &mut [u8],
    buf2: &mut [u8],
    bsize: usize,
    filters: &[u8; BLOSC2_MAX_FILTERS],
    filters_meta: &[u8; BLOSC2_MAX_FILTERS],
    format_version: u8,
    typesize: usize,
    block_offset: usize,
    dref: Option<&[u8]>,
    current_buf: usize,
    context: Option<FilterPipelineContext<'_>>,
) -> usize {
    apply_filter_pipeline_for_decompression_with_schunk_typesize(
        buf1,
        buf2,
        bsize,
        filters,
        filters_meta,
        format_version,
        typesize,
        block_offset,
        dref,
        current_buf,
        context,
        None,
    )
}

/// Backward pipeline that also knows the uncapped typesize of the owning schunk.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_filter_pipeline_for_decompression_with_schunk_typesize(
    buf1: &mut [u8],
    buf2: &mut [u8],
    bsize: usize,
    filters: &[u8; BLOSC2_MAX_FILTERS],
    filters_meta: &[u8; BLOSC2_MAX_FILTERS],
    format_version: u8,
    typesize: usize,
    block_offset: usize,
    dref: Option<&[u8]>,
    current_buf: usize,
    context: Option<FilterPipelineContext<'_>>,
    schunk_typesize: Option<usize>,
) -> usize {
    if current_buf != 1 && current_buf != 2 {
        return 0;
    }
    if buf1.len() < bsize || buf2.len() < bsize {
        return 0;
    }
    let base_context = context.unwrap_or(FilterPipelineContext {
        cparams: None,
        dparams: None,
        chunk: FilterChunkContext {
            schunk: 0,
            nchunk: -1,
            nblock: -1,
            block_offset,
            blocksize: bsize,
            bsize,
        },
        b2nd_metalayer: None,
        user_data: 0,
    });
    let mut current = current_buf as u8;
    let mut pipeline_failed = false;
    let mut done_before = false;

    // Filters applied in reverse order
    for i in (0..BLOSC2_MAX_FILTERS).rev() {
        let filter = filters[i];
        if std::mem::take(&mut done_before) || is_identity(filter, filters_meta[i], typesize) {
            continue;
        }

        let (inp, out) = if current == 1 {
            (&buf1[..bsize], &mut buf2[..bsize])
        } else {
            (&buf2[..bsize], &mut buf1[..bsize])
        };

        let fused_size = i.checked_sub(1).and_then(|slot| {
            fused_shuffle_size(
                filters,
                filters_meta,
                slot,
                typesize,
                base_context.chunk.schunk != 0,
                schunk_typesize,
            )
        });
        if let Some(size) = fused_size {
            unshuffle_bytedelta(size, inp, out);
            done_before = true;
            current = if current == 1 { 2 } else { 1 };
            continue;
        }

        match filter {
            BLOSC_SHUFFLE => {
                let ts = shuffle_size(filters_meta[i], typesize);
                let Ok(ts_i32) = i32::try_from(ts) else {
                    return 0;
                };
                let Ok(bsize_i32) = i32::try_from(bsize) else {
                    return 0;
                };
                if blosc2_unshuffle(ts_i32, bsize_i32, inp, out) < 0 {
                    return 0;
                }
            }
            BLOSC_BITSHUFFLE => {
                let ok = if format_version == BLOSC2_VERSION_FORMAT {
                    let Ok(typesize_i32) = i32::try_from(typesize) else {
                        return 0;
                    };
                    let Ok(bsize_i32) = i32::try_from(bsize) else {
                        return 0;
                    };
                    blosc2_bitunshuffle(typesize_i32, bsize_i32, inp, out) >= 0
                } else {
                    bitunshuffle_with_format_version(typesize, inp, out, format_version)
                        == bsize as i64
                };
                if !ok {
                    return 0;
                }
            }
            BLOSC_DELTA => {
                if typesize == 0
                    || block_offset != 0
                        && dref.map_or(0, <[u8]>::len) < delta_main_len(bsize, typesize)
                {
                    return 0;
                }
                // Delta decode: copy data to output, then decode in-place
                out.copy_from_slice(inp);
                let actual_dref = if block_offset == 0 { None } else { dref };
                delta_decode(actual_dref, block_offset, bsize, typesize, out);
            }
            BLOSC_TRUNC_PREC => {
                // Truncation is lossy. C leaves the current buffer untouched
                // and does not cycle buffers on the backward path.
                continue;
            }
            _ if is_blosc_defined_filter(filter) => {
                pipeline_failed = true;
            }
            _ => {
                if let Some(user_filter) = registered_filter(filter) {
                    let mut callback_context = FilterCallbackContext {
                        filter_id: filter,
                        filter_slot: i,
                        meta: filters_meta[i],
                        typesize: plugin_filter_typesize(
                            filter,
                            filters_meta[i],
                            typesize,
                            schunk_typesize,
                        ),
                        cparams: base_context.cparams,
                        dparams: base_context.dparams,
                        chunk: FilterChunkContext {
                            block_offset,
                            bsize,
                            ..base_context.chunk
                        },
                        b2nd_metalayer: base_context.b2nd_metalayer,
                        user_data: base_context.user_data,
                    };
                    if user_filter.backward.run(
                        &mut callback_context,
                        filters_meta[i],
                        typesize,
                        block_offset,
                        inp,
                        out,
                    ) != 0
                    {
                        return 0;
                    }
                } else {
                    return 0;
                }
            }
        }

        current = if current == 1 { 2 } else { 1 };
    }

    if pipeline_failed {
        0
    } else {
        current as usize
    }
}

const BITS_MANTISSA_F32: i32 = 23;
const BITS_MANTISSA_F64: i32 = 52;

/// Truncate precision: zero out least-significant bits of IEEE-754 floats.
///
/// Sign and exponent are preserved; only mantissa bits are cleared, so NaN
/// and infinity stay representable. Only typesizes 4 (f32) and 8 (f64) are
/// processed; other widths pass through unchanged so output stays
/// interoperable with the C library.
///
/// `prec_bits` is signed and follows Python-slice semantics:
/// - `> 0`: absolute number of mantissa bits to keep
/// - `< 0`: number of mantissa bits to drop
/// - `= 0`: keep zero bits (drop the entire mantissa)
///
/// Returns `false` when C would reject the filter (unsupported typesize,
/// invalid precision, or clearing the whole mantissa).
fn trunc_prec_forward(src: &[u8], dest: &mut [u8], typesize: usize, prec_bits: i8) -> bool {
    let len = src.len();
    if dest.len() < len {
        return false;
    }
    if !matches!(typesize, 4 | 8) {
        return false;
    }

    let (mantissa_bits, n_elements) = match typesize {
        4 => (BITS_MANTISSA_F32, len / 4),
        8 => (BITS_MANTISSA_F64, len / 8),
        _ => unreachable!(),
    };

    let p = prec_bits as i32;
    if p.abs() > mantissa_bits {
        return false;
    }
    let zeroed_bits = if p >= 0 { mantissa_bits - p } else { -p };
    if zeroed_bits >= mantissa_bits {
        return false;
    }

    match typesize {
        4 => {
            let mask = !((1u32 << zeroed_bits) - 1);
            for i in 0..n_elements {
                let off = i * 4;
                let v = u32::from_ne_bytes(src[off..off + 4].try_into().unwrap());
                dest[off..off + 4].copy_from_slice(&(v & mask).to_ne_bytes());
            }
        }
        8 => {
            let mask = !((1u64 << zeroed_bits) - 1);
            for i in 0..n_elements {
                let off = i * 8;
                let v = u64::from_ne_bytes(src[off..off + 8].try_into().unwrap());
                dest[off..off + 8].copy_from_slice(&(v & mask).to_ne_bytes());
            }
        }
        _ => unreachable!(),
    }

    // C leaves the bytes after the last whole element unwritten.
    let main_len = n_elements * typesize;
    dest[main_len..len].copy_from_slice(&src[main_len..]);
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;
    use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU8, AtomicUsize, Ordering};

    /// For tests that use `c_abi_forward_filter` or `c_abi_backward_filter`.
    static C_ABI_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    static C_ABI_FORWARD_ID: AtomicU8 = AtomicU8::new(0);
    static C_ABI_BACKWARD_ID: AtomicU8 = AtomicU8::new(0);
    static C_ABI_FORWARD_META: AtomicU8 = AtomicU8::new(0);
    static C_ABI_BACKWARD_META: AtomicU8 = AtomicU8::new(0);
    static C_ABI_FORWARD_TYPESIZE: AtomicI32 = AtomicI32::new(0);
    static C_ABI_BACKWARD_TYPESIZE: AtomicI32 = AtomicI32::new(0);
    static C_ABI_FORWARD_SCHUNK: AtomicUsize = AtomicUsize::new(0);
    static C_ABI_BACKWARD_SCHUNK: AtomicUsize = AtomicUsize::new(0);
    static C_ABI_FORWARD_USE_DICT: AtomicI32 = AtomicI32::new(0);
    static C_ABI_FORWARD_PREFILTER: AtomicUsize = AtomicUsize::new(usize::MAX);
    static C_ABI_FORWARD_PREPARAMS: AtomicUsize = AtomicUsize::new(0);
    static C_ABI_FORWARD_TUNER_ID: AtomicI32 = AtomicI32::new(0);
    static C_ABI_FORWARD_INSTR_CODEC: AtomicBool = AtomicBool::new(false);
    static C_ABI_FORWARD_CODEC_PARAMS: AtomicUsize = AtomicUsize::new(0);
    static C_ABI_BACKWARD_POSTFILTER: AtomicUsize = AtomicUsize::new(usize::MAX);
    static C_ABI_BACKWARD_POSTPARAMS: AtomicUsize = AtomicUsize::new(0);
    static PLAIN_C_ABI_FORWARD_ID: AtomicU8 = AtomicU8::new(0);
    static PLAIN_C_ABI_BACKWARD_ID: AtomicU8 = AtomicU8::new(0);
    static PLAIN_C_ABI_FORWARD_META: AtomicU8 = AtomicU8::new(0);
    static PLAIN_C_ABI_BACKWARD_META: AtomicU8 = AtomicU8::new(0);
    static PLAIN_C_ABI_FORWARD_TYPESIZE: AtomicI32 = AtomicI32::new(0);
    static PLAIN_C_ABI_BACKWARD_TYPESIZE: AtomicI32 = AtomicI32::new(0);
    static PLAIN_C_ABI_FORWARD_BLOCKSIZE: AtomicI32 = AtomicI32::new(0);
    static PLAIN_C_ABI_FORWARD_FILTER: AtomicU8 = AtomicU8::new(0);
    static PLAIN_C_ABI_FORWARD_FILTER_META: AtomicU8 = AtomicU8::new(0);
    static PLAIN_C_ABI_FORWARD_SCHUNK: AtomicUsize = AtomicUsize::new(usize::MAX);
    static PLAIN_C_ABI_BACKWARD_SCHUNK: AtomicUsize = AtomicUsize::new(usize::MAX);

    fn scalar_shuffle_for_test(typesize: usize, src: &[u8], dest: &mut [u8]) {
        let blocksize = src.len();
        if typesize <= 1 || blocksize == 0 {
            dest[..blocksize].copy_from_slice(src);
            return;
        }
        let nelements = blocksize / typesize;
        let tail_start = nelements * typesize;
        for byte_idx in 0..typesize {
            for element in 0..nelements {
                dest[byte_idx * nelements + element] = src[element * typesize + byte_idx];
            }
        }
        dest[tail_start..blocksize].copy_from_slice(&src[tail_start..blocksize]);
    }

    fn scalar_unshuffle_for_test(typesize: usize, src: &[u8], dest: &mut [u8]) {
        let blocksize = src.len();
        if typesize <= 1 || blocksize == 0 {
            dest[..blocksize].copy_from_slice(src);
            return;
        }
        let nelements = blocksize / typesize;
        let tail_start = nelements * typesize;
        for element in 0..nelements {
            for byte_idx in 0..typesize {
                dest[element * typesize + byte_idx] = src[byte_idx * nelements + element];
            }
        }
        dest[tail_start..blocksize].copy_from_slice(&src[tail_start..blocksize]);
    }

    fn b2nd_meta_1d_for_test(len: i32) -> Vec<u8> {
        let mut meta = vec![0x95, 0x00, 0x01, 0x91, 0xd3];
        meta.extend_from_slice(&(len as i64).to_be_bytes());
        for _ in 0..2 {
            meta.extend_from_slice(&[0x91, 0xd2]);
            meta.extend_from_slice(&len.to_be_bytes());
        }
        meta
    }

    fn copy_filter(_meta: u8, _typesize: usize, _block_offset: usize, src: &[u8], dest: &mut [u8]) {
        dest.copy_from_slice(src);
    }

    fn reverse_filter(
        _meta: u8,
        _typesize: usize,
        _block_offset: usize,
        src: &[u8],
        dest: &mut [u8],
    ) {
        for (dst, src) in dest.iter_mut().zip(src.iter().rev()) {
            *dst = *src;
        }
    }

    fn copy_fallible_filter(
        _meta: u8,
        _typesize: usize,
        _block_offset: usize,
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        dest.copy_from_slice(src);
        0
    }

    fn failing_fallible_filter(
        _meta: u8,
        _typesize: usize,
        _block_offset: usize,
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        dest.copy_from_slice(src);
        -1
    }

    fn zero_fallible_filter(
        _meta: u8,
        _typesize: usize,
        _block_offset: usize,
        _src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        dest.fill(0);
        0
    }

    unsafe extern "C" fn c_abi_forward_filter(
        input: *const u8,
        output: *mut u8,
        length: i32,
        meta: u8,
        cparams: *mut Blosc2CParams,
        id: u8,
    ) -> i32 {
        if input.is_null() || output.is_null() || cparams.is_null() || length < 0 {
            return 1;
        }
        C_ABI_FORWARD_ID.store(id, Ordering::SeqCst);
        C_ABI_FORWARD_META.store(meta, Ordering::SeqCst);
        C_ABI_FORWARD_TYPESIZE.store((*cparams).typesize, Ordering::SeqCst);
        C_ABI_FORWARD_SCHUNK.store((*cparams).schunk as usize, Ordering::SeqCst);
        C_ABI_FORWARD_USE_DICT.store((*cparams).use_dict, Ordering::SeqCst);
        C_ABI_FORWARD_PREFILTER.store((*cparams).prefilter as usize, Ordering::SeqCst);
        C_ABI_FORWARD_PREPARAMS.store((*cparams).preparams as usize, Ordering::SeqCst);
        C_ABI_FORWARD_TUNER_ID.store((*cparams).tuner_id, Ordering::SeqCst);
        C_ABI_FORWARD_INSTR_CODEC.store((*cparams).instr_codec, Ordering::SeqCst);
        C_ABI_FORWARD_CODEC_PARAMS.store((*cparams).codec_params as usize, Ordering::SeqCst);
        std::ptr::copy_nonoverlapping(input, output, length as usize);
        for idx in 0..length as usize {
            *output.add(idx) = (*output.add(idx)).wrapping_add(3);
        }
        0
    }

    unsafe extern "C" fn c_abi_backward_filter(
        input: *const u8,
        output: *mut u8,
        length: i32,
        meta: u8,
        dparams: *mut Blosc2DParams,
        id: u8,
    ) -> i32 {
        if input.is_null() || output.is_null() || dparams.is_null() || length < 0 {
            return 1;
        }
        C_ABI_BACKWARD_ID.store(id, Ordering::SeqCst);
        C_ABI_BACKWARD_META.store(meta, Ordering::SeqCst);
        C_ABI_BACKWARD_TYPESIZE.store((*dparams).typesize, Ordering::SeqCst);
        C_ABI_BACKWARD_SCHUNK.store((*dparams).schunk as usize, Ordering::SeqCst);
        C_ABI_BACKWARD_POSTFILTER.store((*dparams).postfilter as usize, Ordering::SeqCst);
        C_ABI_BACKWARD_POSTPARAMS.store((*dparams).postparams as usize, Ordering::SeqCst);
        std::ptr::copy_nonoverlapping(input, output, length as usize);
        for idx in 0..length as usize {
            *output.add(idx) = (*output.add(idx)).wrapping_sub(3);
        }
        0
    }

    unsafe extern "C" fn plain_c_abi_forward_filter(
        input: *const u8,
        output: *mut u8,
        length: i32,
        meta: u8,
        cparams: *mut Blosc2CParams,
        id: u8,
    ) -> i32 {
        if input.is_null() || output.is_null() || cparams.is_null() || length < 0 {
            return 1;
        }
        PLAIN_C_ABI_FORWARD_ID.store(id, Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_META.store(meta, Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_TYPESIZE.store((*cparams).typesize, Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_BLOCKSIZE.store((*cparams).blocksize, Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_FILTER
            .store((*cparams).filters[BLOSC2_MAX_FILTERS - 1], Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_FILTER_META.store(
            (*cparams).filters_meta[BLOSC2_MAX_FILTERS - 1],
            Ordering::SeqCst,
        );
        PLAIN_C_ABI_FORWARD_SCHUNK.store((*cparams).schunk as usize, Ordering::SeqCst);
        std::ptr::copy_nonoverlapping(input, output, length as usize);
        for idx in 0..length as usize {
            *output.add(idx) = (*output.add(idx)).wrapping_add(5);
        }
        0
    }

    unsafe extern "C" fn plain_c_abi_backward_filter(
        input: *const u8,
        output: *mut u8,
        length: i32,
        meta: u8,
        dparams: *mut Blosc2DParams,
        id: u8,
    ) -> i32 {
        if input.is_null() || output.is_null() || dparams.is_null() || length < 0 {
            return 1;
        }
        PLAIN_C_ABI_BACKWARD_ID.store(id, Ordering::SeqCst);
        PLAIN_C_ABI_BACKWARD_META.store(meta, Ordering::SeqCst);
        PLAIN_C_ABI_BACKWARD_TYPESIZE.store((*dparams).typesize, Ordering::SeqCst);
        PLAIN_C_ABI_BACKWARD_SCHUNK.store((*dparams).schunk as usize, Ordering::SeqCst);
        std::ptr::copy_nonoverlapping(input, output, length as usize);
        for idx in 0..length as usize {
            *output.add(idx) = (*output.add(idx)).wrapping_sub(5);
        }
        0
    }

    fn unwritten_fallible_filter(
        _meta: u8,
        _typesize: usize,
        _block_offset: usize,
        _src: &[u8],
        _dest: &mut [u8],
    ) -> i32 {
        0
    }

    #[test]
    fn test_c_style_raw_filter_wrappers() {
        let data: Vec<u8> = (0..64).collect();
        let mut tmp = vec![0u8; data.len()];
        let mut restored = vec![0u8; data.len()];

        assert_eq!(blosc2_shuffle(4, data.len() as i32, &data, &mut tmp), 64);
        assert_eq!(
            blosc2_unshuffle(4, data.len() as i32, &tmp, &mut restored),
            64
        );
        assert_eq!(restored, data);

        assert_eq!(blosc2_bitshuffle(4, data.len() as i32, &data, &mut tmp), 64);
        assert_eq!(
            blosc2_bitunshuffle(4, data.len() as i32, &tmp, &mut restored),
            64
        );
        assert_eq!(restored, data);

        assert_eq!(blosc2_shuffle(1, data.len() as i32, &data, &mut tmp), 64);
        assert_eq!(tmp, data);
        tmp.fill(0);
        assert_eq!(blosc2_unshuffle(1, data.len() as i32, &data, &mut tmp), 64);
        assert_eq!(tmp, data);
        tmp.fill(0);
        restored.fill(0);
        assert_eq!(blosc2_bitshuffle(1, data.len() as i32, &data, &mut tmp), 64);
        assert_eq!(
            blosc2_bitunshuffle(1, data.len() as i32, &tmp, &mut restored),
            64
        );
        assert_eq!(restored, data);

        let wide_data: Vec<u8> = (0..512).map(|idx| (idx % 251) as u8).collect();
        let mut wide_tmp = vec![0u8; wide_data.len()];
        let mut wide_restored = vec![0u8; wide_data.len()];
        assert_eq!(
            blosc2_shuffle(256, wide_data.len() as i32, &wide_data, &mut wide_tmp),
            512
        );
        assert_eq!(
            blosc2_unshuffle(256, wide_data.len() as i32, &wide_tmp, &mut wide_restored),
            512
        );
        assert_eq!(wide_restored, wide_data);

        let data257: Vec<u8> = (0..64).map(|idx| (idx * 3 + 1) as u8).collect();
        let mut tmp257 = vec![0u8; data257.len()];
        let mut restored257 = vec![0u8; data257.len()];
        assert_eq!(
            blosc2_shuffle(257, data257.len() as i32, &data257, &mut tmp257),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_unshuffle(257, data257.len() as i32, &data257, &mut tmp257),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_bitshuffle(257, data257.len() as i32, &data257, &mut tmp257),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_bitunshuffle(257, data257.len() as i32, &tmp257, &mut restored257),
            data257.len() as i32
        );
        assert_eq!(restored257, tmp257);

        assert_eq!(
            blosc2_bitshuffle(4, -1, &data, &mut tmp),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_bitunshuffle(4, data.len() as i32, &data, &mut restored[..4]),
            BLOSC2_ERROR_INVALID_PARAM
        );
    }

    #[test]
    fn test_register_filter_rejects_c_global_registered_ids() {
        assert_eq!(BLOSC_FILTER_NDCELL, BLOSC2_GLOBAL_REGISTERED_FILTERS_START);
        assert_eq!(BLOSC_FILTER_NDMEAN, BLOSC_FILTER_NDCELL + 1);
        assert_eq!(BLOSC_FILTER_BYTEDELTA_BUGGY, BLOSC_FILTER_NDCELL + 2);
        assert_eq!(BLOSC_FILTER_BYTEDELTA, BLOSC_FILTER_NDCELL + 3);
        assert_eq!(BLOSC_FILTER_INT_TRUNC, BLOSC_FILTER_NDCELL + 4);
        assert_eq!(
            BLOSC2_USER_REGISTERED_FILTERS_START,
            BLOSC2_USER_DEFINED_FILTERS_START
        );
        assert_eq!(BLOSC2_USER_REGISTERED_FILTERS_STOP, u8::MAX);
        let c_filter = Blosc2Filter {
            id: BLOSC2_USER_DEFINED_FILTERS_START + 70,
            name: "copy",
            version: 1,
            forward: copy_fallible_filter,
            backward: copy_fallible_filter,
        };
        assert_eq!(register_blosc2_filter(&c_filter), BLOSC2_ERROR_SUCCESS);
        assert_eq!(register_blosc2_filter_c(None), BLOSC2_ERROR_INVALID_PARAM);
        assert_eq!(
            register_blosc2_filter_c(Some(&c_filter)),
            BLOSC2_ERROR_SUCCESS
        );
        assert!(is_registered_filter(c_filter.id));
        assert_eq!(registered_filter_info(c_filter.id), Some(("copy", 1)));
        let same_name_different_callbacks = Blosc2Filter {
            forward: zero_fallible_filter,
            backward: zero_fallible_filter,
            ..c_filter
        };
        assert_eq!(
            register_blosc2_filter(&same_name_different_callbacks),
            BLOSC2_ERROR_SUCCESS
        );
        let same_id_different_name = Blosc2Filter {
            name: "other-copy",
            ..same_name_different_callbacks
        };
        assert_eq!(
            register_blosc2_filter(&same_id_different_name),
            BLOSC2_ERROR_FAILURE
        );
        let global_c_filter = Blosc2Filter {
            id: BLOSC2_GLOBAL_REGISTERED_FILTERS_START + 90,
            name: "global-c-copy",
            ..c_filter
        };
        assert_eq!(
            register_blosc2_filter(&global_c_filter),
            BLOSC2_ERROR_FAILURE
        );
        let invalid_c_filter = Blosc2Filter {
            id: BLOSC2_GLOBAL_REGISTERED_FILTERS_START,
            name: "other-ndcell",
            ..c_filter
        };
        assert_eq!(
            register_blosc2_filter(&invalid_c_filter),
            BLOSC2_ERROR_FAILURE
        );
        assert_eq!(
            register_filter(
                BLOSC2_GLOBAL_REGISTERED_FILTERS_START,
                copy_filter,
                copy_filter
            ),
            Err("User-defined filter IDs must be >= 160")
        );
        assert_eq!(
            register_filter(159, copy_filter, copy_filter),
            Err("User-defined filter IDs must be >= 160")
        );
        assert!(
            register_filter(BLOSC2_USER_DEFINED_FILTERS_START, copy_filter, copy_filter).is_ok()
        );
        assert!(is_registered_filter(BLOSC2_USER_DEFINED_FILTERS_START));
        assert!(
            register_filter(BLOSC2_USER_DEFINED_FILTERS_START, copy_filter, copy_filter).is_ok()
        );
        assert_eq!(
            register_filter(
                BLOSC2_USER_DEFINED_FILTERS_START,
                reverse_filter,
                copy_filter
            ),
            Err("User-defined filter ID already registered")
        );
        assert_eq!(
            register_filter(BLOSC_TRUNC_PREC, copy_filter, copy_filter),
            Err("User-defined filter IDs must be >= 160")
        );
    }

    #[test]
    fn test_blosc2_register_filter_abi_uses_raw_c_callback_shape() {
        let _lock = C_ABI_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        const FILTER_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 71;
        let name = CString::new("c-abi-copy").unwrap();
        let c_filter = Blosc2FilterAbi {
            id: FILTER_ID,
            name: name.as_ptr(),
            version: 1,
            forward: Some(c_abi_forward_filter),
            backward: Some(c_abi_backward_filter),
        };
        assert_eq!(
            unsafe { blosc2_register_filter(&c_filter as *const Blosc2FilterAbi) },
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(registered_filter_info(FILTER_ID), Some(("c-abi-copy", 1)));
        assert_eq!(
            unsafe { blosc2_register_filter(std::ptr::null()) },
            BLOSC2_ERROR_INVALID_PARAM
        );
        let global_name = CString::new("global-c-abi-copy").unwrap();
        let global = Blosc2FilterAbi {
            id: BLOSC2_GLOBAL_REGISTERED_FILTERS_START + 91,
            name: global_name.as_ptr(),
            version: 1,
            forward: Some(c_abi_forward_filter),
            backward: Some(c_abi_backward_filter),
        };
        assert_eq!(
            unsafe { blosc2_register_filter(&global as *const Blosc2FilterAbi) },
            BLOSC2_ERROR_FAILURE
        );
        let known_name = CString::new("ndcell").unwrap();
        let known = Blosc2FilterAbi {
            id: BLOSC_FILTER_NDCELL,
            name: known_name.as_ptr(),
            version: 9,
            forward: Some(c_abi_forward_filter),
            backward: Some(c_abi_backward_filter),
        };
        assert_eq!(
            unsafe { blosc2_register_filter(&known as *const Blosc2FilterAbi) },
            BLOSC2_ERROR_FAILURE
        );
        let invalid_name = CString::new("other-ndcell").unwrap();
        let invalid = Blosc2FilterAbi {
            id: BLOSC_FILTER_NDCELL,
            name: invalid_name.as_ptr(),
            version: 1,
            forward: Some(c_abi_forward_filter),
            backward: Some(c_abi_backward_filter),
        };
        assert_eq!(
            unsafe { blosc2_register_filter(&invalid as *const Blosc2FilterAbi) },
            BLOSC2_ERROR_FAILURE
        );

        C_ABI_FORWARD_ID.store(0, Ordering::SeqCst);
        C_ABI_BACKWARD_ID.store(0, Ordering::SeqCst);
        C_ABI_FORWARD_SCHUNK.store(usize::MAX, Ordering::SeqCst);
        C_ABI_BACKWARD_SCHUNK.store(usize::MAX, Ordering::SeqCst);
        C_ABI_FORWARD_USE_DICT.store(0, Ordering::SeqCst);
        C_ABI_FORWARD_PREFILTER.store(usize::MAX, Ordering::SeqCst);
        C_ABI_FORWARD_PREPARAMS.store(0, Ordering::SeqCst);
        C_ABI_FORWARD_TUNER_ID.store(0, Ordering::SeqCst);
        C_ABI_FORWARD_INSTR_CODEC.store(false, Ordering::SeqCst);
        C_ABI_FORWARD_CODEC_PARAMS.store(0, Ordering::SeqCst);
        C_ABI_BACKWARD_POSTFILTER.store(usize::MAX, Ordering::SeqCst);
        C_ABI_BACKWARD_POSTPARAMS.store(0, Ordering::SeqCst);
        let src: Vec<u8> = (0..32u8).collect();
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let mut filters_meta = [0; BLOSC2_MAX_FILTERS];
        filters[BLOSC2_MAX_FILTERS - 1] = FILTER_ID;
        filters_meta[BLOSC2_MAX_FILTERS - 1] = 0x6d;
        let cparams = FilterCParamsContext {
            compcode: BLOSC_BLOSCLZ,
            compcode_meta: 0,
            clevel: 5,
            use_dict: true,
            typesize: 4,
            blocksize: src.len() as i32,
            splitmode: 0,
            filters,
            filters_meta,
            nthreads: 1,
            nchunk: 7,
            user_data: 0xaaaa,
            preparams: 0xfeed,
            tuner_id: 0x123,
            instr_codec: true,
            codec_params: 0xc0decafe,
        };
        let dparams = FilterDParamsContext {
            nthreads: 1,
            typesize: 4,
            nchunk: 7,
            user_data: 0xbbbb,
            postparams: 0xbeef,
        };
        let chunk = FilterChunkContext {
            schunk: 0x1234,
            nchunk: 7,
            nblock: 2,
            block_offset: 64,
            blocksize: src.len(),
            bsize: src.len(),
        };
        assert_eq!(cparams.schunk(chunk), 0x1234);
        assert_eq!(dparams.schunk(chunk), 0x1234);

        let mut encoded = vec![0u8; src.len()];
        let mut scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_compression_with_context(
            &src,
            &mut encoded,
            &mut scratch,
            &filters,
            &filters_meta,
            1,
            chunk.block_offset,
            None,
            Some(FilterPipelineContext {
                cparams: Some(&cparams),
                dparams: None,
                chunk,
                b2nd_metalayer: None,
                user_data: 0,
            }),
        );
        assert_ne!(current, 0);
        let mut encoded = if current == 1 { encoded } else { scratch };
        let expected_encoded: Vec<u8> = src.iter().map(|byte| byte.wrapping_add(3)).collect();
        assert_eq!(encoded, expected_encoded);

        let mut decoded_scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_decompression_with_context(
            &mut encoded,
            &mut decoded_scratch,
            src.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            1,
            chunk.block_offset,
            None,
            1,
            Some(FilterPipelineContext {
                cparams: None,
                dparams: Some(&dparams),
                chunk,
                b2nd_metalayer: None,
                user_data: 0,
            }),
        );
        assert_ne!(current, 0);
        let decoded = if current == 1 {
            encoded
        } else {
            decoded_scratch
        };
        assert_eq!(decoded, src);
        assert_eq!(C_ABI_FORWARD_ID.load(Ordering::SeqCst), FILTER_ID);
        assert_eq!(C_ABI_BACKWARD_ID.load(Ordering::SeqCst), FILTER_ID);
        assert_eq!(C_ABI_FORWARD_META.load(Ordering::SeqCst), 0x6d);
        assert_eq!(C_ABI_BACKWARD_META.load(Ordering::SeqCst), 0x6d);
        assert_eq!(C_ABI_FORWARD_TYPESIZE.load(Ordering::SeqCst), 4);
        assert_eq!(C_ABI_BACKWARD_TYPESIZE.load(Ordering::SeqCst), 4);
        // A Rust `Schunk` is not a `blosc2_schunk`, so C callbacks get null.
        assert_eq!(C_ABI_FORWARD_SCHUNK.load(Ordering::SeqCst), 0);
        assert_eq!(C_ABI_BACKWARD_SCHUNK.load(Ordering::SeqCst), 0);
        assert_eq!(C_ABI_FORWARD_USE_DICT.load(Ordering::SeqCst), 1);
        assert_eq!(C_ABI_FORWARD_PREFILTER.load(Ordering::SeqCst), 0);
        assert_eq!(C_ABI_FORWARD_PREPARAMS.load(Ordering::SeqCst), 0);
        assert_eq!(C_ABI_FORWARD_TUNER_ID.load(Ordering::SeqCst), 0x123);
        assert!(C_ABI_FORWARD_INSTR_CODEC.load(Ordering::SeqCst));
        assert_eq!(
            C_ABI_FORWARD_CODEC_PARAMS.load(Ordering::SeqCst),
            0xc0decafe
        );
        assert_eq!(C_ABI_BACKWARD_POSTFILTER.load(Ordering::SeqCst), 0);
        assert_eq!(C_ABI_BACKWARD_POSTPARAMS.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn test_plain_pipeline_c_abi_callbacks_receive_non_null_synthesized_params() {
        const FILTER_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 76;
        let c_filter = Blosc2FilterAbi {
            id: FILTER_ID,
            name: c"plain-c-abi-copy".as_ptr(),
            version: 1,
            forward: Some(plain_c_abi_forward_filter),
            backward: Some(plain_c_abi_backward_filter),
        };
        assert_eq!(
            unsafe { blosc2_register_filter(&c_filter as *const Blosc2FilterAbi) },
            BLOSC2_ERROR_SUCCESS
        );

        PLAIN_C_ABI_FORWARD_ID.store(0, Ordering::SeqCst);
        PLAIN_C_ABI_BACKWARD_ID.store(0, Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_META.store(0, Ordering::SeqCst);
        PLAIN_C_ABI_BACKWARD_META.store(0, Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_TYPESIZE.store(0, Ordering::SeqCst);
        PLAIN_C_ABI_BACKWARD_TYPESIZE.store(0, Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_BLOCKSIZE.store(0, Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_FILTER.store(0, Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_FILTER_META.store(0, Ordering::SeqCst);
        PLAIN_C_ABI_FORWARD_SCHUNK.store(usize::MAX, Ordering::SeqCst);
        PLAIN_C_ABI_BACKWARD_SCHUNK.store(usize::MAX, Ordering::SeqCst);

        let src: Vec<u8> = (0..32u8).collect();
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let mut filters_meta = [0; BLOSC2_MAX_FILTERS];
        filters[BLOSC2_MAX_FILTERS - 1] = FILTER_ID;
        filters_meta[BLOSC2_MAX_FILTERS - 1] = 0x4a;

        let mut encoded = vec![0u8; src.len()];
        let mut scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_compression(
            &src,
            &mut encoded,
            &mut scratch,
            &filters,
            &filters_meta,
            4,
            0,
            None,
        );
        assert_ne!(current, 0);
        let mut encoded = if current == 1 { encoded } else { scratch };
        let expected_encoded: Vec<u8> = src.iter().map(|byte| byte.wrapping_add(5)).collect();
        assert_eq!(encoded, expected_encoded);

        let mut decoded_scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_decompression(
            &mut encoded,
            &mut decoded_scratch,
            src.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            4,
            0,
            None,
            1,
        );
        assert_ne!(current, 0);
        let decoded = if current == 1 {
            encoded
        } else {
            decoded_scratch
        };
        assert_eq!(decoded, src);

        assert_eq!(PLAIN_C_ABI_FORWARD_ID.load(Ordering::SeqCst), FILTER_ID);
        assert_eq!(PLAIN_C_ABI_BACKWARD_ID.load(Ordering::SeqCst), FILTER_ID);
        assert_eq!(PLAIN_C_ABI_FORWARD_META.load(Ordering::SeqCst), 0x4a);
        assert_eq!(PLAIN_C_ABI_BACKWARD_META.load(Ordering::SeqCst), 0x4a);
        assert_eq!(PLAIN_C_ABI_FORWARD_TYPESIZE.load(Ordering::SeqCst), 4);
        assert_eq!(PLAIN_C_ABI_BACKWARD_TYPESIZE.load(Ordering::SeqCst), 4);
        assert_eq!(
            PLAIN_C_ABI_FORWARD_BLOCKSIZE.load(Ordering::SeqCst),
            src.len() as i32
        );
        assert_eq!(PLAIN_C_ABI_FORWARD_FILTER.load(Ordering::SeqCst), FILTER_ID);
        assert_eq!(PLAIN_C_ABI_FORWARD_FILTER_META.load(Ordering::SeqCst), 0x4a);
        assert_eq!(PLAIN_C_ABI_FORWARD_SCHUNK.load(Ordering::SeqCst), 0);
        assert_eq!(PLAIN_C_ABI_BACKWARD_SCHUNK.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn test_blosc2_register_filter_allows_null_callbacks_and_raw_names() {
        let _lock = C_ABI_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        const NULL_CALLBACK_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 72;
        const NULL_NAME_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 73;
        const EMPTY_NAME_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 74;
        const NON_UTF8_NAME_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 75;

        let null_callbacks = Blosc2FilterAbi {
            id: NULL_CALLBACK_ID,
            name: c"null-callbacks".as_ptr(),
            version: 1,
            forward: None,
            backward: None,
        };
        assert_eq!(
            unsafe { blosc2_register_filter(&null_callbacks as *const Blosc2FilterAbi) },
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            registered_filter_info(NULL_CALLBACK_ID),
            Some(("null-callbacks", 1))
        );
        let src: Vec<u8> = (0..16u8).collect();
        let mut encoded = vec![0u8; src.len()];
        let mut scratch = vec![0u8; src.len()];
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let filters_meta = [0; BLOSC2_MAX_FILTERS];
        filters[BLOSC2_MAX_FILTERS - 1] = NULL_CALLBACK_ID;
        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src,
                &mut encoded,
                &mut scratch,
                &filters,
                &filters_meta,
                1,
                0,
                None
            ),
            0
        );
        encoded.copy_from_slice(&src);
        assert_eq!(
            apply_filter_pipeline_for_decompression(
                &mut encoded,
                &mut scratch,
                src.len(),
                &filters,
                &filters_meta,
                BLOSC2_VERSION_FORMAT,
                1,
                0,
                None,
                1
            ),
            0
        );

        let null_name = Blosc2FilterAbi {
            id: NULL_NAME_ID,
            name: std::ptr::null(),
            version: 2,
            forward: Some(c_abi_forward_filter),
            backward: Some(c_abi_backward_filter),
        };
        assert_eq!(
            unsafe { blosc2_register_filter(&null_name as *const Blosc2FilterAbi) },
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(registered_filter_info(NULL_NAME_ID), None);

        let empty_name = Blosc2FilterAbi {
            id: EMPTY_NAME_ID,
            name: c"".as_ptr(),
            version: 3,
            forward: Some(c_abi_forward_filter),
            backward: Some(c_abi_backward_filter),
        };
        assert_eq!(
            unsafe { blosc2_register_filter(&empty_name as *const Blosc2FilterAbi) },
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(registered_filter_info(EMPTY_NAME_ID), Some(("", 3)));

        let non_utf8_name = [0xffu8, 0x00];
        let non_utf8_name = Blosc2FilterAbi {
            id: NON_UTF8_NAME_ID,
            name: non_utf8_name.as_ptr().cast(),
            version: 4,
            forward: Some(c_abi_forward_filter),
            backward: Some(c_abi_backward_filter),
        };
        assert_eq!(
            unsafe { blosc2_register_filter(&non_utf8_name as *const Blosc2FilterAbi) },
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            registered_filter_info(NON_UTF8_NAME_ID),
            Some(("\u{ff}", 4))
        );
    }

    #[test]
    fn test_known_global_plugin_filters_have_c_metadata() {
        let expected = [
            (BLOSC_FILTER_NDCELL, "ndcell"),
            (BLOSC_FILTER_NDMEAN, "ndmean"),
            (BLOSC_FILTER_BYTEDELTA_BUGGY, "bytedelta_buggy"),
            (BLOSC_FILTER_BYTEDELTA, "bytedelta"),
            (BLOSC_FILTER_INT_TRUNC, "int_trunc"),
        ];

        for (filter_id, name) in expected {
            assert!(is_known_global_filter(filter_id));
            assert_eq!(known_global_filter_info(filter_id), Some((name, 1)));
            assert!(is_registered_filter(filter_id));
            assert_eq!(registered_filter_info(filter_id), Some((name, 1)));
        }
        assert!(!is_known_global_filter(BLOSC_FILTER_INT_TRUNC + 1));
        assert_eq!(known_global_filter_info(BLOSC_FILTER_INT_TRUNC + 1), None);
    }

    #[test]
    fn test_known_global_filter_ids_cannot_be_preempted_before_lazy_registration() {
        assert_eq!(
            register_filter(BLOSC_FILTER_NDCELL, copy_filter, copy_filter),
            Err("User-defined filter IDs must be >= 160")
        );
        assert_eq!(
            register_fallible_filter(
                BLOSC_FILTER_NDCELL,
                copy_fallible_filter,
                copy_fallible_filter
            ),
            Err("User-defined filter IDs must be >= 160")
        );
        assert_eq!(
            register_context_filter(BLOSC_FILTER_NDCELL, apply_ndmean_filter, undo_ndmean_filter),
            Err("User-defined filter IDs must be >= 160")
        );

        assert_eq!(
            register_global_filter(BLOSC_FILTER_NDCELL, copy_filter, copy_filter),
            Err("Global plugin filter ID already registered")
        );
        assert_eq!(
            register_named_global_filter(
                BLOSC_FILTER_NDCELL,
                "ndcell",
                reverse_filter,
                reverse_filter
            ),
            Ok(())
        );
        assert_eq!(
            register_named_global_context_filter(
                BLOSC_FILTER_NDCELL,
                "other-ndcell",
                apply_ndcell_filter,
                undo_ndcell_filter
            ),
            Err("Global plugin filter ID already registered")
        );
        assert_eq!(
            register_global_filter_with_metadata(
                BLOSC_FILTER_NDCELL,
                "ndcell",
                9,
                copy_filter,
                copy_filter
            ),
            Ok(())
        );
        assert_eq!(
            registered_filter_info(BLOSC_FILTER_NDCELL),
            Some(("ndcell", 1))
        );
        assert_eq!(
            register_global_fallible_filter(
                BLOSC_FILTER_NDCELL,
                copy_fallible_filter,
                copy_fallible_filter
            ),
            Err("Global plugin filter ID already registered")
        );
        assert_eq!(
            register_named_global_fallible_filter(
                BLOSC_FILTER_NDCELL,
                "ndcell",
                copy_fallible_filter,
                copy_fallible_filter
            ),
            Ok(())
        );
        assert_eq!(
            register_global_fallible_filter_with_metadata(
                BLOSC_FILTER_NDCELL,
                "ndcell",
                9,
                copy_fallible_filter,
                copy_fallible_filter
            ),
            Ok(())
        );
        assert_eq!(
            registered_filter_info(BLOSC_FILTER_NDCELL),
            Some(("ndcell", 1))
        );
        assert_eq!(
            register_global_context_filter(
                BLOSC_FILTER_NDCELL,
                apply_ndmean_filter,
                undo_ndmean_filter
            ),
            Err("Global plugin filter ID already registered")
        );
        assert_eq!(
            register_named_global_context_filter(
                BLOSC_FILTER_NDCELL,
                "ndcell",
                apply_ndmean_filter,
                undo_ndmean_filter
            ),
            Ok(())
        );

        assert_eq!(
            register_global_context_filter_with_metadata(
                BLOSC_FILTER_NDCELL,
                "ndcell",
                1,
                apply_ndcell_filter,
                undo_ndcell_filter
            ),
            Ok(())
        );
        assert_eq!(
            registered_filter_info(BLOSC_FILTER_NDCELL),
            Some(("ndcell", 1))
        );
    }

    #[test]
    fn test_ndcell_ndmean_are_marked_b2nd_metadata_bound() {
        for filter in [BLOSC_FILTER_NDCELL, BLOSC_FILTER_NDMEAN] {
            assert!(is_known_global_filter(filter));
            assert!(is_registered_filter(filter));
            assert!(global_filter_requires_b2nd_metadata(filter));

            let mut filters = [0; BLOSC2_MAX_FILTERS];
            let mut filters_meta = [0; BLOSC2_MAX_FILTERS];
            filters[BLOSC2_MAX_FILTERS - 2] = filter;
            filters_meta[BLOSC2_MAX_FILTERS - 2] = 4;

            let src = vec![0u8; 64];
            let mut buf1 = vec![0u8; src.len()];
            let mut buf2 = vec![0u8; src.len()];
            assert_eq!(
                apply_filter_pipeline_for_compression(
                    &src,
                    &mut buf1,
                    &mut buf2,
                    &filters,
                    &filters_meta,
                    4,
                    0,
                    None
                ),
                0
            );
        }

        assert!(!global_filter_requires_b2nd_metadata(
            BLOSC_FILTER_BYTEDELTA
        ));
        assert!(!global_filter_requires_b2nd_metadata(
            BLOSC_FILTER_INT_TRUNC
        ));
    }

    #[test]
    fn test_ndcell_ndmean_cell_sizes_and_callbacks_fail_with_c_code() {
        let b2nd_meta = b2nd_meta_1d_for_test(4);
        let src = [1u8, 2, 3, 4];
        let mut dest = [0u8; 4];
        let mut ctx = FilterCallbackContext {
            filter_id: BLOSC_FILTER_NDCELL,
            filter_slot: BLOSC2_MAX_FILTERS - 1,
            meta: 2,
            typesize: 1,
            cparams: None,
            dparams: None,
            chunk: FilterChunkContext {
                schunk: 0x1000,
                nchunk: -1,
                nblock: 0,
                block_offset: 0,
                blocksize: src.len(),
                bsize: src.len(),
            },
            b2nd_metalayer: Some(&b2nd_meta),
            user_data: 0,
        };

        assert!(ndcell_layout(2, 1, src.len(), Some(&b2nd_meta), false).is_some());
        for meta in [0, 5, 0x80, 0xff] {
            assert!(ndcell_layout(meta, 1, src.len(), Some(&b2nd_meta), false).is_none());
            ctx.meta = meta;
            assert_eq!(
                apply_ndcell_filter(&mut ctx, &src, &mut dest),
                BLOSC2_ERROR_FAILURE
            );
            assert_eq!(
                undo_ndcell_filter(&mut ctx, &src, &mut dest),
                BLOSC2_ERROR_FAILURE
            );
        }

        let src_f32: Vec<u8> = [1.0f32, 2.0, 3.0, 4.0]
            .into_iter()
            .flat_map(f32::to_ne_bytes)
            .collect();
        let mut dest_f32 = vec![0u8; src_f32.len()];
        ctx.filter_id = BLOSC_FILTER_NDMEAN;
        ctx.typesize = 4;
        ctx.chunk.blocksize = src_f32.len();
        ctx.chunk.bsize = src_f32.len();
        for meta in [0, 0x80, 0xff] {
            ctx.meta = meta;
            assert_eq!(
                apply_ndmean_filter(&mut ctx, &src_f32, &mut dest_f32),
                BLOSC2_ERROR_FAILURE
            );
            assert_eq!(
                undo_ndmean_filter(&mut ctx, &src_f32, &mut dest_f32),
                BLOSC2_ERROR_FAILURE
            );
        }
    }

    /// From test_ndcell_oversized_blockshape.c and test_ndmean_oversized.c of C-Blosc2.
    #[test]
    fn test_nd_filters_refuse_wrong_block_shapes() {
        let meta = |rows: i32, cols: i32| {
            let mut meta = crate::b2nd::B2ndMeta::new(vec![4, 4], vec![4, 4], vec![4, 4], "<f4", 0)
                .unwrap()
                .serialize()
                .unwrap();
            // The block shape is the last array before the format and the dtype.
            let pos = meta.len() - (1 + 5 + 3) - 2 * 5;
            assert_eq!(&meta[pos..pos + 5], [0xd2, 0, 0, 0, 4]);
            meta[pos + 1..pos + 5].copy_from_slice(&rows.to_be_bytes());
            meta[pos + 6..pos + 10].copy_from_slice(&cols.to_be_bytes());
            meta
        };
        for clamp in [false, true] {
            let layout = |rows, cols, len| ndcell_layout(2, 4, len, Some(&meta(rows, cols)), clamp);
            assert!(layout(16, 16, 1024).is_some());
            // The size of the block is the length plus 2^32.
            assert!(layout(65536, 65537, 262_144).is_none());
            assert!(layout(0, 64, 1024).is_none());
            assert!(layout(0, 64, 0).is_none());
            assert!(layout(-1, 64, 1024).is_none());
            assert!(layout(i32::MAX, i32::MAX, 1024).is_none());
        }
    }

    #[test]
    fn test_ndcell_cells_of_more_than_127_items_round_trip() {
        let b2nd_meta = b2nd_meta_1d_for_test(300);
        let src: Vec<u8> = (0..300u32).map(|i| (i % 251) as u8).collect();
        for meta in [127, 128, 200, 255] {
            let (b2nd, cellshape, index_shape) =
                ndcell_layout(meta, 1, 300, Some(&b2nd_meta), false).unwrap();
            let mut encoded = vec![0; 300];
            let mut decoded = vec![0; 300];
            ndcell_copy_forward(&src, &mut encoded, 1, &b2nd, &cellshape, &index_shape).unwrap();
            ndcell_copy_backward(&encoded, &mut decoded, 1, &b2nd, &cellshape, &index_shape)
                .unwrap();
            assert_eq!(decoded, src);
        }
    }

    #[test]
    fn test_nd_filter_blocks_that_cannot_be_restored_are_known() {
        let mut shapes: Vec<Vec<i32>> = (1..=9).map(|a| vec![a]).collect();
        for a in 1..=9 {
            for b in 1..=9 {
                shapes.push(vec![a, b]);
                shapes.extend((1..=9).map(|c| vec![a, b, c]));
            }
        }
        for shape in &shapes {
            let dims: Vec<i64> = shape.iter().map(|&dim| i64::from(dim)).collect();
            let b2nd_meta =
                crate::b2nd::B2ndMeta::new(dims, shape.clone(), shape.clone(), "<f4", 0)
                    .unwrap()
                    .serialize()
                    .unwrap();
            let items = shape.iter().product::<i32>() as usize;
            let src: Vec<u8> = (0..items).flat_map(|i| (i as f32).to_ne_bytes()).collect();
            for meta in 1..=5u8 {
                let mut ctx = FilterCallbackContext {
                    filter_id: BLOSC_FILTER_NDMEAN,
                    filter_slot: BLOSC2_MAX_FILTERS - 1,
                    meta,
                    typesize: 4,
                    cparams: None,
                    dparams: None,
                    chunk: FilterChunkContext {
                        schunk: 0,
                        nchunk: 0,
                        nblock: 0,
                        block_offset: 0,
                        blocksize: src.len(),
                        bsize: src.len(),
                    },
                    b2nd_metalayer: Some(&b2nd_meta),
                    user_data: 0,
                };
                let mut encoded = vec![0u8; src.len()];
                let mut decoded = vec![0u8; src.len()];

                assert_eq!(apply_ndmean_filter(&mut ctx, &src, &mut encoded), 0);
                let restorable = undo_ndmean_filter(&mut ctx, &encoded, &mut decoded) == 0;
                let check =
                    check_filters_can_be_undone(&[BLOSC_FILTER_NDMEAN], &[meta], Some(&b2nd_meta));
                assert_eq!(check.is_ok(), restorable, "NDMEAN {shape:?} meta {meta}");

                ctx.filter_id = BLOSC_FILTER_NDCELL;
                if apply_ndcell_filter(&mut ctx, &src, &mut encoded) == 0 {
                    assert_eq!(undo_ndcell_filter(&mut ctx, &encoded, &mut decoded), 0);
                    assert_eq!(decoded, src, "NDCELL {shape:?} meta {meta}");
                }
            }
        }
    }

    #[cfg(feature = "plugin-ndmean")]
    #[test]
    fn test_ndmean_array_that_cannot_be_read_is_not_written() {
        use crate::b2nd::{B2ndArray, B2ndMeta};
        use crate::compress::{blosc2_error_code, CParams, DParams};

        let data: Vec<u8> = (0..32 * 32)
            .flat_map(|i| (i as f32).to_ne_bytes())
            .collect();
        let write_with = |data: &[u8], blockshape: [i32; 2], clevel: u8| {
            let meta = B2ndMeta::new(vec![32, 32], vec![16, 16], blockshape.to_vec(), "<f4", 0);
            let cparams = CParams {
                compcode: BLOSC_LZ4,
                clevel,
                typesize: 4,
                filters: [0, 0, 0, 0, 0, BLOSC_FILTER_NDMEAN],
                filters_meta: [0, 0, 0, 0, 0, 4],
                ..Default::default()
            };
            B2ndArray::from_dense_buffer(meta.unwrap(), data, cparams, DParams::default())
        };
        let write = |blockshape| write_with(&data, blockshape, 5);
        let zeros = vec![0; data.len()];
        for blockshape in [[1, 16], [2, 16], [3, 5]] {
            let err = write(blockshape).err();
            assert_eq!(err, Some(NDMEAN_BLOCKSHAPE_ERROR.into()), "{blockshape:?}");
            // Chunks that are read without the filter.
            for (data, clevel) in [(&zeros, 5), (&data, 0)] {
                let array = write_with(data, blockshape, clevel).unwrap();
                assert_eq!(&array.to_dense_buffer().unwrap(), data);
            }
        }
        assert_eq!(
            blosc2_error_code(NDMEAN_BLOCKSHAPE_ERROR),
            BLOSC2_ERROR_FILTER_PIPELINE
        );
        for blockshape in [[4, 16], [16, 2], [2, 3], [1, 4], [16, 16]] {
            let array = write(blockshape).unwrap();
            assert_eq!(array.to_dense_buffer().unwrap().len(), data.len());
        }
    }

    #[cfg(feature = "plugin-ndmean")]
    #[test]
    fn test_unreadable_ndmean_is_refused_with_dictionary_vl_blocks_and_updates() {
        use crate::b2nd::{B2ndArray, B2ndMeta};
        use crate::compress::{
            compress, compress_vl_blocks, decompress, replace_aligned_blocks, CParams, DParams,
        };

        let data: Vec<u8> = (0..6400)
            .flat_map(|i| ((i / 7 % 50) as f32).to_ne_bytes())
            .collect();
        let zeros = vec![0; data.len()];
        let meta = || B2ndMeta::new(vec![400, 16], vec![400, 16], vec![2, 16], "<f4", 0).unwrap();
        for compcode in [BLOSC_LZ4, BLOSC_LZ4HC, BLOSC_ZSTD] {
            for nthreads in [1, 4] {
                let cparams = CParams {
                    compcode,
                    nthreads,
                    typesize: 4,
                    blocksize: 128,
                    use_dict: true,
                    filters: [0, 0, 0, 0, 0, BLOSC_FILTER_NDMEAN],
                    filters_meta: [0, 0, 0, 0, 0, 4],
                    b2nd_metalayer: Some(meta().serialize().unwrap()),
                    ..Default::default()
                };
                let refused = Err(NDMEAN_BLOCKSHAPE_ERROR);
                assert_eq!(compress(&data, &cparams), refused);
                let array = B2ndArray::from_dense_buffer(
                    meta(),
                    &data,
                    cparams.clone(),
                    DParams::default(),
                );
                assert_eq!(array.err(), Some(NDMEAN_BLOCKSHAPE_ERROR.into()));
                // A chunk of zeros is read without the filter.
                assert_eq!(
                    decompress(&compress(&zeros, &cparams).unwrap()).unwrap(),
                    zeros
                );

                let blocks: Vec<&[u8]> = data.chunks(128).collect();
                assert_eq!(compress_vl_blocks(&blocks, &cparams), refused);

                // A chunk as C and older versions wrote it.
                let nofilter = CParams {
                    filters: [0; BLOSC2_MAX_FILTERS],
                    filters_meta: [0; BLOSC2_MAX_FILTERS],
                    use_dict: false,
                    ..cparams.clone()
                };
                let mut chunk = compress(&data, &nofilter).unwrap();
                chunk[BLOSC2_CHUNK_FILTER_CODES + 5] = BLOSC_FILTER_NDMEAN;
                chunk[BLOSC2_CHUNK_FILTER_META + 5] = 4;
                let updated = replace_aligned_blocks(&chunk, 0, &data, &cparams);
                if compcode == BLOSC_LZ4HC {
                    // The header says LZ4, so this always asks for a full rewrite.
                    assert_eq!(updated, Ok(None));
                } else {
                    assert_eq!(updated, Err(NDMEAN_BLOCKSHAPE_ERROR));
                }
            }
        }
    }

    #[cfg(feature = "plugin-bytedelta")]
    #[test]
    fn test_bytedelta_global_filter_roundtrips_byte_streams() {
        let src: Vec<u8> = (0..130)
            .flat_map(|idx| (idx as u32).wrapping_mul(17).to_ne_bytes())
            .collect();
        let filters = [0, 0, 0, 0, 0, BLOSC_FILTER_BYTEDELTA];
        let mut filters_meta = [0; BLOSC2_MAX_FILTERS];
        filters_meta[BLOSC2_MAX_FILTERS - 1] = 4;
        let mut encoded = vec![0u8; src.len()];
        let mut scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_compression(
            &src,
            &mut encoded,
            &mut scratch,
            &filters,
            &filters_meta,
            4,
            0,
            None,
        );
        assert_ne!(current, 0);
        let encoded = if current == 1 { encoded } else { scratch };
        assert_ne!(encoded, src);

        let mut decoded = encoded.clone();
        let mut scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_decompression(
            &mut decoded,
            &mut scratch,
            src.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            4,
            0,
            None,
            1,
        );
        assert_ne!(current, 0);
        let decoded = if current == 1 { decoded } else { scratch };
        assert_eq!(decoded, src);
    }

    #[cfg(feature = "plugin-bytedelta")]
    #[test]
    fn test_bytedelta_meta_zero_uses_schunk_context_typesize() {
        let src: Vec<u8> = (0..33)
            .flat_map(|idx| (idx as u32).wrapping_mul(19).to_ne_bytes())
            .collect();
        let filters = [0, 0, 0, 0, 0, BLOSC_FILTER_BYTEDELTA];
        let filters_meta = [0; BLOSC2_MAX_FILTERS];
        let cparams = FilterCParamsContext {
            compcode: 0,
            compcode_meta: 0,
            clevel: 0,
            use_dict: false,
            typesize: 2,
            blocksize: src.len() as i32,
            splitmode: 0,
            filters,
            filters_meta,
            nthreads: 1,
            nchunk: -1,
            user_data: 0,
            preparams: 0,
            tuner_id: 0,
            instr_codec: false,
            codec_params: 0,
        };
        let dparams = FilterDParamsContext {
            nthreads: 1,
            typesize: 2,
            nchunk: -1,
            user_data: 0,
            postparams: 0,
        };
        let chunk = FilterChunkContext {
            schunk: 0x2000,
            nchunk: -1,
            nblock: 0,
            block_offset: 0,
            blocksize: src.len(),
            bsize: src.len(),
        };
        let context = FilterPipelineContext {
            cparams: Some(&cparams),
            dparams: None,
            chunk,
            b2nd_metalayer: None,
            user_data: 0,
        };
        let mut encoded = vec![0u8; src.len()];
        let mut scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_compression_with_context(
            &src,
            &mut encoded,
            &mut scratch,
            &filters,
            &filters_meta,
            4,
            0,
            None,
            Some(context),
        );
        assert_ne!(current, 0);
        let mut encoded = if current == 1 { encoded } else { scratch };

        let mut decoded_scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_decompression_with_context(
            &mut encoded,
            &mut decoded_scratch,
            src.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            4,
            0,
            None,
            1,
            Some(FilterPipelineContext {
                cparams: None,
                dparams: Some(&dparams),
                chunk,
                b2nd_metalayer: None,
                user_data: 0,
            }),
        );
        assert_ne!(current, 0);
        let decoded = if current == 1 {
            encoded
        } else {
            decoded_scratch
        };
        assert_eq!(decoded, src);

        let missing_context = apply_filter_pipeline_for_compression(
            &src,
            &mut vec![0u8; src.len()],
            &mut vec![0u8; src.len()],
            &filters,
            &filters_meta,
            4,
            0,
            None,
        );
        assert_eq!(missing_context, 0);

        let mut ctx = FilterCallbackContext {
            filter_id: BLOSC_FILTER_BYTEDELTA,
            filter_slot: BLOSC2_MAX_FILTERS - 1,
            meta: 0,
            typesize: 4,
            cparams: Some(&cparams),
            dparams: None,
            chunk: FilterChunkContext { schunk: 0, ..chunk },
            b2nd_metalayer: None,
            user_data: 0,
        };
        let mut dest = vec![0u8; src.len()];
        for forward in [
            apply_bytedelta_filter as ContextFilterForwardFn,
            bytedelta_buggy_forward_impl,
        ] {
            assert_eq!(forward(&mut ctx, &src, &mut dest), BLOSC2_ERROR_FAILURE);
        }

        ctx.cparams = None;
        ctx.dparams = Some(&dparams);
        for backward in [
            undo_bytedelta_filter as ContextFilterBackwardFn,
            bytedelta_buggy_backward_impl,
        ] {
            assert_eq!(backward(&mut ctx, &src, &mut dest), BLOSC2_ERROR_FAILURE);
        }

        ctx.chunk.schunk = 0x2000;
        ctx.cparams = None;
        ctx.dparams = None;
        assert_eq!(apply_bytedelta_filter(&mut ctx, &src, &mut dest), 0);
        assert_ne!(dest, src);
        let mut decoded = vec![0u8; src.len()];
        assert_eq!(undo_bytedelta_filter(&mut ctx, &dest, &mut decoded), 0);
        assert_eq!(decoded, src);
        assert_eq!(bytedelta_buggy_forward_impl(&mut ctx, &src, &mut dest), 0);
    }

    #[cfg(feature = "plugin-bytedelta")]
    #[test]
    fn test_bytedelta_rejects_c_incompatible_metadata_and_keeps_partial_tails() {
        let src: Vec<u8> = (0..130)
            .flat_map(|idx| (idx as u32).wrapping_mul(0x0123_4567).to_ne_bytes())
            .collect();
        let filters = [0, 0, 0, 0, 0, BLOSC_FILTER_BYTEDELTA];
        let mut filters_meta = [0; BLOSC2_MAX_FILTERS];
        let mut encoded = vec![0u8; src.len()];
        let mut scratch = vec![0u8; src.len()];

        let current = apply_filter_pipeline_for_compression(
            &src,
            &mut encoded,
            &mut scratch,
            &filters,
            &filters_meta,
            4,
            0,
            None,
        );
        assert_eq!(current, 0);

        let mut decoded = src.clone();
        let mut decode_scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_decompression(
            &mut decoded,
            &mut decode_scratch,
            src.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            4,
            0,
            None,
            1,
        );
        assert_eq!(current, 0);

        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src,
                &mut encoded,
                &mut scratch,
                &filters,
                &filters_meta,
                BLOSC2_MAXTYPESIZE + 1,
                0,
                None,
            ),
            0
        );

        filters_meta[BLOSC2_MAX_FILTERS - 1] = 4;
        let src_with_tail = &src[..src.len() - 1];
        let current = apply_filter_pipeline_for_compression(
            src_with_tail,
            &mut encoded[..src_with_tail.len()],
            &mut scratch[..src_with_tail.len()],
            &filters,
            &filters_meta,
            4,
            0,
            None,
        );
        assert_ne!(current, 0);
        let encoded = if current == 1 {
            &encoded[..src_with_tail.len()]
        } else {
            &scratch[..src_with_tail.len()]
        };
        let main_len = src_with_tail.len() - 3;
        assert_eq!(encoded[main_len..], src_with_tail[main_len..]);

        let mut decoded = encoded.to_vec();
        let mut scratch = vec![0u8; src_with_tail.len()];
        let current = apply_filter_pipeline_for_decompression(
            &mut decoded,
            &mut scratch,
            src_with_tail.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            4,
            0,
            None,
            1,
        );
        assert_ne!(current, 0);
        let decoded = if current == 1 { decoded } else { scratch };
        assert_eq!(decoded, src_with_tail);
    }

    #[cfg(feature = "plugin-bytedelta")]
    #[test]
    fn test_bytedelta_buggy_matches_legacy_simd_tail_split() {
        let src: Vec<u8> = (0..70).map(|idx| (idx * 7 + 3) as u8).collect();
        let filters = [0, 0, 0, 0, 0, BLOSC_FILTER_BYTEDELTA_BUGGY];
        let mut filters_meta = [0; BLOSC2_MAX_FILTERS];
        filters_meta[BLOSC2_MAX_FILTERS - 1] = 2;
        let mut encoded = vec![0u8; src.len()];
        let mut scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_compression(
            &src,
            &mut encoded,
            &mut scratch,
            &filters,
            &filters_meta,
            2,
            0,
            None,
        );
        assert_ne!(current, 0);
        let encoded = if current == 1 { encoded } else { scratch };

        let stream_len = src.len() / 2;
        let tail_start = stream_len - (stream_len % 16);
        if bytedelta_buggy_simd_path_available() {
            assert_eq!(encoded[tail_start], src[tail_start]);
            assert_eq!(
                encoded[stream_len + tail_start],
                src[stream_len + tail_start]
            );
        } else {
            assert_eq!(
                encoded[tail_start],
                src[tail_start].wrapping_sub(src[tail_start - 1])
            );
            assert_eq!(
                encoded[stream_len + tail_start],
                src[stream_len + tail_start].wrapping_sub(src[stream_len + tail_start - 1])
            );
        }

        let mut decoded = encoded.clone();
        let mut scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_decompression(
            &mut decoded,
            &mut scratch,
            src.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            2,
            0,
            None,
            1,
        );
        assert_ne!(current, 0);
        let decoded = if current == 1 { decoded } else { scratch };
        assert_eq!(decoded, src);
    }

    #[test]
    fn test_bytedelta_buggy_has_explicit_simd_and_non_simd_paths() {
        let src: Vec<u8> = (0..70).map(|idx| (idx * 7 + 3) as u8).collect();
        let mut fixed = vec![0u8; src.len()];
        let mut simd_buggy = vec![0u8; src.len()];
        let mut non_simd_buggy = vec![0u8; src.len()];

        assert_eq!(bytedelta_forward_core(2, &src, &mut fixed), 0);
        assert_eq!(
            bytedelta_buggy_forward_core_with_simd(2, &src, &mut simd_buggy, true),
            0
        );
        assert_eq!(
            bytedelta_buggy_forward_core_with_simd(2, &src, &mut non_simd_buggy, false),
            0
        );

        assert_eq!(non_simd_buggy, fixed);
        assert_ne!(simd_buggy, fixed);

        let mut simd_decoded = vec![0u8; src.len()];
        let mut non_simd_decoded = vec![0u8; src.len()];
        assert_eq!(
            bytedelta_buggy_backward_core_with_simd(2, &simd_buggy, &mut simd_decoded, true),
            0
        );
        assert_eq!(
            bytedelta_buggy_backward_core_with_simd(
                2,
                &non_simd_buggy,
                &mut non_simd_decoded,
                false
            ),
            0
        );
        assert_eq!(simd_decoded, src);
        assert_eq!(non_simd_decoded, src);
    }

    #[test]
    fn test_bytedelta_cores_reject_zero_typesize_and_keep_partial_tails() {
        let src: Vec<u8> = (0..23).map(|idx| (idx * 11 + 5) as u8).collect();

        for forward in [
            bytedelta_forward_core as fn(usize, &[u8], &mut [u8]) -> i32,
            bytedelta_buggy_forward_core,
        ] {
            let mut dest = vec![0xA5; src.len()];
            assert_eq!(forward(0, &src, &mut dest), 1);
            assert_eq!(dest, vec![0xA5; src.len()]);

            assert_eq!(forward(5, &src, &mut dest), 0);
            assert_eq!(&dest[20..], &src[20..]);
        }

        for backward in [
            bytedelta_backward_core as fn(usize, &[u8], &mut [u8]) -> i32,
            bytedelta_buggy_backward_core,
        ] {
            let mut dest = vec![0x5A; src.len()];
            assert_eq!(backward(0, &src, &mut dest), 1);
            assert_eq!(dest, vec![0x5A; src.len()]);

            assert_eq!(backward(5, &src, &mut dest), 0);
            assert_eq!(&dest[20..], &src[20..]);
        }
    }

    #[cfg(feature = "plugin-int-trunc")]
    #[test]
    fn test_int_trunc_global_filter_truncates_integer_precision() {
        let values = [0x1234_5678u32, 0xFFFF_FFFF, 0x0000_0001, 0x8765_4321];
        let src: Vec<u8> = values.into_iter().flat_map(u32::to_ne_bytes).collect();
        let filters = [0, 0, 0, 0, 0, BLOSC_FILTER_INT_TRUNC];
        let mut filters_meta = [0; BLOSC2_MAX_FILTERS];
        filters_meta[BLOSC2_MAX_FILTERS - 1] = 20;
        let mut encoded = vec![0u8; src.len()];
        let mut scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_compression(
            &src,
            &mut encoded,
            &mut scratch,
            &filters,
            &filters_meta,
            4,
            0,
            None,
        );
        assert_ne!(current, 0);
        let encoded = if current == 1 { encoded } else { scratch };

        let expected: Vec<u8> = [0x1234_5000u32, 0xFFFF_F000, 0, 0x8765_4000]
            .into_iter()
            .flat_map(u32::to_ne_bytes)
            .collect();
        assert_eq!(encoded, expected);

        let mut decoded = encoded.clone();
        let mut scratch = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_decompression(
            &mut decoded,
            &mut scratch,
            src.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            4,
            0,
            None,
            1,
        );
        assert_ne!(current, 0);
        let decoded = if current == 1 { decoded } else { scratch };
        assert_eq!(decoded, expected);

        let src_with_tail = [&src[..], &[0xAA, 0xBB][..]].concat();
        let mut encoded = vec![0xA5u8; src_with_tail.len()];
        let mut scratch = vec![0x5Au8; src_with_tail.len()];
        let current = apply_filter_pipeline_for_compression(
            &src_with_tail,
            &mut encoded,
            &mut scratch,
            &filters,
            &filters_meta,
            4,
            0,
            None,
        );
        assert_ne!(current, 0);
        let encoded = if current == 1 { encoded } else { scratch };
        assert_eq!(&encoded[src.len()..], &[0xAA, 0xBB]);

        let mut decoded = encoded.clone();
        let mut scratch = vec![0x5Au8; src_with_tail.len()];
        let current = apply_filter_pipeline_for_decompression(
            &mut decoded,
            &mut scratch,
            src_with_tail.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            4,
            0,
            None,
            1,
        );
        assert_ne!(current, 0);
        let decoded = if current == 1 { decoded } else { scratch };
        assert_eq!(&decoded[..src.len()], &expected);
        assert_eq!(&decoded[src.len()..], &[0xAA, 0xBB]);
    }

    #[cfg(feature = "plugin-int-trunc")]
    #[test]
    fn test_int_trunc_context_uses_cparams_typesize() {
        let values = [0x1234_5678u32, 0x8765_4321];
        let src: Vec<u8> = values.into_iter().flat_map(u32::to_ne_bytes).collect();
        let filters = [0, 0, 0, 0, 0, BLOSC_FILTER_INT_TRUNC];
        let mut filters_meta = [0; BLOSC2_MAX_FILTERS];
        filters_meta[BLOSC2_MAX_FILTERS - 1] = 20;
        let cparams = FilterCParamsContext {
            compcode: 0,
            compcode_meta: 0,
            clevel: 0,
            use_dict: false,
            typesize: 4,
            blocksize: src.len() as i32,
            splitmode: 0,
            filters,
            filters_meta,
            nthreads: 1,
            nchunk: -1,
            user_data: 0,
            preparams: 0,
            tuner_id: 0,
            instr_codec: false,
            codec_params: 0,
        };
        let context = FilterPipelineContext {
            cparams: Some(&cparams),
            dparams: None,
            chunk: FilterChunkContext {
                schunk: 0,
                nchunk: -1,
                nblock: 0,
                block_offset: 0,
                blocksize: src.len(),
                bsize: src.len(),
            },
            b2nd_metalayer: None,
            user_data: 0,
        };
        let mut encoded = vec![0u8; src.len()];
        let mut scratch = vec![0u8; src.len()];

        let current = apply_filter_pipeline_for_compression_with_context(
            &src,
            &mut encoded,
            &mut scratch,
            &filters,
            &filters_meta,
            2,
            0,
            None,
            Some(context),
        );
        assert_ne!(current, 0);
        let encoded = if current == 1 { encoded } else { scratch };
        let expected: Vec<u8> = [0x1234_5000u32, 0x8765_4000]
            .into_iter()
            .flat_map(u32::to_ne_bytes)
            .collect();
        assert_eq!(encoded, expected);

        let bad_cparams = FilterCParamsContext {
            typesize: 3,
            ..cparams
        };
        let mut bad_ctx = FilterCallbackContext {
            filter_id: BLOSC_FILTER_INT_TRUNC,
            filter_slot: BLOSC2_MAX_FILTERS - 1,
            meta: 20,
            typesize: 3,
            cparams: Some(&bad_cparams),
            dparams: None,
            chunk: FilterChunkContext {
                schunk: 0,
                nchunk: -1,
                nblock: 0,
                block_offset: 0,
                blocksize: src.len(),
                bsize: src.len(),
            },
            b2nd_metalayer: None,
            user_data: 0,
        };
        let mut bad_dest = vec![0u8; src.len()];
        assert_eq!(
            apply_int_trunc_filter(&mut bad_ctx, &src, &mut bad_dest),
            BLOSC2_ERROR_FAILURE
        );
        let mut short_dest = vec![0u8; src.len() - 1];
        assert_eq!(
            undo_int_trunc_filter(&mut bad_ctx, &src, &mut short_dest),
            BLOSC2_ERROR_FAILURE
        );
    }

    #[test]
    fn test_register_global_filter_accepts_c_global_registered_ids() {
        const FILTER_ID: u8 = BLOSC2_GLOBAL_REGISTERED_FILTERS_START + 7;

        assert_eq!(
            register_global_filter(BLOSC_TRUNC_PREC, copy_filter, copy_filter),
            Err("Global plugin filter IDs must be in 32..=159")
        );
        assert!(register_global_filter(FILTER_ID, copy_filter, copy_filter).is_ok());
        assert!(is_registered_filter(FILTER_ID));
        assert!(register_global_filter(FILTER_ID, copy_filter, copy_filter).is_ok());
        assert_eq!(
            register_global_filter(FILTER_ID, copy_filter, reverse_filter),
            Err("Global plugin filter ID already registered")
        );
        const NAMED_FILTER_ID: u8 = BLOSC2_GLOBAL_REGISTERED_FILTERS_START + 8;
        assert!(register_named_global_filter(
            NAMED_FILTER_ID,
            "named-global-copy",
            copy_filter,
            copy_filter
        )
        .is_ok());
        assert!(register_named_global_filter(
            NAMED_FILTER_ID,
            "named-global-copy",
            reverse_filter,
            reverse_filter
        )
        .is_ok());
        assert_eq!(
            register_named_global_filter(
                NAMED_FILTER_ID,
                "other-named-global-copy",
                reverse_filter,
                reverse_filter
            ),
            Err("Global plugin filter ID already registered")
        );
        assert_eq!(
            register_named_global_filter(
                NAMED_FILTER_ID,
                "third-named-global-copy",
                copy_filter,
                copy_filter
            ),
            Err("Global plugin filter ID already registered")
        );
        const METADATA_FILTER_ID: u8 = BLOSC2_GLOBAL_REGISTERED_FILTERS_START + 70;
        assert_eq!(
            register_global_filter_with_metadata(
                METADATA_FILTER_ID,
                "global-copy",
                3,
                copy_filter,
                copy_filter,
            ),
            Ok(())
        );
        assert_eq!(
            registered_filter_info(METADATA_FILTER_ID),
            Some(("global-copy", 3))
        );
        assert_eq!(
            register_global_fallible_filter_with_metadata(
                METADATA_FILTER_ID + 1,
                "global-fallible-copy",
                4,
                copy_fallible_filter,
                copy_fallible_filter,
            ),
            Ok(())
        );
        assert_eq!(
            registered_filter_info(METADATA_FILTER_ID + 1),
            Some(("global-fallible-copy", 4))
        );
        assert_eq!(
            register_global_filter(BLOSC2_USER_DEFINED_FILTERS_START, copy_filter, copy_filter),
            Err("Global plugin filter IDs must be in 32..=159")
        );
    }

    #[test]
    fn test_fallible_filter_callbacks_can_fail_pipeline() {
        const FORWARD_FAIL_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 30;
        const BACKWARD_FAIL_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 31;
        register_fallible_filter(
            FORWARD_FAIL_ID,
            failing_fallible_filter,
            copy_fallible_filter,
        )
        .unwrap();
        assert!(register_fallible_filter(
            FORWARD_FAIL_ID,
            failing_fallible_filter,
            copy_fallible_filter,
        )
        .is_ok());
        assert_eq!(
            register_fallible_filter(FORWARD_FAIL_ID, copy_fallible_filter, copy_fallible_filter),
            Err("User-defined filter ID already registered")
        );
        register_fallible_filter(
            BACKWARD_FAIL_ID,
            copy_fallible_filter,
            failing_fallible_filter,
        )
        .unwrap();

        let src = [1u8, 2, 3, 4];
        let mut buf1 = [0u8; 4];
        let mut buf2 = [0u8; 4];
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let meta = [0u8; BLOSC2_MAX_FILTERS];

        filters[BLOSC2_MAX_FILTERS - 1] = FORWARD_FAIL_ID;
        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src, &mut buf1, &mut buf2, &filters, &meta, 1, 0, None
            ),
            0
        );

        filters[BLOSC2_MAX_FILTERS - 1] = BACKWARD_FAIL_ID;
        buf1.copy_from_slice(&src);
        assert_eq!(
            apply_filter_pipeline_for_decompression(
                &mut buf1, &mut buf2, 4, &filters, &meta, 1, 1, 0, None, 1
            ),
            0
        );
    }

    #[test]
    fn test_reserved_defined_filter_ids_fail_forward_dispatch() {
        let src = [1u8, 2, 3, 4];
        let mut buf1 = [0u8; 4];
        let mut buf2 = [0u8; 4];
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let meta = [0u8; BLOSC2_MAX_FILTERS];

        filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_LAST_FILTER;
        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src, &mut buf1, &mut buf2, &filters, &meta, 1, 0, None
            ),
            0
        );
    }

    #[test]
    fn test_pipeline_forward_bitshuffle_rejects_raw_c_invalid_typesize() {
        let src = vec![1u8; 1024];
        let mut buf1 = vec![0u8; src.len()];
        let mut buf2 = vec![0u8; src.len()];
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let filters_meta = [0u8; BLOSC2_MAX_FILTERS];
        filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_BITSHUFFLE;

        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src,
                &mut buf1,
                &mut buf2,
                &filters,
                &filters_meta,
                257,
                0,
                None
            ),
            0
        );
    }

    #[test]
    fn test_pipeline_shuffle_fails_on_invalid_typesize_without_writing() {
        let src = vec![1u8; 1024];
        let mut buf1 = vec![0xA5; src.len()];
        let mut buf2 = vec![0x5A; src.len()];
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let filters_meta = [0u8; BLOSC2_MAX_FILTERS];
        filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_SHUFFLE;

        // C ignores the error of its shuffle here and goes on with the unwritten
        // buffer. Its own chunk functions never pass such a typesize.
        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src,
                &mut buf1,
                &mut buf2,
                &filters,
                &filters_meta,
                257,
                0,
                None
            ),
            0
        );
        assert_eq!(buf1, vec![0xA5; src.len()]);

        assert_eq!(
            apply_filter_pipeline_for_decompression(
                &mut buf1,
                &mut buf2,
                src.len(),
                &filters,
                &filters_meta,
                BLOSC2_VERSION_FORMAT,
                257,
                0,
                None,
                1,
            ),
            0
        );
        assert_eq!(buf2, vec![0x5A; src.len()]);
    }

    #[test]
    fn test_user_filter_success_without_writes_leaves_output_buffer_unchanged() {
        const FILTER_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 32;
        register_fallible_filter(
            FILTER_ID,
            unwritten_fallible_filter,
            unwritten_fallible_filter,
        )
        .unwrap();

        let src = [1u8, 2, 3, 4];
        let mut buf1 = [0xA5u8; 4];
        let mut buf2 = [0x5Au8; 4];
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let meta = [0u8; BLOSC2_MAX_FILTERS];

        filters[BLOSC2_MAX_FILTERS - 1] = FILTER_ID;
        let current = apply_filter_pipeline_for_compression(
            &src, &mut buf1, &mut buf2, &filters, &meta, 1, 0, None,
        );
        assert_eq!(if current == 1 { buf1 } else { buf2 }, [0xA5u8; 4]);

        buf1 = [0xA5; 4];
        buf2 = [0x5A; 4];
        let current = apply_filter_pipeline_for_decompression(
            &mut buf1, &mut buf2, 4, &filters, &meta, 1, 1, 0, None, 1,
        );
        assert_eq!(if current == 1 { buf1 } else { buf2 }, [0x5Au8; 4]);
    }

    #[test]
    fn test_delta_backward_uses_raw_reference_before_prefix_filters() {
        const PREFIX_FAIL_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 33;
        register_fallible_filter(
            PREFIX_FAIL_ID,
            failing_fallible_filter,
            copy_fallible_filter,
        )
        .unwrap();

        let src = [1u8, 2, 3, 4, 5, 6, 7, 8];
        let dref = [10u8, 11, 12, 13, 14, 15, 16, 17];
        let mut buf1 = src;
        let mut buf2 = [0u8; 8];
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let meta = [0u8; BLOSC2_MAX_FILTERS];

        filters[0] = PREFIX_FAIL_ID;
        filters[1] = BLOSC_DELTA;
        let current = apply_filter_pipeline_for_decompression(
            &mut buf1,
            &mut buf2,
            8,
            &filters,
            &meta,
            BLOSC2_VERSION_FORMAT,
            1,
            8,
            Some(&dref),
            1,
        );
        assert_ne!(current, 0);
        let decoded = if current == 1 { buf1 } else { buf2 };
        assert_eq!(
            decoded,
            std::array::from_fn::<_, 8, _>(|idx| src[idx] ^ dref[idx])
        );
    }

    #[test]
    fn test_register_global_fallible_filter_accepts_c_global_registered_ids() {
        const FILTER_ID: u8 = BLOSC2_GLOBAL_REGISTERED_FILTERS_START + 11;

        assert_eq!(
            register_global_fallible_filter(
                BLOSC_TRUNC_PREC,
                copy_fallible_filter,
                copy_fallible_filter
            ),
            Err("Global plugin filter IDs must be in 32..=159")
        );
        assert!(register_global_fallible_filter(
            FILTER_ID,
            copy_fallible_filter,
            copy_fallible_filter
        )
        .is_ok());
        assert!(is_registered_filter(FILTER_ID));
        assert!(register_global_fallible_filter(
            FILTER_ID,
            copy_fallible_filter,
            copy_fallible_filter
        )
        .is_ok());
        assert_eq!(
            register_global_fallible_filter(
                FILTER_ID,
                failing_fallible_filter,
                copy_fallible_filter
            ),
            Err("Global plugin filter ID already registered")
        );
        assert_eq!(
            register_global_fallible_filter(
                BLOSC2_USER_DEFINED_FILTERS_START,
                copy_fallible_filter,
                copy_fallible_filter
            ),
            Err("Global plugin filter IDs must be in 32..=159")
        );
    }

    #[test]
    fn test_shuffle_unshuffle_roundtrip() {
        let data: Vec<u8> = (0..32).collect();
        let mut shuffled = vec![0u8; 32];
        let mut restored = vec![0u8; 32];

        shuffle(4, &data, &mut shuffled);
        assert_ne!(data, shuffled);
        unshuffle(4, &shuffled, &mut restored);
        assert_eq!(data, restored);
    }

    #[test]
    fn test_shuffle_dispatch_matches_scalar_for_simd_widths_and_leftovers() {
        for typesize in [2, 4, 8] {
            let avx2_chunk = typesize * 32;
            for len in [
                avx2_chunk - 1,
                avx2_chunk,
                avx2_chunk + 1,
                avx2_chunk * 2 + typesize - 1,
                avx2_chunk * 3 + 7,
            ] {
                let data: Vec<u8> = (0..len)
                    .map(|i: usize| (i.wrapping_mul(29).wrapping_add(typesize)) as u8)
                    .collect();
                let mut expected = vec![0u8; len];
                let mut actual = vec![0u8; len];
                let mut restored = vec![0u8; len];
                let mut scalar_restored = vec![0u8; len];

                scalar_shuffle_for_test(typesize, &data, &mut expected);
                shuffle(typesize, &data, &mut actual);
                assert_eq!(
                    actual, expected,
                    "shuffle dispatch diverged from scalar for typesize={typesize} len={len}"
                );

                scalar_unshuffle_for_test(typesize, &expected, &mut scalar_restored);
                unshuffle(typesize, &actual, &mut restored);
                assert_eq!(
                    restored, scalar_restored,
                    "unshuffle dispatch diverged from scalar for typesize={typesize} len={len}"
                );
                assert_eq!(restored, data);
            }
        }
    }

    #[test]
    fn test_shuffle_typesize_1() {
        let data: Vec<u8> = (0..16).collect();
        let mut shuffled = vec![0u8; 16];
        shuffle(1, &data, &mut shuffled);
        assert_eq!(data, shuffled); // typesize 1 = no-op
    }

    #[test]
    fn test_shuffle_copies_data_shorter_than_one_element() {
        // Without the early return the first size would loop almost without end.
        for typesize in [usize::MAX, 17, 32] {
            for len in [0u8, 1, 16] {
                let data: Vec<u8> = (0..len).collect();
                let mut dest = vec![0xA5; data.len()];
                shuffle(typesize, &data, &mut dest);
                assert_eq!(dest, data);
                dest.fill(0xA5);
                unshuffle(typesize, &data, &mut dest);
                assert_eq!(dest, data);
            }
        }
    }

    #[test]
    fn test_shuffle_rejects_short_destinations() {
        let data: Vec<u8> = (0..16).collect();
        let mut dest = vec![0xA5; 15];

        shuffle(4, &data, &mut dest);
        assert_eq!(dest, vec![0xA5; 15]);

        unshuffle(4, &data, &mut dest);
        assert_eq!(dest, vec![0xA5; 15]);
    }

    #[test]
    fn test_shuffle_unshuffle_typesize4_large_roundtrip() {
        let data: Vec<u8> = (0..1027usize)
            .map(|i| (i.wrapping_mul(31).wrapping_add(7)) as u8)
            .collect();
        let mut shuffled = vec![0u8; data.len()];
        let mut restored = vec![0u8; data.len()];

        shuffle(4, &data, &mut shuffled);
        unshuffle(4, &shuffled, &mut restored);
        assert_eq!(data, restored);
    }

    #[test]
    fn test_bitshuffle_roundtrip() {
        // Size must be a multiple of 8 elements
        let data: Vec<u8> = (0..64).collect(); // 16 elements of 4 bytes
        let mut shuffled = vec![0u8; 64];
        let mut restored = vec![0u8; 64];

        bitshuffle(4, &data, &mut shuffled);
        bitunshuffle(4, &shuffled, &mut restored);
        assert_eq!(data, restored);
    }

    #[test]
    fn test_bitshuffle_preserves_leftover_elements() {
        for typesize in [1, 2, 4, 8, 16] {
            for extra_elements in [1, 3, 5, 7] {
                let len = (16 + extra_elements) * typesize;
                let data: Vec<u8> = (0..len)
                    .map(|i: usize| (i.wrapping_mul(37).wrapping_add(typesize)) as u8)
                    .collect();
                let mut shuffled = vec![0u8; len];
                let mut restored = vec![0u8; len];

                assert_eq!(bitshuffle(typesize, &data, &mut shuffled), len as i64);
                assert_eq!(bitunshuffle(typesize, &shuffled, &mut restored), len as i64);
                assert_eq!(
                    data, restored,
                    "bitshuffle leftover roundtrip failed for typesize={typesize} extra_elements={extra_elements}"
                );
            }
        }
    }

    #[test]
    fn test_bitshuffle_dispatch_matches_scalar_for_typesizes_and_leftovers() {
        for typesize in [1usize, 2, 3, 4, 8, 16] {
            for extra_elements in (0..8).chain(230..240).chain([1000]) {
                let len = (40 + extra_elements) * typesize + (typesize / 2);
                let data: Vec<u8> = (0..len)
                    .map(|i: usize| (i.wrapping_mul(37) ^ (i >> 3).wrapping_mul(11)) as u8)
                    .collect();

                let mut dispatched = vec![0u8; len];
                let mut scalar = vec![0u8; len];
                let mut dispatch_scratch = vec![0u8; len];
                let mut scalar_scratch = vec![0u8; len];
                assert_eq!(
                    bitshuffle_with_scratch(
                        typesize,
                        &data,
                        &mut dispatched,
                        Some(&mut dispatch_scratch)
                    ),
                    len as i64
                );
                assert_eq!(
                    bitshuffle_scalar_with_scratch(
                        typesize,
                        &data,
                        &mut scalar,
                        Some(&mut scalar_scratch)
                    ),
                    len as i64
                );
                assert_eq!(
                    dispatched, scalar,
                    "bitshuffle dispatch mismatch for typesize={typesize} extra_elements={extra_elements}"
                );

                let mut dispatched_restored = vec![0u8; len];
                let mut scalar_restored = vec![0u8; len];
                assert_eq!(
                    bitunshuffle_with_scratch(
                        typesize,
                        &dispatched,
                        &mut dispatched_restored,
                        Some(&mut dispatch_scratch)
                    ),
                    len as i64
                );
                assert_eq!(
                    bitunshuffle_scalar_with_scratch(
                        typesize,
                        &scalar,
                        &mut scalar_restored,
                        Some(&mut scalar_scratch)
                    ),
                    len as i64
                );
                assert_eq!(
                    dispatched_restored, scalar_restored,
                    "bitunshuffle dispatch mismatch for typesize={typesize} extra_elements={extra_elements}"
                );
                assert_eq!(dispatched_restored, data);
            }
        }
    }

    #[test]
    fn test_bitshuffle_rejects_short_buffers() {
        let data: Vec<u8> = (0..64).collect();
        let mut short_dest = vec![0u8; 63];
        let mut scratch = vec![0u8; 63];
        let mut dest = vec![0u8; 64];

        assert_eq!(bitshuffle(4, &data, &mut short_dest), 0);
        assert_eq!(bitunshuffle(4, &data, &mut short_dest), 0);
        assert_eq!(
            bitshuffle_with_scratch(4, &data, &mut dest, Some(&mut scratch)),
            0
        );
        assert_eq!(
            bitunshuffle_with_scratch(4, &data, &mut dest, Some(&mut scratch)),
            0
        );
    }

    #[test]
    fn test_delta_roundtrip() {
        let dref: Vec<u8> = (0..16).collect();
        let src: Vec<u8> = (10..26).collect();
        let mut encoded = vec![0u8; 16];
        let mut decoded = vec![0u8; 16];

        // Non-reference block (offset != 0)
        delta_encode(&dref, 1, 16, 1, &src, &mut encoded);
        decoded.copy_from_slice(&encoded);
        delta_decode(Some(&dref), 1, 16, 1, &mut decoded);
        assert_eq!(src, decoded);
    }

    #[test]
    fn test_delta_reference_block() {
        // For offset=0, dref should equal the source data (no prior filters).
        // The encoder uses dref for XOR reference, and C's decoder uses the
        // dref pointer it was passed.
        let src: Vec<u8> = (0..16).map(|i| i * 3 + 7).collect();
        let mut encoded = vec![0u8; 16];
        let mut decoded = vec![0u8; 16];

        // Reference block (offset == 0) — dref == src
        delta_encode(&src, 0, 16, 1, &src, &mut encoded);
        decoded.copy_from_slice(&encoded);
        delta_decode(Some(&src), 0, 16, 1, &mut decoded);
        assert_eq!(src, decoded);

        decoded.copy_from_slice(&encoded);
        delta_decode(None, 0, 16, 1, &mut decoded);
        assert_eq!(src, decoded);
    }

    #[test]
    fn test_pipeline_delta_reference_block_uses_filter_input_after_prefix_filters() {
        let src: Vec<u8> = (0..16).map(|i| i * 5 + 11).collect();
        let mut buf1 = vec![0u8; src.len()];
        let mut buf2 = vec![0u8; src.len()];
        let filters = [BLOSC_SHUFFLE, BLOSC_DELTA, 0, 0, 0, 0];
        let filters_meta = [0u8; BLOSC2_MAX_FILTERS];

        let current = apply_filter_pipeline_for_compression(
            &src,
            &mut buf1,
            &mut buf2,
            &filters,
            &filters_meta,
            4,
            0,
            None,
        );
        assert_ne!(current, 0);
        let encoded = if current == 1 { &buf1 } else { &buf2 };

        let mut shuffled = vec![0u8; src.len()];
        let mut expected = vec![0u8; src.len()];
        shuffle(4, &src, &mut shuffled);
        delta_encode(&shuffled, 0, src.len(), 4, &shuffled, &mut expected);
        assert_eq!(encoded, &expected);
    }

    #[test]
    fn test_pipeline_delta_reference_block_decode_ignores_external_dref() {
        let src: Vec<u8> = (0..16).map(|i| i * 7 + 3).collect();
        let wrong_dref = vec![0xA5; src.len()];
        let filters = [BLOSC_DELTA, 0, 0, 0, 0, 0];
        let filters_meta = [0u8; BLOSC2_MAX_FILTERS];

        let mut encoded = vec![0u8; src.len()];
        delta_encode(&src, 0, src.len(), 4, &src, &mut encoded);

        let mut buf1 = encoded;
        let mut buf2 = vec![0u8; src.len()];
        let current = apply_filter_pipeline_for_decompression(
            &mut buf1,
            &mut buf2,
            src.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            4,
            0,
            Some(&wrong_dref),
            1,
        );

        assert_eq!(current, 2);
        assert_eq!(buf2, src);
    }

    // C's delta_{encoder,decoder} (c-blosc2/blosc/delta.c) falls back to typesize=1
    // for non-power-of-two typesizes that are not multiples of 8, and to typesize=8
    // for multiples of 8. Rust must match for cross-compatibility.
    #[test]
    fn test_delta_falls_back_to_byte_level_for_typesize_3() {
        // Reference block (offset=0). C's encoder at typesize=3 degrades to typesize=1
        // which means dest[0]=dref[0], and dest[i]=src[i]^dref[i-1] for i>=1.
        let src: Vec<u8> = vec![
            0xA0, 0xA1, 0xA2, 0xB0, 0xB1, 0xB2, 0xC0, 0xC1, 0xC2, 0xD0, 0xD1, 0xD2,
        ];
        let mut encoded = vec![0u8; 12];
        // dref=src for offset==0 per apply_filter_pipeline_for_compression convention.
        delta_encode(&src, 0, 12, 3, &src, &mut encoded);

        // Expected (what C does): typesize=1 fallback.
        let mut expected = vec![0u8; 12];
        expected[0] = src[0];
        for i in 1..12 {
            expected[i] = src[i] ^ src[i - 1];
        }

        assert_eq!(
            encoded, expected,
            "delta_encode with typesize=3 must degrade to byte-level (C-compatible)"
        );

        // Symmetric check for decode.
        let mut dest = encoded.clone();
        delta_decode(Some(&src), 0, 12, 3, &mut dest);
        assert_eq!(dest, src, "decode must roundtrip after C-compatible encode");
    }

    #[test]
    fn test_delta_falls_back_to_u64_for_typesize_16() {
        // typesize=16 is a multiple of 8 → C falls back to typesize=8.
        let src: Vec<u8> = (0..32).map(|i| i as u8 ^ 0xA5).collect();
        let mut encoded = vec![0u8; 32];
        delta_encode(&src, 0, 32, 16, &src, &mut encoded);

        // Expected: typesize=8 behavior. Copy first 8, then XOR 8-byte blocks.
        let mut expected = vec![0u8; 32];
        expected[..8].copy_from_slice(&src[..8]);
        for i in 8..32 {
            expected[i] = src[i] ^ src[i - 8];
        }

        assert_eq!(
            encoded, expected,
            "delta_encode with typesize=16 must degrade to 8-byte granularity (C-compatible)"
        );

        let mut dest = encoded.clone();
        delta_decode(Some(&src), 0, 32, 16, &mut dest);
        assert_eq!(dest, src);
    }

    #[test]
    fn test_delta_rejects_invalid_buffers() {
        let src: Vec<u8> = (0..16).collect();
        let dref: Vec<u8> = (16..32).collect();
        let mut dest = vec![0xA5; 16];

        delta_encode(&dref, 1, 16, 0, &src, &mut dest);
        assert_eq!(dest, vec![0xA5; 16]);

        delta_encode(&dref, 1, 16, 1, &src[..15], &mut dest);
        assert_eq!(dest, vec![0xA5; 16]);

        delta_encode(&dref, 1, 16, 1, &src, &mut dest[..15]);
        assert_eq!(dest[..15], vec![0xA5; 15]);
        assert_eq!(dest[15], 0xA5);

        delta_encode(&dref[..15], 1, 16, 1, &src, &mut dest);
        assert_eq!(dest, vec![0xA5; 16]);

        delta_encode(&src[..15], 0, 16, 1, &src, &mut dest);
        assert_eq!(dest, vec![0xA5; 16]);

        delta_decode(Some(&dref), 1, 16, 0, &mut dest);
        assert_eq!(dest, vec![0xA5; 16]);

        delta_decode(Some(&dref), 1, 16, 1, &mut dest[..15]);
        assert_eq!(dest[..15], vec![0xA5; 15]);
        assert_eq!(dest[15], 0xA5);

        delta_decode(Some(&dref[..15]), 1, 16, 1, &mut dest);
        assert_eq!(dest, vec![0xA5; 16]);
    }

    #[test]
    fn test_delta_leaves_partial_tail_unwritten_for_fixed_widths() {
        for typesize in [2usize, 4, 8] {
            let nbytes = typesize * 3 + (typesize - 1);
            let src: Vec<u8> = (0..nbytes)
                .map(|i: usize| (i.wrapping_mul(17).wrapping_add(3)) as u8)
                .collect();
            let dref: Vec<u8> = (0..nbytes)
                .map(|i: usize| (i.wrapping_mul(29).wrapping_add(11)) as u8)
                .collect();
            let main_len = nbytes - (nbytes % typesize);

            let mut encoded = vec![0xA5; nbytes];
            delta_encode(&dref, 1, nbytes, typesize, &src, &mut encoded);
            assert_eq!(
                &encoded[main_len..],
                vec![0xA5; nbytes - main_len].as_slice(),
                "delta_encode must leave partial tail bytes unwritten for typesize={typesize}"
            );

            let mut ref_encoded = vec![0xA5; nbytes];
            delta_encode(&src, 0, nbytes, typesize, &src, &mut ref_encoded);
            assert_eq!(
                &ref_encoded[main_len..],
                vec![0xA5; nbytes - main_len].as_slice(),
                "reference-block delta must leave partial tail bytes unwritten for typesize={typesize}"
            );
        }
    }

    #[test]
    fn test_delta_reference_block_smaller_than_one_fixed_width_element_is_unwritten() {
        for typesize in [2usize, 4, 8] {
            let nbytes = typesize - 1;
            let src: Vec<u8> = (0..nbytes)
                .map(|i: usize| (i.wrapping_mul(17).wrapping_add(3)) as u8)
                .collect();
            let mut encoded = vec![0xA5; nbytes];

            delta_encode(&src, 0, nbytes, typesize, &src, &mut encoded);

            assert_eq!(
                encoded,
                vec![0xA5; nbytes],
                "C delta_encoder leaves sub-element reference blocks untouched for typesize={typesize}"
            );
        }
    }

    #[test]
    fn test_bitunshuffle_v2_with_leftovers_falls_back_to_memcpy() {
        let data: Vec<u8> = (0..20u8).collect();
        let mut dest = vec![0u8; data.len()];
        let processed =
            bitunshuffle_with_format_version(4, &data, &mut dest, BLOSC1_VERSION_FORMAT);
        assert_eq!(processed, data.len() as i64);
        assert_eq!(dest, data);
    }

    #[test]
    fn test_pipeline_rejects_invalid_buffers() {
        let src: Vec<u8> = (0..16).collect();
        let mut buf1 = vec![0xA5; 16];
        let mut buf2 = vec![0x5A; 16];
        let mut short_buf = vec![0u8; 15];
        let filters = [BLOSC_SHUFFLE, 0, 0, 0, 0, 0];
        let filters_meta = [0; BLOSC2_MAX_FILTERS];

        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src,
                &mut short_buf,
                &mut buf2,
                &filters,
                &filters_meta,
                4,
                0,
                None,
            ),
            0
        );
        assert_eq!(buf2, vec![0x5A; 16]);

        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src,
                &mut buf1,
                &mut short_buf,
                &filters,
                &filters_meta,
                4,
                0,
                None,
            ),
            0
        );
        assert_eq!(buf1, vec![0xA5; 16]);

        assert_eq!(
            apply_filter_pipeline_for_decompression(
                &mut buf1,
                &mut buf2,
                16,
                &filters,
                &filters_meta,
                BLOSC2_VERSION_FORMAT,
                4,
                0,
                None,
                0,
            ),
            0
        );

        assert_eq!(
            apply_filter_pipeline_for_decompression(
                &mut short_buf,
                &mut buf2,
                16,
                &filters,
                &filters_meta,
                BLOSC2_VERSION_FORMAT,
                4,
                0,
                None,
                1,
            ),
            0
        );
    }

    #[test]
    fn test_pipeline_rejects_unknown_filters() {
        let src: Vec<u8> = (0..16).collect();
        let mut buf1 = vec![0xA5; 16];
        let mut buf2 = vec![0x5A; 16];
        let filters = [BLOSC2_USER_DEFINED_FILTERS_START - 1, 0, 0, 0, 0, 0];
        let filters_meta = [0; BLOSC2_MAX_FILTERS];

        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src,
                &mut buf1,
                &mut buf2,
                &filters,
                &filters_meta,
                4,
                0,
                None,
            ),
            0
        );
        assert_eq!(buf1, vec![0xA5; 16]);
        assert_eq!(buf2, vec![0x5A; 16]);

        buf1.copy_from_slice(&src);
        buf2.fill(0x5A);
        assert_eq!(
            apply_filter_pipeline_for_decompression(
                &mut buf1,
                &mut buf2,
                16,
                &filters,
                &filters_meta,
                BLOSC2_VERSION_FORMAT,
                4,
                0,
                None,
                1,
            ),
            0
        );
        assert_eq!(buf1, src);
        assert_eq!(buf2, vec![0x5A; 16]);
    }

    #[test]
    fn test_pipeline_backward_unknown_defined_filter_cycles_before_failure() {
        let src: Vec<u8> = (0..16).collect();
        let mut buf1 = src.clone();
        let mut buf2 = vec![0x5A; 16];
        let filters = [BLOSC_SHUFFLE, BLOSC_LAST_FILTER, 0, 0, 0, 0];
        let filters_meta = [0; BLOSC2_MAX_FILTERS];

        assert_eq!(
            apply_filter_pipeline_for_decompression(
                &mut buf1,
                &mut buf2,
                16,
                &filters,
                &filters_meta,
                BLOSC2_VERSION_FORMAT,
                4,
                0,
                None,
                1,
            ),
            0
        );
        assert_eq!(buf1, vec![0x5A; 16]);
        assert_eq!(buf2, vec![0x5A; 16]);
    }

    #[test]
    fn test_pipeline_rejects_invalid_trunc_prec() {
        let src: Vec<u8> = (0..16).collect();
        let mut buf1 = vec![0u8; 16];
        let mut buf2 = vec![0u8; 16];

        let filters = [BLOSC_TRUNC_PREC, 0, 0, 0, 0, 0];
        let filters_meta = [16; BLOSC2_MAX_FILTERS];
        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src,
                &mut buf1,
                &mut buf2,
                &filters,
                &filters_meta,
                2,
                0,
                None,
            ),
            0
        );
        assert_eq!(buf1, vec![0u8; 16]);
        assert_eq!(buf2, vec![0u8; 16]);

        let filters_meta = [0; BLOSC2_MAX_FILTERS];
        buf1.fill(0xA5);
        buf2.fill(0x5A);
        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src,
                &mut buf1,
                &mut buf2,
                &filters,
                &filters_meta,
                4,
                0,
                None,
            ),
            0
        );
        assert_eq!(buf1, vec![0xA5; 16]);
        assert_eq!(buf2, vec![0x5A; 16]);
    }

    #[test]
    fn test_pipeline_backward_trunc_prec_does_not_cycle_buffers() {
        let src: Vec<u8> = [1.3333333f32, -7.25, 1024.5, 0.03125]
            .into_iter()
            .flat_map(f32::to_ne_bytes)
            .collect();
        let filters = [BLOSC_TRUNC_PREC, 0, 0, 0, 0, 0];
        let filters_meta = [10; BLOSC2_MAX_FILTERS];
        let mut buf1 = vec![0u8; src.len()];
        let mut buf2 = vec![0u8; src.len()];

        let current = apply_filter_pipeline_for_compression(
            &src,
            &mut buf1,
            &mut buf2,
            &filters,
            &filters_meta,
            4,
            0,
            None,
        );
        assert_eq!(current, 1);

        let mut expected = vec![0u8; src.len()];
        assert!(trunc_prec_forward(&src, &mut expected, 4, 10));
        assert_eq!(buf1, expected);

        let before_other_buffer = buf2.clone();
        let current = apply_filter_pipeline_for_decompression(
            &mut buf1,
            &mut buf2,
            src.len(),
            &filters,
            &filters_meta,
            BLOSC2_VERSION_FORMAT,
            4,
            0,
            None,
            current,
        );
        assert_eq!(current, 1);
        assert_eq!(buf1, expected);
        assert_eq!(buf2, before_other_buffer);
    }

    #[test]
    fn test_pipeline_rejects_invalid_bitshuffle_typesize() {
        let src: Vec<u8> = (0..16).collect();
        let mut buf1 = vec![0xA5; 16];
        let mut buf2 = vec![0x5A; 16];
        let filters = [BLOSC_BITSHUFFLE, 0, 0, 0, 0, 0];
        let filters_meta = [0; BLOSC2_MAX_FILTERS];

        assert_eq!(
            apply_filter_pipeline_for_compression(
                &src,
                &mut buf1,
                &mut buf2,
                &filters,
                &filters_meta,
                0,
                0,
                None,
            ),
            0
        );
        assert_eq!(buf1, vec![0xA5; 16]);
        assert_eq!(buf2, vec![0x5A; 16]);

        buf1.copy_from_slice(&src);
        assert_eq!(
            apply_filter_pipeline_for_decompression(
                &mut buf1,
                &mut buf2,
                16,
                &filters,
                &filters_meta,
                BLOSC2_VERSION_FORMAT,
                0,
                0,
                None,
                1,
            ),
            0
        );
    }

    #[test]
    fn test_trunc_prec_keeps_tail_bytes() {
        let src = [0xFFu8, 0xFF, 0xFF, 0xFF, 0xAA, 0xBB];
        let mut dest = [0xA5u8; 6];

        // prec_bits=16 > BITS_MANTISSA_F32(23), valid. Zero low 7 mantissa bits.
        assert!(trunc_prec_forward(&src, &mut dest, 4, 16));

        assert_eq!(&dest[4..], &[0xAA, 0xBB]);
    }

    // C's truncate_precision32 (c-blosc2/blosc/trunc-prec.c) only zeros mantissa
    // bits (BITS_MANTISSA_FLOAT = 23) — the sign and 8-bit exponent are preserved
    // so the result is still a valid IEEE-754 approximation of the input.
    // Rust must match.
    #[test]
    fn test_trunc_prec_f32_preserves_sign_and_exponent() {
        // 1.333... = 0x3FAAAAAB in IEEE-754. prec_bits = 10 → clear low 13 mantissa bits.
        let original: f32 = 1.3333333;
        let src = original.to_le_bytes();
        let mut dest = [0u8; 4];

        assert!(trunc_prec_forward(&src, &mut dest, 4, 10));

        let out = f32::from_le_bytes(dest);
        let out_bits = out.to_bits();
        let orig_bits = original.to_bits();
        // Sign and exponent (top 9 bits) must be preserved.
        assert_eq!(
            out_bits & 0xFF800000,
            orig_bits & 0xFF800000,
            "trunc_prec must preserve sign+exponent: original={:#x} got={:#x}",
            orig_bits,
            out_bits
        );
        // The output must be a reasonable approximation of the input (within 1%).
        let rel_err = ((out - original) / original).abs();
        assert!(
            rel_err < 0.01,
            "trunc_prec should approximate the input (got {out} for input {original}, rel err {rel_err})"
        );
    }

    #[test]
    fn test_trunc_prec_f64_preserves_sign_and_exponent() {
        let original: f64 = 1.3333333333333;
        let src = original.to_le_bytes();
        let mut dest = [0u8; 8];

        assert!(trunc_prec_forward(&src, &mut dest, 8, 20));

        let out = f64::from_le_bytes(dest);
        let out_bits = out.to_bits();
        let orig_bits = original.to_bits();
        // Sign and 11-bit exponent (top 12 bits) must be preserved.
        assert_eq!(
            out_bits & 0xFFF0_0000_0000_0000u64,
            orig_bits & 0xFFF0_0000_0000_0000u64,
            "trunc_prec must preserve sign+exponent for f64"
        );
    }

    /// Mildly compressible bytes, so that chunks are really compressed.
    fn ramp_bytes(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i / 5) as u8 | 1).collect()
    }

    /// Compare all (un)shuffles with plain loops, for one typesize and length, at an
    /// unaligned address, and check that nothing after the output is written.
    fn check_shuffles_against_scalar(typesize: usize, src: &[u8], align: usize) {
        const GUARD: usize = 40;
        let len = src.len();
        let nelements = len / typesize;
        let what = format!("typesize {typesize} len {len} align {align}");
        let check = |dest: &[u8], expected: &[u8], name: &str| {
            assert!(dest[align..align + len] == *expected, "{name} {what}");
            let guards = dest[..align].iter().chain(&dest[align + len..]);
            assert!(guards.copied().all(|byte| byte == 0xA5), "{name} {what}");
        };
        let new_dest = || vec![0xA5u8; align + len + GUARD];

        let mut shuffled = src.to_vec();
        if nelements > 0 {
            for (element, bytes) in src.chunks_exact(typesize).enumerate() {
                for (byte_idx, &byte) in bytes.iter().enumerate() {
                    shuffled[byte_idx * nelements + element] = byte;
                }
            }
        }
        let mut dest = new_dest();
        shuffle(typesize, src, &mut dest[align..]);
        check(&dest, &shuffled, "shuffle");
        let shuffled = dest;
        let mut dest = new_dest();
        unshuffle(typesize, &shuffled[align..align + len], &mut dest[align..]);
        check(&dest, src, "unshuffle");

        let mut bitshuffled = vec![0; len];
        bitshuffle_scalar_with_scratch(typesize, src, &mut bitshuffled, None);
        let mut dest = new_dest();
        bitshuffle(typesize, src, &mut dest[align..]);
        check(&dest, &bitshuffled, "bitshuffle");
        let bitshuffled = dest;
        let mut dest = new_dest();
        let bitshuffled = &bitshuffled[align..align + len];
        bitunshuffle(typesize, bitshuffled, &mut dest[align..]);
        check(&dest, src, "bitunshuffle");
        let mut unshuffled = vec![0; len];
        bitunshuffle_scalar_with_scratch(typesize, bitshuffled, &mut unshuffled, None);
        assert!(unshuffled == src, "scalar bitunshuffle {what}");
    }

    fn mixed_bytes(len: usize) -> Vec<u8> {
        (0..len as u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
            .collect()
    }

    #[test]
    fn test_shuffles_match_scalar_for_all_typesizes_and_tails() {
        let data = mixed_bytes(70_000);
        let typesizes: Vec<usize> = if cfg!(miri) {
            vec![1, 4, 12, 21]
        } else {
            (1..=70)
                .chain([127, 128, 129, 255, 256, 300, 1000])
                .collect()
        };
        for typesize in typesizes {
            let counts: &[usize] = if cfg!(miri) {
                &[40, 136]
            } else {
                &[0, 1, 7, 8, 15, 16, 17, 32, 33, 40, 64, 127, 128, 136, 264]
            };
            for (i, &nelements) in counts.iter().enumerate() {
                for tail in [0, typesize / 2, typesize - 1] {
                    let len = nelements * typesize + tail;
                    let start = (i + tail) % 3;
                    if start + len <= data.len() {
                        check_shuffles_against_scalar(typesize, &data[start..start + len], i % 5);
                    }
                }
            }
        }
    }

    #[test]
    fn test_shuffle_with_bytedelta_equals_both_filters() {
        for typesize in [2usize, 4, 8] {
            let lens = (0..70 * typesize).chain([2000 * typesize + 1]);
            for len in lens.step_by(if cfg!(miri) { 97 } else { 1 }) {
                let mut data = mixed_bytes(len + 1);
                if len % 2 == 0 {
                    for element in data[1..].chunks_exact_mut(typesize) {
                        element[typesize / 2..].fill(7);
                    }
                }
                let src = &data[1..];
                let mut shuffled = vec![0; len];
                let mut expected = vec![0; len];
                shuffle(typesize, src, &mut shuffled);
                bytedelta_forward(typesize, &shuffled, &mut expected);
                let mut dest = vec![0xA5; len];
                assert!(shuffle_bytedelta(typesize, src, &mut dest));
                assert!(dest == expected, "{typesize} {len}");
                dest.fill(0xA5);
                assert!(unshuffle_bytedelta(typesize, &expected, &mut dest));
                assert!(dest == src, "{typesize} {len}");
            }
        }
        for typesize in [1, 3, 16] {
            let mut dest = [1; 64];
            assert!(!shuffle_bytedelta(typesize, &[0; 64], &mut dest));
            assert!(!unshuffle_bytedelta(typesize, &[0; 64], &mut dest));
            assert_eq!(dest, [1; 64]);
        }
    }

    #[test]
    fn test_only_matching_shuffle_and_bytedelta_are_fused() {
        let size = |shuffle_meta, delta_meta, typesize, in_schunk, schunk_typesize| {
            let filters = [0, BLOSC_SHUFFLE, BLOSC_FILTER_BYTEDELTA, 0, 0, 0];
            let meta = [0, shuffle_meta, delta_meta, 0, 0, 0];
            fused_shuffle_size(&filters, &meta, 1, typesize, in_schunk, schunk_typesize)
        };
        if cfg!(feature = "plugin-bytedelta") {
            assert_eq!(size(0, 4, 4, false, None), Some(4));
            assert_eq!(size(0, 0, 8, true, None), Some(8));
            assert_eq!(size(2, 2, 24, false, None), Some(2));
            // The typesize of the chunk is capped, that of the schunk is not.
            assert_eq!(size(2, 0, 1, true, Some(300)), None);
        } else {
            assert_eq!(size(0, 4, 4, false, None), None);
        }
        assert_eq!(size(0, 0, 8, false, None), None);
        assert_eq!(size(4, 8, 8, false, None), None);
        assert_eq!(size(3, 3, 8, false, None), None);

        for filters in [
            [0, BLOSC_SHUFFLE, 0, BLOSC_FILTER_BYTEDELTA, 0, 0],
            [0, BLOSC_SHUFFLE, BLOSC_FILTER_BYTEDELTA_BUGGY, 0, 0, 0],
            [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
        ] {
            for slot in 0..BLOSC2_MAX_FILTERS {
                assert_eq!(
                    fused_shuffle_size(&filters, &[4; 6], slot, 4, true, None),
                    None
                );
            }
        }
    }

    #[test]
    fn test_shuffle_of_single_bytes_is_skipped() {
        let src = mixed_bytes(100);
        let filters = [BLOSC_SHUFFLE, 0, BLOSC_BITSHUFFLE, BLOSC_SHUFFLE, 0, 0];
        for (typesize, meta) in [(1, [0; 6]), (4, [1, 0, 0, 1, 0, 0])] {
            let (mut buf1, mut buf2) = (vec![0; 100], vec![0; 100]);
            let forward = apply_filter_pipeline_for_compression;
            let out = forward(
                &src, &mut buf1, &mut buf2, &filters, &meta, typesize, 0, None,
            );
            assert_eq!(out, 1);
            let mut expected = vec![0; 100];
            bitshuffle(typesize, &src, &mut expected);
            assert_eq!(buf1, expected);
            let backward = apply_filter_pipeline_for_decompression;
            let version = BLOSC2_VERSION_FORMAT;
            let out = backward(
                &mut buf1, &mut buf2, 100, &filters, &meta, version, typesize, 0, None, 1,
            );
            assert_eq!(out, 2);
            assert_eq!(buf2, src);
        }
    }

    /// From test_bitshuffle_scratch.c of C-Blosc2, which has a short cut for these.
    #[test]
    fn test_bitshuffle_of_constant_byte_planes() {
        for typesize in [1usize, 2, 4, 8, 12] {
            for size in [8, 64, 1016, 2048] {
                for value in [0u8, 0xFF, 0x80, 0x55] {
                    let mut src = vec![value; size * typesize];
                    // Without a change, and with one at the start, in the middle or at the end.
                    for change in [None, Some(0), Some(size / 3), Some(size - 1)] {
                        if let Some(element) = change {
                            src[element * typesize] ^= 0x21;
                        }
                        check_shuffles_against_scalar(typesize, &src, 1);
                    }
                }
            }
        }
    }

    #[test]
    fn test_scratch_buffers() {
        // A short one is refused, and no buffer is kept that is very large.
        let src = mixed_bytes(64);
        let mut dest = [0; 64];
        assert_eq!(
            bitshuffle_with_scratch(4, &src, &mut dest, Some(&mut [0; 63])),
            0
        );
        assert_eq!(
            bitunshuffle_with_scratch(4, &src, &mut dest, Some(&mut [0; 63])),
            0
        );
        assert!(with_scratch(None, 10, |scratch| assert_eq!(
            scratch.len(),
            10
        )));
        assert!(with_scratch(None, MAX_KEPT_SCRATCH + 1, |scratch| {
            // Used while another one is.
            assert!(with_scratch(None, 20, |inner| inner.fill(1)));
            assert!(scratch.iter().all(|&byte| byte == 0));
        }));
        assert!(with_scratch(None, 20, |scratch| assert_eq!(
            scratch,
            [1; 20]
        )));
    }

    #[test]
    fn test_running_filters_match_plain_loops() {
        let data = mixed_bytes(600);
        for len in (0..100).chain([255, 256, 257, 600]) {
            let src = &data[..len];
            let guard = 0xA5u8;

            for buggy in [false, true] {
                for typesize in [1usize, 2, 3, 7, 16, 255] {
                    let stream_len = len / typesize;
                    let mut expected = src.to_vec();
                    for stream in expected[..stream_len * typesize].chunks_mut(stream_len.max(1)) {
                        // The buggy filter starts again after the last 16 bytes.
                        let restart = if buggy { stream_len / 16 * 16 } else { 0 };
                        for i in (1..stream.len()).filter(|&i| i != restart) {
                            stream[i] = stream[i].wrapping_add(stream[i - 1]);
                        }
                    }
                    let mut dest = vec![guard; len + 20];
                    let rc = if buggy {
                        bytedelta_buggy_backward_core_with_simd(typesize, src, &mut dest, true)
                    } else {
                        bytedelta_backward_core(typesize, src, &mut dest)
                    };
                    assert_eq!(rc, 0);
                    assert_eq!(dest[..len], expected, "buggy {buggy} {typesize} {len}");
                    assert!(dest[len..].iter().all(|&byte| byte == guard));
                }
            }

            for typesize in [1usize, 2, 4, 8, 3, 16] {
                let width = match typesize {
                    3 => 1,
                    16 => 8,
                    _ => typesize,
                };
                let mut expected = src.to_vec();
                for i in width..len - len % width {
                    expected[i] ^= expected[i - width];
                }
                let mut dest = src.to_vec();
                dest.resize(len + 20, guard);
                delta_decode(None, 0, len, typesize, &mut dest);
                assert_eq!(dest[..len], expected, "delta {typesize} {len}");
                assert!(dest[len..].iter().all(|&byte| byte == guard));
            }

            #[cfg(feature = "plugin-int-trunc")]
            for typesize in [1usize, 2, 4, 8] {
                for zeroed_bits in 0..typesize * 8 {
                    let mask = (!0u64 << zeroed_bits).to_le_bytes();
                    let mut expected = src.to_vec();
                    for item in expected.chunks_exact_mut(typesize) {
                        for (k, byte) in item.iter_mut().enumerate() {
                            let significance = if cfg!(target_endian = "big") {
                                typesize - 1 - k
                            } else {
                                k
                            };
                            *byte &= mask[significance];
                        }
                    }
                    let mut dest = vec![guard; len + 20];
                    let meta = (typesize * 8 - zeroed_bits) as u8;
                    assert_eq!(int_trunc_forward_core(meta, typesize, src, &mut dest), 0);
                    assert_eq!(
                        dest[..len],
                        expected,
                        "trunc {typesize} {len} {zeroed_bits}"
                    );
                    assert!(dest[len..].iter().all(|&byte| byte == guard));
                }
            }
        }
    }

    #[test]
    fn test_filters_keep_bytes_after_last_whole_element() {
        let src: Vec<u8> = (0..83u8).map(|i| i ^ 0x5B).collect();
        let cases = [
            (BLOSC_TRUNC_PREC, 20u8, 4usize),
            (BLOSC_TRUNC_PREC, 40, 8),
            #[cfg(feature = "plugin-int-trunc")]
            (BLOSC_FILTER_INT_TRUNC, 0xFE, 4),
            #[cfg(feature = "plugin-bytedelta")]
            (BLOSC_FILTER_BYTEDELTA, 4, 4),
            #[cfg(feature = "plugin-bytedelta")]
            (BLOSC_FILTER_BYTEDELTA, 100, 1),
            #[cfg(feature = "plugin-bytedelta")]
            (BLOSC_FILTER_BYTEDELTA_BUGGY, 4, 4),
        ];
        for (filter, meta, typesize) in cases {
            let filters = [filter, 0, 0, 0, 0, 0];
            let filters_meta = [meta, 0, 0, 0, 0, 0];
            let mut buf1 = vec![0xEEu8; src.len()];
            let mut buf2 = vec![0xEEu8; src.len()];
            let tail = src.len() / typesize * typesize;
            let encoded = apply_filter_pipeline_for_compression(
                &src,
                &mut buf1,
                &mut buf2,
                &filters,
                &filters_meta,
                typesize,
                0,
                None,
            );
            assert_eq!(encoded, 1);
            assert_eq!(buf1[tail..], src[tail..], "forward {filter} {meta}");
            buf2.fill(0xEE);
            let decoded = apply_filter_pipeline_for_decompression(
                &mut buf1,
                &mut buf2,
                src.len(),
                &filters,
                &filters_meta,
                BLOSC2_VERSION_FORMAT,
                typesize,
                0,
                None,
                1,
            );
            let out = if decoded == 1 { &buf1 } else { &buf2 };
            assert_eq!(out[tail..], src[tail..], "backward {filter} {meta}");
            if matches!(
                filter,
                BLOSC_FILTER_BYTEDELTA | BLOSC_FILTER_BYTEDELTA_BUGGY
            ) {
                assert_eq!(out, &src);
            }
        }
    }

    #[test]
    fn test_delta_round_trips_in_any_pipeline_position() {
        use crate::compress::{compress, decompress_chunk_with_threads, CParams};
        let data = ramp_bytes(20003);
        for filters in [
            [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
            [0, 0, 0, 0, BLOSC_SHUFFLE, BLOSC_DELTA],
            [0, 0, 0, 0, BLOSC_BITSHUFFLE, BLOSC_DELTA],
            [0, 0, 0, BLOSC_SHUFFLE, BLOSC_DELTA, BLOSC_SHUFFLE],
            [0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE, BLOSC_BITSHUFFLE],
            [
                0,
                0,
                BLOSC_SHUFFLE,
                BLOSC_BITSHUFFLE,
                BLOSC_DELTA,
                BLOSC_SHUFFLE,
            ],
        ] {
            for typesize in [1, 2, 3, 4, 8, 15] {
                for compcode in [BLOSC_BLOSCLZ, BLOSC_LZ4, BLOSC_ZSTD] {
                    for (blocksize, nthreads) in [(0, 1), (4096, 1), (4096, 3)] {
                        let cparams = CParams {
                            compcode,
                            typesize,
                            blocksize,
                            nthreads,
                            filters,
                            ..Default::default()
                        };
                        let chunk = compress(&data, &cparams).unwrap();
                        let decoded = decompress_chunk_with_threads(&chunk, nthreads).unwrap();
                        assert!(
                            decoded == data,
                            "{filters:?} {typesize} {compcode} {blocksize} {nthreads}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_delta_partial_reads_and_maskout() {
        use crate::compress::{compress, decompress_with_dparams, get_items, CParams, DParams};
        let data = ramp_bytes(20000);
        let blocksize = 4096usize;
        for filters in [
            [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
            [0, 0, 0, 0, BLOSC_SHUFFLE, BLOSC_DELTA],
            [0, 0, 0, BLOSC_SHUFFLE, BLOSC_DELTA, BLOSC_SHUFFLE],
        ] {
            for typesize in [1usize, 4, 8] {
                let cparams = CParams {
                    compcode: BLOSC_LZ4,
                    typesize: typesize as i32,
                    blocksize: blocksize as i32,
                    filters,
                    ..Default::default()
                };
                let chunk = compress(&data, &cparams).unwrap();
                for (start, len) in [(0, 8), (4000, 200), (8192, 4096), (12000, 8000), (19992, 8)] {
                    assert_eq!(
                        get_items(&chunk, start / typesize, len / typesize).unwrap(),
                        data[start..start + len],
                        "{filters:?} {typesize} {start} {len}"
                    );
                }
                for mask in 0..32u32 {
                    let maskout: Vec<bool> = (0..5).map(|i| mask >> i & 1 != 0).collect();
                    for nthreads in [1, 3] {
                        let dparams = DParams {
                            nthreads,
                            block_maskout: Some(maskout.clone()),
                            ..Default::default()
                        };
                        let decoded = decompress_with_dparams(&chunk, &dparams).unwrap();
                        for (idx, block) in data.chunks(blocksize).enumerate() {
                            let start = idx * blocksize;
                            if !maskout[idx] {
                                assert!(
                                    decoded[start..start + block.len()] == *block,
                                    "{filters:?} {typesize} mask {mask:05b} block {idx}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    #[cfg(feature = "plugin-bytedelta")]
    fn test_bytedelta_meta_zero_partial_b2nd_read() {
        use crate::b2nd::{B2ndArray, B2ndMeta};
        use crate::compress::{CParams, DParams};
        for typesize in [4i32, 300] {
            let data = ramp_bytes(64 * typesize as usize);
            let meta = B2ndMeta::new(vec![64], vec![32], vec![8], "|S1", 0).unwrap();
            let cparams = CParams {
                typesize,
                blocksize: 8 * typesize,
                filters: [0, 0, 0, 0, BLOSC_SHUFFLE, BLOSC_FILTER_BYTEDELTA],
                ..Default::default()
            };
            let array =
                B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
            let slice = array.get_slice(&[9], &[15]).unwrap();
            let ts = typesize as usize;
            assert!(slice == data[9 * ts..15 * ts], "typesize {typesize}");
        }
    }

    // As C's `bytedelta` with meta 0: needs a super-chunk, and checks for null.
    unsafe extern "C" fn schunk_reading_forward(
        input: *const u8,
        output: *mut u8,
        length: i32,
        meta: u8,
        cparams: *mut Blosc2CParams,
        _id: u8,
    ) -> i32 {
        if meta == 0 && unsafe { (*cparams).schunk.is_null() } {
            return BLOSC2_ERROR_FAILURE;
        }
        unsafe { std::ptr::copy_nonoverlapping(input, output, length as usize) };
        // Reading a non-null handle as a `blosc2_schunk` would be undefined.
        i32::from(unsafe { !(*cparams).schunk.is_null() })
    }

    unsafe extern "C" fn schunk_reading_backward(
        input: *const u8,
        output: *mut u8,
        length: i32,
        _meta: u8,
        dparams: *mut Blosc2DParams,
        _id: u8,
    ) -> i32 {
        unsafe { std::ptr::copy_nonoverlapping(input, output, length as usize) };
        i32::from(unsafe { !(*dparams).schunk.is_null() })
    }

    #[test]
    fn test_c_abi_filter_in_schunk_gets_null_schunk() {
        use crate::compress::{CParams, DParams};
        use crate::schunk::Schunk;
        const ID: u8 = 241;
        let filter = Blosc2FilterAbi {
            id: ID,
            name: c"schunk-reading".as_ptr(),
            version: 1,
            forward: Some(schunk_reading_forward),
            backward: Some(schunk_reading_backward),
        };
        assert_eq!(unsafe { blosc2_register_filter(&filter) }, 0);
        let data = ramp_bytes(4000);
        for meta in [0, 1] {
            let cparams = CParams {
                typesize: 4,
                filters: [0, 0, 0, 0, 0, ID],
                filters_meta: [0, 0, 0, 0, 0, meta],
                ..Default::default()
            };
            let mut schunk = Schunk::new(cparams, DParams::default());
            let appended = schunk.append_buffer(&data);
            if meta == 0 {
                assert!(appended.is_err());
            } else {
                assert_eq!(appended, Ok(1));
                assert_eq!(schunk.decompress_chunk(0).unwrap(), data);
            }
        }
    }

    #[test]
    fn test_pipelines_fail_instead_of_leaving_stale_output() {
        let src = ramp_bytes(1024);
        let delta = [0, 0, 0, 0, 0, BLOSC_DELTA];
        let shuffle = [0, 0, 0, 0, 0, BLOSC_SHUFFLE];
        let run = |filters, typesize, offset, dref: Option<&[u8]>| {
            let (mut a, mut b) = (vec![0; 1024], vec![0; 1024]);
            let encoded = apply_filter_pipeline_for_compression(
                &src, &mut a, &mut b, filters, &[0; 6], typesize, offset, dref,
            );
            let decoded = apply_filter_pipeline_for_decompression(
                &mut a,
                &mut b,
                1024,
                filters,
                &[0; 6],
                BLOSC2_VERSION_FORMAT,
                typesize,
                offset,
                dref,
                1,
            );
            (encoded != 0, decoded != 0)
        };
        assert_eq!(run(&delta, 4, 1024, Some(&src)), (true, true));
        assert_eq!(run(&delta, 4, 1024, Some(&src[..1023])), (false, false));
        // Without a reference the encoder uses `src`, which the decoder lacks.
        assert_eq!(run(&delta, 4, 1024, None), (true, false));
        assert_eq!(run(&delta, 4, 0, None), (true, true));
        assert_eq!(run(&delta, 0, 0, None), (false, false));
        assert_eq!(run(&shuffle, 256, 0, None), (true, true));
        assert_eq!(run(&shuffle, 257, 0, None), (false, false));
    }
}
