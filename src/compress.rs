//! Core compression and decompression engine for Blosc2 chunks.
//!
//! This module implements the chunk-level compress/decompress pipeline:
//! block splitting and sizing, the filter pipeline (shuffle, bitshuffle,
//! delta, trunc_prec), codec dispatch (BloscLZ, LZ4, LZ4HC, Zlib, Zstd),
//! special-value chunks, dictionary training, variable-length blocks and
//! the Blosc1 compatibility wrappers.
//!
//! The public API exposes the high-level [`compress`]/[`decompress`] pair
//! together with their `*_with_dparams` / `*_with_threads` variants,
//! [`CParams`]/[`DParams`] parameter structs, and the Blosc1-style helpers
//! [`blosc1_compress`]/[`blosc1_decompress`]. Process-wide settings used by
//! the Blosc1 API are exposed via the `blosc1_set_*` / `blosc2_set_*`
//! family of functions.

#![allow(clippy::too_many_arguments, clippy::type_complexity)]

use crate::codecs;
use crate::constants::*;
use crate::filters;
use crate::header::ChunkHeader;
use crate::per_process::PerProcess;
use rayon::prelude::*;
use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicI16, AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};

mod parts;
pub(crate) use parts::{read_chunk, MaskOf, StoredChunk, FIRST_READ};

/// Process-wide default codec used by the Blosc1 API (`blosc1_compress`).
/// Mirrors C-Blosc2's signed `g_compressor` state, including the historical
/// `-1` value left by `blosc1_set_compressor` for an unknown name.
static GLOBAL_COMPRESSOR: AtomicI32 = AtomicI32::new(BLOSC_BLOSCLZ as i32);

/// Process-wide override blocksize. 0 means "automatic". Mirrors `g_force_blocksize`.
static GLOBAL_BLOCKSIZE: AtomicI32 = AtomicI32::new(0);

/// Process-wide splitmode. Mirrors `g_splitmode`.
static GLOBAL_SPLITMODE: AtomicI32 = AtomicI32::new(BLOSC_FORWARD_COMPAT_SPLIT);

/// Process-wide thread count used by the Blosc1 API. Mirrors `g_nthreads`.
static GLOBAL_NTHREADS: AtomicI16 = AtomicI16::new(1);

/// Whether to prepend a delta filter in the Blosc1 API pipeline. Mirrors `g_delta`.
static GLOBAL_DELTA: AtomicBool = AtomicBool::new(false);

/// Worker pools with their thread count, the most recently used one last.
type ThreadPools = Vec<(i16, Arc<rayon::ThreadPool>)>;

static THREAD_POOLS: PerProcess<Mutex<ThreadPools>> = PerProcess::new(Mutex::default);
/// Cached pools keep their idle threads, so only a few are worth keeping.
const MAX_CACHED_THREAD_POOLS: usize = 4;
/// Below this, waking other threads takes about as long as copying alone.
const PARALLEL_COPY_MIN_BYTES: usize = 1024 * 1024;
const PARALLEL_COPY_MIN_BYTES_PER_THREAD: usize = 256 * 1024;
/// Data that a thread compresses at least before it looks for the place of its blocks.
const MIN_RUN_BYTES: usize = 64 * 1024;

/// Chunks with more than `MANY_BLOCKS` blocks smaller than this get C's output limit,
/// because everything kept per block then takes far more memory than the data.
const TINY_BLOCKSIZE: usize = 64;
const MANY_BLOCKS: usize = 4096;

type CompressScratch = (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>);

thread_local! {
    static IS_LIBRARY_WORKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static DECOMPRESS_SCRATCH: RefCell<(Vec<u8>, Vec<u8>)> =
        const { RefCell::new((Vec::new(), Vec::new())) };
    static COMPRESS_SCRATCH: RefCell<CompressScratch> =
        const { RefCell::new((Vec::new(), Vec::new(), Vec::new(), Vec::new())) };
}

/// Whether this thread belongs to one of the thread pools of this crate.
pub(crate) fn is_library_worker() -> bool {
    IS_LIBRARY_WORKER.get()
}

fn lock_thread_pools(cache: &Mutex<ThreadPools>) -> MutexGuard<'_, ThreadPools> {
    cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Drop the cached thread pools and the buffers that the calling thread keeps.
pub(crate) fn free_cached_resources() {
    lock_thread_pools(THREAD_POOLS.get()).clear();
    // They are gone already if this is called while the thread ends.
    let _ = DECOMPRESS_SCRATCH.try_with(RefCell::take);
    let _ = COMPRESS_SCRATCH.try_with(RefCell::take);
}

/// Look up the pool with `nthreads` threads and mark it as the most recently used one.
fn cached_thread_pool(cache: &Mutex<ThreadPools>, nthreads: i16) -> Option<Arc<rayon::ThreadPool>> {
    let mut pools = lock_thread_pools(cache);
    let idx = pools.iter().position(|(count, _)| *count == nthreads)?;
    pools[idx..].rotate_left(1);
    pools.last().map(|(_, pool)| Arc::clone(pool))
}

/// Return a cached rayon thread pool sized for `nthreads`, or `None` when serial execution suffices.
fn thread_pool_from(cache: &Mutex<ThreadPools>, nthreads: i16) -> Option<Arc<rayon::ThreadPool>> {
    if nthreads <= 1 {
        return None;
    }

    if let Some(pool) = cached_thread_pool(cache, nthreads) {
        return Some(pool);
    }

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(nthreads as usize)
        .start_handler(|_| IS_LIBRARY_WORKER.set(true))
        .build()
        .ok()
        .map(Arc::new)?;

    let mut pools = lock_thread_pools(cache);
    // Another thread may have added the same pool in the meantime.
    if let Some((_, pool)) = pools.iter().find(|(count, _)| *count == nthreads) {
        return Some(Arc::clone(pool));
    }
    if pools.len() >= MAX_CACHED_THREAD_POOLS {
        // Callers still using it hold their own reference, and dropping the last one
        // does not wait for the threads.
        pools.remove(0);
    }
    pools.push((nthreads, Arc::clone(&pool)));
    Some(pool)
}

/// Number of threads that a call asking for `requested` of them may use.
///
/// Always 1 on a rayon worker thread, whoever owns its pool: a worker that waits for
/// another pool steals further jobs of its own pool meanwhile. If those end up here
/// again, the calls nest on one stack until it overflows.
fn usable_nthreads(requested: i16) -> i16 {
    if requested <= 1 || rayon::current_thread_index().is_some() {
        return 1;
    }
    // Asking the system reads several files on Linux, which takes longer than a small chunk.
    static AVAILABLE: OnceLock<usize> = OnceLock::new();
    let available = *AVAILABLE
        .get_or_init(|| std::thread::available_parallelism().map_or(usize::MAX, usize::from));
    requested.min(available.min(i16::MAX as usize) as i16)
}

/// Pool and number of threads worth using for `jobs` independent jobs, or `None` when
/// the caller has to run them serially.
///
/// The pool can have more threads than that. For one `requested` there are only four pool
/// sizes, which fit in the cache, so calls with varying numbers of jobs do not keep
/// starting new pools; waking a few jobs in a much larger pool would be slower. The pool
/// never has more than `requested` threads, so its thread indices are valid `tid`s for
/// callbacks.
pub(crate) fn thread_pool_for_jobs(
    requested: i16,
    jobs: usize,
) -> Option<(Arc<rayon::ThreadPool>, i16)> {
    if jobs <= 1 || requested <= 1 {
        return None;
    }
    thread_pool_for_jobs_from(THREAD_POOLS.get(), requested, jobs)
}

fn thread_pool_for_jobs_from(
    cache: &Mutex<ThreadPools>,
    requested: i16,
    jobs: usize,
) -> Option<(Arc<rayon::ThreadPool>, i16)> {
    if jobs <= 1 {
        return None;
    }
    let usable = usable_nthreads(requested);
    let threads = usable.min(jobs.min(i16::MAX as usize) as i16);
    let size = usable.min(match jobs {
        0..=4 => 4,
        5..=8 => 8,
        9..=16 => 16,
        _ => i16::MAX,
    });
    Some((thread_pool_from(cache, size)?, threads))
}

/// Map a codec numeric code to its canonical lowercase name.
fn compressor_code_to_name(code: u8) -> Option<&'static str> {
    match code {
        BLOSC_BLOSCLZ => Some("blosclz"),
        BLOSC_LZ4 => Some("lz4"),
        BLOSC_LZ4HC => Some("lz4hc"),
        BLOSC_ZLIB => Some("zlib"),
        BLOSC_ZSTD => Some("zstd"),
        BLOSC_BLIZZ => Some("blizz"),
        _ => None,
    }
}

/// Map a built-in compressor code to its canonical C-Blosc2 name.
pub fn blosc2_compcode_to_compname(code: u8) -> Option<&'static str> {
    compressor_code_to_name(code).or_else(|| codecs::registered_codec_name(code))
}

/// C-return variant for [`blosc2_compcode_to_compname`].
pub fn blosc2_compcode_to_compname_c(code: u8) -> (i32, Option<&'static str>) {
    match blosc2_compcode_to_compname(code) {
        Some(name) => (i32::from(code), Some(name)),
        None => (-1, None),
    }
}

/// C-return variant for signed C `int` compressor codes.
pub fn blosc2_compcode_to_compname_int_c(code: i32) -> (i32, Option<&'static str>) {
    let code_u8 = match u8::try_from(code) {
        Ok(code) => code,
        Err(_) => return (-1, None),
    };
    blosc2_compcode_to_compname_c(code_u8)
}

/// Map a canonical C-Blosc2 compressor name to its code.
pub fn blosc2_compname_to_compcode(name: &str) -> Option<u8> {
    match name {
        "blosclz" => Some(BLOSC_BLOSCLZ),
        "lz4" => Some(BLOSC_LZ4),
        "lz4hc" => Some(BLOSC_LZ4HC),
        "zlib" => Some(BLOSC_ZLIB),
        "zstd" => Some(BLOSC_ZSTD),
        "blizz" => Some(BLOSC_BLIZZ),
        _ => codecs::registered_codec_code(name),
    }
}

/// C-return variant for [`blosc2_compname_to_compcode`].
pub fn blosc2_compname_to_compcode_c(name: &str) -> i32 {
    blosc2_compname_to_compcode(name)
        .map(i32::from)
        .unwrap_or(-1)
}

/// Return the built-in compressor names in C-Blosc2 comma-separated list order.
pub fn blosc2_list_compressors() -> &'static str {
    "blosclz,lz4,lz4hc,zlib,zstd,blizz"
}

fn compformat_to_complib_name(compformat: u8) -> Option<&'static str> {
    match compformat {
        BLOSC_BLOSCLZ_FORMAT => Some("BloscLZ"),
        BLOSC_LZ4_FORMAT => Some("LZ4"),
        BLOSC_ZLIB_FORMAT => Some("Zlib"),
        BLOSC_ZSTD_FORMAT => Some("Zstd"),
        BLOSC_BLIZZ_FORMAT => Some(BLOSC_BLIZZ_LIBNAME),
        _ => codecs::registered_codec_name_by_complib(compformat),
    }
}

fn codec_version_for_header(compcode: u8) -> u8 {
    codecs::registered_codec_version(compcode).unwrap_or_else(|| compcode_to_version(compcode))
}

fn unsupported_global_codec_error(compcode: u8) -> Option<&'static str> {
    if codecs::is_known_zfp_codec(compcode) && !codecs::is_static_global_codec_enabled(compcode) {
        Some("ZFP plugin codecs are not supported")
    } else if codecs::is_known_global_codec(compcode)
        && !codecs::is_static_global_codec_enabled(compcode)
    {
        Some("Global plugin codec is not supported")
    } else {
        None
    }
}

fn unsupported_global_filter_error(filter: u8) -> Option<&'static str> {
    if filters::is_known_global_filter(filter) && !filters::is_static_global_filter_enabled(filter)
    {
        Some("Global plugin filter is not supported")
    } else {
        None
    }
}

fn supported_core_or_static_codec(compcode: u8) -> bool {
    core_builtin_codec(compcode) || codecs::is_static_global_codec_enabled(compcode)
}

fn core_builtin_codec(compcode: u8) -> bool {
    matches!(
        compcode,
        BLOSC_BLOSCLZ | BLOSC_LZ4 | BLOSC_LZ4HC | BLOSC_ZLIB | BLOSC_ZSTD | BLOSC_BLIZZ
    )
}

/// Returned for parameters that Blizz cannot use.
const BLIZZ_PARAMS_ERROR: &str =
    "Blizz needs zero codec metadata, no filters, no prefilter and no split blocks";

/// Check the restrictions of Blizz, for any codec.
fn check_blizz_cparams(cparams: &CParams) -> Result<(), &'static str> {
    let typesize = normalized_typesize(cparams.typesize) as usize;
    if cparams.compcode == BLOSC_BLIZZ
        && (cparams.compcode_meta != 0
            || cparams.prefilter.is_some()
            || !filters_effectively_noop(&cparams.filters, &cparams.filters_meta, typesize)
            || cparams.splitmode == BLOSC_ALWAYS_SPLIT)
    {
        return Err(BLIZZ_PARAMS_ERROR);
    }
    Ok(())
}

/// Check the parts of a chunk header that are special for Blizz, for any codec.
fn check_blizz_header(header: &ChunkHeader) -> Result<(), &'static str> {
    if header.compformat() != BLOSC_BLIZZ_FORMAT {
        return Ok(());
    }
    if header.versionlz != BLOSC_BLIZZ_VERSION_FORMAT {
        return Err("Unsupported Blizz format version");
    }
    if !header.is_extended() {
        return Err("Invalid chunk: Blizz needs the extended header");
    }
    if header.special_type() != BLOSC2_NO_SPECIAL || header.memcpyed() {
        return Ok(());
    }
    // Like C, let filters pass that decoding skips.
    let typesize = usize::from(header.typesize);
    let filters_are_noop =
        header
            .filters
            .iter()
            .zip(&header.filters_meta)
            .all(|(&filter, &meta)| {
                filter == BLOSC_TRUNC_PREC || filter_is_noop(filter, meta, typesize)
            });
    if !filters_are_noop || header.compcode_meta != 0 || !header.dont_split() {
        return Err(BLIZZ_PARAMS_ERROR);
    }
    Ok(())
}

fn unsupported_global_filter_for_cparams(filter: u8, cparams: &CParams) -> Option<&'static str> {
    if filters::global_filter_requires_b2nd_metadata(filter) && cparams.b2nd_metalayer.is_none() {
        Some("Filter pipeline failed")
    } else {
        unsupported_global_filter_error(filter)
    }
}

/// Return the bundled C-Blosc2-compatible version string.
pub fn blosc2_get_version_string() -> &'static str {
    BLOSC2_VERSION_STRING
}

/// Return the compression library code, library name, and library version for a compressor.
pub fn blosc2_get_complib_info(compname: &str) -> Option<(u8, &'static str, &'static str)> {
    let (code, name, version) = match compname {
        "blosclz" => (BLOSC_BLOSCLZ_FORMAT, "BloscLZ", "2.7.2"),
        "lz4" | "lz4hc" => (BLOSC_LZ4_FORMAT, "LZ4", "1.11.1"),
        "zlib" => (BLOSC_ZLIB_FORMAT, "Zlib", "2.0.7"),
        "zstd" => (BLOSC_ZSTD_FORMAT, "Zstd", "1.6.0"),
        "blizz" => (
            BLOSC_BLIZZ_FORMAT,
            BLOSC_BLIZZ_LIBNAME,
            BLIZZ_VERSION_STRING,
        ),
        _ => return codecs::registered_codec_complib_info(compname),
    };
    Some((code, name, version))
}

/// Set the process-wide default codec used by `blosc1_compress` by name.
/// Returns the selected codec code, or an error if the name is unknown.
///
/// Recognized names: `blosclz`, `lz4`, `lz4hc`, `zlib`, `zstd`, `blizz`. Blizz needs
/// `BLOSC_NOSHUFFLE`.
pub fn blosc1_set_compressor(name: &str) -> Result<u8, &'static str> {
    let Some(code) = blosc2_compname_to_compcode(name) else {
        GLOBAL_COMPRESSOR.store(-1, Ordering::Relaxed);
        return Err("Unrecognized compressor name");
    };
    if code >= BLOSC_LAST_CODEC {
        return Err("Unsupported Blosc1 compressor code");
    }
    GLOBAL_COMPRESSOR.store(i32::from(code), Ordering::Relaxed);
    Ok(code)
}

/// C-return variant for [`blosc1_set_compressor`].
pub fn blosc1_set_compressor_c(name: &str) -> i32 {
    match blosc2_compname_to_compcode(name) {
        Some(code) if code >= BLOSC_LAST_CODEC => BLOSC2_ERROR_CODEC_SUPPORT,
        Some(code) => {
            GLOBAL_COMPRESSOR.store(i32::from(code), Ordering::Relaxed);
            i32::from(code)
        }
        None => {
            GLOBAL_COMPRESSOR.store(-1, Ordering::Relaxed);
            -1
        }
    }
}

/// Blosc1 compatibility C-return alias for [`blosc1_set_compressor_c`].
pub use self::blosc1_set_compressor_c as blosc_set_compressor_c;

/// Set the process-wide default codec by numeric code. Returns the previous code.
pub fn blosc1_set_compressor_code(code: u8) -> u8 {
    GLOBAL_COMPRESSOR.swap(i32::from(code), Ordering::Relaxed) as u8
}

/// Get the process-wide default codec currently used by `blosc1_compress`.
/// Mirrors C `blosc1_get_compressor`: invalid global compressor state is NULL.
pub fn blosc1_get_compressor() -> Option<&'static str> {
    let code = GLOBAL_COMPRESSOR.load(Ordering::Relaxed);
    blosc2_compcode_to_compname_int_c(code).1
}

/// Ergonomic string-returning variant of [`blosc1_get_compressor`].
pub fn blosc1_get_compressor_or_unknown() -> &'static str {
    blosc1_get_compressor().unwrap_or("unknown")
}

/// Get the current process-wide compressor code.
pub fn blosc1_get_compressor_code() -> u8 {
    GLOBAL_COMPRESSOR.load(Ordering::Relaxed) as u8
}

fn blosc1_get_compressor_code_i32() -> i32 {
    GLOBAL_COMPRESSOR.load(Ordering::Relaxed)
}

/// Blosc1-style getitem adapter. Mirrors C `blosc1_getitem`, returning bytes
/// written or a negative `BLOSC2_ERROR_*` code.
pub fn blosc1_getitem(chunk: &[u8], start: i32, nitems: i32, dest: &mut [u8]) -> i32 {
    let chunk = match checked_c_declared_chunk(chunk, i32::MAX) {
        Ok(chunk) => chunk,
        Err(code) => return code,
    };
    getitem_c(chunk, start, nitems, dest)
}

// Blosc1 compatibility aliases matching C-Blosc2's `BLOSC1_COMPAT` macro names.
pub use self::blosc1_cbuffer_metainfo as blosc_cbuffer_metainfo;
pub use self::blosc1_cbuffer_sizes as blosc_cbuffer_sizes;
pub use self::blosc1_cbuffer_validate as blosc_cbuffer_validate;
pub use self::blosc1_compress as blosc_compress;
pub use self::blosc1_decompress as blosc_decompress;
pub use self::blosc1_get_blocksize as blosc_get_blocksize;
pub use self::blosc1_get_compressor as blosc_get_compressor;
pub use self::blosc1_getitem as blosc_getitem;
pub use self::blosc1_set_blocksize as blosc_set_blocksize;
pub use self::blosc1_set_compressor_c as blosc_set_compressor;
pub use self::blosc1_set_splitmode as blosc_set_splitmode;
pub use self::blosc2_cbuffer_complib as blosc_cbuffer_complib;
pub use self::blosc2_compcode_to_compname as blosc_compcode_to_compname;
pub use self::blosc2_compname_to_compcode as blosc_compname_to_compcode;
pub use self::blosc2_get_complib_info as blosc_get_complib_info;
pub use self::blosc2_get_nthreads as blosc_get_nthreads;
pub use self::blosc2_get_version_string as blosc_get_version_string;
pub use self::blosc2_list_compressors as blosc_list_compressors;
pub use self::blosc2_set_nthreads as blosc_set_nthreads;
pub use self::cbuffer_versions_c as blosc_cbuffer_versions;

/// Force a specific blocksize for `blosc1_compress`. Pass 0 to restore automatic sizing.
pub fn blosc1_set_blocksize(blocksize: i32) {
    GLOBAL_BLOCKSIZE.store(blocksize, Ordering::Relaxed);
}

/// Get the forced blocksize; 0 means automatic. Mirrors `blosc1_get_blocksize`.
pub fn blosc1_get_blocksize() -> i32 {
    GLOBAL_BLOCKSIZE.load(Ordering::Relaxed)
}

/// Set the splitmode used by `blosc1_compress`.
/// Valid values: `BLOSC_ALWAYS_SPLIT`, `BLOSC_NEVER_SPLIT`, `BLOSC_AUTO_SPLIT`,
/// `BLOSC_FORWARD_COMPAT_SPLIT`. Mirrors `blosc1_set_splitmode`.
pub fn blosc1_set_splitmode(splitmode: i32) {
    GLOBAL_SPLITMODE.store(splitmode, Ordering::Relaxed);
}

/// Get the current splitmode. Mirrors `blosc1_get_splitmode`.
pub fn blosc1_get_splitmode() -> i32 {
    GLOBAL_SPLITMODE.load(Ordering::Relaxed)
}

/// Set the number of threads used by `blosc1_compress`.
///
/// Returns the previous number. Mirrors `blosc2_set_nthreads`: a number below 1 is an
/// error and changes nothing.
pub fn blosc2_set_nthreads(nthreads: i16) -> i16 {
    if nthreads <= 0 {
        return BLOSC2_ERROR_INVALID_PARAM as i16;
    }
    GLOBAL_NTHREADS.swap(nthreads, Ordering::Relaxed)
}

/// Get the current thread count used by `blosc1_compress`. Mirrors `blosc2_get_nthreads`.
pub fn blosc2_get_nthreads() -> i16 {
    GLOBAL_NTHREADS.load(Ordering::Relaxed)
}

/// Enable or disable the delta filter for `blosc1_compress`.
pub fn blosc2_set_delta_enabled(enabled: bool) {
    GLOBAL_DELTA.store(enabled, Ordering::Relaxed);
}

/// C-style delta setter. Any nonzero value enables delta.
pub fn blosc2_set_delta(dodelta: i32) {
    blosc2_set_delta_enabled(dodelta != 0);
}

/// Whether the delta filter is currently enabled.
pub fn blosc2_get_delta() -> bool {
    GLOBAL_DELTA.load(Ordering::Relaxed)
}

fn parse_c_strtol_prefix(value: &str) -> i64 {
    let bytes = value.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
        idx += 1;
    }

    let mut sign = 1i64;
    if idx < bytes.len() {
        match bytes[idx] {
            b'-' => {
                sign = -1;
                idx += 1;
            }
            b'+' => idx += 1,
            _ => {}
        }
    }

    let mut parsed = 0i64;
    let mut saw_digit = false;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        saw_digit = true;
        let digit = (bytes[idx] - b'0') as i64;
        parsed = parsed.saturating_mul(10).saturating_add(digit);
        idx += 1;
    }

    if saw_digit {
        parsed.saturating_mul(sign)
    } else {
        0
    }
}

/// Apply the `BLOSC_*` environment-variable overrides documented by C-Blosc2.
/// Values are only overwritten when the corresponding env var is present and
/// parses successfully. Range validation is left to the compression setup, as
/// in C-Blosc2.
///
/// Some env vars mutate process-wide state via the public setter functions
/// (matching C's `blosc2_compress`), so calling this has durable side effects.
fn blosc_env_compressor_code(name: &str) -> Result<u8, &'static str> {
    match blosc2_compname_to_compcode(name) {
        Some(code) if code < BLOSC_LAST_CODEC => Ok(code),
        Some(_) => Err("Unsupported Blosc1 compressor code"),
        None => Err("Unsupported Blosc1 compressor code"),
    }
}

fn blosc_context_env_compressor_code(name: &str) -> Result<u8, &'static str> {
    match blosc2_compname_to_compcode(name) {
        Some(code) if code < BLOSC_LAST_CODEC => Ok(code),
        Some(_) => Err("Unsupported Blosc1 compressor code"),
        // C `blosc2_create_cctx` assigns the `-1` result from
        // `blosc2_compname_to_compcode` into the context. `blosc2_ctx_get_cparams`
        // exposes that through the uint8_t cparams field as 255.
        None => Ok(u8::MAX),
    }
}

fn apply_blosc_env_overrides(
    clevel: &mut i32,
    doshuffle: &mut u8,
    typesize: &mut i32,
    compcode: &mut i32,
) -> Result<(), &'static str> {
    if let Ok(v) = std::env::var("BLOSC_CLEVEL") {
        let parsed = parse_c_strtol_prefix(&v);
        if parsed >= 0 {
            *clevel = parsed.min(i32::MAX as i64) as i32;
        }
    }
    if let Ok(v) = std::env::var("BLOSC_SHUFFLE") {
        match v.as_str() {
            "NOSHUFFLE" => *doshuffle = BLOSC_NOFILTER,
            "SHUFFLE" => *doshuffle = BLOSC_SHUFFLE,
            "BITSHUFFLE" => *doshuffle = BLOSC_BITSHUFFLE,
            _ => {}
        }
    }
    if let Ok(v) = std::env::var("BLOSC_DELTA") {
        match v.as_str() {
            "1" => blosc2_set_delta(1),
            "0" => blosc2_set_delta(0),
            _ => {}
        }
    }
    if let Ok(v) = std::env::var("BLOSC_TYPESIZE") {
        let parsed = parse_c_strtol_prefix(&v);
        if parsed > 0 {
            *typesize = parsed as i32;
        }
    }
    if let Ok(v) = std::env::var("BLOSC_COMPRESSOR") {
        // Match C semantics: BLOSC_COMPRESSOR mutates the process-wide compressor
        // (via blosc1_set_compressor) and the new value is what gets used.
        let _ = blosc_env_compressor_code(&v);
        let _ = blosc1_set_compressor_c(&v);
        *compcode = blosc1_get_compressor_code_i32();
    }
    if let Ok(v) = std::env::var("BLOSC_BLOCKSIZE") {
        let parsed = parse_c_strtol_prefix(&v);
        if parsed > 0 {
            blosc1_set_blocksize(parsed as i32);
        }
    }
    if let Ok(v) = std::env::var("BLOSC_NTHREADS") {
        let parsed = parse_c_strtol_prefix(&v);
        if parsed > 0 {
            let _ = blosc2_set_nthreads(parsed as i16);
        }
    }
    if let Ok(v) = std::env::var("BLOSC_SPLITMODE") {
        let splitmode = match v.as_str() {
            "ALWAYS" => Some(BLOSC_ALWAYS_SPLIT),
            "NEVER" => Some(BLOSC_NEVER_SPLIT),
            "AUTO" => Some(BLOSC_AUTO_SPLIT),
            "FORWARD_COMPAT" => Some(BLOSC_FORWARD_COMPAT_SPLIT),
            _ => None,
        };
        if let Some(sm) = splitmode {
            blosc1_set_splitmode(sm);
        }
    }
    // Rust compression is already lock-free from the Blosc1 wrapper's perspective,
    // so `BLOSC_NOLOCK` is accepted as a no-op compatibility knob.
    let _ = std::env::var("BLOSC_NOLOCK");
    Ok(())
}

/// Apply the `BLOSC_*` environment-variable overrides honored by `blosc1_decompress`.
/// Returns the resulting thread count (defaults to the process-wide value).
fn apply_blosc_decompress_env_overrides() -> Result<i16, &'static str> {
    if let Ok(v) = std::env::var("BLOSC_NTHREADS") {
        let parsed = parse_c_strtol_prefix(&v);
        if parsed <= 0 || parsed > i16::MAX as i64 {
            return Err("Invalid thread count");
        }
        if blosc2_set_nthreads(parsed as i16) < 0 {
            return Err("Invalid thread count");
        }
    }
    // Rust decompression does not route through a process-global lock, so
    // `BLOSC_NOLOCK` is a no-op compatibility knob here too.
    let _ = std::env::var("BLOSC_NOLOCK");
    Ok(blosc2_get_nthreads())
}

/// Parameters passed to a user-supplied prefilter callback.
///
/// A prefilter runs once per block, ahead of the standard filter pipeline,
/// and writes its transformed output into `output`. Returning a non-zero
/// status aborts compression unless `output_is_disposable` is set.
///
/// All blocks run once more when compression starts over, which happens when the
/// chunk ends up stored uncompressed or no dictionary could be made for it.
#[derive(Debug)]
pub struct PrefilterParams<'a> {
    /// Opaque user-supplied data passed back into the callback.
    pub user_data: usize,
    /// Input block bytes.
    pub input: &'a [u8],
    /// Destination buffer for the transformed block.
    pub output: &'a mut [u8],
    /// Size in bytes of `output`.
    pub output_size: i32,
    /// Typesize the prefilter reports for the produced data.
    pub output_typesize: i32,
    /// Byte offset of the current block within the uncompressed chunk.
    pub output_offset: i32,
    /// Chunk index when invoked from a super-chunk, or `-1` for stand-alone chunks.
    pub nchunk: i64,
    /// Index of the current block within the chunk.
    pub nblock: i32,
    /// Worker thread id, or `0` in serial execution.
    pub tid: i32,
    /// When true, the engine may discard `output` if the callback fails.
    pub output_is_disposable: bool,
}

/// Parameters passed to a user-supplied postfilter callback.
///
/// A postfilter runs once per block after the backward filter pipeline,
/// before the data is delivered to the caller.
#[derive(Debug)]
pub struct PostfilterParams<'a> {
    /// Opaque user-supplied data passed back into the callback.
    pub user_data: usize,
    /// Input bytes produced by the filter pipeline.
    pub input: &'a [u8],
    /// Destination buffer for the postfilter output.
    pub output: &'a mut [u8],
    /// Size in bytes of `input`/`output`.
    pub size: i32,
    /// Logical typesize of the data.
    pub typesize: i32,
    /// Byte offset of the current block within the uncompressed chunk.
    pub offset: i32,
    /// Chunk index when invoked from a super-chunk, or `-1` for stand-alone chunks.
    pub nchunk: i64,
    /// Index of the current block within the chunk.
    pub nblock: i32,
    /// Worker thread id, or `0` in serial execution.
    pub tid: i32,
}

/// Function pointer type for a prefilter callback. A return of `0` indicates success.
pub type PrefilterFn = for<'a> fn(&mut PrefilterParams<'a>) -> i32;
/// Function pointer type for a postfilter callback. A return of `0` indicates success.
pub type PostfilterFn = for<'a> fn(&mut PostfilterParams<'a>) -> i32;

/// Grow `buf` to exactly `len`, zero-filling any new bytes.
#[inline]
fn ensure_scratch_len(buf: &mut Vec<u8>, len: usize) {
    buf.resize(len, 0);
}

/// Grow `buf` to at least `len` without initializing the new bytes; callers must overwrite before reading.
#[inline]
fn ensure_scratch_len_uninit(buf: &mut Vec<u8>, len: usize) {
    if len > buf.len() {
        if len > buf.capacity() {
            buf.reserve(len - buf.len());
        }
        unsafe {
            // SAFETY: the capacity is at least `len` here. The new bytes may be
            // uninitialized; callers write them before anything reads them.
            buf.set_len(len);
        }
    }
}

/// Allocate a `Vec<u8>` of length `len` with uninitialized contents.
#[allow(clippy::uninit_vec)]
fn uninit_vec(len: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(len);
    unsafe {
        // SAFETY: callers overwrite the relevant regions before reading them.
        buf.set_len(len);
    }
    buf
}

fn decompression_output_buffer(len: usize, zeroed: bool) -> Result<Vec<u8>, &'static str> {
    if zeroed && len > 0 {
        // The system can hand out zeroed pages without writing them. Of a large chunk
        // often only a few blocks are needed.
        let layout =
            std::alloc::Layout::array::<u8>(len).map_err(|_| "Output allocation failed")?;
        // SAFETY: the size in the layout is `len`, which is not zero.
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            return Err("Output allocation failed");
        }
        // SAFETY: `ptr` is not null and comes from the global allocator, with the layout
        // that a `Vec<u8>` of capacity `len` has. All `len` bytes are initialized.
        return Ok(unsafe { Vec::from_raw_parts(ptr, len, len) });
    }
    let mut buf = Vec::new();
    buf.try_reserve_exact(len)
        .map_err(|_| "Output allocation failed")?;
    unsafe {
        // SAFETY: the decompression path writes every byte before exposing
        // the buffer on success. Callers request zeroed buffers for paths
        // that may intentionally leave bytes untouched.
        buf.set_len(len);
    }
    Ok(buf)
}

#[cfg(test)]
#[test]
fn test_decompression_output_buffer() {
    for len in [0, 1, 1000] {
        let mut buf = decompression_output_buffer(len, true).unwrap();
        assert_eq!(buf, vec![0; len]);
        assert_eq!(buf.capacity(), len);
        buf.extend_from_slice(&[1; 100]);
        assert_eq!(buf.len(), len + 100);
        buf.shrink_to_fit();
        assert_eq!(decompression_output_buffer(len, false).unwrap().len(), len);
    }
    for zeroed in [false, true] {
        assert!(decompression_output_buffer(usize::MAX, zeroed).is_err());
        // Miri stops when the allocator runs out of memory.
        if !cfg!(miri) {
            assert!(decompression_output_buffer(isize::MAX as usize, zeroed).is_err());
        }
    }
}

/// Scratch buffers above this size are freed after use instead of kept for the thread's lifetime.
const MAX_KEPT_SCRATCH: usize = 16 << 20;

/// Borrow two thread-local scratch buffers of `blocksize` bytes for the duration of `f`.
fn with_decompress_scratch<T>(blocksize: usize, f: impl FnOnce(&mut [u8], &mut [u8]) -> T) -> T {
    // Take the buffers out instead of holding a borrow while `f` runs: user callbacks
    // (and rayon work stealing) may re-enter this function on the same thread.
    let (mut scratch1, mut scratch2) = DECOMPRESS_SCRATCH.take();
    ensure_scratch_len(&mut scratch1, blocksize);
    ensure_scratch_len(&mut scratch2, blocksize);
    let result = f(&mut scratch1[..blocksize], &mut scratch2[..blocksize]);
    if scratch1.capacity().max(scratch2.capacity()) <= MAX_KEPT_SCRATCH {
        DECOMPRESS_SCRATCH.set((scratch1, scratch2));
    }
    result
}

/// Borrow thread-local compression scratch buffers for the duration of `f`.
///
/// Filter buffers grow lazily inside the block compressor so no-filter and
/// single-shuffle paths do not retain unused per-worker block-sized buffers.
fn with_compress_scratch<T>(
    cparams: &CParams,
    blocksize: usize,
    f: impl FnOnce(&mut Vec<u8>, &mut Vec<u8>, &mut Vec<u8>, &mut Vec<u8>) -> T,
) -> T {
    // Taken out rather than borrowed; see `with_decompress_scratch`.
    let (mut buf1, mut buf2, mut compress_buf, mut prefilter_buf) = COMPRESS_SCRATCH.take();
    // Callbacks may leave some of their output as it was. They get zeros instead of what is
    // left of an earlier chunk.
    prefilter_buf.clear();
    if !only_builtin_filters(cparams) {
        buf1.clear();
        buf2.clear();
    }
    let min_compress_buf = blocksize + (blocksize / 255) + 64;
    ensure_scratch_len_uninit(&mut compress_buf, min_compress_buf);
    let result = f(&mut buf1, &mut buf2, &mut compress_buf, &mut prefilter_buf);
    let scratch = (buf1, buf2, compress_buf, prefilter_buf);
    let largest = [&scratch.0, &scratch.1, &scratch.2, &scratch.3]
        .into_iter()
        .map(Vec::capacity)
        .max();
    if largest <= Some(MAX_KEPT_SCRATCH) {
        COMPRESS_SCRATCH.set(scratch);
    }
    result
}

/// Compression parameters.
#[derive(Debug, Clone)]
pub struct CParams {
    /// Codec identifier, such as `BLOSC_LZ4` or `BLOSC_ZSTD`.
    pub compcode: u8,
    /// Per-codec metadata byte stored in the extended chunk header.
    pub compcode_meta: u8,
    /// Compression level from 0 to 9.
    pub clevel: u8,
    /// Logical element size in bytes. Filters such as shuffle operate over this size.
    pub typesize: i32,
    /// Block size in bytes. Use 0 for automatic sizing.
    pub blocksize: i32, // 0 = automatic
    /// Stream split mode, such as `BLOSC_FORWARD_COMPAT_SPLIT`.
    pub splitmode: i32,
    /// Filter pipeline codes. The last position is commonly used for the primary filter.
    ///
    /// Use `BLOSC_DELTA` at most once: chunks that C wrote with two of them can decode to
    /// wrong data here.
    pub filters: [u8; BLOSC2_MAX_FILTERS],
    /// Per-filter metadata bytes.
    pub filters_meta: [u8; BLOSC2_MAX_FILTERS],
    /// Train and embed a per-chunk codec dictionary when supported.
    pub use_dict: bool,
    /// Number of worker threads for block-parallel compression.
    ///
    /// Has no effect on a rayon worker thread, such as inside a `par_iter` or a
    /// `ThreadPool::install`: the calling thread then does all the work.
    pub nthreads: i16,
    /// Logical super-chunk index exposed to prefilter callbacks. `-1` means standalone chunk.
    pub nchunk: i64,
    /// Opaque pointer-sized schunk handle exposed to C-compatible plugin callbacks.
    pub schunk: usize,
    /// Opaque codec-specific parameters exposed as `blosc2_cparams.codec_params`.
    pub codec_params: usize,
    /// Whether codec instrumentation is requested. Exposed as `blosc2_cparams.instr_codec`.
    pub instr_codec: bool,
    /// Raw `b2nd` metalayer payload exposed to B2ND-aware plugin callbacks.
    pub b2nd_metalayer: Option<Vec<u8>>,
    /// Optional prefilter hook applied before the standard filter pipeline.
    pub prefilter: Option<PrefilterFn>,
    /// User data pointer exposed to `prefilter`, and to registered context filters and codecs.
    ///
    /// Some writes have to decode data, see
    /// [`register_context_filter`](crate::filters::register_context_filter). A super-chunk
    /// then uses [`DParams::postfilter_user_data`], other functions use this value.
    pub prefilter_user_data: usize,
    /// Output typesize reported to `prefilter`. `0` means use the input typesize.
    pub prefilter_output_typesize: i32,
    /// Whether the prefilter output may be discarded when the callback returns non-zero.
    ///
    /// A callback, like a registered filter, has to write its whole output. Bytes that it
    /// leaves out have no particular value, and can depend on the number of threads.
    pub prefilter_output_is_disposable: bool,
    /// Whether `prefilter` writes all of its output, whenever it succeeds.
    ///
    /// Its output is then not filled with zeros first, and holds data of earlier blocks.
    pub prefilter_full_write: bool,
}

impl Default for CParams {
    fn default() -> Self {
        CParams {
            compcode: BLOSC_BLOSCLZ,
            compcode_meta: 0,
            clevel: 5,
            typesize: 8,
            blocksize: 0,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            filters_meta: [0; BLOSC2_MAX_FILTERS],
            use_dict: false,
            nthreads: 1,
            nchunk: -1,
            schunk: 0,
            codec_params: 0,
            instr_codec: false,
            b2nd_metalayer: None,
            prefilter: None,
            prefilter_user_data: 0,
            prefilter_output_typesize: 0,
            prefilter_output_is_disposable: false,
            prefilter_full_write: false,
        }
    }
}

/// C-name alias returning default compression parameters.
pub fn blosc2_get_blosc2_cparams_defaults() -> CParams {
    CParams::default()
}

/// Decompression parameters.
#[derive(Debug, Clone)]
pub struct DParams {
    /// Number of worker threads for block-parallel decompression.
    ///
    /// Has no effect on a rayon worker thread, such as inside a `par_iter` or a
    /// `ThreadPool::install`: the calling thread then does all the work.
    pub nthreads: i16,
    /// Optional postfilter hook applied after the backward filter pipeline.
    ///
    /// Partial writes, such as [`Schunk::set_slice`](crate::schunk::Schunk::set_slice),
    /// may read the rest of a chunk through the postfilter and store the result, as C does.
    pub postfilter: Option<PostfilterFn>,
    /// User data pointer exposed to `postfilter`, and to registered context filters and codecs.
    pub postfilter_user_data: usize,
    /// Logical typesize reported to `postfilter`.
    ///
    /// Decompression replaces it by the typesize in the chunk header. Only a super-chunk
    /// with elements over 255 bytes, which the header cannot hold, keeps its own.
    pub typesize: i32,
    /// Logical super-chunk index exposed to postfilter callbacks. `-1` means standalone chunk.
    pub nchunk: i64,
    /// Opaque pointer-sized schunk handle exposed to C-compatible plugin callbacks.
    pub schunk: usize,
    /// Raw `b2nd` metalayer payload exposed to B2ND-aware plugin callbacks.
    pub b2nd_metalayer: Option<Vec<u8>>,
    /// Optional per-block mask. `true` means skip decompression for that block.
    pub block_maskout: Option<Vec<bool>>,
}

impl Default for DParams {
    fn default() -> Self {
        DParams {
            nthreads: 1,
            postfilter: None,
            postfilter_user_data: 0,
            typesize: 8,
            nchunk: -1,
            schunk: 0,
            b2nd_metalayer: None,
            block_maskout: None,
        }
    }
}

/// C-name alias returning default decompression parameters.
pub fn blosc2_get_blosc2_dparams_defaults() -> DParams {
    DParams::default()
}

fn filter_cparams_context(cparams: &CParams, blocksize: i32) -> filters::FilterCParamsContext {
    filters::FilterCParamsContext {
        compcode: cparams.compcode,
        compcode_meta: cparams.compcode_meta,
        clevel: cparams.clevel,
        use_dict: cparams.use_dict,
        typesize: cparams.typesize,
        blocksize,
        splitmode: cparams.splitmode,
        filters: cparams.filters,
        filters_meta: cparams.filters_meta,
        nthreads: cparams.nthreads,
        nchunk: cparams.nchunk,
        user_data: cparams.prefilter_user_data,
        preparams: cparams.prefilter_user_data,
        tuner_id: 0,
        instr_codec: cparams.instr_codec,
        codec_params: cparams.codec_params,
    }
}

/// Whether decoding `chunk` runs no user-registered codec or filter.
pub(crate) fn chunk_uses_only_builtin_codecs_and_filters(chunk: &[u8]) -> bool {
    ChunkHeader::read(chunk).is_ok_and(|header| {
        supported_core_or_static_codec(header.compcode())
            && header.filters.iter().all(|&filter| {
                matches!(
                    filter,
                    BLOSC_NOFILTER
                        | BLOSC_SHUFFLE
                        | BLOSC_BITSHUFFLE
                        | BLOSC_DELTA
                        | BLOSC_TRUNC_PREC
                ) || filters::is_static_global_filter_enabled(filter)
            })
    })
}

/// Set the typesize for decoding a chunk to the one in its header, as C does.
///
/// A header cannot hold typesizes above 255 and stores 1 instead. The schunk
/// typesize is then kept, because BYTEDELTA needs it (see
/// [`schunk_filter_typesize`]); everything that is exposed to callbacks goes
/// through [`normalized_typesize`].
fn set_chunk_dparams_typesize(dparams: &mut DParams, header: &ChunkHeader) {
    if header.typesize != 1 || schunk_filter_typesize(dparams.schunk, dparams.typesize).is_none() {
        dparams.typesize = i32::from(header.typesize);
    }
}

/// Set the typesize for decoding `chunk` in place. Decoding it then does not have to
/// copy `dparams`, which can hold a large b2nd metalayer.
pub(crate) fn use_typesize_of_chunk(dparams: &mut DParams, chunk: &[u8]) {
    // Decoding reports a damaged header.
    if let Ok(header) = ChunkHeader::read(chunk) {
        set_chunk_dparams_typesize(dparams, &header);
    }
}

/// `dparams` with the typesize for decoding a chunk, copied only if it is another one.
fn chunk_dparams<'a>(dparams: &'a DParams, header: &ChunkHeader) -> Cow<'a, DParams> {
    if dparams.typesize == i32::from(header.typesize) {
        return Cow::Borrowed(dparams);
    }
    let mut dparams = Cow::Borrowed(dparams);
    if header.typesize != 1 || schunk_filter_typesize(dparams.schunk, dparams.typesize).is_none() {
        set_chunk_dparams_typesize(dparams.to_mut(), header);
    }
    dparams
}

/// Typesize of the owning schunk when it differs from the capped chunk typesize.
fn schunk_filter_typesize(schunk: usize, typesize: i32) -> Option<usize> {
    (schunk != 0 && typesize > BLOSC_MAX_TYPESIZE as i32).then_some(typesize as usize)
}

fn filter_dparams_context(dparams: &DParams) -> filters::FilterDParamsContext {
    filters::FilterDParamsContext {
        nthreads: dparams.nthreads,
        typesize: normalized_typesize(dparams.typesize),
        nchunk: dparams.nchunk,
        user_data: dparams.postfilter_user_data,
        postparams: dparams.postfilter_user_data,
    }
}

fn codec_cparams_context(cparams: &CParams, blocksize: i32) -> codecs::CodecCParamsContext {
    codecs::CodecCParamsContext {
        compcode: cparams.compcode,
        compcode_meta: cparams.compcode_meta,
        clevel: cparams.clevel,
        use_dict: if cparams.use_dict { 1 } else { 0 },
        typesize: cparams.typesize,
        blocksize,
        splitmode: cparams.splitmode,
        filters: cparams.filters,
        filters_meta: cparams.filters_meta,
        nthreads: cparams.nthreads,
        nchunk: cparams.nchunk,
        user_data: 0,
        instr_codec: cparams.instr_codec,
        codec_params: cparams.codec_params,
    }
}

fn codec_dparams_context(dparams: &DParams) -> codecs::CodecDParamsContext {
    codecs::CodecDParamsContext {
        nthreads: dparams.nthreads,
        typesize: normalized_typesize(dparams.typesize),
        nchunk: dparams.nchunk,
        user_data: 0,
    }
}

fn apply_context_env_to_cparams(mut cparams: CParams) -> Result<CParams, &'static str> {
    if let Ok(v) = std::env::var("BLOSC_CLEVEL") {
        let parsed = parse_c_strtol_prefix(&v);
        if parsed >= 0 {
            cparams.clevel = parsed.min(u8::MAX as i64) as u8;
        }
    }
    if let Ok(v) = std::env::var("BLOSC_TYPESIZE") {
        let parsed = parse_c_strtol_prefix(&v);
        if parsed > 0 && parsed <= i32::MAX as i64 {
            cparams.typesize = parsed as i32;
        }
    }
    if let Ok(v) = std::env::var("BLOSC_COMPRESSOR") {
        cparams.compcode = blosc_context_env_compressor_code(&v)?;
    }
    if let Ok(v) = std::env::var("BLOSC_SHUFFLE") {
        match v.as_str() {
            "NOSHUFFLE" => cparams.filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_NOFILTER,
            "SHUFFLE" if cparams.typesize > 1 => {
                cparams.filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_SHUFFLE;
            }
            "BITSHUFFLE" => cparams.filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_BITSHUFFLE,
            _ => {}
        }
    }
    if let Ok(v) = std::env::var("BLOSC_DELTA") {
        match v.as_str() {
            "1" => cparams.filters[BLOSC2_MAX_FILTERS - 2] = BLOSC_DELTA,
            "0" => {}
            _ => {}
        }
    }
    if let Ok(v) = std::env::var("BLOSC_BLOCKSIZE") {
        let parsed = parse_c_strtol_prefix(&v);
        if parsed > 0 && parsed <= i32::MAX as i64 {
            cparams.blocksize = parsed as i32;
        }
    }
    if let Ok(v) = std::env::var("BLOSC_NTHREADS") {
        let parsed = parse_c_strtol_prefix(&v);
        let cast = parsed as i16;
        if cast > 0 {
            cparams.nthreads = cast;
        }
    }
    if let Ok(v) = std::env::var("BLOSC_SPLITMODE") {
        match v.as_str() {
            "ALWAYS" => cparams.splitmode = BLOSC_ALWAYS_SPLIT,
            "NEVER" => cparams.splitmode = BLOSC_NEVER_SPLIT,
            "AUTO" => cparams.splitmode = BLOSC_AUTO_SPLIT,
            "FORWARD_COMPAT" => cparams.splitmode = BLOSC_FORWARD_COMPAT_SPLIT,
            _ => {}
        }
    }
    let _ = std::env::var("BLOSC_NOLOCK");
    Ok(cparams)
}

fn apply_context_env_to_dparams(mut dparams: DParams) -> DParams {
    if let Ok(v) = std::env::var("BLOSC_NTHREADS") {
        let parsed = parse_c_strtol_prefix(&v);
        let cast = parsed as i16;
        if cast > 0 {
            dparams.nthreads = cast;
        }
    }
    let _ = std::env::var("BLOSC_NOLOCK");
    dparams
}

/// Lightweight context wrapper for C-Blosc2-style compression APIs.
#[derive(Debug, Clone)]
pub struct CContext {
    cparams: CParams,
    format: ChunkFormat,
}

impl CContext {
    /// Create a compression context holding a copy of `cparams`.
    pub fn new(cparams: CParams) -> Self {
        Self {
            cparams: apply_context_env_to_cparams(cparams).unwrap_or_else(|_| CParams {
                compcode: BLOSC_LAST_CODEC,
                ..CParams::default()
            }),
            format: ChunkFormat::Blosc2,
        }
    }

    /// Set whether chunks are written in the format of Blosc1, which C-Blosc 1.x can read.
    ///
    /// These chunks can have the codecs BloscLZ, LZ4, LZ4HC, Zlib and Zstd, and one shuffle
    /// or bit shuffle as the only filter. Compressing with other parameters, dictionaries or
    /// variable-length blocks is an error. The default is off.
    pub fn set_blosc1_format(&mut self, enable: bool) {
        self.format = if enable {
            ChunkFormat::Blosc1
        } else {
            ChunkFormat::Blosc2
        };
    }

    /// Whether chunks are written in the format of Blosc1.
    pub fn blosc1_format(&self) -> bool {
        self.format == ChunkFormat::Blosc1
    }

    /// Return the compression parameters associated with this context.
    pub fn cparams(&self) -> CParams {
        self.cparams.clone()
    }

    /// Compress `src` using this context's parameters.
    pub fn compress_chunk(&self, src: &[u8]) -> Result<Vec<u8>, &'static str> {
        compress_chunk_with_format(src, &self.cparams, None, self.format)
    }

    /// Backwards-compatible alias for [`CContext::compress_chunk`].
    pub fn compress(&self, src: &[u8]) -> Result<Vec<u8>, &'static str> {
        self.compress_chunk(src)
    }

    /// Compress `src` into caller-provided storage using this context's parameters.
    ///
    /// Afterwards, the rest of `dest` can have any content, and all of it after an error.
    pub fn compress_chunk_into(&self, src: &[u8], dest: &mut [u8]) -> Result<usize, &'static str> {
        compress_chunk_into_limited(src, &self.cparams, dest, self.format)
    }

    /// Backwards-compatible alias for [`CContext::compress_chunk_into`].
    pub fn compress_into(&self, src: &[u8], dest: &mut [u8]) -> Result<usize, &'static str> {
        self.compress_chunk_into(src, dest)
    }

    /// Compress independent variable-length blocks using this context's parameters.
    pub fn compress_vl_blocks(&self, blocks: &[&[u8]]) -> Result<Vec<u8>, &'static str> {
        self.compress_vl_blocks_with_output_limit(blocks, None)
    }

    fn compress_vl_blocks_with_output_limit(
        &self,
        blocks: &[&[u8]],
        output_limit: Option<usize>,
    ) -> Result<Vec<u8>, &'static str> {
        if self.format == ChunkFormat::Blosc1 {
            return Err("VL-blocks cannot be used in Blosc1 chunks");
        }
        compress_vl_blocks_with_output_limit(blocks, &self.cparams, output_limit)
    }

    /// Backwards-compatible alias for [`CContext::compress_vl_blocks`].
    pub fn vlcompress(&self, blocks: &[&[u8]]) -> Result<Vec<u8>, &'static str> {
        self.compress_vl_blocks(blocks)
    }
}

impl From<CParams> for CContext {
    fn from(cparams: CParams) -> Self {
        Self::new(cparams)
    }
}

/// C-name alias for creating a compression context.
pub fn blosc2_create_cctx(cparams: CParams) -> Result<CContext, &'static str> {
    validate_cctx_create_filters(&cparams)?;
    let cparams = apply_context_env_to_cparams(cparams)?;
    let ctx = CContext {
        cparams,
        format: ChunkFormat::Blosc2,
    };
    validate_cctx_create_filters(&ctx.cparams)?;
    Ok(ctx)
}

/// C-style setter for [`CParams::prefilter_full_write`]. Enabling it needs a prefilter.
pub fn blosc2_set_prefilter_full_write(ctx: &mut CContext, enabled: bool) -> i32 {
    if enabled && ctx.cparams.prefilter.is_none() {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    ctx.cparams.prefilter_full_write = enabled;
    BLOSC2_ERROR_SUCCESS
}

/// C-style setter for [`CContext::set_blosc1_format`].
pub fn blosc2_ctx_set_blosc1_format(ctx: &mut CContext, enable: bool) -> i32 {
    ctx.set_blosc1_format(enable);
    BLOSC2_ERROR_SUCCESS
}

/// C-style getter for [`CContext::blosc1_format`].
pub fn blosc2_ctx_get_blosc1_format(ctx: &CContext) -> bool {
    ctx.blosc1_format()
}

/// C-style status adapter for [`blosc2_create_cctx`].
pub fn blosc2_create_cctx_c(cparams: CParams) -> (i32, Option<CContext>) {
    match blosc2_create_cctx(cparams) {
        Ok(ctx) => (BLOSC2_ERROR_SUCCESS, Some(ctx)),
        Err(err) => (blosc2_error_code(err), None),
    }
}

fn validate_cctx_create_filters(cparams: &CParams) -> Result<(), &'static str> {
    for &filter in &cparams.filters {
        if let Some(err) = unsupported_global_filter_error(filter) {
            return Err(err);
        }
        if !is_cctx_create_filter_allowed(filter) {
            return Err("Unsupported filter");
        }
    }
    Ok(())
}

fn is_cctx_create_filter_allowed(filter: u8) -> bool {
    (filter <= BLOSC_FILTER_INT_TRUNC && is_structurally_known_filter(filter))
        || (BLOSC2_USER_REGISTERED_FILTERS_START..=BLOSC2_USER_REGISTERED_FILTERS_STOP)
            .contains(&filter)
}

/// C-style context compression adapter: returns bytes written, zero when the
/// destination is too small, or a negative `BLOSC2_ERROR_*` code on failure.
pub fn blosc2_compress_ctx(
    ctx: &CContext,
    src: &[u8],
    srcsize: i32,
    dest: &mut [u8],
    destsize: i32,
) -> i32 {
    if srcsize < 0 {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if destsize < 0 {
        return BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED;
    }
    let srcsize = srcsize as usize;
    let destsize = destsize as usize;
    if srcsize > src.len() || destsize > dest.len() {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if destsize < BLOSC2_MAX_OVERHEAD {
        return BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED;
    }
    match ctx.compress_chunk_into(&src[..srcsize], &mut dest[..destsize]) {
        Ok(value) => usize_to_c_return(value),
        Err("Destination too small") => 0,
        Err(err) => blosc2_error_code(err),
    }
}

/// C-style context VL-block compression adapter.
pub fn blosc2_vlcompress_ctx(
    ctx: &CContext,
    blocks: &[&[u8]],
    dest: &mut [u8],
    destsize: i32,
) -> i32 {
    if destsize < 0 {
        return BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED;
    }
    let destsize = destsize as usize;
    if destsize > dest.len() {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if destsize < BLOSC2_MAX_OVERHEAD {
        return BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED;
    }
    match ctx.compress_vl_blocks_with_output_limit(blocks, Some(destsize)) {
        Ok(compressed) => {
            if compressed.len() > destsize {
                return 0;
            }
            dest[..compressed.len()].copy_from_slice(&compressed);
            usize_to_c_return(compressed.len())
        }
        Err("Destination too small") => 0,
        Err(err) => blosc2_error_code(err),
    }
}

/// C-style VL-block compression adapter with explicit block count and sizes.
pub fn blosc2_vlcompress_ctx_c(
    ctx: &CContext,
    blocks: &[&[u8]],
    block_sizes: &[i32],
    nblocks: i32,
    dest: &mut [u8],
    destsize: i32,
) -> i32 {
    let nblocks = match checked_c_buffer_len(nblocks, blocks.len()) {
        Ok(nblocks) => nblocks,
        Err(code) => return code,
    };
    if nblocks == 0 {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if block_sizes.len() < nblocks {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let mut sized_blocks: Vec<Cow<'_, [u8]>> = Vec::with_capacity(nblocks);
    for (block, &declared_size) in blocks.iter().zip(block_sizes.iter()).take(nblocks) {
        let declared_size = match usize::try_from(declared_size) {
            Ok(size) => size,
            Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
        };
        if declared_size == 0 {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        if declared_size > block.len() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        sized_blocks.push(Cow::Borrowed(&block[..declared_size]));
    }
    let refs: Vec<&[u8]> = sized_blocks.iter().map(|block| block.as_ref()).collect();
    blosc2_vlcompress_ctx(ctx, &refs, dest, destsize)
}

/// Lightweight context wrapper for C-Blosc2-style decompression APIs.
#[derive(Debug, Clone)]
pub struct DContext {
    dparams: DParams,
    block_maskout: Arc<Mutex<Option<Vec<bool>>>>,
}

impl DContext {
    /// Create a decompression context holding a copy of `dparams`.
    pub fn new(dparams: DParams) -> Self {
        let mut dparams = apply_context_env_to_dparams(dparams);
        let block_maskout = dparams.block_maskout.take();
        Self {
            dparams,
            block_maskout: Arc::new(Mutex::new(block_maskout)),
        }
    }

    /// Return the decompression parameters associated with this context.
    pub fn dparams(&self) -> DParams {
        let mut dparams = self.dparams.clone();
        dparams.block_maskout = self
            .block_maskout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        dparams
    }

    /// Set a one-shot block maskout for the next chunk decompression.
    ///
    /// A `true` entry skips the corresponding block and leaves that output
    /// range untouched. Decompression still returns the full chunk byte count,
    /// matching C-Blosc2.
    /// The mask is consumed by the next [`decompress`](Self::decompress) or
    /// [`decompress_into`](Self::decompress_into) call, matching C-Blosc2
    /// context semantics.
    pub fn set_maskout(&self, maskout: &[bool]) -> Result<(), &'static str> {
        let mut slot = self
            .block_maskout
            .lock()
            .map_err(|_| "Maskout mutex poisoned")?;
        *slot = Some(maskout.to_vec());
        Ok(())
    }

    fn one_shot_dparams(&self) -> DParams {
        let mut dparams = self.dparams.clone();
        dparams.block_maskout = self
            .block_maskout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        dparams
    }

    /// Decompress `chunk` into a newly allocated buffer using this context's parameters.
    pub fn decompress_chunk(&self, chunk: &[u8]) -> Result<Vec<u8>, &'static str> {
        let dparams = self.one_shot_dparams();
        decompress_chunk_with_dparams(chunk, &dparams)
    }

    /// Backwards-compatible alias for [`DContext::decompress_chunk`].
    pub fn decompress(&self, chunk: &[u8]) -> Result<Vec<u8>, &'static str> {
        self.decompress_chunk(chunk)
    }

    /// Decompress `chunk` into `dest` using this context's parameters.
    pub fn decompress_chunk_into(
        &self,
        chunk: &[u8],
        dest: &mut [u8],
    ) -> Result<usize, &'static str> {
        let dparams = self.one_shot_dparams();
        decompress_chunk_into_with_dparams(chunk, dest, &dparams)
    }

    /// Backwards-compatible alias for [`DContext::decompress_chunk_into`].
    pub fn decompress_into(&self, chunk: &[u8], dest: &mut [u8]) -> Result<usize, &'static str> {
        self.decompress_chunk_into(chunk, dest)
    }

    /// Decompress every block in a variable-length-block chunk.
    pub fn decompress_vl_blocks(&self, chunk: &[u8]) -> Result<Vec<Vec<u8>>, &'static str> {
        let dparams = self.dparams();
        decompress_vl_blocks_with_dparams(chunk, &dparams)
    }

    /// Backwards-compatible alias for [`DContext::decompress_vl_blocks`].
    pub fn vldecompress(&self, chunk: &[u8]) -> Result<Vec<Vec<u8>>, &'static str> {
        self.decompress_vl_blocks(chunk)
    }

    /// Decompress one block from a variable-length-block chunk.
    pub fn decompress_vl_block(
        &self,
        chunk: &[u8],
        nblock: usize,
    ) -> Result<Vec<u8>, &'static str> {
        let dparams = self.dparams();
        decompress_vl_block_with_dparams(chunk, nblock, &dparams)
    }

    /// Decompress one block from a variable-length-block chunk into `dest`; see
    /// [`decompress_vl_block_into`].
    pub fn decompress_vl_block_into(
        &self,
        chunk: &[u8],
        nblock: usize,
        dest: &mut [u8],
    ) -> Result<usize, &'static str> {
        decompress_vl_block_into_with_dparams(chunk, nblock, dest, &self.dparams())
    }

    /// Backwards-compatible alias for [`DContext::decompress_vl_block`].
    pub fn vldecompress_block(&self, chunk: &[u8], nblock: usize) -> Result<Vec<u8>, &'static str> {
        self.decompress_vl_block(chunk, nblock)
    }

    /// Extract logical items from a chunk.
    pub fn get_items(
        &self,
        chunk: &[u8],
        start: usize,
        nitems: usize,
    ) -> Result<Vec<u8>, &'static str> {
        get_items_with_dparams(chunk, start, nitems, &self.dparams)
    }

    /// Backwards-compatible alias for [`DContext::get_items`].
    pub fn getitem(
        &self,
        chunk: &[u8],
        start: usize,
        nitems: usize,
    ) -> Result<Vec<u8>, &'static str> {
        self.get_items(chunk, start, nitems)
    }

    /// Extract logical items from a chunk into caller-provided storage.
    pub fn get_items_into(
        &self,
        chunk: &[u8],
        start: usize,
        nitems: usize,
        dest: &mut [u8],
    ) -> Result<usize, &'static str> {
        let byte_len = item_range_byte_len(chunk, start, nitems)?;
        if byte_len > dest.len() {
            return Err("Destination too small");
        }
        let items = self.get_items(chunk, start, nitems)?;
        dest[..items.len()].copy_from_slice(&items);
        Ok(items.len())
    }

    /// Extract bytes of whole items from a chunk; see [`get_item_bytes`].
    pub fn get_item_bytes(
        &self,
        chunk: &[u8],
        start: usize,
        nbytes: usize,
    ) -> Result<Vec<u8>, &'static str> {
        get_item_bytes_with_dparams(chunk, start, nbytes, &self.dparams)
    }

    /// [`DContext::get_item_bytes`] into `dest`. Returns `nbytes`.
    pub fn get_item_bytes_into(
        &self,
        chunk: &[u8],
        start: usize,
        nbytes: usize,
        dest: &mut [u8],
    ) -> Result<usize, &'static str> {
        let (start, nitems) = byte_range_to_items(chunk, start, nbytes)?;
        self.get_items_into(chunk, start, nitems, dest)
    }

    /// Backwards-compatible alias for [`DContext::get_items_into`].
    pub fn getitem_into(
        &self,
        chunk: &[u8],
        start: usize,
        nitems: usize,
        dest: &mut [u8],
    ) -> Result<usize, &'static str> {
        self.get_items_into(chunk, start, nitems, dest)
    }
}

impl From<DParams> for DContext {
    fn from(dparams: DParams) -> Self {
        Self::new(dparams)
    }
}

/// C-name alias for creating a decompression context.
pub fn blosc2_create_dctx(dparams: DParams) -> Result<DContext, &'static str> {
    let ctx = DContext::new(dparams);
    Ok(ctx)
}

/// C-style status adapter for [`blosc2_create_dctx`].
pub fn blosc2_create_dctx_c(dparams: DParams) -> (i32, Option<DContext>) {
    match blosc2_create_dctx(dparams) {
        Ok(ctx) => (BLOSC2_ERROR_SUCCESS, Some(ctx)),
        Err(err) => (blosc2_error_code(err), None),
    }
}

/// Rust contexts are owned values; this no-op consumes the context for
/// C-Blosc2 source-name parity with `blosc2_free_ctx`.
pub fn blosc2_free_ctx<T>(_ctx: T) {}

/// Nullable status-shaped context free adapter for C API parity.
pub fn blosc2_free_ctx_c<T>(_ctx: Option<T>) -> i32 {
    BLOSC2_ERROR_SUCCESS
}

/// C-name adapter for setting a one-shot decompression block maskout.
pub fn blosc2_set_maskout(ctx: &DContext, maskout: &[bool], nblocks: i32) -> i32 {
    let nblocks = match checked_c_buffer_len(nblocks, maskout.len()) {
        Ok(nblocks) => nblocks,
        Err(code) => return code,
    };
    match ctx.set_maskout(&maskout[..nblocks]) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(err) => blosc2_error_code(err),
    }
}

/// C-style context decompression adapter: returns bytes written or a negative
/// `BLOSC2_ERROR_*` code on failure.
pub fn blosc2_decompress_ctx(
    ctx: &DContext,
    src: &[u8],
    srcsize: i32,
    dest: &mut [u8],
    destsize: i32,
) -> i32 {
    let dparams = ctx.one_shot_dparams();
    let chunk = match checked_c_declared_chunk(src, srcsize) {
        Ok(chunk) => chunk,
        Err(code) => return code,
    };
    if destsize < 0 {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    let destsize = destsize as usize;
    if destsize > dest.len() {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    match decompress_into_with_dparams(chunk, &mut dest[..destsize], &dparams) {
        Ok(written) => result_len_to_c(Ok(written)),
        Err(err) => blosc2_error_code(err),
    }
}

/// C-style context VL-block decompression adapter.
pub fn blosc2_vldecompress_ctx(
    ctx: &DContext,
    src: &[u8],
    srcsize: i32,
) -> (i32, Option<Vec<Vec<u8>>>) {
    let chunk = match checked_c_declared_chunk(src, srcsize) {
        Ok(chunk) => chunk,
        Err(code) => return (code, None),
    };
    match ctx.decompress_vl_blocks(chunk) {
        Ok(blocks) => (
            i32::try_from(blocks.len()).unwrap_or(BLOSC2_ERROR_INVALID_PARAM),
            Some(blocks),
        ),
        Err(err) => (blosc2_error_code(err), None),
    }
}

/// C-style VL-block decompression adapter with caller-owned output vectors.
pub fn blosc2_vldecompress_ctx_c(
    ctx: &DContext,
    src: &[u8],
    srcsize: i32,
    blocks: &mut [Vec<u8>],
    block_sizes: &mut [i32],
    nblocks: i32,
) -> i32 {
    if nblocks <= 0 {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let nblocks = match checked_c_buffer_len(nblocks, blocks.len()) {
        Ok(nblocks) => nblocks,
        Err(code) => return code,
    };
    if block_sizes.len() < nblocks {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let chunk = match checked_c_declared_chunk(src, srcsize) {
        Ok(chunk) => chunk,
        Err(code) => return code,
    };
    let header = match ChunkHeader::read(chunk) {
        Ok(header) => normalize_regular_header_blocksize(header),
        Err(err) => return cbuffer_header_error_code(err),
    };
    if let Err(err) = validate_header(&header, chunk.len()) {
        return blosc2_error_code(err);
    }
    if !header.vl_blocks() {
        return blosc2_error_code("Chunk does not use VL-blocks");
    }
    let max_bsize = match validate_vl_layout(chunk, &header) {
        Ok(max_bsize) => max_bsize,
        Err(err) => return blosc2_error_code(err),
    };
    let count = header.blocksize as usize;
    if count > nblocks {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let mut dparams = ctx.dparams();
    set_chunk_dparams_typesize(&mut dparams, &header);
    let maskout = match validated_block_maskout(&dparams, count) {
        Ok(maskout) => maskout,
        Err(err) => return blosc2_error_code(err),
    };
    let dict = match embedded_codec_dictionary(chunk, &header) {
        Ok(dict) => dict.map(codecs::CodecDict::new),
        Err(err) => return blosc2_error_code(err),
    };
    for idx in 0..count {
        let block_size = match vl_block_nbytes(chunk, &header, idx) {
            Ok(size) => size,
            Err(err) => return blosc2_error_code(err),
        };
        block_sizes[idx] = i32::try_from(block_size).unwrap_or(BLOSC2_ERROR_2GB_LIMIT);
        if block_sizes[idx] < 0 {
            return block_sizes[idx];
        }
        blocks[idx].clear();
        blocks[idx].resize(block_size, 0);
        if block_is_masked(maskout, idx) {
            // C leaves malloc-backed masked block contents indeterminate.
            // Vec cannot safely expose uninitialized bytes, so this adapter
            // claims only size parity and returns deterministic zeroes.
            continue;
        }
        match decompress_validated_vl_block(chunk, &header, max_bsize, idx, dict, &dparams) {
            Ok(block) => {
                blocks[idx] = block;
            }
            Err(err) => return blosc2_error_code(err),
        }
    }
    count as i32
}

/// C-name context VL-block single-block decompression adapter.
///
/// C-Blosc2 allocates storage for the decompressed block and returns it to the
/// caller via an out pointer. The Rust C-name adapter mirrors that ownership
/// shape with `Option<Vec<u8>>`; the status is the block size on success.
pub fn blosc2_vldecompress_block_ctx(
    ctx: &DContext,
    src: &[u8],
    srcsize: i32,
    nblock: usize,
) -> (i32, Option<Vec<u8>>) {
    let chunk = match checked_c_declared_chunk(src, srcsize) {
        Ok(chunk) => chunk,
        Err(code) => return (code, None),
    };
    let bsize = match vl_block_uncompressed_size(chunk, nblock) {
        Ok(size) => size,
        Err(err) => return (blosc2_error_code(err), None),
    };
    let dparams = ctx.dparams();
    let header = match ChunkHeader::read(chunk) {
        Ok(header) => normalize_regular_header_blocksize(header),
        Err(err) => return (cbuffer_header_error_code(err), None),
    };
    let maskout = match validated_block_maskout(&dparams, header.blocksize as usize) {
        Ok(maskout) => maskout,
        Err(err) => return (blosc2_error_code(err), None),
    };
    if block_is_masked(maskout, nblock) {
        return (usize_to_c_return(bsize), Some(vec![0; bsize]));
    }
    match decompress_vl_block_with_dparams(chunk, nblock, &dparams) {
        Ok(block) => (usize_to_c_return(block.len()), Some(block)),
        Err(err) => (blosc2_error_code(err), None),
    }
}

/// Caller-buffer VL-block single-block decompression adapter.
pub fn blosc2_vldecompress_block_ctx_into(
    ctx: &DContext,
    src: &[u8],
    srcsize: i32,
    nblock: usize,
    dest: &mut [u8],
) -> i32 {
    let chunk = match checked_c_declared_chunk(src, srcsize) {
        Ok(chunk) => chunk,
        Err(code) => return code,
    };
    let bsize = match vl_block_uncompressed_size(chunk, nblock) {
        Ok(size) => size,
        Err(err) => return blosc2_error_code(err),
    };
    let dparams = ctx.dparams();
    let header = match ChunkHeader::read(chunk) {
        Ok(header) => normalize_regular_header_blocksize(header),
        Err(err) => return cbuffer_header_error_code(err),
    };
    let maskout = match validated_block_maskout(&dparams, header.blocksize as usize) {
        Ok(maskout) => maskout,
        Err(err) => return blosc2_error_code(err),
    };
    if dest.len() < bsize {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    if block_is_masked(maskout, nblock) {
        return usize_to_c_return(bsize);
    }
    match decompress_vl_block_with_dparams(chunk, nblock, &dparams) {
        Ok(block) => {
            dest[..block.len()].copy_from_slice(&block);
            usize_to_c_return(block.len())
        }
        Err(err) => blosc2_error_code(err),
    }
}

/// C-style signed VL-block single-block decompression adapter.
pub fn blosc2_vldecompress_block_ctx_c(
    ctx: &DContext,
    src: &[u8],
    srcsize: i32,
    nblock: i32,
    dest: &mut [u8],
    destsize: i32,
) -> i32 {
    if nblock < 0 {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let destsize = match checked_c_buffer_len(destsize, dest.len()) {
        Ok(size) => size,
        Err(code) => return code,
    };
    blosc2_vldecompress_block_ctx_into(ctx, src, srcsize, nblock as usize, &mut dest[..destsize])
}

/// C-style adapter for [`vl_block_size`]: a status, and the size on success.
pub fn blosc2_vlblock_get_nbytes_ctx(
    _ctx: &DContext,
    src: &[u8],
    srcsize: i32,
    nblock: i32,
) -> (i32, i32) {
    let Ok(srcsize) = checked_c_buffer_len(srcsize, src.len()) else {
        return (BLOSC2_ERROR_INVALID_PARAM, 0);
    };
    let src = &src[..srcsize];
    // Damaged headers have the same codes as elsewhere.
    if let Err(err) = ChunkHeader::read(src) {
        return (cbuffer_header_error_code(err), 0);
    }
    let Ok(nblock) = usize::try_from(nblock) else {
        return (BLOSC2_ERROR_INVALID_PARAM, 0);
    };
    match vl_block_size(src, nblock) {
        Ok(size) => (BLOSC2_ERROR_SUCCESS, usize_to_c_return(size)),
        Err(err) => (blosc2_error_code(err), 0),
    }
}

/// C-style adapter for [`DContext::decompress_vl_block_into`]: the size of the block, or a
/// negative `BLOSC2_ERROR_*` code.
pub fn blosc2_vldecompress_block_into_ctx(
    ctx: &DContext,
    src: &[u8],
    srcsize: i32,
    nblock: i32,
    dest: &mut [u8],
    destsize: i32,
) -> i32 {
    let destsize = match checked_c_buffer_len(destsize, dest.len()) {
        Ok(size) => size,
        Err(code) => return code,
    };
    let (code, _) = blosc2_vlblock_get_nbytes_ctx(ctx, src, srcsize, nblock);
    if code < 0 {
        return code;
    }
    result_len_to_c(ctx.decompress_vl_block_into(
        &src[..srcsize as usize],
        nblock as usize,
        &mut dest[..destsize],
    ))
}

/// C-style compression-context parameter getter.
pub fn blosc2_ctx_get_cparams(ctx: &CContext) -> (i32, CParams) {
    // Like in C, a context made from these does not inherit the promise about the prefilter.
    let cparams = CParams {
        prefilter_full_write: false,
        ..ctx.cparams()
    };
    (BLOSC2_ERROR_SUCCESS, cparams)
}

/// C-style decompression-context parameter getter.
pub fn blosc2_ctx_get_dparams(ctx: &DContext) -> (i32, DParams) {
    (BLOSC2_ERROR_SUCCESS, ctx.dparams())
}

/// The format of a chunk, which decides what it can contain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChunkFormat {
    Blosc2,
    /// What C-Blosc 1.x reads: a header of 16 bytes, no runs of one byte value, and flags for
    /// one shuffle as the only filter.
    Blosc1,
}

/// C-Blosc 1.x takes blocks with fewer items as not split.
const BLOSC1_MIN_SPLIT_ELEMENTS: i32 = 128;

impl ChunkFormat {
    fn header_len(self) -> usize {
        match self {
            Self::Blosc2 => BLOSC_EXTENDED_HEADER_LENGTH,
            Self::Blosc1 => BLOSC_MIN_HEADER_LENGTH,
        }
    }

    fn version(self) -> u8 {
        match self {
            Self::Blosc2 => BLOSC2_VERSION_FORMAT_STABLE,
            Self::Blosc1 => BLOSC1_VERSION_FORMAT,
        }
    }

    /// The flags of every chunk. In Blosc1 chunks both bits have their own meaning.
    fn base_flags(self) -> u8 {
        match self {
            Self::Blosc2 => BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
            Self::Blosc1 => 0,
        }
    }

    /// Write `header`, of which a Blosc1 chunk has only the first half.
    fn write_header(self, header: &ChunkHeader, dest: &mut [u8]) -> Result<(), &'static str> {
        let mut bytes = [0; BLOSC_EXTENDED_HEADER_LENGTH];
        header.try_write(&mut bytes)?;
        let len = self.header_len();
        dest.get_mut(..len)
            .ok_or("Destination too small")?
            .copy_from_slice(&bytes[..len]);
        Ok(())
    }

    /// Refuse what the format cannot express.
    fn check(self, cparams: &CParams) -> Result<(), &'static str> {
        if self == Self::Blosc2 {
            return Ok(());
        }
        if !matches!(
            cparams.compcode,
            BLOSC_BLOSCLZ | BLOSC_LZ4 | BLOSC_LZ4HC | BLOSC_ZLIB | BLOSC_ZSTD
        ) {
            return Err("Codec cannot be used in Blosc1 chunks");
        }
        let mut nfilters = 0;
        for (&filter, &meta) in cparams.filters.iter().zip(&cparams.filters_meta) {
            if filter == BLOSC_NOFILTER {
                continue;
            }
            nfilters += 1;
            // The metadata of a shuffle is an item size other than the typesize.
            if !matches!(filter, BLOSC_SHUFFLE | BLOSC_BITSHUFFLE) || meta != 0 || nfilters > 1 {
                return Err("Filter cannot be used in Blosc1 chunks");
            }
        }
        if cparams.use_dict {
            return Err("Dictionaries cannot be used in Blosc1 chunks");
        }
        Ok(())
    }
}

/// Check if codec is "high compression ratio" — needs larger blocks.
fn is_hcr(compcode: u8) -> bool {
    matches!(compcode, BLOSC_LZ4HC | BLOSC_ZLIB | BLOSC_ZSTD)
}

/// Determine if blocks should be split into typesize streams.
fn should_split(
    compcode: u8,
    clevel: u8,
    splitmode: i32,
    typesize: i32,
    blocksize: i32,
    filter_flags: u8,
    format: ChunkFormat,
) -> bool {
    // MAX_STREAMS in c-blosc2/blosc/stune.h:24
    let max_streams = 16;
    // C-Blosc 1.x does not split other blocks than these, whatever the header says.
    if format == ChunkFormat::Blosc1
        && (typesize > max_streams || blocksize / typesize < BLOSC1_MIN_SPLIT_ELEMENTS)
    {
        return false;
    }
    match splitmode {
        BLOSC_ALWAYS_SPLIT => return true,
        BLOSC_NEVER_SPLIT => return false,
        _ => {}
    }

    let min_buffersize = BLOSC_MIN_BUFFERSIZE as i32;

    (compcode == BLOSC_BLOSCLZ || compcode == BLOSC_LZ4 || (compcode == BLOSC_ZSTD && clevel <= 5))
        && (filter_flags & BLOSC_DOSHUFFLE != 0)
        && typesize <= max_streams
        && (blocksize / typesize) >= min_buffersize
}

/// Blocksize for a new chunk of `nbytes` bytes. Fails if an explicit blocksize leads to
/// blocks that no decoder accepts (C only notices that when decompressing).
pub(crate) fn checked_blocksize(cparams: &CParams, nbytes: i32) -> Result<i32, &'static str> {
    checked_blocksize_for(cparams, nbytes, ChunkFormat::Blosc2)
}

fn checked_blocksize_for(
    cparams: &CParams,
    nbytes: i32,
    format: ChunkFormat,
) -> Result<i32, &'static str> {
    let blocksize = compute_blocksize_for(cparams, nbytes, format);
    if blocksize > BLOSC2_MAXBLOCKSIZE as i32 {
        return Err("Blocksize too large");
    }
    Ok(blocksize)
}

/// Compute the automatic blocksize (stune algorithm), or clip an explicit one to `nbytes`.
///
/// Automatic blocksizes are at most 4 MiB, far below `BLOSC2_MAXBLOCKSIZE`.
/// Like in C, items of more than 255 bytes count as single bytes here, as they do in the
/// chunk header: readers divide the chunk by the blocksize in the header.
pub(crate) fn compute_blocksize(cparams: &CParams, nbytes: i32) -> i32 {
    compute_blocksize_for(cparams, nbytes, ChunkFormat::Blosc2)
}

fn compute_blocksize_for(cparams: &CParams, nbytes: i32, format: ChunkFormat) -> i32 {
    let clevel = cparams.clevel as i32;
    let typesize = normalized_typesize(cparams.typesize);

    if nbytes < typesize {
        return 1;
    }

    if cparams.blocksize > 0 {
        let mut bs = cparams.blocksize;
        if bs > nbytes {
            bs = nbytes;
        }
        if bs > typesize {
            bs = bs / typesize * typesize;
        }
        return bs;
    }

    let filter_flags = compute_filter_flags(&cparams.filters);
    let do_split = should_split(
        cparams.compcode,
        cparams.clevel,
        cparams.splitmode,
        typesize,
        nbytes,
        filter_flags,
        format,
    );

    let mut blocksize = nbytes;

    let is_blizz = cparams.compcode == BLOSC_BLIZZ && clevel > 0;
    if is_blizz {
        blocksize = 128 * 1024;
    } else if nbytes >= L1_CACHE as i32 {
        blocksize = L1_CACHE as i32;

        if is_hcr(cparams.compcode) {
            blocksize *= 2;
        }

        match clevel {
            0 => blocksize /= 4,
            1 => blocksize /= 2,
            2 => {}
            3 => blocksize *= 2,
            4 | 5 => blocksize *= 4,
            6..=8 => blocksize *= 8,
            9 => {
                blocksize *= 8;
                if is_hcr(cparams.compcode) {
                    blocksize *= 2;
                }
            }
            _ => {}
        }
    }

    if clevel > 0 && do_split {
        blocksize = match clevel {
            1..=3 => 32 * 1024,
            4..=6 => 64 * 1024,
            7 => 128 * 1024,
            8 => 256 * 1024,
            _ => 512 * 1024,
        };
        blocksize = blocksize.saturating_mul(typesize);
        if blocksize > 4 * 1024 * 1024 {
            blocksize = 4 * 1024 * 1024;
        }
        if blocksize < 32 * 1024 {
            blocksize = 32 * 1024;
        }
    }

    // Threads take whole blocks, so the fast codecs get smaller ones if several threads can
    // share the work. The number of blocks to aim for is the largest power of two up to
    // nthreads. Blizz does this with one thread too, which limits its blocks to `nbytes`.
    let threads = i32::from(cparams.nthreads.max(1));
    let is_fast = matches!(cparams.compcode, BLOSC_BLOSCLZ | BLOSC_LZ4) && clevel > 0;
    if is_blizz || (is_fast && threads > 1) {
        let target_blocks = 1 << threads.ilog2();
        let min_limit = if is_blizz {
            32 * 1024
        } else if do_split {
            // Split blocks need more room to keep useful history in each byte plane.
            128 * 1024
        } else {
            64 * 1024
        };
        blocksize = blocksize.min((nbytes / target_blocks).max(min_limit));
    }

    if blocksize > nbytes {
        blocksize = nbytes;
    }
    if blocksize > typesize {
        blocksize = blocksize / typesize * typesize;
    }

    blocksize
}

/// Compute filter_flags from the filter array (for header compatibility).
fn compute_filter_flags(filters: &[u8; BLOSC2_MAX_FILTERS]) -> u8 {
    let mut flags = 0u8;
    for &f in filters.iter() {
        match f {
            BLOSC_SHUFFLE => flags |= BLOSC_DOSHUFFLE,
            BLOSC_BITSHUFFLE => flags |= BLOSC_DOBITSHUFFLE,
            BLOSC_DELTA => flags |= BLOSC_DODELTA,
            _ => {}
        }
    }
    flags
}

fn normalized_typesize(typesize: i32) -> i32 {
    if typesize as usize > BLOSC_MAX_TYPESIZE {
        1
    } else {
        typesize
    }
}

/// Cap the typesize to what a chunk header can hold.
pub(crate) fn normalized_cparams(cparams: &CParams) -> CParams {
    normalized_cparams_cow(cparams).into_owned()
}

/// [`normalized_cparams`], copied only if the typesize has to change.
fn normalized_cparams_cow(cparams: &CParams) -> Cow<'_, CParams> {
    let mut normalized = Cow::Borrowed(cparams);
    let typesize = normalized_typesize(cparams.typesize);
    if typesize != cparams.typesize {
        normalized.to_mut().typesize = typesize;
    }
    normalized
}

/// Validate caller-supplied compression parameters against the chunk size and codec/filter registry.
pub(crate) fn validate_cparams(cparams: &CParams, nbytes: usize) -> Result<(), &'static str> {
    if nbytes > BLOSC2_MAX_BUFFERSIZE as usize {
        return Err("Input too large");
    }
    if !(1..=BLOSC2_MAXTYPESIZE as i32).contains(&cparams.typesize) {
        return Err("Invalid typesize");
    }
    if cparams.clevel > 9 {
        return Err("Invalid compression level");
    }
    if cparams.blocksize < 0 {
        return Err("Invalid blocksize");
    }
    if cparams.nthreads < 1 {
        return Err("Invalid thread count");
    }
    if cparams.prefilter.is_some() {
        let effective_typesize = normalized_typesize(cparams.typesize);
        if cparams.prefilter_output_typesize != 0
            && cparams.prefilter_output_typesize != effective_typesize
        {
            return Err("Unsupported prefilter output typesize");
        }
    }
    if let Some(err) = unsupported_global_codec_error(cparams.compcode) {
        return Err(err);
    }
    if !supported_core_or_static_codec(cparams.compcode)
        && !codecs::is_registered_codec(cparams.compcode)
    {
        return Err("Unsupported codec");
    }
    check_blizz_cparams(cparams)?;
    if cparams.use_dict && !codecs::codec_supports_dict(cparams.compcode) {
        return Err("Dictionary compression is only supported for Zstd, LZ4, and LZ4HC");
    }
    for &filter in &cparams.filters {
        if let Some(err) = unsupported_global_filter_for_cparams(filter, cparams) {
            return Err(err);
        }
        if !is_structurally_known_filter(filter) {
            return Err("Unsupported filter");
        }
    }

    Ok(())
}

fn is_structurally_known_filter(filter: u8) -> bool {
    matches!(
        filter,
        BLOSC_NOFILTER | BLOSC_SHUFFLE | BLOSC_BITSHUFFLE | BLOSC_DELTA | BLOSC_TRUNC_PREC
    ) || filters::is_registered_filter(filter)
}

/// Validate that a chunk header is self-consistent and that the encoded sizes fit `chunk_len`.
fn validate_header(header: &ChunkHeader, chunk_len: usize) -> Result<(), &'static str> {
    let header_len = header.header_len();
    if chunk_len < header_len {
        return Err("Chunk too small for header");
    }
    if header.nbytes < 0 {
        return Err("Invalid negative nbytes");
    }
    if header.cbytes < 0 {
        return Err("Invalid negative cbytes");
    }
    if header.version > BLOSC2_VERSION_FORMAT && (header.blosc2_flags2 & !BLOSC2_VL_BLOCKS) != 0 {
        return Err("Unsupported chunk version");
    }

    let nbytes = header.nbytes as usize;
    let cbytes = header.cbytes as usize;
    if cbytes > chunk_len {
        return Err("Chunk truncated");
    }
    if cbytes < header_len {
        return Err("Invalid compressed size");
    }
    if nbytes > BLOSC2_MAX_BUFFERSIZE as usize {
        return Err("Invalid nbytes");
    }
    if header.vl_blocks() && header.special_type() != BLOSC2_NO_SPECIAL {
        return Err("VL-block chunks cannot use special values");
    }
    check_blizz_header(header)?;
    if header.special_type() == BLOSC2_NO_SPECIAL && !header.memcpyed() {
        if !matches!(
            header.compformat(),
            BLOSC_BLOSCLZ_FORMAT
                | BLOSC_LZ4_FORMAT
                | BLOSC_ZLIB_FORMAT
                | BLOSC_ZSTD_FORMAT
                | BLOSC_BLIZZ_FORMAT
                | BLOSC_UDCODEC_FORMAT
        ) {
            return Err("Unsupported codec format");
        }
        if header.compformat() == BLOSC_UDCODEC_FORMAT
            && header.udcompcode != BLOSC_CODEC_NDLZ
            && !codecs::is_registered_codec(header.udcompcode)
        {
            return Err(
                unsupported_global_codec_error(header.udcompcode).unwrap_or("Unsupported codec")
            );
        }
        if header.use_dict() && !codecs::codec_supports_dict(header.compcode()) {
            return Err("Dictionary chunks are only supported for Zstd, LZ4, and LZ4HC");
        }
        if header.blosc2_flags & (BLOSC2_INSTR_CODEC | BLOSC2_LAZY_CHUNK) != 0 {
            return Err("Unsupported chunk flags");
        }
        if header.vl_blocks() {
            if header.version < BLOSC2_VERSION_FORMAT_VL_BLOCKS {
                return Err("Invalid VL-block chunk version");
            }
            if header.blocksize <= 0 {
                return Err("Invalid VL-block count");
            }
        }
    }
    if header.typesize == 0 || header.typesize as usize > BLOSC_MAX_TYPESIZE {
        return Err("Invalid typesize");
    }
    if header.blocksize <= 0 || header.blocksize as usize > BLOSC2_MAXBLOCKSIZE {
        return Err("Invalid blocksize");
    }
    if header.memcpyed() {
        let min_memcpy_len = header_len
            .checked_add(nbytes)
            .ok_or("Invalid memcpyed chunk size")?;
        if cbytes != min_memcpy_len {
            return Err("Invalid memcpyed chunk size");
        }
    }
    if header.special_type() == BLOSC2_NO_SPECIAL
        && !header.memcpyed()
        && !core_builtin_codec(header.compcode())
        && header.compcode() != BLOSC_CODEC_NDLZ
        && !codecs::is_registered_codec(header.compcode())
    {
        return Err("Unsupported codec");
    }
    match header.special_type() {
        BLOSC2_SPECIAL_VALUE => {
            let value_size = cbytes
                .checked_sub(header_len)
                .ok_or("Invalid special value size")?;
            if value_size == 0
                || value_size > BLOSC2_MAXTYPESIZE
                || (nbytes != 0 && value_size > nbytes)
            {
                return Err("Invalid special value size");
            }
            if !nbytes.is_multiple_of(value_size) {
                return Err("Invalid special value nbytes");
            }
        }
        BLOSC2_SPECIAL_NAN => {
            if !nbytes.is_multiple_of(header.typesize as usize) {
                return Err("Invalid NaN special value size");
            }
        }
        BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_UNINIT => {
            if !header.use_dict() && cbytes < header_len {
                return Err("Invalid special chunk size");
            }
        }
        BLOSC2_NO_SPECIAL => {}
        _ => return Err("Unknown special value type"),
    }
    if nbytes == 0 {
        return Ok(());
    }
    if header.special_type() == BLOSC2_NO_SPECIAL && !header.memcpyed() {
        for &filter in &header.filters {
            if let Some(err) = unsupported_global_filter_error(filter) {
                return Err(err);
            }
            if !is_structurally_known_filter(filter) {
                return Err("Unsupported filter");
            }
        }
    }

    if header.vl_blocks() {
        let nblocks = header.blocksize as usize;
        let min_block_table_len = nblocks
            .checked_mul(4)
            .and_then(|len| header_len.checked_add(len))
            .ok_or("Invalid VL-block table size")?;
        if cbytes < min_block_table_len {
            return Err("Chunk too small for VL-block table");
        }
        if header.use_dict()
            && cbytes
                < min_block_table_len
                    .checked_add(4)
                    .ok_or("Invalid dictionary size")?
        {
            return Err("Chunk too small for dictionary size");
        }
        return Ok(());
    }

    let nblocks = nbytes.div_ceil(header.blocksize as usize);
    let min_block_table_len = nblocks
        .checked_mul(4)
        .and_then(|len| header_len.checked_add(len))
        .ok_or("Invalid block table size")?;
    if !header.memcpyed()
        && header.special_type() == BLOSC2_NO_SPECIAL
        && cbytes < min_block_table_len
    {
        return Err("Chunk too small for block table");
    }
    if header.use_dict()
        && header.special_type() == BLOSC2_NO_SPECIAL
        && !header.memcpyed()
        && cbytes
            < min_block_table_len
                .checked_add(4)
                .ok_or("Invalid dictionary size")?
    {
        return Err("Chunk too small for dictionary size");
    }

    Ok(())
}

fn validate_minimal_header(header: &ChunkHeader) -> Result<(), &'static str> {
    if header.typesize == 0 {
        return Err("Invalid typesize");
    }
    if header.nbytes < 0 {
        return Err("Invalid nbytes");
    }
    if header.blocksize <= 0 || header.blocksize as usize > BLOSC2_MAXBLOCKSIZE {
        return Err("Invalid blocksize");
    }
    if header.cbytes < BLOSC_MIN_HEADER_LENGTH as i32 {
        return Err("Invalid cbytes");
    }
    Ok(())
}

fn cbuffer_header_error_code(err: &str) -> i32 {
    match err {
        "Buffer too small for header" => BLOSC2_ERROR_READ_BUFFER,
        "Invalid cbytes" | "Invalid blocksize" | "Invalid typesize" => BLOSC2_ERROR_INVALID_HEADER,
        _ => blosc2_error_code(err),
    }
}

fn read_cbuffer_query_header(chunk: &[u8]) -> Result<ChunkHeader, &'static str> {
    if chunk.len() < BLOSC_MIN_HEADER_LENGTH {
        return Err("Buffer too small for header");
    }

    let header = ChunkHeader {
        version: chunk[BLOSC2_CHUNK_VERSION],
        versionlz: chunk[BLOSC2_CHUNK_VERSIONLZ],
        flags: chunk[BLOSC2_CHUNK_FLAGS],
        typesize: chunk[BLOSC2_CHUNK_TYPESIZE],
        nbytes: i32::from_le_bytes(
            chunk[BLOSC2_CHUNK_NBYTES..BLOSC2_CHUNK_NBYTES + 4]
                .try_into()
                .unwrap(),
        ),
        blocksize: i32::from_le_bytes(
            chunk[BLOSC2_CHUNK_BLOCKSIZE..BLOSC2_CHUNK_BLOCKSIZE + 4]
                .try_into()
                .unwrap(),
        ),
        cbytes: i32::from_le_bytes(
            chunk[BLOSC2_CHUNK_CBYTES..BLOSC2_CHUNK_CBYTES + 4]
                .try_into()
                .unwrap(),
        ),
        ..Default::default()
    };

    if header.cbytes < BLOSC_MIN_HEADER_LENGTH as i32 {
        return Err("Invalid cbytes");
    }
    if header.blocksize <= 0 || header.blocksize as usize > BLOSC2_MAXBLOCKSIZE {
        return Err("Invalid blocksize");
    }
    if header.typesize == 0 {
        return Err("Invalid typesize");
    }

    Ok(header)
}

/// Facts established by the layout validation, so that decoding many blocks does
/// not have to scan the block-offset table again for each of them.
struct ChunkLayout {
    /// End of each block's compressed payload; empty for chunks without a regular block table.
    block_limits: Vec<usize>,
    /// Largest uncompressed VL-block size; 0 for chunks without VL-blocks.
    max_vl_block_nbytes: usize,
}

/// Validate the block-offset table of any chunk before decoding it.
fn validate_chunk_layout(chunk: &[u8], header: &ChunkHeader) -> Result<ChunkLayout, &'static str> {
    if header.vl_blocks() {
        Ok(ChunkLayout {
            block_limits: Vec::new(),
            max_vl_block_nbytes: validate_vl_layout(chunk, header)?,
        })
    } else {
        Ok(ChunkLayout {
            block_limits: validate_block_layout(chunk, header)?,
            max_vl_block_nbytes: 0,
        })
    }
}

/// Validate the VL-block offset table and stored uncompressed sizes before decoding.
///
/// Returns the largest uncompressed block size.
fn validate_vl_layout(chunk: &[u8], header: &ChunkHeader) -> Result<usize, &'static str> {
    if !header.vl_blocks() {
        return Ok(0);
    }

    let nblocks = header.blocksize as usize;
    let header_len = header.header_len();
    let chunk_limit = header.cbytes as usize;
    let table_end = header_len
        .checked_add(
            nblocks
                .checked_mul(4)
                .ok_or("Invalid VL-block table size")?,
        )
        .ok_or("Invalid VL-block table size")?;
    if table_end > chunk_limit {
        return Err("Chunk too small for VL-block table");
    }

    let dict = embedded_codec_dictionary(chunk, header)?;
    let min_block_start = table_end
        .checked_add(dict.map_or(0, |dict| 4 + dict.len()))
        .ok_or("Invalid dictionary size")?;
    let read_start = |idx: usize| -> Result<usize, &'static str> {
        let bstart_pos = header_len + idx * 4;
        let start = i32::from_le_bytes(chunk[bstart_pos..bstart_pos + 4].try_into().unwrap());
        let start = usize::try_from(start).map_err(|_| "Invalid negative block offset")?;
        if start < min_block_start || start > chunk_limit {
            return Err("Invalid VL-block offset");
        }
        Ok(start)
    };
    let mut total_nbytes = 0usize;
    let mut max_nbytes = 0usize;
    let mut next = read_start(0)?;

    for idx in 0..nblocks {
        let src_pos = next;
        // Offsets are strictly increasing, so the next one ends this block.
        next = if idx + 1 < nblocks {
            read_start(idx + 1)?
        } else {
            chunk_limit
        };
        if idx + 1 < nblocks && next <= src_pos {
            return Err("Invalid VL-block offset");
        }
        let size_end = src_pos
            .checked_add(4)
            .ok_or("Invalid VL-block size offset")?;
        if size_end > next {
            return Err("Chunk truncated reading VL-block size");
        }
        let bsize = i32::from_le_bytes(chunk[src_pos..size_end].try_into().unwrap());
        if bsize <= 0 {
            return Err("Invalid VL-block size");
        }
        max_nbytes = max_nbytes.max(bsize as usize);
        total_nbytes = total_nbytes
            .checked_add(bsize as usize)
            .ok_or("Invalid VL-block sizes")?;
    }

    if total_nbytes != header.nbytes as usize {
        return Err("VL-block sizes do not add up to chunk nbytes");
    }
    Ok(max_nbytes)
}

/// Validate the regular Blosc block offset table before block decode.
///
/// Returns the end of each block's payload, i.e. what [`compressed_block_limit`]
/// computes for a single block. Empty for chunks without a regular block table.
fn validate_block_layout(chunk: &[u8], header: &ChunkHeader) -> Result<Vec<usize>, &'static str> {
    if header.vl_blocks() || header.memcpyed() || header.special_type() != BLOSC2_NO_SPECIAL {
        return Ok(Vec::new());
    }

    let nblocks = header.nblocks();
    let header_len = header.header_len();
    let chunk_limit = header.cbytes as usize;
    let table_end = header_len
        .checked_add(nblocks.checked_mul(4).ok_or("Invalid block table size")?)
        .ok_or("Invalid block table size")?;
    if table_end > chunk_limit {
        return Err("Chunk too small for block table");
    }

    let dict = embedded_codec_dictionary(chunk, header)?;
    let min_block_start = table_end
        .checked_add(dict.map_or(0, |dict| 4 + dict.len()))
        .ok_or("Invalid dictionary size")?;
    let mut starts = Vec::with_capacity(nblocks + 1);
    for idx in 0..nblocks {
        let bstart_pos = header_len + idx * 4;
        let src_pos_i32 = i32::from_le_bytes(chunk[bstart_pos..bstart_pos + 4].try_into().unwrap());
        if src_pos_i32 < 0 {
            return Err("Invalid negative block offset");
        }
        let src_pos = src_pos_i32 as usize;
        if src_pos < min_block_start || src_pos > chunk_limit {
            return Err("Invalid block offset");
        }
        starts.push(src_pos);
    }
    if starts.windows(2).all(|pair| pair[0] < pair[1]) {
        // The usual case: blocks are stored in order, so each one ends where the next starts.
        starts.push(chunk_limit);
        starts.remove(0);
        return Ok(starts);
    }
    // Multithreaded C compression may store the blocks in any order.
    let mut sorted = starts.clone();
    sorted.sort_unstable();
    if sorted.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err("Duplicate block offset");
    }
    for start in &mut starts {
        let next = sorted.partition_point(|pos| *pos <= *start);
        *start = sorted.get(next).copied().unwrap_or(chunk_limit);
    }
    Ok(starts)
}

/// Number of independent sub-streams a block is split into for compression (`typesize` when splitting, otherwise `1`).
fn stream_count(dont_split: bool, is_leftover: bool, typesize: usize, bsize: usize) -> usize {
    if !dont_split
        && !is_leftover
        && typesize > 1
        && bsize >= typesize
        && bsize.is_multiple_of(typesize)
    {
        typesize
    } else {
        1
    }
}

/// [`stream_count`] of a block that was read. Streams that do not cover the block are an error.
fn decoded_stream_count(
    dont_split: bool,
    is_leftover: bool,
    typesize: usize,
    bsize: usize,
) -> Result<usize, &'static str> {
    if !dont_split && !is_leftover && !bsize.is_multiple_of(typesize.max(1)) {
        return Err("Split streams do not cover the block");
    }
    Ok(stream_count(dont_split, is_leftover, typesize, bsize))
}

/// Grow `buf` to at least `len` bytes, zero-filling new positions.
fn ensure_len(buf: &mut Vec<u8>, len: usize) {
    if len > buf.len() {
        buf.resize(len, 0);
    }
}

fn check_output_budget(len: usize, output_limit: Option<usize>) -> Result<(), &'static str> {
    if output_limit.is_some_and(|limit| len > limit) {
        Err("Destination too small")
    } else {
        Ok(())
    }
}

fn ensure_len_with_budget(
    buf: &mut Vec<u8>,
    len: usize,
    output_limit: Option<usize>,
) -> Result<(), &'static str> {
    check_output_budget(len, output_limit)?;
    ensure_len(buf, len);
    Ok(())
}

/// Size in bytes of a fully memcpy-fallback-stored block: the block payload plus a per-stream 4-byte length prefix.
fn stored_block_len(dont_split: bool, is_leftover: bool, typesize: usize, bsize: usize) -> usize {
    let nstreams = stream_count(dont_split, is_leftover, typesize, bsize);
    bsize + nstreams * 4
}

/// Compute the upper byte bound for the compressed-block payload starting at `src_pos`
/// by finding the next non-overlapping block start in the block-offset table.
///
/// This scans the whole table; use the limits from [`validate_block_layout`] for many blocks.
fn compressed_block_limit(
    chunk: &[u8],
    header: &ChunkHeader,
    src_pos: usize,
    nblocks: usize,
) -> Result<usize, &'static str> {
    let header_len = header.header_len();
    let chunk_limit = header.cbytes as usize;
    let mut block_limit = chunk_limit;
    for idx in 0..nblocks {
        let bstart_pos = header_len + idx * 4;
        let bstart_end = bstart_pos
            .checked_add(4)
            .ok_or("Invalid block table offset")?;
        if bstart_end > chunk_limit {
            return Err("Chunk too small for bstarts");
        }
        let pos_i32 = i32::from_le_bytes(chunk[bstart_pos..bstart_end].try_into().unwrap());
        if pos_i32 < 0 {
            continue;
        }
        let pos = pos_i32 as usize;
        if pos > chunk_limit {
            return Err("Invalid block offset");
        }
        if pos > src_pos && pos < block_limit {
            block_limit = pos;
        }
    }
    Ok(block_limit)
}

fn filter_is_noop(filter: u8, filter_meta: u8, typesize: usize) -> bool {
    if filter == BLOSC_NOFILTER {
        return true;
    }
    if filter != BLOSC_SHUFFLE {
        return false;
    }
    let shuffle_typesize = if filter_meta == 0 {
        typesize
    } else {
        filter_meta as usize
    };
    shuffle_typesize <= 1
}

fn filters_effectively_noop(
    filters: &[u8; BLOSC2_MAX_FILTERS],
    filters_meta: &[u8; BLOSC2_MAX_FILTERS],
    typesize: usize,
) -> bool {
    filters
        .iter()
        .zip(filters_meta.iter())
        .all(|(&filter, &meta)| filter_is_noop(filter, meta, typesize))
}

fn filters_all_nofilter(filters: &[u8; BLOSC2_MAX_FILTERS]) -> bool {
    filters.iter().all(|&filter| filter == BLOSC_NOFILTER)
}

/// What [`compress_chunk_impl`] decided to store. Raw chunks are only made after its
/// buffers are freed, and then directly where the caller wants them.
enum CompressedChunk {
    Chunk(Vec<u8>),
    /// The first bytes of the destination have the chunk, which is this long.
    Written(usize),
    Raw {
        flags: u8,
        blocksize: usize,
        format: ChunkFormat,
    },
}

impl CompressedChunk {
    /// `src` and `cparams` must be those that were compressed.
    fn into_vec(self, src: &[u8], cparams: &CParams) -> Result<Vec<u8>, &'static str> {
        match self {
            Self::Chunk(chunk) => Ok(chunk),
            Self::Written(_) => unreachable!("no destination was given"),
            Self::Raw {
                flags,
                blocksize,
                format,
            } => {
                let cparams = normalized_cparams_cow(cparams);
                prefiltered_memcpy_chunk_with_flags(src, &cparams, blocksize, flags, format)
            }
        }
    }

    /// Like [`Self::into_vec`], but store the chunk in `dest`, which has to be the one that
    /// [`compress_chunk_impl`] got. Returns the size of the chunk.
    fn write_into(
        self,
        src: &[u8],
        cparams: &CParams,
        dest: &mut [u8],
    ) -> Result<usize, &'static str> {
        if let (
            &Self::Raw {
                flags,
                blocksize,
                format,
            },
            None,
        ) = (&self, cparams.prefilter)
        {
            let (header, payload) = dest
                .split_at_mut_checked(format.header_len())
                .ok_or("Destination too small")?;
            let payload = payload
                .get_mut(..src.len())
                .ok_or("Destination too small")?;
            let cparams = normalized_cparams_cow(cparams);
            write_memcpy_header(header, src.len(), &cparams, blocksize, flags, format);
            copy_with_threads(src, payload, cparams.nthreads);
            return Ok(format.header_len() + src.len());
        }
        if let Self::Written(len) = self {
            return Ok(len);
        }
        let chunk = self.into_vec(src, cparams)?;
        dest.get_mut(..chunk.len())
            .ok_or("Destination too small")?
            .copy_from_slice(&chunk);
        Ok(chunk.len())
    }
}

/// Copy `src` to `dest`, which has the same length, with up to `nthreads` threads.
fn copy_with_threads(src: &[u8], dest: &mut [u8], nthreads: i16) {
    let parts = if src.len() < PARALLEL_COPY_MIN_BYTES {
        1
    } else {
        src.len() / PARALLEL_COPY_MIN_BYTES_PER_THREAD
    };
    let Some((pool, threads)) = thread_pool_for_jobs(nthreads, parts) else {
        return dest.copy_from_slice(src);
    };
    assert_eq!(src.len(), dest.len());
    let part_len = src.len().div_ceil(threads as usize);
    pool.in_place_scope(|scope| {
        for (src, dest) in src.chunks(part_len).zip(dest.chunks_mut(part_len)) {
            scope.spawn(move |_| dest.copy_from_slice(src));
        }
    });
}

/// Fall back to a memcpy chunk (header + raw payload) if the budget is sufficient.
fn maybe_memcpy_fallback_for_budget(
    src: &[u8],
    flags: u8,
    blocksize: usize,
    output_limit: Option<usize>,
    format: ChunkFormat,
) -> Option<CompressedChunk> {
    if output_limit.is_some_and(|limit| limit < format.header_len() + src.len()) {
        return None;
    }
    Some(CompressedChunk::Raw {
        flags: flags | BLOSC_MEMCPYED,
        blocksize,
        format,
    })
}

pub(crate) fn memcpy_chunk(src: &[u8], cparams: &CParams, blocksize: usize) -> Vec<u8> {
    memcpy_chunk_with_flags(
        src,
        cparams,
        blocksize,
        BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE | BLOSC_MEMCPYED,
        ChunkFormat::Blosc2,
    )
}

fn memcpy_chunk_with_flags(
    src: &[u8],
    cparams: &CParams,
    blocksize: usize,
    flags: u8,
    format: ChunkFormat,
) -> Vec<u8> {
    let mut memcpyed = Vec::with_capacity(format.header_len() + src.len());
    memcpyed.resize(format.header_len(), 0);
    write_memcpy_header(&mut memcpyed, src.len(), cparams, blocksize, flags, format);
    memcpyed.extend_from_slice(src);
    memcpyed
}

/// Write the header of a chunk that stores `nbytes` bytes raw.
fn write_memcpy_header(
    dest: &mut [u8],
    nbytes: usize,
    cparams: &CParams,
    blocksize: usize,
    flags: u8,
    format: ChunkFormat,
) {
    let header = ChunkHeader {
        version: format.version(),
        versionlz: codec_version_for_header(cparams.compcode),
        flags,
        typesize: cparams.typesize as u8,
        nbytes: nbytes as i32,
        blocksize: blocksize as i32,
        cbytes: (format.header_len() + nbytes) as i32,
        filters: cparams.filters,
        filters_meta: cparams.filters_meta,
        udcompcode: udcompcode_for_header(cparams.compcode),
        compcode_meta: cparams.compcode_meta,
        blosc2_flags: 0,
        ..Default::default()
    };
    format
        .write_header(&header, dest)
        .expect("memcpyed chunk header must fit");
}

fn special_chunk(
    special_type: u8,
    nbytes: usize,
    typesize: usize,
    repeated_value: Option<&[u8]>,
) -> Result<Vec<u8>, &'static str> {
    let cparams = CParams {
        typesize: i32::try_from(typesize).map_err(|_| "Invalid typesize")?,
        ..Default::default()
    };
    special_chunk_with_cparams_raw(special_type, nbytes, &cparams, repeated_value, false)
}

fn special_chunk_with_cparams(
    special_type: u8,
    nbytes: usize,
    cparams: &CParams,
    repeated_value: Option<&[u8]>,
) -> Result<Vec<u8>, &'static str> {
    special_chunk_with_cparams_raw(special_type, nbytes, cparams, repeated_value, true)
}

pub(crate) fn special_chunk_with_cparams_no_env(
    special_type: u8,
    nbytes: usize,
    cparams: &CParams,
    repeated_value: Option<&[u8]>,
) -> Result<Vec<u8>, &'static str> {
    special_chunk_with_cparams_raw(special_type, nbytes, cparams, repeated_value, false)
}

fn special_chunk_with_cparams_raw(
    special_type: u8,
    nbytes: usize,
    cparams: &CParams,
    repeated_value: Option<&[u8]>,
    apply_env: bool,
) -> Result<Vec<u8>, &'static str> {
    let raw_cparams = cparams.clone();
    if raw_cparams.typesize <= 0 {
        return Err("Invalid typesize");
    }
    let cparams = if apply_env {
        apply_context_env_to_cparams(cparams.clone())?
    } else {
        cparams.clone()
    };
    validate_special_cparams(&cparams, nbytes)?;
    if cparams.typesize <= 0 {
        return Err("Invalid typesize");
    }
    let repeat_value_size = if special_type == BLOSC2_SPECIAL_VALUE {
        raw_cparams.typesize as usize
    } else {
        0
    };
    let raw_item_size = if special_type == BLOSC2_SPECIAL_VALUE {
        repeat_value_size
    } else {
        raw_cparams.typesize as usize
    };
    if nbytes != 0 && !nbytes.is_multiple_of(raw_item_size) {
        return Err("Invalid special value nbytes");
    }
    let blocksize = checked_blocksize(&cparams, nbytes as i32)?;
    let cparams = normalized_cparams(&cparams);
    let typesize = cparams.typesize as usize;
    if !(1..=BLOSC_MAX_TYPESIZE).contains(&typesize) {
        return Err("Invalid typesize");
    }
    if special_type == BLOSC2_SPECIAL_VALUE {
        let value = repeated_value.ok_or("Missing special value")?;
        // C also makes a chunk of 0 bytes, but then refuses to read it.
        if value.len() != repeat_value_size || value.len() > nbytes {
            return Err("Invalid special value size");
        }
    }

    let mut cbytes = BLOSC_EXTENDED_HEADER_LENGTH;
    if let Some(value) = repeated_value {
        cbytes = cbytes
            .checked_add(value.len())
            .ok_or("Invalid special value size")?;
    }
    let mut chunk = vec![0u8; cbytes];
    let header = ChunkHeader {
        version: BLOSC2_VERSION_FORMAT_STABLE,
        versionlz: BLOSC_BLOSCLZ_VERSION_FORMAT,
        flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
        typesize: typesize as u8,
        nbytes: nbytes as i32,
        blocksize,
        cbytes: cbytes as i32,
        blosc2_flags: special_type << 4,
        ..Default::default()
    };
    header.try_write(&mut chunk)?;
    if let Some(value) = repeated_value {
        chunk[BLOSC_EXTENDED_HEADER_LENGTH..].copy_from_slice(value);
    }
    Ok(chunk)
}

fn validate_special_cparams(cparams: &CParams, nbytes: usize) -> Result<(), &'static str> {
    if nbytes > BLOSC2_MAX_BUFFERSIZE as usize {
        return Err("Input too large");
    }
    if !(1..=BLOSC2_MAXTYPESIZE as i32).contains(&cparams.typesize) {
        return Err("Invalid typesize");
    }
    if cparams.clevel > 9 {
        return Err("Invalid compression level");
    }
    if cparams.blocksize < 0 {
        return Err("Invalid blocksize");
    }
    if cparams.nthreads < 1 {
        return Err("Invalid thread count");
    }
    check_blizz_cparams(cparams)?;
    validate_cctx_create_filters(cparams)?;
    Ok(())
}

/// Build an extended-header chunk representing `nbytes` zero bytes.
pub fn blosc2_chunk_zeros(nbytes: usize, typesize: usize) -> Result<Vec<u8>, &'static str> {
    special_chunk(BLOSC2_SPECIAL_ZERO, nbytes, typesize, None)
}

/// Build a zero special chunk using C-Blosc2-style compression parameters.
pub fn blosc2_chunk_zeros_with_cparams(
    nbytes: usize,
    cparams: &CParams,
) -> Result<Vec<u8>, &'static str> {
    special_chunk_with_cparams(BLOSC2_SPECIAL_ZERO, nbytes, cparams, None)
}

/// C-style `blosc2_chunk_zeros` adapter.
pub fn blosc2_chunk_zeros_c(cparams: CParams, nbytes: i32, dest: &mut [u8], destsize: i32) -> i32 {
    special_chunk_c(BLOSC2_SPECIAL_ZERO, cparams, nbytes, dest, destsize, None)
}

/// Build an extended-header chunk representing floating-point NaNs.
pub fn blosc2_chunk_nans(nbytes: usize, typesize: usize) -> Result<Vec<u8>, &'static str> {
    special_chunk(BLOSC2_SPECIAL_NAN, nbytes, typesize, None)
}

/// Build a NaN special chunk using C-Blosc2-style compression parameters.
pub fn blosc2_chunk_nans_with_cparams(
    nbytes: usize,
    cparams: &CParams,
) -> Result<Vec<u8>, &'static str> {
    special_chunk_with_cparams(BLOSC2_SPECIAL_NAN, nbytes, cparams, None)
}

/// C-style `blosc2_chunk_nans` adapter.
pub fn blosc2_chunk_nans_c(cparams: CParams, nbytes: i32, dest: &mut [u8], destsize: i32) -> i32 {
    special_chunk_c(BLOSC2_SPECIAL_NAN, cparams, nbytes, dest, destsize, None)
}

/// Build an extended-header chunk representing `value` repeated to `nbytes`.
///
/// Returns an error for zero `nbytes`: such a chunk could not be read.
pub fn blosc2_chunk_repeatval(nbytes: usize, value: &[u8]) -> Result<Vec<u8>, &'static str> {
    special_chunk(BLOSC2_SPECIAL_VALUE, nbytes, value.len(), Some(value))
}

/// Build a repeat-value special chunk using C-Blosc2-style compression parameters.
pub fn blosc2_chunk_repeatval_with_cparams(
    nbytes: usize,
    value: &[u8],
    cparams: &CParams,
) -> Result<Vec<u8>, &'static str> {
    special_chunk_with_cparams(BLOSC2_SPECIAL_VALUE, nbytes, cparams, Some(value))
}

/// C-style `blosc2_chunk_repeatval` adapter.
pub fn blosc2_chunk_repeatval_c(
    cparams: CParams,
    nbytes: i32,
    dest: &mut [u8],
    destsize: i32,
    value: &[u8],
) -> i32 {
    special_chunk_c(
        BLOSC2_SPECIAL_VALUE,
        cparams,
        nbytes,
        dest,
        destsize,
        Some(value),
    )
}

/// Build an extended-header chunk representing uninitialized bytes.
///
/// Decompression returns zeroed bytes, matching this crate's deterministic
/// handling for Blosc2 uninitialized special chunks.
pub fn blosc2_chunk_uninit(nbytes: usize, typesize: usize) -> Result<Vec<u8>, &'static str> {
    special_chunk(BLOSC2_SPECIAL_UNINIT, nbytes, typesize, None)
}

/// Build an uninitialized special chunk using C-Blosc2-style compression parameters.
pub fn blosc2_chunk_uninit_with_cparams(
    nbytes: usize,
    cparams: &CParams,
) -> Result<Vec<u8>, &'static str> {
    special_chunk_with_cparams(BLOSC2_SPECIAL_UNINIT, nbytes, cparams, None)
}

/// C-style `blosc2_chunk_uninit` adapter.
pub fn blosc2_chunk_uninit_c(cparams: CParams, nbytes: i32, dest: &mut [u8], destsize: i32) -> i32 {
    special_chunk_c(BLOSC2_SPECIAL_UNINIT, cparams, nbytes, dest, destsize, None)
}

fn special_chunk_c(
    special_type: u8,
    cparams: CParams,
    nbytes: i32,
    dest: &mut [u8],
    destsize: i32,
    repeated_value: Option<&[u8]>,
) -> i32 {
    if nbytes < 0 {
        if cparams.typesize <= 0 {
            return BLOSC2_ERROR_DATA;
        }
        let raw_typesize = cparams.typesize as usize;
        let min_dest = BLOSC_EXTENDED_HEADER_LENGTH
            + if special_type == BLOSC2_SPECIAL_VALUE {
                raw_typesize
            } else {
                0
            };
        if destsize < i32::try_from(min_dest).unwrap_or(i32::MAX) {
            return BLOSC2_ERROR_DATA;
        }
        let destsize = destsize as usize;
        if destsize > dest.len() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        let raw_item_size = if special_type == BLOSC2_SPECIAL_VALUE {
            raw_typesize
        } else {
            cparams.typesize as usize
        };
        if special_type != BLOSC2_SPECIAL_ZERO
            && (raw_item_size == 0 || nbytes % raw_item_size as i32 != 0)
        {
            return BLOSC2_ERROR_DATA;
        }

        let repeated_prefix;
        let repeated_value = if special_type == BLOSC2_SPECIAL_VALUE {
            let value = match repeated_value {
                Some(value) => value,
                None => return BLOSC2_ERROR_DATA,
            };
            if value.len() < raw_typesize {
                return BLOSC2_ERROR_DATA;
            }
            repeated_prefix = &value[..raw_typesize];
            Some(repeated_prefix)
        } else {
            None
        };

        let cparams = match apply_context_env_to_cparams(cparams) {
            Ok(cparams) => cparams,
            Err(err) => return blosc2_error_code(err),
        };
        if validate_cctx_create_filters(&cparams).is_err() {
            return BLOSC2_ERROR_NULL_POINTER;
        }
        let typesize = normalized_typesize(cparams.typesize);
        if typesize <= 0 || typesize as usize > BLOSC_MAX_TYPESIZE {
            return BLOSC2_ERROR_DATA;
        }
        let cbytes = min_dest;
        let header = ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: BLOSC_BLOSCLZ_VERSION_FORMAT,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
            typesize: typesize as u8,
            nbytes,
            blocksize: 1,
            cbytes: cbytes as i32,
            blosc2_flags: special_type << 4,
            ..Default::default()
        };
        if let Err(err) = header.try_write(&mut dest[..cbytes]) {
            return blosc2_error_code(err);
        }
        if let Some(value) = repeated_value {
            dest[BLOSC_EXTENDED_HEADER_LENGTH..cbytes].copy_from_slice(value);
        }
        return cbytes as i32;
    }
    let min_dest = BLOSC_EXTENDED_HEADER_LENGTH
        + if special_type == BLOSC2_SPECIAL_VALUE {
            cparams.typesize.max(0) as usize
        } else {
            0
        };
    if destsize < i32::try_from(min_dest).unwrap_or(i32::MAX) {
        return BLOSC2_ERROR_DATA;
    }
    let destsize = destsize as usize;
    if destsize > dest.len() {
        return BLOSC2_ERROR_INVALID_PARAM;
    }

    let repeated_prefix;
    let repeated_value = if special_type == BLOSC2_SPECIAL_VALUE {
        let value = match repeated_value {
            Some(value) => value,
            None => return BLOSC2_ERROR_DATA,
        };
        let raw_typesize = cparams.typesize.max(0) as usize;
        if value.len() < raw_typesize {
            return BLOSC2_ERROR_DATA;
        }
        repeated_prefix = &value[..raw_typesize];
        Some(repeated_prefix)
    } else {
        repeated_value
    };

    let chunk =
        match special_chunk_with_cparams(special_type, nbytes as usize, &cparams, repeated_value) {
            Ok(chunk) => chunk,
            Err("Invalid special value nbytes" | "Invalid special value size") => {
                return BLOSC2_ERROR_DATA;
            }
            Err("Unsupported filter") => return BLOSC2_ERROR_NULL_POINTER,
            Err(err) => return blosc2_error_code(err),
        };
    if chunk.len() > destsize {
        return BLOSC2_ERROR_DATA;
    }
    dest[..chunk.len()].copy_from_slice(&chunk);
    usize_to_c_return(chunk.len())
}

/// Whether a chunk has so many tiny blocks that per-block bookkeeping outweighs its data.
fn has_many_tiny_blocks(blocksize: usize, nblocks: usize) -> bool {
    blocksize < TINY_BLOCKSIZE && nblocks > MANY_BLOCKS
}

fn prefiltered_memcpy_chunk_with_flags(
    src: &[u8],
    cparams: &CParams,
    blocksize: usize,
    flags: u8,
    format: ChunkFormat,
) -> Result<Vec<u8>, &'static str> {
    let Some(_) = cparams.prefilter else {
        return Ok(memcpy_chunk_with_flags(
            src, cparams, blocksize, flags, format,
        ));
    };

    let mut filtered = vec![0u8; src.len()];
    let nblocks = src.len().div_ceil(blocksize);
    let mut scratch = Vec::new();
    for block_idx in 0..nblocks {
        let block_start = block_idx * blocksize;
        let block_end = (block_start + blocksize).min(src.len());
        let block = &src[block_start..block_end];
        let prefiltered = apply_prefilter(
            cparams,
            block,
            block_start,
            blocksize,
            &mut scratch,
            0,
            false,
            None,
        )?
        .expect("prefilter was checked above");
        if prefiltered.data.len() != block.len() {
            return Err("Prefilter output size mismatch");
        }
        filtered[block_start..block_end].copy_from_slice(prefiltered.data);
    }
    Ok(memcpy_chunk_with_flags(
        &filtered, cparams, blocksize, flags, format,
    ))
}

fn apply_postfilter_to_blocks(
    dparams: &DParams,
    dest: &mut [u8],
    nbytes: usize,
    blocksize: usize,
    tid: i32,
) -> Result<(), &'static str> {
    if dparams.postfilter.is_none() {
        return Ok(());
    }
    if blocksize == 0 {
        return Err("Invalid blocksize");
    }
    let nblocks = nbytes.div_ceil(blocksize);
    if let Some((pool, threads)) = thread_pool_for_jobs(dparams.nthreads, nblocks) {
        let next_block = AtomicUsize::new(0);
        let dest_addr = dest.as_mut_ptr() as usize;
        let first_err = Mutex::new(None::<&'static str>);
        pool.in_place_scope(|scope| {
            for _ in 0..threads as usize {
                let next_block = &next_block;
                let first_err = &first_err;
                scope.spawn(move |_| loop {
                    let block_idx = next_block.fetch_add(1, Ordering::Relaxed);
                    if block_idx >= nblocks {
                        break;
                    }
                    let block_start = block_idx * blocksize;
                    let block_end = (block_start + blocksize).min(nbytes);
                    let bsize = block_end - block_start;
                    // SAFETY: `dest` stays borrowed until the scope ends and is not used
                    // inside it. Its first `nbytes` bytes are initialized, and the counter
                    // hands every block, a range of its own, to one job only.
                    let block = unsafe {
                        std::slice::from_raw_parts_mut(
                            (dest_addr as *mut u8).add(block_start),
                            bsize,
                        )
                    };
                    let input = block.to_vec();
                    let tid = rayon::current_thread_index().unwrap_or(0) as i32;
                    if let Err(err) =
                        apply_postfilter(dparams, &input, block, block_start, block_idx, tid)
                    {
                        let mut slot = first_err.lock().unwrap();
                        if slot.is_none() {
                            *slot = Some(err);
                        }
                        break;
                    }
                });
            }
        });
        if let Some(err) = *first_err.lock().unwrap() {
            return Err(err);
        }
        return Ok(());
    }
    for block_idx in 0..nblocks {
        let block_start = block_idx * blocksize;
        let block_end = (block_start + blocksize).min(nbytes);
        let input = dest[block_start..block_end].to_vec();
        apply_postfilter(
            dparams,
            &input,
            &mut dest[block_start..block_end],
            block_start,
            block_idx,
            tid,
        )?;
    }
    Ok(())
}

/// Codec code as stored in the extended header's `udcompcode` field.
fn udcompcode_for_header(compcode: u8) -> u8 {
    compcode
}

/// Detect if all bytes in a block are the same value (run detection).
#[inline]
fn get_run(data: &[u8]) -> Option<u8> {
    let (&val, _) = data.split_first()?;
    // Most data differs in its first or last bytes.
    if data[data.len() - 1] != val || data.first_chunk().is_some_and(|start| *start != [val; 8]) {
        return None;
    }
    #[cfg(target_arch = "x86_64")]
    if data.len() >= 128 && std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the CPU has AVX2.
        return unsafe { all_equal_avx2(data, val) }.then_some(val);
    }
    all_equal::<64>(data, val).then_some(val)
}

/// Whether all bytes are `val`. This looks at `N` bytes at once.
#[inline(always)]
fn all_equal<const N: usize>(data: &[u8], val: u8) -> bool {
    // The compiler makes vector code of a whole chunk without an exit.
    let same = |chunk: &[u8; N]| chunk.iter().fold(0, |diff, &byte| diff | (byte ^ val)) == 0;
    match data.last_chunk() {
        // The last chunk may overlap the one before.
        Some(last) => data.as_chunks().0.iter().all(same) && same(last),
        None => data.iter().all(|&byte| byte == val),
    }
}

/// [`all_equal`], compiled for AVX2.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
fn all_equal_avx2(data: &[u8], val: u8) -> bool {
    all_equal::<128>(data, val)
}

/// Apply the forward filter pipeline (with optional prefilter) and codec to a single block,
/// returning the encoded block bytes, whether every produced stream is an all-zero run,
/// and whether any stream had to be stored literally.
#[allow(clippy::too_many_arguments)]
fn compress_block_with_scratch(
    src: &[u8],
    block_data: &[u8],
    delta_ref: Option<DeltaReference<'_>>,
    block_start: usize,
    blocksize: usize,
    is_leftover: bool,
    cparams: &CParams,
    dont_split: bool,
    typesize: usize,
    schunk_typesize: Option<usize>,
    buf1: &mut Vec<u8>,
    buf2: &mut Vec<u8>,
    prefilter_buf: &mut Vec<u8>,
    dest: &mut [u8],
    tid: i32,
    block_output_limit: Option<usize>,
    format: ChunkFormat,
) -> Result<(usize, bool, bool), &'static str> {
    if cparams.prefilter.is_none()
        && core_builtin_codec(cparams.compcode)
        && filters_all_nofilter(&cparams.filters)
    {
        return compress_pre_filtered_block_with_scratch(
            block_data,
            src.as_ptr(),
            cparams,
            dont_split,
            typesize,
            is_leftover,
            None,
            block_start,
            blocksize,
            (block_start / blocksize) as i32,
            dest,
            block_output_limit,
            format,
        );
    }

    let mut skip_filters = false;
    let mut force_zero_run = false;
    let block_data = if let Some(filtered) = apply_prefilter(
        cparams,
        block_data,
        block_start,
        blocksize,
        prefilter_buf,
        tid,
        format == ChunkFormat::Blosc2,
        delta_ref,
    )? {
        skip_filters = filtered.skip_filters;
        force_zero_run = filtered.force_zero_run;
        filtered.data
    } else {
        block_data
    };
    let bsize = block_data.len();
    // Blosc1 readers expect the plain data then. Its only filter is the bit shuffle here.
    if format == ChunkFormat::Blosc1
        && cparams.filters.contains(&BLOSC_BITSHUFFLE)
        && !(bsize / typesize).is_multiple_of(8)
    {
        skip_filters = true;
    }
    let filters_are_noop =
        filters_effectively_noop(&cparams.filters, &cparams.filters_meta, typesize);
    if filters_are_noop || skip_filters {
        let zero_storage;
        let block_data = if force_zero_run {
            zero_storage = vec![0u8; bsize];
            &zero_storage[..]
        } else {
            block_data
        };
        return compress_pre_filtered_block_with_scratch(
            block_data,
            src.as_ptr(),
            cparams,
            dont_split,
            typesize,
            is_leftover,
            None,
            block_start,
            blocksize,
            (block_start / blocksize) as i32,
            dest,
            block_output_limit,
            format,
        );
    }

    if let Some(shuffle_typesize) =
        single_shuffle_filter(&cparams.filters, &cparams.filters_meta, typesize)
    {
        ensure_scratch_len_uninit(buf1, bsize);
        filters::shuffle(shuffle_typesize, block_data, &mut buf1[..bsize]);
        if force_zero_run {
            buf1[..bsize].fill(0);
        }
        return compress_pre_filtered_block_with_scratch(
            &buf1[..bsize],
            src.as_ptr(),
            cparams,
            dont_split,
            typesize,
            is_leftover,
            None,
            block_start,
            blocksize,
            (block_start / blocksize) as i32,
            dest,
            block_output_limit,
            format,
        );
    }

    if buf1.len() < bsize {
        buf1.resize(bsize, 0);
    }
    if buf2.len() < bsize {
        buf2.resize(bsize, 0);
    }

    // Apply forward filter pipeline
    let filter_cparams = filter_cparams_context(cparams, blocksize as i32);
    let filtered_buf = filters::apply_filter_pipeline_for_compression_with_schunk_typesize(
        block_data,
        &mut buf1[..bsize],
        &mut buf2[..bsize],
        &cparams.filters,
        &cparams.filters_meta,
        typesize,
        block_start,
        delta_ref.map(|delta_ref| delta_ref.data),
        Some(filters::FilterPipelineContext {
            cparams: Some(&filter_cparams),
            dparams: None,
            chunk: filters::FilterChunkContext {
                schunk: cparams.schunk,
                nchunk: cparams.nchunk,
                nblock: (block_start / blocksize) as i32,
                block_offset: block_start,
                blocksize,
                bsize,
            },
            b2nd_metalayer: cparams.b2nd_metalayer.as_deref(),
            user_data: cparams.prefilter_user_data,
        }),
        schunk_typesize,
    );
    if filtered_buf == 0 {
        return Err("Filter pipeline failed");
    }

    let filtered = if filtered_buf == 1 {
        &buf1[..bsize]
    } else {
        &buf2[..bsize]
    };
    let zero_storage;
    let filtered = if force_zero_run {
        zero_storage = vec![0u8; bsize];
        &zero_storage[..]
    } else {
        filtered
    };

    compress_pre_filtered_block_with_scratch(
        filtered,
        src.as_ptr(),
        cparams,
        dont_split,
        typesize,
        is_leftover,
        None,
        block_start,
        blocksize,
        (block_start / blocksize) as i32,
        dest,
        block_output_limit,
        format,
    )
}

/// If the filter pipeline reduces to a single shuffle filter, return its typesize;
/// otherwise return `None`. Enables the fast shuffle-only fast path.
fn single_shuffle_filter(
    filters: &[u8; BLOSC2_MAX_FILTERS],
    filters_meta: &[u8; BLOSC2_MAX_FILTERS],
    typesize: usize,
) -> Option<usize> {
    let mut shuffle_typesize = None;
    for (idx, &filter) in filters.iter().enumerate() {
        if filter == BLOSC_NOFILTER {
            continue;
        }
        if filter != BLOSC_SHUFFLE || shuffle_typesize.is_some() {
            return None;
        }
        let ts = if filters_meta[idx] == 0 {
            typesize
        } else {
            filters_meta[idx] as usize
        };
        if ts <= 1 {
            return None;
        }
        shuffle_typesize = Some(ts);
    }
    shuffle_typesize
}

fn delta_filter_slot(filters: &[u8; BLOSC2_MAX_FILTERS]) -> Option<usize> {
    filters.iter().position(|&filter| filter == BLOSC_DELTA)
}

/// Whether all filters are Blosc2's own, so that none of them is a user callback.
fn only_builtin_filters(cparams: &CParams) -> bool {
    cparams.filters.iter().all(|&filter| {
        filter <= BLOSC2_DEFINED_FILTERS_STOP || filters::is_static_global_filter_enabled(filter)
    })
}

/// Whether a chunk whose compression failed with `err` is stored raw instead.
///
/// If the block table is as large as the data or larger, C stores the chunk raw without
/// calling the codec, whatever the codec would have said. Errors of user callbacks are still
/// returned. Deliberate difference from C: with a table of exactly the size of the data, C
/// still runs the filters and returns their error.
fn failure_is_stored_raw(err: &str, cparams: &CParams, nbytes: usize, nblocks: usize) -> bool {
    let builtin_failed = match err {
        "Codec compression failed" => {
            core_builtin_codec(cparams.compcode)
                || codecs::is_static_global_codec_enabled(cparams.compcode)
        }
        "Filter pipeline failed" => only_builtin_filters(cparams),
        _ => false,
    };
    builtin_failed && nblocks.saturating_mul(4) >= nbytes
}

/// Whether the bytes that `src` was filtered to, all of them zero, may be stored as a
/// special chunk of zeros, which is decoded without running the backward filters.
///
/// Deliberate difference from C, which always does so and then loses the data if a
/// registered filter gives zeros for something else.
fn filtered_zeros_decode_to_zeros(src: &[u8], cparams: &CParams) -> bool {
    if cparams.prefilter.is_some() && cparams.prefilter_output_is_disposable {
        return true;
    }
    only_builtin_filters(cparams) || (cparams.prefilter.is_none() && get_run(src) == Some(0))
}

/// Reference data that DELTA encodes the blocks after the first one against.
#[derive(Clone, Copy)]
struct DeltaReference<'a> {
    data: &'a [u8],
    /// The prefiltered block 0, and whether the prefilter discarded it.
    prefiltered: Option<(&'a [u8], bool)>,
}

/// Get the reference data for DELTA, or `None` if there is nothing to encode against it.
///
/// The decoder uses its decoded block 0, so with a prefilter this has to be the
/// prefiltered block, and with a lossy filter before DELTA what the decoder makes of it.
/// (C takes the raw source, and such chunks decode to wrong data.)
/// `scratch` holds the prefiltered block; `apply_prefilter` then takes it from here, so that
/// the prefilter does not run twice for it. `decoded` holds the decoded one.
#[allow(clippy::too_many_arguments)]
fn delta_reference_block<'a>(
    src: &'a [u8],
    cparams: &CParams,
    blocksize: usize,
    schunk_typesize: Option<usize>,
    filters_can_be_undone: bool,
    decode_user_data: usize,
    scratch: &'a mut Vec<u8>,
    decoded: &'a mut Vec<u8>,
) -> Result<Option<DeltaReference<'a>>, &'static str> {
    if src.len() <= blocksize || delta_filter_slot(&cparams.filters).is_none() {
        return Ok(None);
    }
    let block = &src[..blocksize];
    let block0 = apply_prefilter(cparams, block, 0, blocksize, scratch, 0, false, None)?;
    let prefiltered = block0.map(|block0| (block0.data, block0.skip_filters));
    let mut data = prefiltered.map_or(src, |(data, _)| data);
    if filters_can_be_undone && delta_follows_lossy_filter(&cparams.filters) {
        let typesize = cparams.typesize as usize;
        *decoded = decoded_delta_reference(
            &data[..blocksize],
            cparams,
            typesize,
            schunk_typesize,
            decode_user_data,
        )?;
        data = decoded;
    }
    Ok(Some(DeltaReference { data, prefiltered }))
}

/// Whether the decoded block 0, which DELTA is undone against, can differ from the original.
fn delta_follows_lossy_filter(filters: &[u8; BLOSC2_MAX_FILTERS]) -> bool {
    let last_delta = filters.iter().rposition(|&filter| filter == BLOSC_DELTA);
    last_delta.is_some_and(|slot| {
        let mut before = filters[..slot].iter();
        before.any(|&filter| filters::filter_can_be_lossy(filter))
    })
}

/// What the decoder makes of `block0`, the first block of a chunk.
///
/// Runs all filters forward and backward, so registered ones are called for this block in
/// addition to the calls that encode it. `decode_user_data` has to be the user data that
/// the backward filters get when the chunk is read; otherwise a filter that depends on it
/// gives another reference then, and all blocks after the first one decode to wrong data.
fn decoded_delta_reference(
    block0: &[u8],
    cparams: &CParams,
    typesize: usize,
    schunk_typesize: Option<usize>,
    decode_user_data: usize,
) -> Result<Vec<u8>, &'static str> {
    let bsize = block0.len();
    let filter_cparams = filter_cparams_context(cparams, bsize as i32);
    let filter_dparams = filter_dparams_context(&DParams {
        typesize: cparams.typesize,
        nchunk: cparams.nchunk,
        postfilter_user_data: decode_user_data,
        ..DParams::default()
    });
    let context = filters::FilterPipelineContext {
        cparams: Some(&filter_cparams),
        dparams: None,
        chunk: filters::FilterChunkContext {
            schunk: cparams.schunk,
            nchunk: cparams.nchunk,
            nblock: 0,
            block_offset: 0,
            blocksize: bsize,
            bsize,
        },
        b2nd_metalayer: cparams.b2nd_metalayer.as_deref(),
        user_data: cparams.prefilter_user_data,
    };
    let mut buf1 = vec![0u8; bsize];
    let mut buf2 = vec![0u8; bsize];
    let encoded = filters::apply_filter_pipeline_for_compression_with_schunk_typesize(
        block0,
        &mut buf1,
        &mut buf2,
        &cparams.filters,
        &cparams.filters_meta,
        typesize,
        0,
        None,
        Some(context),
        schunk_typesize,
    );
    if encoded == 0 {
        return Err("Filter pipeline failed");
    }
    let decoded = filters::apply_filter_pipeline_for_decompression_with_schunk_typesize(
        &mut buf1,
        &mut buf2,
        bsize,
        &cparams.filters,
        &cparams.filters_meta,
        BLOSC2_VERSION_FORMAT_STABLE,
        typesize,
        0,
        None,
        encoded,
        Some(filters::FilterPipelineContext {
            cparams: None,
            dparams: Some(&filter_dparams),
            user_data: decode_user_data,
            ..context
        }),
        schunk_typesize,
    );
    match decoded {
        1 => Ok(buf1),
        2 => Ok(buf2),
        _ => Err("Filter pipeline failed"),
    }
}

struct PrefilteredBlock<'a> {
    data: &'a [u8],
    skip_filters: bool,
    force_zero_run: bool,
}

/// Invoke the optional prefilter for one block.
/// Returns `Ok(Some(transformed))` when a prefilter ran, or `Ok(None)` when no prefilter is configured.
/// Block 0 comes from `delta_ref` when that already holds it.
#[allow(clippy::too_many_arguments)]
fn apply_prefilter<'a>(
    cparams: &CParams,
    block: &'a [u8],
    block_start: usize,
    blocksize: usize,
    scratch: &'a mut Vec<u8>,
    tid: i32,
    simulate_disposable_zero: bool,
    delta_ref: Option<DeltaReference<'a>>,
) -> Result<Option<PrefilteredBlock<'a>>, &'static str> {
    let Some(prefilter) = cparams.prefilter else {
        return Ok(None);
    };
    let force_zero_run = |discarded: bool| {
        cparams.prefilter_output_is_disposable && (discarded || simulate_disposable_zero)
    };
    if let (0, Some(block0)) = (block_start, delta_ref) {
        if let Some((data, discarded)) = block0.prefiltered {
            return Ok(Some(PrefilteredBlock {
                data,
                skip_filters: discarded,
                force_zero_run: force_zero_run(discarded),
            }));
        }
    }

    let output_typesize = if cparams.prefilter_output_typesize > 0 {
        cparams.prefilter_output_typesize
    } else {
        cparams.typesize
    };
    let output_size = if output_typesize == cparams.typesize {
        block.len()
    } else {
        let nelems = block.len() / (cparams.typesize as usize);
        nelems
            .checked_mul(output_typesize as usize)
            .ok_or("Prefilter output size overflow")?
    };
    if output_size > i32::MAX as usize {
        return Err("Prefilter output size overflow");
    }
    scratch.resize(output_size, 0);
    if !cparams.prefilter_output_is_disposable && !cparams.prefilter_full_write {
        scratch[..output_size].fill(0);
    }

    let mut params = PrefilterParams {
        user_data: cparams.prefilter_user_data,
        input: block,
        output: &mut scratch[..output_size],
        output_size: output_size as i32,
        output_typesize,
        output_offset: block_start as i32,
        nchunk: cparams.nchunk,
        nblock: (block_start / blocksize) as i32,
        tid,
        output_is_disposable: cparams.prefilter_output_is_disposable,
    };
    let rc = prefilter(&mut params);
    if rc != 0 && !cparams.prefilter_output_is_disposable {
        return Err("Execution of prefilter function failed");
    }
    let discard_disposable = cparams.prefilter_output_is_disposable && rc != 0;
    if discard_disposable {
        scratch[..output_size].fill(0);
    }
    Ok(Some(PrefilteredBlock {
        data: &scratch[..output_size],
        skip_filters: discard_disposable,
        force_zero_run: force_zero_run(discard_disposable),
    }))
}

/// Invoke the optional postfilter for one block.
/// When no postfilter is configured, copies `input` to `output` (or is a no-op if they alias).
fn apply_postfilter(
    dparams: &DParams,
    input: &[u8],
    output: &mut [u8],
    block_start: usize,
    block_idx: usize,
    tid: i32,
) -> Result<(), &'static str> {
    let Some(postfilter) = dparams.postfilter else {
        if output.len() != input.len() {
            return Err("Postfilter input/output size mismatch");
        }
        if !std::ptr::eq(input.as_ptr(), output.as_ptr()) {
            output.copy_from_slice(input);
        }
        return Ok(());
    };

    let mut params = PostfilterParams {
        user_data: dparams.postfilter_user_data,
        input,
        output,
        size: input.len() as i32,
        typesize: normalized_typesize(dparams.typesize),
        offset: block_start as i32,
        nchunk: dparams.nchunk,
        nblock: block_idx as i32,
        tid,
    };
    if postfilter(&mut params) != 0 {
        return Err("Execution of postfilter function failed");
    }
    Ok(())
}

/// Encode an already-filtered block, splitting into per-typesize streams when requested.
///
/// Per-stream runs of constant bytes are emitted as the special `cbytes == 0` or negative
/// run-of-`val` form; otherwise the codec output (or a literal-stored stream when it does
/// not shrink) is written.
///
/// `result` needs room for [`stored_block_len`] bytes, which can be uninitialized. Returns
/// the size, whether all streams are zeros, and whether one is stored as it is.
fn compress_pre_filtered_block_with_scratch(
    filtered: &[u8],
    chunk_source: *const u8,
    cparams: &CParams,
    dont_split: bool,
    typesize: usize,
    is_leftover: bool,
    dict: Option<codecs::CodecDict<'_>>,
    block_start: usize,
    blocksize: usize,
    nblock: i32,
    result: &mut [u8],
    output_limit: Option<usize>,
    format: ChunkFormat,
) -> Result<(usize, bool, bool), &'static str> {
    let bsize = filtered.len();
    let nstreams = stream_count(dont_split, is_leftover, typesize, bsize);
    let neblock = bsize / nstreams;

    // Every stream takes at most 4 + neblock bytes. A run takes 4 or 5, and neblock is only 0
    // for an empty block, which has no run.
    let result = &mut result[..stored_block_len(dont_split, is_leftover, typesize, bsize)];
    let mut result_len = 0usize;
    let mut all_zero_runs = true;
    let mut any_literal_stream = false;
    let max_out = neblock;

    for stream_idx in 0..nstreams {
        let stream_start = stream_idx * neblock;
        let stream_data = &filtered[stream_start..stream_start + neblock];

        let run = match format {
            ChunkFormat::Blosc2 => get_run(stream_data),
            ChunkFormat::Blosc1 => None,
        };
        if let Some(val) = run {
            if val == 0 {
                check_output_budget(result_len + 4, output_limit)?;
                result[result_len..result_len + 4].fill(0);
                result_len += 4;
            } else {
                all_zero_runs = false;
                check_output_budget(result_len + 5, output_limit)?;
                result[result_len..result_len + 4].copy_from_slice(&(-(val as i32)).to_le_bytes());
                result[result_len + 4] = 0x01;
                result_len += 5;
            }
            continue;
        }

        all_zero_runs = false;

        let header_pos = result_len;
        let payload_pos = header_pos + 4;

        let cbytes = match dict {
            Some(dict) => codecs::compress_block_with_chunk_dict(
                cparams.compcode,
                cparams.clevel,
                stream_data,
                &mut result[payload_pos..payload_pos + max_out],
                dict,
            ),
            None if cparams.compcode == BLOSC_BLIZZ => {
                // With less room Blizz may choose another encoding, as in C.
                let room = output_limit.map_or(max_out, |limit| {
                    limit.saturating_sub(payload_pos).min(max_out)
                });
                codecs::blizz::compress(
                    cparams.clevel,
                    typesize,
                    stream_data,
                    &mut result[payload_pos..payload_pos + room],
                )
            }
            None if core_builtin_codec(cparams.compcode) => codecs::compress_block(
                cparams.compcode,
                cparams.clevel,
                stream_data,
                &mut result[payload_pos..payload_pos + max_out],
            ),
            None => {
                if !codecs::is_static_global_codec_enabled(cparams.compcode) {
                    // Registered codecs are safe functions that may read their output
                    // buffer, or claim more bytes than they wrote; it can be uninitialized.
                    result[payload_pos..payload_pos + max_out].fill(0);
                }
                let cparams_context = codec_cparams_context(cparams, blocksize as i32);
                let codec_context = codecs::CodecCallbackContext {
                    compcode: cparams.compcode,
                    complib: None,
                    meta: cparams.compcode_meta,
                    clevel: cparams.clevel,
                    cparams: Some(&cparams_context),
                    dparams: None,
                    chunk: codecs::CodecChunkContext {
                        schunk: cparams.schunk,
                        nchunk: cparams.nchunk,
                        nblock,
                        chunk_source: chunk_source as usize,
                        block_offset: block_start,
                        blocksize,
                        bsize,
                    },
                    b2nd_metalayer: cparams.b2nd_metalayer.as_deref(),
                    user_data: cparams.prefilter_user_data,
                };
                codecs::compress_block_with_context(
                    cparams.compcode,
                    cparams.clevel,
                    cparams.compcode_meta,
                    stream_data,
                    &mut result[payload_pos..payload_pos + max_out],
                    Some(codec_context),
                )
            }
        };

        if cbytes < 0 {
            return Err("Codec compression failed");
        }
        if cbytes == 0 || cbytes as usize >= neblock {
            any_literal_stream = true;
            check_output_budget(payload_pos + neblock, output_limit)?;
            result[header_pos..payload_pos].copy_from_slice(&(neblock as i32).to_le_bytes());
            result[payload_pos..payload_pos + neblock].copy_from_slice(stream_data);
            result_len = payload_pos + neblock;
        } else {
            check_output_budget(payload_pos + cbytes as usize, output_limit)?;
            result[header_pos..payload_pos].copy_from_slice(&cbytes.to_le_bytes());
            result_len = payload_pos + cbytes as usize;
        }
    }

    Ok((result_len, all_zero_runs, any_literal_stream))
}

/// Filtered blocks, stored back to back because there can be very many small ones.
struct FilteredBlocks {
    data: Vec<u8>,
    /// End of each block in `data`.
    ends: Vec<usize>,
}

impl FilteredBlocks {
    fn get(&self, idx: usize) -> &[u8] {
        let start = match idx {
            0 => 0,
            _ => self.ends[idx - 1],
        };
        &self.data[start..self.ends[idx]]
    }
}

/// Blocks that one worker encoded, stored back to back.
#[derive(Default)]
struct EncodedBlocks {
    data: Vec<u8>,
    /// Length of each block in `data`; the first error ends the list.
    lens: Vec<Result<usize, &'static str>>,
}

impl EncodedBlocks {
    fn encode(
        &mut self,
        blocks: std::ops::Range<usize>,
        encode_block: impl Fn(usize, &mut Vec<u8>, Option<usize>) -> Result<usize, &'static str>,
    ) {
        let mut scratch = Vec::new();
        for block_idx in blocks {
            let len = encode_block(block_idx, &mut scratch, None);
            self.lens.push(len);
            match len {
                Ok(len) => self.data.extend_from_slice(&scratch[..len]),
                Err(_) => return,
            }
        }
    }

    /// The block of length `len` at `pos`, which moves on to the next one.
    fn block(
        &self,
        pos: &mut usize,
        len: Result<usize, &'static str>,
    ) -> Result<&[u8], &'static str> {
        len.map(|len| {
            let start = *pos;
            *pos += len;
            &self.data[start..*pos]
        })
    }
}

/// Run the forward filter pipeline over every block of `src`, returning the filtered
/// payloads. Used to gather training samples for dictionary construction.
fn filtered_blocks_for_dict(
    src: &[u8],
    cparams: &CParams,
    blocksize: usize,
    nblocks: usize,
    typesize: usize,
    schunk_typesize: Option<usize>,
    filters_are_noop: bool,
    delta_ref: Option<DeltaReference<'_>>,
) -> Result<FilteredBlocks, &'static str> {
    let single_shuffle = single_shuffle_filter(&cparams.filters, &cparams.filters_meta, typesize);
    let mut scratch: Vec<u8> = Vec::new();
    let mut buf1: Vec<u8> = Vec::new();
    let mut data: Vec<u8> = Vec::with_capacity(src.len());
    let mut ends = Vec::with_capacity(nblocks);
    let mut prefilter_scratch: Vec<u8> = Vec::new();
    for block_idx in 0..nblocks {
        let block_start = block_idx * blocksize;
        let block_end = (block_start + blocksize).min(src.len());
        let block_data = &src[block_start..block_end];
        let mut skip_filters = false;
        let block_data = if let Some(filtered) = apply_prefilter(
            cparams,
            block_data,
            block_start,
            blocksize,
            &mut prefilter_scratch,
            0,
            false,
            delta_ref,
        )? {
            skip_filters = filtered.skip_filters;
            filtered.data
        } else {
            block_data
        };
        let bsize = block_data.len();
        // The decoder undoes DELTA for discarded (zero) blocks too.
        if filters_are_noop || (skip_filters && delta_ref.is_none()) {
            data.extend_from_slice(block_data);
            ends.push(data.len());
            continue;
        }
        if let Some(shuffle_typesize) = single_shuffle {
            let start = data.len();
            data.resize(start + bsize, 0);
            filters::shuffle(shuffle_typesize, block_data, &mut data[start..]);
            ends.push(data.len());
            continue;
        }
        buf1.clear();
        buf1.resize(bsize, 0);
        scratch.resize(bsize, 0);
        let filter_cparams = filter_cparams_context(cparams, blocksize as i32);
        let fb = filters::apply_filter_pipeline_for_compression_with_schunk_typesize(
            block_data,
            &mut buf1,
            &mut scratch[..bsize],
            &cparams.filters,
            &cparams.filters_meta,
            typesize,
            block_start,
            delta_ref.map(|delta_ref| delta_ref.data),
            Some(filters::FilterPipelineContext {
                cparams: Some(&filter_cparams),
                dparams: None,
                chunk: filters::FilterChunkContext {
                    schunk: cparams.schunk,
                    nchunk: cparams.nchunk,
                    nblock: block_idx as i32,
                    block_offset: block_start,
                    blocksize,
                    bsize,
                },
                b2nd_metalayer: cparams.b2nd_metalayer.as_deref(),
                user_data: cparams.prefilter_user_data,
            }),
            schunk_typesize,
        );
        match fb {
            1 => data.extend_from_slice(&buf1),
            2 => data.extend_from_slice(&scratch[..bsize]),
            _ => return Err("Filter pipeline failed"),
        }
        ends.push(data.len());
    }
    Ok(FilteredBlocks { data, ends })
}

/// Train a Zstd dictionary from the same sample window C feeds into
/// `ZDICT_trainFromBuffer()`.
fn train_zstd_dictionary(
    samples_buffer: &[u8],
    nbytes: usize,
    sample_sizes: &[usize],
) -> Option<Vec<u8>> {
    let dict_maxsize = BLOSC2_MAXDICTSIZE.min(nbytes / 20);
    if dict_maxsize < BLOSC2_MINUSEFULDICT || samples_buffer.is_empty() || sample_sizes.is_empty() {
        return None;
    }

    let samples_len = sample_sizes.iter().try_fold(0usize, |acc, &size| {
        if size == 0 {
            None
        } else {
            acc.checked_add(size)
        }
    })?;
    let target = dict_maxsize.min(samples_len);
    if target < BLOSC2_MINUSEFULDICT || samples_buffer.len() < samples_len {
        return None;
    }

    // Pure-Rust dictionary training lives in zstd-pure-rs, mirroring C's
    // `ZDICT_trainFromBuffer` (fastCover + ZDICT_finalizeDictionary).
    let nb_samples = u32::try_from(sample_sizes.len()).ok()?;
    let mut dict = vec![0u8; dict_maxsize];
    let actual_size = zstd_pure_rs::dict_builder::ZDICT_trainFromBuffer(
        &mut dict,
        dict_maxsize,
        samples_buffer,
        sample_sizes,
        nb_samples,
    );
    if zstd_pure_rs::dict_builder::ZDICT_isError(actual_size) != 0
        || actual_size == 0
        || actual_size > dict.len()
    {
        return None;
    }
    dict.truncate(actual_size);
    Some(dict)
}

/// Build an LZ4-style dictionary from the leading portions of the filtered samples.
fn build_lz4_dictionary(
    samples_buffer: &[u8],
    nbytes: usize,
    dict_target: usize,
) -> Option<Vec<u8>> {
    let dict_maxsize = BLOSC2_MAXDICTSIZE.min(nbytes / 20);
    let dict_target = dict_target.min(dict_maxsize);
    if dict_target < BLOSC2_MINUSEFULDICT || samples_buffer.len() < dict_target {
        return None;
    }

    Some(samples_buffer[..dict_target].to_vec())
}

/// Dispatch to the dictionary builder appropriate for `compcode`. Returns `None` for codecs without dictionary support.
fn build_codec_dictionary(
    samples_buffer: &[u8],
    nbytes: usize,
    compcode: u8,
    lz4_dict_target: usize,
    zstd_sample_sizes: &[usize],
) -> Option<Vec<u8>> {
    match compcode {
        BLOSC_LZ4 | BLOSC_LZ4HC => build_lz4_dictionary(samples_buffer, nbytes, lz4_dict_target),
        BLOSC_ZSTD => train_zstd_dictionary(samples_buffer, nbytes, zstd_sample_sizes),
        _ => None,
    }
}

fn dictionary_training_buffer(filtered_blocks: &[Vec<u8>], limit: usize) -> Option<Vec<u8>> {
    let available = filtered_blocks
        .iter()
        .try_fold(0usize, |acc, block| acc.checked_add(block.len()))?;
    if available < limit {
        return None;
    }

    let mut buffer = Vec::with_capacity(limit);
    for block in filtered_blocks {
        let remaining = limit - buffer.len();
        if remaining == 0 {
            break;
        }
        buffer.extend_from_slice(&block[..remaining.min(block.len())]);
    }
    Some(buffer)
}

/// Compress `src` into a Blosc2 chunk using the supplied compression parameters.
///
/// Splits `src` into blocks, applies the filter pipeline (optionally preceded
/// by a prefilter), feeds each block through the configured codec and writes
/// the extended chunk header. If regular compression cannot fit in the caller's
/// output budget, an inline memcpy chunk is used as C-Blosc2's final fallback.
/// Returns the compressed chunk on success.
pub fn compress_chunk(src: &[u8], cparams: &CParams) -> Result<Vec<u8>, &'static str> {
    compress_chunk_with_output_limit(src, cparams, None)
}

/// Backwards-compatible alias for [`compress_chunk`].
pub fn compress(src: &[u8], cparams: &CParams) -> Result<Vec<u8>, &'static str> {
    compress_chunk(src, cparams)
}

/// Compress `src` for storage in a super-chunk: like [`compress_chunk`], but store the data
/// raw when the chunk would be larger than that. C gets the same from giving
/// `blosc2_compress_ctx` a destination of `nbytes + BLOSC2_MAX_OVERHEAD` bytes.
///
/// `decode_user_data` is what the callbacks get when the chunk is read, that is
/// `postfilter_user_data` of the [`DParams`]; see [`decoded_delta_reference`].
pub(crate) fn compress_schunk_chunk(
    src: &[u8],
    cparams: &CParams,
    decode_user_data: usize,
) -> Result<Vec<u8>, &'static str> {
    compress_chunk_impl(
        src,
        cparams,
        None,
        None,
        true,
        decode_user_data,
        ChunkFormat::Blosc2,
    )?
    .into_vec(src, cparams)
}

fn compress_chunk_with_output_limit(
    src: &[u8],
    cparams: &CParams,
    output_limit: Option<usize>,
) -> Result<Vec<u8>, &'static str> {
    compress_chunk_with_format(src, cparams, output_limit, ChunkFormat::Blosc2)
}

fn compress_chunk_with_format(
    src: &[u8],
    cparams: &CParams,
    output_limit: Option<usize>,
    format: ChunkFormat,
) -> Result<Vec<u8>, &'static str> {
    let decode_user_data = cparams.prefilter_user_data;
    compress_chunk_impl(
        src,
        cparams,
        None,
        output_limit,
        false,
        decode_user_data,
        format,
    )?
    .into_vec(src, cparams)
}

/// [`compress_chunk_with_format`] with `dest` as output and its size as limit.
fn compress_chunk_into_limited(
    src: &[u8],
    cparams: &CParams,
    dest: &mut [u8],
    format: ChunkFormat,
) -> Result<usize, &'static str> {
    let decode_user_data = cparams.prefilter_user_data;
    let limit = Some(dest.len());
    compress_chunk_impl(
        src,
        cparams,
        Some(&mut *dest),
        limit,
        false,
        decode_user_data,
        format,
    )?
    .write_into(src, cparams, dest)
}

/// Puts the blocks that several threads compress one after the other, as from one thread.
/// The threads take runs of blocks, and the place of a run is only known once those before
/// are finished.
struct BlockPlacer {
    placement: Mutex<BlockPlacement>,
    /// Notified when `starts` or `outcome` changes.
    progress: Condvar,
    blocks_per_run: usize,
    /// Size of the data of a run.
    run_bytes: usize,
    /// Address and size of the output, and where it has the table of block offsets.
    output_addr: usize,
    limit: usize,
    table_start: usize,
}

struct BlockPlacement {
    /// The finished runs, without their content.
    runs: Vec<Option<FinishedRun>>,
    /// Where the first runs start, up to the first that is not finished.
    starts: Vec<usize>,
    /// Where the last one of them ends.
    end: usize,
    /// The first error in the order of the blocks.
    outcome: Result<(), &'static str>,
    all_zero: bool,
    has_literal: bool,
    /// Runs that nobody waited to place, with their content.
    unplaced: Vec<(WaitingRun, Vec<u8>)>,
}

#[derive(Clone, Copy)]
struct FinishedRun {
    /// Size of its blocks, or of those before one that failed.
    len: usize,
    outcome: Result<(), &'static str>,
    all_zero: bool,
    has_literal: bool,
}

/// A finished run whose place is not known yet.
struct WaitingRun {
    run_idx: usize,
    /// Where the thread that compressed it has put its blocks.
    blocks: Vec<std::ops::Range<usize>>,
}

impl WaitingRun {
    fn content(&self) -> std::ops::Range<usize> {
        self.blocks[0].start..self.blocks[self.blocks.len() - 1].end
    }
}

impl BlockPlacer {
    /// Number of runs, from the first one on, that can be placed. As long as the blocks take
    /// more room than the data, the chunk will probably be stored raw in the end, and it is
    /// not worth it to write the output twice.
    fn placeable(&self, placement: &BlockPlacement) -> usize {
        let known = placement.starts.len();
        let first = placement.starts.first().copied().unwrap_or(placement.end);
        if known < placement.runs.len() && placement.end - first >= known * self.run_bytes {
            return 0;
        }
        known
    }

    /// Note a finished run, and place all of this thread that can be. Returns false after an
    /// error. `waiting` is in rising order.
    fn add(
        &self,
        run_idx: usize,
        run: FinishedRun,
        waiting: &mut Vec<WaitingRun>,
        finished: &[u8],
    ) -> bool {
        let mut placement = self.placement.lock().unwrap();
        placement.runs[run_idx] = Some(run);
        let known = placement.starts.len();
        while let (Ok(()), Some(Some(run))) = (
            placement.outcome,
            placement.runs.get(placement.starts.len()).copied(),
        ) {
            let start = placement.end;
            if start + run.len > self.limit {
                placement.outcome = Err("Destination too small");
            } else if run.outcome.is_err() {
                placement.outcome = run.outcome;
            } else {
                placement.starts.push(start);
                placement.end = start + run.len;
                placement.all_zero &= run.all_zero;
                placement.has_literal |= run.has_literal;
            }
        }
        let is_ok = placement.outcome.is_ok();
        if placement.starts.len() > known || !is_ok {
            self.progress.notify_all();
        }
        self.place(placement, waiting, finished);
        is_ok
    }

    /// Place what is left when no more blocks can be had. That waits for other threads if
    /// `can_wait`.
    fn finish(&self, mut waiting: Vec<WaitingRun>, finished: &[u8], can_wait: bool) {
        let Some(last) = waiting.last().map(|run| run.run_idx) else {
            return;
        };
        let mut placement = self.placement.lock().unwrap();
        if can_wait {
            placement = self
                .progress
                .wait_while(placement, |placement| {
                    placement.outcome.is_ok() && self.placeable(placement) <= last
                })
                .unwrap();
            self.place(placement, &mut waiting, finished);
        } else {
            placement
                .unplaced
                .extend(waiting.into_iter().map(|mut run| {
                    let content = run.content();
                    for block in &mut run.blocks {
                        *block = block.start - content.start..block.end - content.start;
                    }
                    (run, finished[content].to_vec())
                }));
        }
    }

    fn place(
        &self,
        placement: MutexGuard<'_, BlockPlacement>,
        waiting: &mut Vec<WaitingRun>,
        finished: &[u8],
    ) {
        let known = self.placeable(&placement);
        let ready = waiting.partition_point(|run| run.run_idx < known);
        let starts: Vec<usize> = waiting[..ready]
            .iter()
            .map(|run| placement.starts[run.run_idx])
            .collect();
        drop(placement);
        for (run, start) in waiting.drain(..ready).zip(starts) {
            self.place_run(&run, start, finished);
        }
    }

    fn place_run(&self, run: &WaitingRun, start: usize, finished: &[u8]) {
        let content = run.content();
        assert!(start + content.len() <= self.limit);
        let output = self.output_addr as *mut u8;
        let first_block = run.run_idx * self.blocks_per_run;
        // SAFETY: the run ends within `limit`, which is at most the size of the output, and
        // the table of all blocks lies before the first run. The runs do not overlap, each is
        // placed once, and nobody else uses the output meanwhile.
        unsafe {
            for (idx, block) in (first_block..).zip(&run.blocks) {
                let offset = (start + block.start - content.start) as i32;
                let entry = output.add(self.table_start + 4 * idx);
                entry.cast::<[u8; 4]>().write(offset.to_le_bytes());
            }
            let content = &finished[content];
            std::ptr::copy_nonoverlapping(content.as_ptr(), output.add(start), content.len());
        }
    }
}

/// Keeps the other threads from waiting for the blocks of one that panics.
struct StopOnPanic<'a>(&'a BlockPlacer);

impl Drop for StopOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let placement = self.0.placement.lock();
            let mut placement = placement.unwrap_or_else(|poisoned| poisoned.into_inner());
            placement.outcome = Err("A compression thread panicked");
            self.0.progress.notify_all();
        }
    }
}

/// Compress `src`, if it is worth it into `dest`, whose size is `output_limit` then. On an
/// error `dest` can have been changed.
fn compress_chunk_impl(
    src: &[u8],
    cparams: &CParams,
    dest: Option<&mut [u8]>,
    output_limit: Option<usize>,
    raw_if_larger: bool,
    decode_user_data: usize,
    format: ChunkFormat,
) -> Result<CompressedChunk, &'static str> {
    validate_cparams(cparams, src.len())?;
    format.check(cparams)?;
    let schunk_typesize = schunk_filter_typesize(cparams.schunk, cparams.typesize);
    let nbytes = src.len() as i32;
    let blocksize = checked_blocksize_for(cparams, nbytes, format)? as usize;
    let normalized_cparams = normalized_cparams_cow(cparams);
    let cparams: &CParams = &normalized_cparams;
    let less_than_an_item = nbytes < cparams.typesize;

    let header_len = format.header_len();

    // Handle empty input
    if nbytes == 0 {
        check_output_budget(header_len, output_limit)?;
        let mut chunk = vec![0u8; header_len];
        let header = ChunkHeader {
            version: format.version(),
            versionlz: codec_version_for_header(cparams.compcode),
            flags: format.base_flags() | BLOSC_MEMCPYED,
            typesize: cparams.typesize as u8,
            nbytes: 0,
            blocksize: 1,
            cbytes: header_len as i32,
            filters: cparams.filters,
            filters_meta: cparams.filters_meta,
            udcompcode: udcompcode_for_header(cparams.compcode),
            compcode_meta: cparams.compcode_meta,
            ..Default::default()
        };
        format.write_header(&header, &mut chunk)?;
        return Ok(CompressedChunk::Chunk(chunk));
    }

    let typesize = cparams.typesize as usize;
    let nblocks = (nbytes as usize).div_ceil(blocksize);
    // Less than one item gives blocks of one byte, whose block table alone is larger than the data.
    // Blizz gets the limit of the callers in C, because its output depends on that.
    let is_blizz = cparams.compcode == BLOSC_BLIZZ;
    let output_limit = output_limit.or_else(|| {
        (less_than_an_item || is_blizz || has_many_tiny_blocks(blocksize, nblocks))
            .then(|| header_len + src.len())
    });

    let filter_flags = compute_filter_flags(&cparams.filters);
    let do_split = should_split(
        cparams.compcode,
        cparams.clevel,
        cparams.splitmode,
        cparams.typesize,
        blocksize as i32,
        filter_flags,
        format,
    );
    // C splits blocks smaller than an item into empty streams, which no decoder accepts.
    let dont_split = !do_split || blocksize < typesize;

    // Build header flags
    let mut flags = format.base_flags();
    flags |= compcode_to_compformat(cparams.compcode) << 5;
    flags |= match format {
        ChunkFormat::Blosc2 => filter_flags & BLOSC_DODELTA,
        ChunkFormat::Blosc1 => filter_flags,
    };
    if dont_split {
        flags |= BLOSC_DONT_SPLIT;
    }

    let bstarts_len = nblocks * 4;
    // Deliberate difference from C: with DELTA and three or more active filters, C's
    // `pipeline_forward` rotates the source buffer into the pipeline and overwrites it, so
    // later blocks are encoded against a damaged delta reference and the chunk cannot be
    // decoded by either library. Here the source stays intact, at the price of not being
    // byte-equal to C's (broken) output: the chunk decodes here, and in C too when DELTA is
    // the first active filter (C's decoder is wrong for DELTA in later positions). See
    // `delta_reference_block` for prefilters and for lossy filters before DELTA.
    let table_end = header_len
        .checked_add(bstarts_len)
        .ok_or("Invalid block table size")?;
    // C notices a too large table before it sets the codec flags, except after preparing a
    // dictionary.
    let header_fallback_flags = if cparams.use_dict
        && codecs::codec_supports_dict(cparams.compcode)
        && cparams.clevel > 0
        && src.len() >= BLOSC_MIN_BUFFERSIZE
    {
        flags
    } else {
        format.base_flags()
    };
    if let Err(err) = check_output_budget(table_end, output_limit) {
        return maybe_memcpy_fallback_for_budget(
            src,
            header_fallback_flags,
            blocksize,
            output_limit,
            format,
        )
        .ok_or(err);
    }

    // Check if filters are effectively a no-op (only shuffle with typesize<=1)
    let filters_are_noop =
        filters_effectively_noop(&cparams.filters, &cparams.filters_meta, typesize);

    if src.len() < BLOSC_MIN_BUFFERSIZE || cparams.clevel == 0 {
        let flags = format.base_flags();
        return maybe_memcpy_fallback_for_budget(src, flags, blocksize, output_limit, format)
            .ok_or("Destination too small");
    }

    let raw_or_error = |err: &'static str| {
        if !failure_is_stored_raw(err, cparams, src.len(), nblocks) {
            return Err(err);
        }
        let raw_flags = if bstarts_len > src.len() {
            header_fallback_flags
        } else {
            flags
        };
        maybe_memcpy_fallback_for_budget(src, raw_flags, blocksize, output_limit, format)
            .ok_or("Destination too small")
    };

    // Without this only a raw chunk or a chunk of zeros can be stored.
    let filters_can_be_undone = filters::check_filters_can_be_undone(
        &cparams.filters,
        &cparams.filters_meta,
        cparams.b2nd_metalayer.as_deref(),
    );

    let mut delta_ref_scratch = Vec::new();
    let mut delta_ref_decoded = Vec::new();
    let delta_ref = match delta_reference_block(
        src,
        cparams,
        blocksize,
        schunk_typesize,
        filters_can_be_undone.is_ok(),
        decode_user_data,
        &mut delta_ref_scratch,
        &mut delta_ref_decoded,
    ) {
        Ok(delta_ref) => delta_ref,
        Err(err) => return raw_or_error(err),
    };

    if cparams.use_dict
        && codecs::codec_supports_dict(cparams.compcode)
        && cparams.clevel > 0
        && filters_can_be_undone.is_ok()
    {
        let filtered_blocks = match filtered_blocks_for_dict(
            src,
            cparams,
            blocksize,
            nblocks,
            typesize,
            schunk_typesize,
            filters_are_noop,
            delta_ref,
        ) {
            Ok(blocks) => blocks,
            Err(err) => return raw_or_error(err),
        };
        let sample_nblocks = if dont_split {
            nblocks
        } else {
            nblocks.saturating_mul(typesize)
        }
        .max(8);
        let sample_size = (nbytes as usize) / sample_nblocks / 16;
        let training_buffer_len = sample_nblocks.saturating_mul(sample_size);
        let training_buffer = filtered_blocks.data.get(..training_buffer_len);
        // Samples of no bytes give no dictionary, however many there are.
        let zstd_sample_sizes = if sample_size == 0 {
            Vec::new()
        } else {
            vec![sample_size; sample_nblocks]
        };
        if let Some(dict) = build_codec_dictionary(
            training_buffer.unwrap_or(&[]),
            nbytes as usize,
            cparams.compcode,
            training_buffer_len,
            &zstd_sample_sizes,
        ) {
            let memcpy_fallback = || {
                maybe_memcpy_fallback_for_budget(src, flags, blocksize, output_limit, format)
                    .ok_or("Destination too small")
            };
            let dict_section_len = 4 + dict.len();
            let table_and_dict_end = header_len
                .checked_add(bstarts_len)
                .and_then(|pos| pos.checked_add(dict_section_len))
                .ok_or("Invalid dictionary size")?;
            if check_output_budget(table_and_dict_end, output_limit).is_err() {
                return memcpy_fallback();
            }
            let mut output = vec![0u8; table_and_dict_end];
            let mut output_pos = header_len + bstarts_len;

            output[output_pos..output_pos + 4].copy_from_slice(&(dict.len() as i32).to_le_bytes());
            output_pos += 4;
            output[output_pos..output_pos + dict.len()].copy_from_slice(&dict);
            output_pos += dict.len();

            let codec_dict = codecs::CodecDict::new(&dict);
            // Only codecs of this crate support dictionaries, so no callback runs in here.
            let encode_block = |block_idx: usize, scratch: &mut Vec<u8>, limit| {
                let block_start = block_idx * blocksize;
                let block_end = (block_start + blocksize).min(nbytes as usize);
                let bsize = block_end - block_start;
                let is_leftover = block_idx == nblocks - 1 && bsize < blocksize;
                let filtered = filtered_blocks.get(block_idx);
                let room = stored_block_len(dont_split, is_leftover, typesize, filtered.len());
                ensure_scratch_len_uninit(scratch, room);
                compress_pre_filtered_block_with_scratch(
                    filtered,
                    src.as_ptr(),
                    cparams,
                    dont_split,
                    typesize,
                    is_leftover,
                    Some(codec_dict),
                    block_start,
                    blocksize,
                    block_idx as i32,
                    scratch,
                    limit,
                    format,
                )
                .map(|(block_len, _all_zero, _has_literal)| block_len)
            };

            // Each worker encodes a range of blocks. They are put together below, block by
            // block, so that the outcome is that of the serial path.
            let mut parts: Vec<EncodedBlocks> = Vec::new();
            if let Some((pool, threads)) = thread_pool_for_jobs(cparams.nthreads, nblocks) {
                let threads = threads as usize;
                parts.resize_with(threads, EncodedBlocks::default);
                pool.in_place_scope(|scope| {
                    for (worker_idx, part) in parts.iter_mut().enumerate() {
                        let encode_block = &encode_block;
                        let start = nblocks * worker_idx / threads;
                        let end = nblocks * (worker_idx + 1) / threads;
                        scope.spawn(move |_| part.encode(start..end, encode_block));
                    }
                });
            }
            let mut encoded = parts.iter().flat_map(|part| {
                let mut pos = 0;
                part.lens.iter().map(move |&len| part.block(&mut pos, len))
            });

            let mut compress_scratch: Vec<u8> = Vec::new();
            for block_idx in 0..nblocks {
                let bstart_offset = header_len + block_idx * 4;
                output[bstart_offset..bstart_offset + 4]
                    .copy_from_slice(&(output_pos as i32).to_le_bytes());

                let block = match encoded.next() {
                    Some(block) => block,
                    None => {
                        let limit = output_limit.map(|limit| limit.saturating_sub(output_pos));
                        encode_block(block_idx, &mut compress_scratch, limit)
                            .map(|len| &compress_scratch[..len])
                    }
                };
                let block = match block {
                    Ok(block) => block,
                    Err("Destination too small") => return memcpy_fallback(),
                    Err(err) => return raw_or_error(err),
                };
                let block_len = block.len();
                if ensure_len_with_budget(&mut output, output_pos + block_len, output_limit)
                    .is_err()
                {
                    return memcpy_fallback();
                }
                output[output_pos..output_pos + block_len].copy_from_slice(block);
                output_pos += block_len;
            }

            if output_pos > i32::MAX as usize
                || (raw_if_larger && output_pos > header_len + src.len())
            {
                return memcpy_fallback();
            }

            let blosc2_flags = BLOSC2_USEDICT;

            let header = ChunkHeader {
                version: format.version(),
                versionlz: codec_version_for_header(cparams.compcode),
                flags,
                typesize: cparams.typesize as u8,
                nbytes,
                blocksize: blocksize as i32,
                cbytes: output_pos as i32,
                filters: cparams.filters,
                filters_meta: cparams.filters_meta,
                udcompcode: udcompcode_for_header(cparams.compcode),
                compcode_meta: cparams.compcode_meta,
                blosc2_flags,
                ..Default::default()
            };
            format.write_header(&header, &mut output)?;

            output.truncate(output_pos);
            return Ok(CompressedChunk::Chunk(output));
        }
    }

    let mut output_pos = table_end;
    let mut all_zero_runs = true;
    let mut any_literal_stream = false;

    let block_len = |block_idx| blocksize.min(nbytes as usize - block_idx * blocksize);
    let stored_len = |block_idx| {
        let len = block_len(block_idx);
        stored_block_len(dont_split, len < blocksize, typesize, len)
    };
    let is_in_dest = dest.is_some();
    let mut own = Vec::new();
    let output = match dest {
        Some(dest) => dest,
        None => {
            // The blocks but the last one are alike.
            let max_len = table_end + (nblocks - 1) * stored_len(0) + stored_len(nblocks - 1);
            own = uninit_vec(output_limit.map_or(max_len, |limit| max_len.min(limit)));
            &mut own[..]
        }
    };

    // Threads take turns to place their blocks, which takes too much time for tiny ones.
    let has_tiny_blocks = has_many_tiny_blocks(blocksize, nblocks);
    // The output of Blizz depends on how much room is left, which is only known if the
    // blocks before are finished. C has one thread up to here, and no limit with several.
    let needs_limit = is_blizz && nbytes as usize / blocksize <= 1;
    let pool = if has_tiny_blocks || needs_limit {
        None
    } else {
        thread_pool_for_jobs(cparams.nthreads, nblocks)
    };
    if let Some((pool, threads)) = pool {
        // As in decompression, threads take the next block when they are done with one.
        // Tiny blocks go in runs, since looking for the place of each takes too much time.
        let blocks_per_run = (MIN_RUN_BYTES / blocksize)
            .min(nblocks / (4 * threads as usize))
            .max(1);
        let nruns = nblocks.div_ceil(blocks_per_run);
        let next_run = AtomicUsize::new(0);
        let placer = BlockPlacer {
            placement: Mutex::new(BlockPlacement {
                runs: vec![None; nruns],
                starts: Vec::with_capacity(nruns),
                end: table_end,
                outcome: Ok(()),
                all_zero: true,
                has_literal: false,
                unplaced: Vec::new(),
            }),
            progress: Condvar::new(),
            blocks_per_run,
            run_bytes: blocks_per_run * blocksize,
            output_addr: output.as_mut_ptr() as usize,
            limit: output_limit.map_or(output.len(), |limit| limit.min(output.len())),
            table_start: header_len,
        };
        assert!(table_end <= placer.limit);
        // A callback can use rayon itself. The thread may then start another one of these jobs
        // while it waits, which must not wait for the block that this thread is at.
        let has_callbacks = cparams.prefilter.is_some()
            || !core_builtin_codec(cparams.compcode)
            || !only_builtin_filters(cparams);
        pool.in_place_scope(|scope| {
            for worker_idx in 0..threads as usize {
                let (next_run, placer) = (&next_run, &placer);
                scope.spawn(move |_| {
                    let _guard = StopOnPanic(placer);
                    with_compress_scratch(
                        cparams,
                        blocksize,
                        |buf1, buf2, finished, prefilter_buf| {
                            let mut waiting: Vec<WaitingRun> = Vec::new();
                            loop {
                                let run_idx = next_run.fetch_add(1, Ordering::Relaxed);
                                if run_idx >= nruns {
                                    break;
                                }
                                let last = waiting.last().and_then(|run| run.blocks.last());
                                let run_start = last.map_or(0, |block| block.end);
                                let mut pos = run_start;
                                let mut blocks = Vec::with_capacity(blocks_per_run);
                                let mut run = FinishedRun {
                                    len: 0,
                                    outcome: Ok(()),
                                    all_zero: true,
                                    has_literal: false,
                                };
                                let first_block = run_idx * blocks_per_run;
                                for block_idx in
                                    first_block..(first_block + blocks_per_run).min(nblocks)
                                {
                                    let start = block_idx * blocksize;
                                    let len = block_len(block_idx);
                                    ensure_scratch_len_uninit(
                                        finished,
                                        pos + stored_len(block_idx),
                                    );
                                    match compress_block_with_scratch(
                                        src,
                                        &src[start..start + len],
                                        delta_ref,
                                        start,
                                        blocksize,
                                        len < blocksize,
                                        cparams,
                                        dont_split,
                                        typesize,
                                        schunk_typesize,
                                        buf1,
                                        buf2,
                                        prefilter_buf,
                                        &mut finished[pos..],
                                        worker_idx as i32,
                                        None,
                                        format,
                                    ) {
                                        Ok((len, all_zero, has_literal)) => {
                                            blocks.push(pos..pos + len);
                                            pos += len;
                                            run.all_zero &= all_zero;
                                            run.has_literal |= has_literal;
                                        }
                                        Err(err) => {
                                            run.outcome = Err(err);
                                            break;
                                        }
                                    }
                                }
                                run.len = pos - run_start;
                                if run.outcome.is_ok() {
                                    waiting.push(WaitingRun { run_idx, blocks });
                                }
                                if !placer.add(run_idx, run, &mut waiting, finished) {
                                    next_run.store(nruns, Ordering::Relaxed);
                                    break;
                                }
                            }
                            placer.finish(waiting, finished, !has_callbacks);
                        },
                    );
                });
            }
        });

        let mut placement = placer.placement.lock().unwrap();
        match placement.outcome {
            Ok(()) => {}
            Err("Destination too small") => {
                return maybe_memcpy_fallback_for_budget(
                    src,
                    flags,
                    blocksize,
                    output_limit,
                    format,
                )
                .ok_or("Destination too small");
            }
            Err(err) => return raw_or_error(err),
        }
        for (run, finished) in std::mem::take(&mut placement.unplaced) {
            placer.place_run(&run, placement.starts[run.run_idx], &finished);
        }
        output_pos = placement.end;
        all_zero_runs = placement.all_zero;
        any_literal_stream = placement.has_literal;
    } else {
        // Serial path: the blocks are compressed right into their place.
        let encoded = with_compress_scratch(
            cparams,
            blocksize,
            |buf1, buf2, compress_buf, prefilter_buf| {
                for block_idx in 0..nblocks {
                    let block_start = block_idx * blocksize;
                    let len = block_len(block_idx);

                    let bstart_offset = header_len + block_idx * 4;
                    output[bstart_offset..bstart_offset + 4]
                        .copy_from_slice(&(output_pos as i32).to_le_bytes());

                    let mut encode = |place: &mut [u8]| {
                        compress_block_with_scratch(
                            src,
                            &src[block_start..block_start + len],
                            delta_ref,
                            block_start,
                            blocksize,
                            len < blocksize,
                            cparams,
                            dont_split,
                            typesize,
                            schunk_typesize,
                            buf1,
                            buf2,
                            prefilter_buf,
                            place,
                            0,
                            output_limit.map(|limit| limit.saturating_sub(output_pos)),
                            format,
                        )
                    };
                    let room = stored_len(block_idx);
                    let place = &mut output[output_pos..];
                    let (block_len, all_zero, has_literal) = if place.len() >= room {
                        encode(place)?
                    } else {
                        // The block may still fit once it is compressed.
                        ensure_scratch_len_uninit(compress_buf, room);
                        let block = encode(compress_buf)?;
                        place
                            .get_mut(..block.0)
                            .ok_or("Destination too small")?
                            .copy_from_slice(&compress_buf[..block.0]);
                        block
                    };
                    output_pos += block_len;
                    all_zero_runs &= all_zero;
                    any_literal_stream |= has_literal;
                }
                Ok(())
            },
        );
        match encoded {
            Ok(()) => {}
            Err("Destination too small") => {
                return maybe_memcpy_fallback_for_budget(
                    src,
                    flags,
                    blocksize,
                    output_limit,
                    format,
                )
                .ok_or("Destination too small");
            }
            Err(err) => return raw_or_error(err),
        }
    }

    all_zero_runs = all_zero_runs && filtered_zeros_decode_to_zeros(src, cparams);

    let memcpyed_len = header_len + src.len();
    // cbytes and the block offsets are i32. C never gets here because destsize is an i32
    // too, so it falls back to memcpy; without an output limit do the same.
    if output_pos > i32::MAX as usize && !all_zero_runs {
        return Ok(CompressedChunk::Raw {
            flags: flags | BLOSC_MEMCPYED,
            blocksize,
            format,
        });
    }

    // C keeps a Blizz chunk of any size that fits.
    let should_memcpy_oversized_chunk = (output_limit.is_some() && !is_blizz)
        || (any_literal_stream && codecs::is_known_zfp_codec(cparams.compcode));
    if !all_zero_runs
        && ((should_memcpy_oversized_chunk && output_pos >= memcpyed_len)
            || (raw_if_larger && output_pos > memcpyed_len))
    {
        if let Some(memcpyed) =
            maybe_memcpy_fallback_for_budget(src, flags, blocksize, output_limit, format)
        {
            return Ok(memcpyed);
        }
    }

    // Handle special case: all blocks are zero runs
    let mut blosc2_flags = 0u8;
    if all_zero_runs {
        blosc2_flags |= BLOSC2_SPECIAL_ZERO << 4;
        output_pos = header_len;
    } else {
        filters_can_be_undone?;
    }

    let header = ChunkHeader {
        version: format.version(),
        versionlz: codec_version_for_header(cparams.compcode),
        flags,
        typesize: cparams.typesize as u8,
        nbytes,
        blocksize: blocksize as i32,
        cbytes: output_pos as i32,
        filters: cparams.filters,
        filters_meta: cparams.filters_meta,
        udcompcode: udcompcode_for_header(cparams.compcode),
        compcode_meta: cparams.compcode_meta,
        blosc2_flags,
        ..Default::default()
    };
    format.write_header(&header, output)?;

    if is_in_dest {
        return Ok(CompressedChunk::Written(output_pos));
    }
    own.truncate(output_pos);
    Ok(CompressedChunk::Chunk(own))
}

/// Compress a slice of input buffers in parallel when `cparams.nthreads > 1`,
/// returning one Blosc2 chunk per input. Each call shares the supplied parameters
/// but compresses each chunk single-threaded.
pub fn compress_many(buffers: &[&[u8]], cparams: &CParams) -> Result<Vec<Vec<u8>>, &'static str> {
    if let Some((pool, _)) = thread_pool_for_jobs(cparams.nthreads, buffers.len()) {
        pool.install(|| {
            buffers
                .par_iter()
                .map(|buffer| {
                    validate_cparams(cparams, buffer.len())?;
                    let per_chunk_params = CParams {
                        // Not the one for a single thread: the chunk does not depend on
                        // how many buffers there are.
                        blocksize: compute_blocksize(cparams, buffer.len() as i32),
                        nthreads: 1,
                        ..cparams.clone()
                    };
                    compress(buffer, &per_chunk_params)
                })
                .collect()
        })
    } else {
        buffers
            .iter()
            .map(|buffer| compress(buffer, cparams))
            .collect()
    }
}

/// Validate variable-length-block compression inputs and return the total payload size in bytes.
fn validate_vl_inputs(blocks: &[&[u8]], cparams: &CParams) -> Result<usize, &'static str> {
    if blocks.is_empty() {
        return Err("VL-block input cannot be empty");
    }
    if blocks.len() > BLOSC2_MAXBLOCKSIZE {
        return Err("Too many VL-blocks");
    }
    let mut total = 0usize;
    for block in blocks {
        if block.is_empty() {
            return Err("VL-blocks cannot be empty");
        }
        total = total
            .checked_add(block.len())
            .ok_or("VL-block input too large")?;
    }
    let mut validation_cparams = cparams.clone();
    validation_cparams.use_dict = false;
    validate_cparams(&validation_cparams, total)?;
    Ok(total)
}

/// Apply the prefilter and forward filter pipeline to each variable-length block independently.
///
/// `first_block_idx` is the index in the chunk of the first of `blocks`.
fn filtered_vl_blocks(
    blocks: &[&[u8]],
    cparams: &CParams,
    schunk_typesize: Option<usize>,
    max_blocksize: usize,
    first_block_idx: usize,
    tid: i32,
) -> Result<Vec<Vec<u8>>, &'static str> {
    let typesize = cparams.typesize as usize;
    let filters_are_noop =
        filters_effectively_noop(&cparams.filters, &cparams.filters_meta, typesize);
    let single_shuffle = single_shuffle_filter(&cparams.filters, &cparams.filters_meta, typesize);
    let mut scratch: Vec<u8> = Vec::new();
    let mut out: Vec<Vec<u8>> = Vec::with_capacity(blocks.len());
    let mut prefilter_scratch = Vec::new();
    for (block_idx, block) in (first_block_idx..).zip(blocks) {
        let mut skip_filters = false;
        let block = if let Some(filtered) = apply_prefilter(
            cparams,
            block,
            0,
            max_blocksize.max(1),
            &mut prefilter_scratch,
            tid,
            false,
            None,
        )? {
            skip_filters = filtered.skip_filters;
            filtered.data
        } else {
            *block
        };
        if filters_are_noop || skip_filters {
            out.push(block.to_vec());
            continue;
        }
        if let Some(shuffle_typesize) = single_shuffle {
            let mut filtered = vec![0u8; block.len()];
            filters::shuffle(shuffle_typesize, block, &mut filtered);
            out.push(filtered);
            continue;
        }
        let mut buf1 = vec![0u8; block.len()];
        scratch.resize(block.len(), 0);
        let filter_cparams = filter_cparams_context(cparams, max_blocksize as i32);
        let selected = filters::apply_filter_pipeline_for_compression_with_schunk_typesize(
            block,
            &mut buf1,
            &mut scratch[..block.len()],
            &cparams.filters,
            &cparams.filters_meta,
            typesize,
            0,
            None,
            Some(filters::FilterPipelineContext {
                cparams: Some(&filter_cparams),
                dparams: None,
                chunk: filters::FilterChunkContext {
                    schunk: cparams.schunk,
                    nchunk: cparams.nchunk,
                    nblock: block_idx as i32,
                    block_offset: 0,
                    blocksize: max_blocksize,
                    bsize: block.len(),
                },
                b2nd_metalayer: cparams.b2nd_metalayer.as_deref(),
                user_data: cparams.prefilter_user_data,
            }),
            schunk_typesize,
        );
        match selected {
            1 => out.push(buf1),
            2 => {
                std::mem::swap(&mut buf1, &mut scratch);
                buf1.truncate(block.len());
                out.push(buf1);
            }
            _ => return Err("Filter pipeline failed"),
        }
    }
    Ok(out)
}

/// Codec-encode a single filtered VL block (with optional shared dictionary), prefixed by its uncompressed size.
fn compress_filtered_vl_block(
    filtered: &[u8],
    chunk_source: *const u8,
    cparams: &CParams,
    max_blocksize: usize,
    block_idx: i32,
    dict: Option<codecs::CodecDict<'_>>,
) -> Result<Vec<u8>, &'static str> {
    let max_out = if cparams.compcode == BLOSC_BLIZZ {
        // The room has an influence on what Blizz tries, so give it as much as C does.
        filtered.len()
    } else {
        filtered.len() + (filtered.len() / 255) + 32
    };
    let mut compressed = vec![0u8; max_out];
    let cbytes = match dict {
        Some(dict) => codecs::compress_block_with_chunk_dict(
            cparams.compcode,
            cparams.clevel,
            filtered,
            &mut compressed[..max_out],
            dict,
        ),
        None => {
            let codec_cparams = codec_cparams_context(cparams, max_blocksize as i32);
            let chunk_source = chunk_source as usize;
            let block_offset = if chunk_source == 0 {
                // C-Blosc2 initializes VL compression contexts with
                // context->src == NULL, and passes that value as the C ABI
                // codec `chunk` argument. The codec adapter derives its
                // fallback argument as input - block_offset, so make that
                // fallback null for VL compression when no context source is
                // available.
                filtered.as_ptr() as usize
            } else {
                0
            };
            codecs::compress_block_with_context(
                cparams.compcode,
                cparams.clevel,
                cparams.compcode_meta,
                filtered,
                &mut compressed[..max_out],
                Some(codecs::CodecCallbackContext {
                    compcode: cparams.compcode,
                    complib: None,
                    meta: cparams.compcode_meta,
                    clevel: cparams.clevel,
                    cparams: Some(&codec_cparams),
                    dparams: None,
                    chunk: codecs::CodecChunkContext {
                        schunk: cparams.schunk,
                        nchunk: cparams.nchunk,
                        nblock: block_idx,
                        chunk_source,
                        block_offset,
                        blocksize: max_blocksize,
                        bsize: filtered.len(),
                    },
                    b2nd_metalayer: cparams.b2nd_metalayer.as_deref(),
                    user_data: cparams.prefilter_user_data,
                }),
            )
        }
    };

    let mut out = Vec::with_capacity(4 + filtered.len());
    out.extend_from_slice(&(filtered.len() as i32).to_le_bytes());
    if cbytes < 0 {
        return Err("Codec compression failed");
    }
    if cparams.clevel == 0 || cbytes == 0 || cbytes as usize >= filtered.len() {
        out.extend_from_slice(filtered);
    } else {
        out.extend_from_slice(&compressed[..cbytes as usize]);
    }
    Ok(out)
}

/// Filter and codec-encode a single VL block end-to-end (no dictionary path).
fn compress_vl_block(
    block: &[u8],
    cparams: &CParams,
    schunk_typesize: Option<usize>,
    max_blocksize: usize,
    block_idx: i32,
    tid: i32,
) -> Result<Vec<u8>, &'static str> {
    let filtered = filtered_vl_blocks(
        &[block],
        cparams,
        schunk_typesize,
        max_blocksize,
        block_idx as usize,
        tid,
    )?;
    compress_filtered_vl_block(
        &filtered[0],
        std::ptr::null(),
        cparams,
        max_blocksize,
        block_idx,
        None,
    )
}

/// Compress independent variable-length blocks into one Blosc2 VL-block chunk.
///
/// Each VL block is filtered and compressed independently with block offset 0.
pub fn compress_vl_blocks(blocks: &[&[u8]], cparams: &CParams) -> Result<Vec<u8>, &'static str> {
    compress_vl_blocks_with_output_limit(blocks, cparams, None)
}

/// Backwards-compatible alias for [`compress_vl_blocks`].
pub fn vlcompress(blocks: &[&[u8]], cparams: &CParams) -> Result<Vec<u8>, &'static str> {
    compress_vl_blocks(blocks, cparams)
}

fn compress_vl_blocks_with_output_limit(
    blocks: &[&[u8]],
    cparams: &CParams,
    output_limit: Option<usize>,
) -> Result<Vec<u8>, &'static str> {
    let total_nbytes = validate_vl_inputs(blocks, cparams)?;
    let schunk_typesize = schunk_filter_typesize(cparams.schunk, cparams.typesize);
    let normalized_cparams = normalized_cparams(cparams);
    let cparams = &normalized_cparams;
    let max_blocksize = blocks.iter().map(|block| block.len()).max().unwrap_or(1);
    let header_len = BLOSC_EXTENDED_HEADER_LENGTH;
    let bstarts_len = blocks.len() * 4;
    let table_end = header_len
        .checked_add(bstarts_len)
        .ok_or("Invalid VL-block table size")?;
    check_output_budget(table_end, output_limit)?;

    let mut flags = BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE;
    flags |= compcode_to_compformat(cparams.compcode) << 5;
    flags |= compute_filter_flags(&cparams.filters) & BLOSC_DODELTA;
    flags |= BLOSC_DONT_SPLIT;

    let can_use_dict = cparams.use_dict
        && cparams.clevel > 0
        && blocks.len() >= 8
        && total_nbytes / blocks.len() >= 16;
    let filtered_blocks = if can_use_dict {
        Some(filtered_vl_blocks(
            blocks,
            cparams,
            schunk_typesize,
            max_blocksize,
            0,
            0,
        )?)
    } else {
        None
    };
    let dict = filtered_blocks.as_ref().and_then(|filtered| {
        let training_buffer_len = total_nbytes;
        let training_buffer = dictionary_training_buffer(filtered, training_buffer_len)?;
        let zstd_sample_sizes: Vec<usize> = filtered.iter().map(Vec::len).collect();
        build_codec_dictionary(
            &training_buffer,
            total_nbytes,
            cparams.compcode,
            total_nbytes,
            &zstd_sample_sizes,
        )
    });
    let dict = dict.as_deref().map(codecs::CodecDict::new);

    let pool = thread_pool_for_jobs(cparams.nthreads, blocks.len()).map(|(pool, _)| pool);
    let compressed_blocks: Vec<Vec<u8>> = match (filtered_blocks.as_ref(), dict, pool) {
        (Some(filtered_blocks), Some(dict), Some(pool)) => pool.install(|| {
            filtered_blocks
                .par_iter()
                .enumerate()
                .map(|(idx, block)| {
                    compress_filtered_vl_block(
                        block,
                        std::ptr::null(),
                        cparams,
                        max_blocksize,
                        idx as i32,
                        Some(dict),
                    )
                })
                .collect::<Result<Vec<_>, _>>()
        })?,
        (Some(filtered_blocks), Some(dict), None) => filtered_blocks
            .iter()
            .enumerate()
            .map(|(idx, block)| {
                compress_filtered_vl_block(
                    block,
                    std::ptr::null(),
                    cparams,
                    max_blocksize,
                    idx as i32,
                    Some(dict),
                )
            })
            .collect::<Result<Vec<_>, _>>()?,
        (_, _, Some(pool)) => pool.install(|| {
            blocks
                .par_iter()
                .enumerate()
                .map(|(idx, block)| {
                    compress_vl_block(
                        block,
                        cparams,
                        schunk_typesize,
                        max_blocksize,
                        idx as i32,
                        rayon::current_thread_index().unwrap_or(0) as i32,
                    )
                })
                .collect::<Result<Vec<_>, _>>()
        })?,
        _ => blocks
            .iter()
            .enumerate()
            .map(|(idx, block)| {
                compress_vl_block(
                    block,
                    cparams,
                    schunk_typesize,
                    max_blocksize,
                    idx as i32,
                    0,
                )
            })
            .collect::<Result<Vec<_>, _>>()?,
    };

    let dict_section_len = dict.map_or(0, |dict| 4 + dict.len());
    check_output_budget(
        table_end
            .checked_add(dict_section_len)
            .ok_or("Invalid dictionary size")?,
        output_limit,
    )?;

    let total_cbytes = compressed_blocks.iter().try_fold(
        header_len + bstarts_len + dict_section_len,
        |acc, block| {
            acc.checked_add(block.len())
                .ok_or("VL-block chunk too large")
        },
    )?;
    if total_cbytes > i32::MAX as usize {
        return Err("VL-block chunk too large");
    }
    check_output_budget(total_cbytes, output_limit)?;

    // Every VL block is decoded through the filters, also if the codec did not shrink it.
    filters::check_filters_can_be_undone(
        &cparams.filters,
        &cparams.filters_meta,
        cparams.b2nd_metalayer.as_deref(),
    )?;

    let mut output = vec![0u8; total_cbytes];
    let mut output_pos = header_len + bstarts_len;
    if let Some(dict) = dict {
        output[output_pos..output_pos + 4].copy_from_slice(&(dict.len() as i32).to_le_bytes());
        output_pos += 4;
        output[output_pos..output_pos + dict.len()].copy_from_slice(dict.bytes());
        output_pos += dict.len();
    }
    for (idx, block) in compressed_blocks.iter().enumerate() {
        let bstart_offset = header_len + idx * 4;
        output[bstart_offset..bstart_offset + 4]
            .copy_from_slice(&(output_pos as i32).to_le_bytes());
        output[output_pos..output_pos + block.len()].copy_from_slice(block);
        output_pos += block.len();
    }

    let header = ChunkHeader {
        version: BLOSC2_VERSION_FORMAT_VL_BLOCKS,
        versionlz: codec_version_for_header(cparams.compcode),
        flags,
        typesize: cparams.typesize as u8,
        nbytes: total_nbytes as i32,
        blocksize: blocks.len() as i32,
        cbytes: total_cbytes as i32,
        filters: cparams.filters,
        filters_meta: cparams.filters_meta,
        udcompcode: udcompcode_for_header(cparams.compcode),
        compcode_meta: cparams.compcode_meta,
        blosc2_flags: if dict.is_some() { BLOSC2_USEDICT } else { 0 },
        blosc2_flags2: BLOSC2_VL_BLOCKS,
    };
    header.try_write(&mut output[..BLOSC_EXTENDED_HEADER_LENGTH])?;
    Ok(output)
}

/// Decompress a single block from chunk data. Returns decompressed block bytes.
///
/// `block_limits` comes from [`validate_block_layout`]; without it the block table is scanned.
#[allow(clippy::too_many_arguments)]
fn decompress_block_data(
    chunk: &[u8],
    block_idx: usize,
    block_start: usize,
    bsize: usize,
    blocksize: usize,
    is_leftover: bool,
    header: &ChunkHeader,
    dref: Option<&[u8]>,
    dict: Option<codecs::CodecDict<'_>>,
    dparams: &DParams,
    block_limits: Option<&[usize]>,
) -> Result<Vec<u8>, &'static str> {
    let typesize = header.typesize as usize;
    let dont_split = header.dont_split();
    let compcode = header.compcode();
    let header_len = header.header_len();
    let chunk_limit = header.cbytes as usize;
    let nblocks = if header.vl_blocks() {
        header.blocksize as usize
    } else {
        header.nblocks()
    };

    // Read block start offset
    let bstart_pos = header_len + block_idx * 4;
    let bstart_end = bstart_pos
        .checked_add(4)
        .ok_or("Invalid block table offset")?;
    if bstart_end > chunk_limit {
        return Err("Chunk too small for bstarts");
    }
    let src_pos_i32 = i32::from_le_bytes(chunk[bstart_pos..bstart_end].try_into().unwrap());
    if src_pos_i32 < 0 {
        return Err("Invalid negative block offset");
    }
    let mut src_pos = src_pos_i32 as usize;
    if src_pos > chunk_limit {
        return Err("Invalid block offset");
    }
    if let Some(dict) = dict {
        let min_block_start = header_len
            .checked_add(nblocks.checked_mul(4).ok_or("Invalid block table size")?)
            .and_then(|pos| pos.checked_add(4))
            .and_then(|pos| pos.checked_add(dict.len()))
            .ok_or("Invalid dictionary size")?;
        if src_pos < min_block_start {
            return Err("Invalid dictionary block offset");
        }
    }

    let block_limit = match block_limits {
        Some(limits) => *limits.get(block_idx).ok_or("Invalid block index")?,
        None => compressed_block_limit(chunk, header, src_pos, nblocks)?,
    };

    let nstreams = decoded_stream_count(dont_split, is_leftover, typesize, bsize)?;
    let neblock = bsize / nstreams;

    let mut buf1 = vec![0u8; bsize];
    let mut buf2 = vec![0u8; bsize];

    // Decompress each stream into buf1
    for stream_idx in 0..nstreams {
        let dest_start = stream_idx * neblock;

        let stream_size_end = src_pos.checked_add(4).ok_or("Invalid stream size offset")?;
        if stream_size_end > block_limit {
            return Err("Chunk truncated reading stream size");
        }
        let cbytes = i32::from_le_bytes(chunk[src_pos..stream_size_end].try_into().unwrap());
        src_pos = stream_size_end;

        if cbytes == 0 {
            buf1[dest_start..dest_start + neblock].fill(0);
        } else if cbytes < 0 {
            if cbytes < -255 {
                return Err("Invalid run encoding");
            }
            let val = (-cbytes) as u8;
            if src_pos < block_limit && chunk[src_pos] & 0x01 != 0 {
                buf1[dest_start..dest_start + neblock].fill(val);
                src_pos += 1;
            } else {
                return Err("Invalid run encoding");
            }
        } else if cbytes as usize == neblock {
            let block_end = src_pos
                .checked_add(neblock)
                .ok_or("Invalid memcpyed block size")?;
            if block_end > block_limit {
                return Err("Chunk truncated reading memcpyed block");
            }
            buf1[dest_start..dest_start + neblock].copy_from_slice(&chunk[src_pos..block_end]);
            src_pos = block_end;
        } else {
            let block_end = src_pos
                .checked_add(cbytes as usize)
                .ok_or("Invalid compressed block size")?;
            if block_end > block_limit {
                return Err("Chunk truncated reading compressed block");
            }
            let cdata = &chunk[src_pos..block_end];
            let codec_dparams = codec_dparams_context(dparams);
            let dsize = match dict {
                Some(dict) => codecs::decompress_block_with_chunk_dict(
                    compcode,
                    cdata,
                    &mut buf1[dest_start..dest_start + neblock],
                    dict,
                ),
                None => codecs::decompress_block_with_context(
                    compcode,
                    header.compcode_meta,
                    cdata,
                    &mut buf1[dest_start..dest_start + neblock],
                    Some(codecs::CodecCallbackContext {
                        compcode,
                        complib: None,
                        meta: header.compcode_meta,
                        clevel: 0,
                        cparams: None,
                        dparams: Some(&codec_dparams),
                        chunk: codecs::CodecChunkContext {
                            schunk: dparams.schunk,
                            nchunk: dparams.nchunk,
                            nblock: block_idx as i32,
                            chunk_source: chunk.as_ptr() as usize,
                            block_offset: block_start,
                            blocksize,
                            bsize,
                        },
                        b2nd_metalayer: dparams.b2nd_metalayer.as_deref(),
                        user_data: dparams.postfilter_user_data,
                    }),
                ),
            };
            if dsize < 0 || dsize as usize != neblock {
                return Err("Codec decompression failed");
            }
            src_pos += cbytes as usize;
        }
    }
    if src_pos != block_limit {
        return Err("Invalid block stream length");
    }

    // Apply backward filter pipeline
    let dref_end = blocksize.min(dref.map_or(0, |d| d.len()));
    let actual_dref = dref.map(|d| &d[..dref_end]);
    let filter_dparams = filter_dparams_context(dparams);
    let result_buf = filters::apply_filter_pipeline_for_decompression_with_schunk_typesize(
        &mut buf1[..bsize],
        &mut buf2[..bsize],
        bsize,
        &header.filters,
        &header.filters_meta,
        header.version,
        typesize,
        block_start,
        actual_dref,
        1,
        Some(filters::FilterPipelineContext {
            cparams: None,
            dparams: Some(&filter_dparams),
            chunk: filters::FilterChunkContext {
                schunk: dparams.schunk,
                nchunk: dparams.nchunk,
                nblock: block_idx as i32,
                block_offset: block_start,
                blocksize,
                bsize,
            },
            b2nd_metalayer: dparams.b2nd_metalayer.as_deref(),
            user_data: dparams.postfilter_user_data,
        }),
        schunk_filter_typesize(dparams.schunk, dparams.typesize),
    );

    let result = if result_buf == 1 {
        &buf1[..bsize]
    } else if result_buf == 2 {
        &buf2[..bsize]
    } else {
        return Err("Filter pipeline failed");
    };
    let mut out = vec![0u8; result.len()];
    apply_postfilter(dparams, result, &mut out, block_start, block_idx, 0)?;
    Ok(out)
}

/// Decompress a single block directly into `dest`, reusing caller-provided scratch buffers.
///
/// Applies the backward filter pipeline and optional postfilter. `dref` carries the
/// decoded contents of block 0 when delta filtering is active. `block_limit` is the end of
/// the block's compressed payload, from [`validate_block_layout`].
#[allow(clippy::too_many_arguments)]
fn decompress_block_into(
    chunk: &[u8],
    block_idx: usize,
    block_start: usize,
    dest: &mut [u8],
    blocksize: usize,
    is_leftover: bool,
    header: &ChunkHeader,
    dref: Option<&[u8]>,
    dict: Option<codecs::CodecDict<'_>>,
    dparams: &DParams,
    scratch1: &mut [u8],
    scratch2: &mut [u8],
    tid: i32,
    block_limit: usize,
) -> Result<(), &'static str> {
    let bsize = dest.len();

    let typesize = header.typesize as usize;
    let dont_split = header.dont_split();
    let compcode = header.compcode();
    let header_len = header.header_len();
    let chunk_limit = header.cbytes as usize;
    let nblocks = if header.vl_blocks() {
        header.blocksize as usize
    } else {
        header.nblocks()
    };

    let bstart_pos = header_len + block_idx * 4;
    let bstart_end = bstart_pos
        .checked_add(4)
        .ok_or("Invalid block table offset")?;
    if bstart_end > chunk_limit {
        return Err("Chunk too small for bstarts");
    }
    let src_pos_i32 = i32::from_le_bytes(chunk[bstart_pos..bstart_end].try_into().unwrap());
    if src_pos_i32 < 0 {
        return Err("Invalid negative block offset");
    }
    let mut src_pos = src_pos_i32 as usize;
    if src_pos > block_limit || block_limit > chunk_limit {
        return Err("Invalid block offset");
    }
    if let Some(dict) = dict {
        let min_block_start = header_len
            .checked_add(nblocks.checked_mul(4).ok_or("Invalid block table size")?)
            .and_then(|pos| pos.checked_add(4))
            .and_then(|pos| pos.checked_add(dict.len()))
            .ok_or("Invalid dictionary size")?;
        if src_pos < min_block_start {
            return Err("Invalid dictionary block offset");
        }
    }

    let nstreams = decoded_stream_count(dont_split, is_leftover, typesize, bsize)?;
    let neblock = bsize / nstreams;
    let filters_are_noop =
        filters_effectively_noop(&header.filters, &header.filters_meta, typesize);
    let single_shuffle = single_shuffle_filter(&header.filters, &header.filters_meta, typesize);
    // A postfilter gets a `dest` that is as the caller left it.
    let decode_to_dest = filters_are_noop && dparams.postfilter.is_none();
    if !decode_to_dest && (scratch1.len() < bsize || scratch2.len() < bsize) {
        return Err("Scratch buffer too small");
    }

    let filtered = if decode_to_dest {
        &mut dest[..bsize]
    } else {
        &mut scratch1[..bsize]
    };

    for stream_idx in 0..nstreams {
        let dest_start = stream_idx * neblock;

        let stream_size_end = src_pos.checked_add(4).ok_or("Invalid stream size offset")?;
        if stream_size_end > block_limit {
            return Err("Chunk truncated reading stream size");
        }
        let cbytes = i32::from_le_bytes(chunk[src_pos..stream_size_end].try_into().unwrap());
        src_pos = stream_size_end;

        if cbytes == 0 {
            filtered[dest_start..dest_start + neblock].fill(0);
        } else if cbytes < 0 {
            if cbytes < -255 {
                return Err("Invalid run encoding");
            }
            let val = (-cbytes) as u8;
            if src_pos < block_limit && chunk[src_pos] & 0x01 != 0 {
                filtered[dest_start..dest_start + neblock].fill(val);
                src_pos += 1;
            } else {
                return Err("Invalid run encoding");
            }
        } else if cbytes as usize == neblock {
            let block_end = src_pos
                .checked_add(neblock)
                .ok_or("Invalid memcpyed block size")?;
            if block_end > block_limit {
                return Err("Chunk truncated reading memcpyed block");
            }
            filtered[dest_start..dest_start + neblock].copy_from_slice(&chunk[src_pos..block_end]);
            src_pos = block_end;
        } else {
            let block_end = src_pos
                .checked_add(cbytes as usize)
                .ok_or("Invalid compressed block size")?;
            if block_end > block_limit {
                return Err("Chunk truncated reading compressed block");
            }
            let cdata = &chunk[src_pos..block_end];
            if !decode_to_dest && !supported_core_or_static_codec(compcode) {
                // A registered codec may claim more bytes than it wrote; do not give it
                // what an earlier chunk left in the scratch buffer.
                filtered[dest_start..dest_start + neblock].fill(0);
            }
            let codec_dparams = codec_dparams_context(dparams);
            let dsize = match dict {
                Some(dict) => codecs::decompress_block_with_chunk_dict(
                    compcode,
                    cdata,
                    &mut filtered[dest_start..dest_start + neblock],
                    dict,
                ),
                None => codecs::decompress_block_with_context(
                    compcode,
                    header.compcode_meta,
                    cdata,
                    &mut filtered[dest_start..dest_start + neblock],
                    Some(codecs::CodecCallbackContext {
                        compcode,
                        complib: None,
                        meta: header.compcode_meta,
                        clevel: 0,
                        cparams: None,
                        dparams: Some(&codec_dparams),
                        chunk: codecs::CodecChunkContext {
                            schunk: dparams.schunk,
                            nchunk: dparams.nchunk,
                            nblock: block_idx as i32,
                            chunk_source: chunk.as_ptr() as usize,
                            block_offset: block_start,
                            blocksize,
                            bsize,
                        },
                        b2nd_metalayer: dparams.b2nd_metalayer.as_deref(),
                        user_data: dparams.postfilter_user_data,
                    }),
                ),
            };
            if dsize < 0 || dsize as usize != neblock {
                return Err("Codec decompression failed");
            }
            src_pos += cbytes as usize;
        }
    }
    if src_pos != block_limit {
        return Err("Invalid block stream length");
    }

    if decode_to_dest {
        return Ok(());
    }
    if filters_are_noop {
        return apply_postfilter(
            dparams,
            &scratch1[..bsize],
            dest,
            block_start,
            block_idx,
            tid,
        );
    }

    let schunk_typesize = schunk_filter_typesize(dparams.schunk, dparams.typesize);
    if dparams.postfilter.is_none() {
        if let Some(pass) = filters::SinglePass::new(
            &header.filters,
            &header.filters_meta,
            typesize,
            dparams.schunk != 0,
            schunk_typesize,
        ) {
            pass.undo(&scratch1[..bsize], dest, header.version);
            return Ok(());
        }
    }

    if let Some(shuffle_typesize) = single_shuffle {
        if dparams.postfilter.is_some() {
            filters::unshuffle(shuffle_typesize, &scratch1[..bsize], &mut scratch2[..bsize]);
            let input = &scratch2[..bsize];
            apply_postfilter(dparams, input, dest, block_start, block_idx, tid)?;
        } else {
            filters::unshuffle(shuffle_typesize, &scratch1[..bsize], dest);
        }
        return Ok(());
    }

    let dref_end = blocksize.min(dref.map_or(0, |d| d.len()));
    let actual_dref = dref.map(|d| &d[..dref_end]);
    let filter_dparams = filter_dparams_context(dparams);
    let result_buf = filters::apply_filter_pipeline_for_decompression_with_schunk_typesize(
        &mut scratch1[..bsize],
        &mut scratch2[..bsize],
        bsize,
        &header.filters,
        &header.filters_meta,
        header.version,
        typesize,
        block_start,
        actual_dref,
        1,
        Some(filters::FilterPipelineContext {
            cparams: None,
            dparams: Some(&filter_dparams),
            chunk: filters::FilterChunkContext {
                schunk: dparams.schunk,
                nchunk: dparams.nchunk,
                nblock: block_idx as i32,
                block_offset: block_start,
                blocksize,
                bsize,
            },
            b2nd_metalayer: dparams.b2nd_metalayer.as_deref(),
            user_data: dparams.postfilter_user_data,
        }),
        schunk_typesize,
    );

    let input = match result_buf {
        1 => &scratch1[..bsize],
        2 => &scratch2[..bsize],
        _ => return Err("Filter pipeline failed"),
    };
    apply_postfilter(dparams, input, dest, block_start, block_idx, tid)?;
    Ok(())
}

/// Stored data has no dictionary, but older versions of C-Blosc2 left the flag on when data
/// with a dictionary did not compress.
fn has_embedded_dictionary(header: &ChunkHeader) -> bool {
    header.use_dict() && !header.memcpyed()
}

/// Extract the embedded codec dictionary slice, or `Ok(None)` if the chunk does not carry one.
fn embedded_codec_dictionary<'a>(
    chunk: &'a [u8],
    header: &ChunkHeader,
) -> Result<Option<&'a [u8]>, &'static str> {
    if !has_embedded_dictionary(header) {
        return Ok(None);
    }
    let (dict_size_end, dict_end) = embedded_dictionary_span(chunk, header)?;
    Ok(Some(&chunk[dict_size_end..dict_end]))
}

fn embedded_payload_start(chunk: &[u8], header: &ChunkHeader) -> Result<usize, &'static str> {
    if !has_embedded_dictionary(header) {
        return Ok(header.header_len());
    }
    let (_, dict_end) = embedded_dictionary_span(chunk, header)?;
    match header.special_type() {
        BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_NAN | BLOSC2_SPECIAL_UNINIT => Ok(dict_end),
        _ => Ok(header.header_len()),
    }
}

fn embedded_dictionary_span(
    chunk: &[u8],
    header: &ChunkHeader,
) -> Result<(usize, usize), &'static str> {
    let nblocks = if header.special_type() != BLOSC2_NO_SPECIAL {
        0
    } else if header.vl_blocks() {
        header.blocksize as usize
    } else {
        header.nblocks()
    };
    let dict_size_pos = header
        .header_len()
        .checked_add(nblocks.checked_mul(4).ok_or("Invalid block table size")?)
        .ok_or("Invalid dictionary offset")?;
    let dict_size_end = dict_size_pos
        .checked_add(4)
        .ok_or("Invalid dictionary offset")?;
    if dict_size_end > header.cbytes as usize || dict_size_end > chunk.len() {
        return Err("Chunk too small for dictionary size");
    }

    let dict_size = i32::from_le_bytes(chunk[dict_size_pos..dict_size_end].try_into().unwrap());
    if dict_size <= 0 || dict_size as usize > BLOSC2_MAXDICTSIZE {
        return Err("Invalid dictionary size");
    }
    let dict_end = dict_size_end
        .checked_add(dict_size as usize)
        .ok_or("Invalid dictionary size")?;
    if dict_end > header.cbytes as usize || dict_end > chunk.len() {
        return Err("Chunk too small for dictionary");
    }

    Ok((dict_size_end, dict_end))
}

/// Decompress a Blosc2 chunk into a freshly allocated buffer.
///
/// Reads the extended header, decodes every block, and applies the backward
/// filter pipeline. Returns the reconstructed bytes whose length equals the
/// `nbytes` recorded in the header. Single-threaded; for parallel decoding
/// use [`decompress_chunk_with_threads`] or [`decompress_chunk_with_dparams`].
pub fn decompress_chunk(chunk: &[u8]) -> Result<Vec<u8>, &'static str> {
    decompress_chunk_with_threads(chunk, 1)
}

/// Backwards-compatible alias for [`decompress_chunk`].
pub fn decompress(chunk: &[u8]) -> Result<Vec<u8>, &'static str> {
    decompress_chunk(chunk)
}

/// Decompress a Blosc2 chunk into a caller-supplied destination buffer.
///
/// `dest` must be at least as large as the chunk's `nbytes`. Returns the
/// number of bytes written, which equals `nbytes`.
pub fn decompress_chunk_into(chunk: &[u8], dest: &mut [u8]) -> Result<usize, &'static str> {
    decompress_chunk_into_with_threads(chunk, dest, 1)
}

/// Backwards-compatible alias for [`decompress_chunk_into`].
pub fn decompress_into(chunk: &[u8], dest: &mut [u8]) -> Result<usize, &'static str> {
    decompress_chunk_into(chunk, dest)
}

/// Return `(nbytes, cbytes, blocksize)` from a compressed chunk header.
pub fn chunk_sizes(chunk: &[u8]) -> Result<(usize, usize, usize), &'static str> {
    let header = normalize_cbuffer_header_for_query(ChunkHeader::read_minimal(chunk)?);
    validate_minimal_header(&header)?;

    Ok((
        header.nbytes as usize,
        header.cbytes as usize,
        header.blocksize as usize,
    ))
}

/// C-name alias for [`chunk_sizes`].
pub fn blosc1_cbuffer_sizes(chunk: &[u8]) -> Result<(usize, usize, usize), &'static str> {
    chunk_sizes(chunk)
}

/// Return `(typesize, compcode, filters)` from a compressed chunk header.
pub fn chunk_metainfo(chunk: &[u8]) -> Result<(usize, u8, [u8; BLOSC2_MAX_FILTERS]), &'static str> {
    let minimal = ChunkHeader::read_minimal(chunk)?;
    validate_minimal_header(&minimal)?;
    let header = if minimal.is_extended() {
        ChunkHeader::read(chunk)?
    } else {
        minimal
    };

    Ok((header.typesize as usize, header.compcode(), header.filters))
}

/// C-name alias for [`chunk_metainfo_flags`].
pub fn blosc1_cbuffer_metainfo(chunk: &[u8]) -> Result<(usize, u8), &'static str> {
    chunk_metainfo_flags(chunk)
}

/// Return Blosc1-style `(typesize, flags)` from the 16-byte chunk header prefix.
pub fn chunk_metainfo_flags(chunk: &[u8]) -> Result<(usize, u8), &'static str> {
    let header = ChunkHeader::read_minimal(chunk)?;
    validate_minimal_header(&header)?;
    Ok((header.typesize as usize, header.flags))
}

/// Return `(version, versionlz)` from the 16-byte chunk header prefix.
pub fn chunk_versions(chunk: &[u8]) -> Result<(u8, u8), &'static str> {
    let header = ChunkHeader::read_minimal(chunk)?;
    validate_minimal_header(&header)?;
    Ok((header.version, header.versionlz))
}

/// C-style `blosc2_cbuffer_sizes`: returns `(rc, nbytes, cbytes, blocksize)`.
///
/// On malformed 16-byte prefixes, C zeroes all outputs and returns the header
/// read error instead of propagating a Rust `Result`. A blocksize above `nbytes`
/// is reported as `nbytes`, as in C.
pub fn cbuffer_sizes_c(chunk: &[u8]) -> (i32, i32, i32, i32) {
    match read_cbuffer_query_header(chunk).map(normalize_cbuffer_header_for_query) {
        Ok(header) => (
            BLOSC2_ERROR_SUCCESS,
            header.nbytes,
            header.cbytes,
            header.blocksize,
        ),
        Err(err) => (cbuffer_header_error_code(err), 0, 0, 0),
    }
}

fn normalize_regular_header_blocksize(mut header: ChunkHeader) -> ChunkHeader {
    if !header.vl_blocks()
        && header.nbytes > 0
        && header.blocksize > header.nbytes
        && (header.blocksize as usize) <= BLOSC2_MAXBLOCKSIZE
    {
        header.blocksize = header.nbytes;
    }
    header
}

fn normalize_header_for_regular_decompression(mut header: ChunkHeader) -> ChunkHeader {
    header = normalize_regular_header_blocksize(header);
    if !header.is_extended() {
        if header.flags & BLOSC_DOBITSHUFFLE != 0 {
            header.filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_BITSHUFFLE;
        } else if header.flags & BLOSC_DOSHUFFLE != 0 {
            header.filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_SHUFFLE;
        }
        if header.flags & BLOSC_DODELTA != 0 {
            header.filters[BLOSC2_MAX_FILTERS - 2] = BLOSC_DELTA;
        }
    }
    header
}

fn normalize_cbuffer_header_for_query(header: ChunkHeader) -> ChunkHeader {
    normalize_regular_header_blocksize(header)
}

/// Exact C-name wrapper for [`cbuffer_sizes_c`].
pub fn blosc2_cbuffer_sizes(chunk: &[u8]) -> (i32, i32, i32, i32) {
    cbuffer_sizes_c(chunk)
}

/// C-style `blosc1_cbuffer_metainfo`: returns `(rc, typesize, flags)`.
pub fn cbuffer_metainfo_flags_c(chunk: &[u8]) -> (i32, usize, i32) {
    match read_cbuffer_query_header(chunk) {
        Ok(header) => (
            BLOSC2_ERROR_SUCCESS,
            header.typesize as usize,
            header.flags as i32,
        ),
        Err(err) => (cbuffer_header_error_code(err), 0, 0),
    }
}

/// Exact C-name wrapper for [`cbuffer_metainfo_flags_c`].
pub fn blosc2_cbuffer_metainfo(chunk: &[u8]) -> (i32, usize, i32) {
    cbuffer_metainfo_flags_c(chunk)
}

/// C-style Blosc2 metainfo: returns `(rc, typesize, compcode, filters)`.
pub fn blosc2_cbuffer_metainfo2_c(chunk: &[u8]) -> (i32, usize, i32, [u8; BLOSC2_MAX_FILTERS]) {
    match chunk_metainfo(chunk) {
        Ok((typesize, compcode, filters)) => {
            (BLOSC2_ERROR_SUCCESS, typesize, compcode as i32, filters)
        }
        Err(err) => (
            cbuffer_header_error_code(err),
            0,
            0,
            [0; BLOSC2_MAX_FILTERS],
        ),
    }
}

/// C-style `blosc2_cbuffer_versions`: returns `(rc, version, versionlz)`.
pub fn cbuffer_versions_c(chunk: &[u8]) -> (i32, i32, i32) {
    match read_cbuffer_query_header(chunk) {
        Ok(header) => (
            BLOSC2_ERROR_SUCCESS,
            header.version as i32,
            header.versionlz as i32,
        ),
        Err(err) => (cbuffer_header_error_code(err), 0, 0),
    }
}

/// Exact C-name wrapper for [`cbuffer_versions_c`].
pub fn blosc2_cbuffer_versions(chunk: &[u8]) -> (i32, i32, i32) {
    cbuffer_versions_c(chunk)
}

/// Return the compressor library/format name encoded in a chunk header prefix.
pub fn chunk_compressor_library(chunk: &[u8]) -> Option<&'static str> {
    let header = read_cbuffer_query_header(chunk).ok()?;
    compformat_to_complib_name((header.flags & 0xE0) >> 5)
}

/// C-name alias for [`chunk_compressor_library`].
pub fn blosc2_cbuffer_complib(chunk: &[u8]) -> Option<&'static str> {
    chunk_compressor_library(chunk)
}

/// Validate that a buffer contains a supported compressed chunk.
pub fn validate_chunk(chunk: &[u8]) -> Result<(), &'static str> {
    let header = normalize_regular_header_blocksize(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    if header.cbytes as usize != chunk.len() {
        return Err("Chunk size does not match header");
    }
    if has_embedded_dictionary(&header) {
        let payload_start = embedded_payload_start(chunk, &header)?;
        match header.special_type() {
            BLOSC2_SPECIAL_VALUE => {
                let value_size = (header.cbytes as usize)
                    .checked_sub(payload_start)
                    .ok_or("Invalid special value size")?;
                let nbytes = header.nbytes as usize;
                if value_size == 0
                    || value_size > BLOSC2_MAXTYPESIZE
                    || (nbytes != 0 && value_size > nbytes)
                {
                    return Err("Invalid special value size");
                }
                if !nbytes.is_multiple_of(value_size) {
                    return Err("Invalid special value nbytes");
                }
            }
            BLOSC2_SPECIAL_NAN | BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_UNINIT => {
                if payload_start != header.cbytes as usize {
                    return Err("Invalid special chunk size");
                }
            }
            BLOSC2_NO_SPECIAL if header.memcpyed() => {
                let expected = payload_start
                    .checked_add(header.nbytes as usize)
                    .ok_or("Invalid memcpyed chunk size")?;
                if expected != header.cbytes as usize {
                    return Err("Invalid memcpyed chunk size");
                }
            }
            _ => {}
        }
    }
    if header.vl_blocks() {
        validate_vl_layout(chunk, &header)?;
    } else {
        validate_block_layout(chunk, &header)?;
    }
    Ok(())
}

/// Blosc1-style shallow chunk validation, returning the uncompressed byte size.
pub fn blosc1_cbuffer_validate(chunk: &[u8]) -> Result<usize, &'static str> {
    blosc1_cbuffer_validate_shallow(chunk).map_err(|err| match err {
        Blosc1ValidateError::ReadBuffer => "Chunk too small",
        Blosc1ValidateError::InvalidHeader => "Invalid chunk header",
        Blosc1ValidateError::MemoryAlloc => "Invalid chunk size",
    })?;
    let (nbytes, _, _) = chunk_sizes(chunk)?;
    Ok(nbytes)
}

enum Blosc1ValidateError {
    ReadBuffer,
    InvalidHeader,
    MemoryAlloc,
}

fn blosc1_cbuffer_validate_shallow(chunk: &[u8]) -> Result<(), Blosc1ValidateError> {
    let header = ChunkHeader::read_minimal(chunk).map_err(|err| match err {
        "Invalid cbytes" | "Invalid blocksize" | "Invalid typesize" => {
            Blosc1ValidateError::InvalidHeader
        }
        _ => Blosc1ValidateError::ReadBuffer,
    })?;
    if header.cbytes < 0 {
        return Err(Blosc1ValidateError::InvalidHeader);
    }
    if header.cbytes < BLOSC_MIN_HEADER_LENGTH as i32
        || header.blocksize <= 0
        || header.blocksize as usize > BLOSC2_MAXBLOCKSIZE
        || header.typesize == 0
    {
        return Err(Blosc1ValidateError::InvalidHeader);
    }
    if header.cbytes as usize != chunk.len() {
        return Err(Blosc1ValidateError::InvalidHeader);
    }
    if header.nbytes < 0 || header.nbytes as usize > BLOSC2_MAX_BUFFERSIZE as usize {
        return Err(Blosc1ValidateError::MemoryAlloc);
    }
    Ok(())
}

/// Locate the byte span (length-prefix + payload) of VL-block index `nblock` within a VL-block chunk.
fn vl_block_span<'a>(
    chunk: &'a [u8],
    header: &ChunkHeader,
    nblock: usize,
) -> Result<&'a [u8], &'static str> {
    let nblocks = header.blocksize as usize;
    if nblock >= nblocks {
        return Err("VL-block index out of range");
    }
    let header_len = header.header_len();
    let bstart_pos = header_len
        .checked_add(nblock.checked_mul(4).ok_or("Invalid VL-block table size")?)
        .ok_or("Invalid VL-block table offset")?;
    let bstart_end = bstart_pos
        .checked_add(4)
        .ok_or("Invalid VL-block table offset")?;
    if bstart_end > header.cbytes as usize || bstart_end > chunk.len() {
        return Err("Chunk too small for VL-block table");
    }
    let start_i32 = i32::from_le_bytes(chunk[bstart_pos..bstart_end].try_into().unwrap());
    if start_i32 < 0 {
        return Err("Invalid negative VL-block offset");
    }
    let start = start_i32 as usize;
    let mut min_start = header_len
        .checked_add(
            nblocks
                .checked_mul(4)
                .ok_or("Invalid VL-block table size")?,
        )
        .ok_or("Invalid VL-block table size")?;
    if header.use_dict() {
        let dict_size_end = min_start
            .checked_add(4)
            .ok_or("Invalid dictionary offset")?;
        if dict_size_end > header.cbytes as usize || dict_size_end > chunk.len() {
            return Err("Chunk too small for dictionary size");
        }
        let dict_size = i32::from_le_bytes(chunk[min_start..dict_size_end].try_into().unwrap());
        if dict_size <= 0 || dict_size as usize > BLOSC2_MAXDICTSIZE {
            return Err("Invalid dictionary size");
        }
        min_start = dict_size_end
            .checked_add(dict_size as usize)
            .ok_or("Invalid dictionary size")?;
    }
    if start < min_start || start > header.cbytes as usize || start > chunk.len() {
        return Err("Invalid VL-block offset");
    }

    let end = if nblock + 1 < nblocks {
        let next_pos = header_len + (nblock + 1) * 4;
        let next_end = next_pos + 4;
        if next_end > header.cbytes as usize || next_end > chunk.len() {
            return Err("Chunk too small for VL-block table");
        }
        let next_i32 = i32::from_le_bytes(chunk[next_pos..next_end].try_into().unwrap());
        if next_i32 < 0 {
            return Err("Invalid negative VL-block offset");
        }
        next_i32 as usize
    } else {
        header.cbytes as usize
    };
    if end <= start || end > header.cbytes as usize || end > chunk.len() {
        return Err("Invalid VL-block offset order");
    }
    Ok(&chunk[start..end])
}

/// Uncompressed size of one block; the VL layout must have been validated.
fn vl_block_nbytes(
    chunk: &[u8],
    header: &ChunkHeader,
    nblock: usize,
) -> Result<usize, &'static str> {
    let span = vl_block_span(chunk, header, nblock)?;
    if span.len() < 4 {
        return Err("VL-block span too small");
    }
    let bsize_i32 = i32::from_le_bytes(span[..4].try_into().unwrap());
    if bsize_i32 <= 0 {
        return Err("Invalid VL-block uncompressed size");
    }
    Ok(bsize_i32 as usize)
}

/// Uncompressed size of one block of a VL-block chunk.
///
/// Reads only the header, two block offsets and the size of the block, so it is quick for
/// chunks of many blocks, but does not notice if other blocks are damaged.
pub fn vl_block_size(chunk: &[u8], nblock: usize) -> Result<usize, &'static str> {
    let header = ChunkHeader::read(chunk)?;
    if !header.vl_blocks() || header.memcpyed() || header.special_type() != BLOSC2_NO_SPECIAL {
        return Err("Chunk does not use VL-blocks");
    }
    let nblocks = usize::try_from(header.blocksize).map_err(|_| "Invalid VL-block count")?;
    if nblock >= nblocks {
        return Err("VL-block index out of range");
    }
    if header.blosc2_flags & BLOSC2_LAZY_CHUNK != 0 {
        return Err("Unsupported chunk flags");
    }
    let table_end = nblocks
        .checked_mul(4)
        .and_then(|len| len.checked_add(BLOSC_EXTENDED_HEADER_LENGTH))
        .ok_or("Invalid VL-block table size")?;
    if table_end > chunk.len() || header.nbytes <= 0 {
        return Err("Chunk too small for VL-block table");
    }
    if header.cbytes as usize > chunk.len() {
        return Err("VL-block span too small");
    }
    let size = vl_block_nbytes(chunk, &header, nblock)?;
    if size > header.nbytes as usize || size > BLOSC2_MAXBLOCKSIZE {
        return Err("Invalid VL-block uncompressed size");
    }
    Ok(size)
}

fn vl_block_uncompressed_size(chunk: &[u8], nblock: usize) -> Result<usize, &'static str> {
    let header = normalize_regular_header_blocksize(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    if !header.vl_blocks() {
        return Err("Chunk does not use VL-blocks");
    }
    validate_vl_layout(chunk, &header)?;
    vl_block_nbytes(chunk, &header, nblock)
}

/// Return the number of variable-length blocks in a VL-block chunk.
pub fn vl_chunk_block_count(chunk: &[u8]) -> Result<usize, &'static str> {
    let header = normalize_regular_header_blocksize(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    if !header.vl_blocks() {
        return Err("Chunk does not use VL-blocks");
    }
    validate_vl_layout(chunk, &header)?;
    Ok(header.blocksize as usize)
}

/// Backwards-compatible alias for [`vl_chunk_block_count`].
pub fn vlchunk_get_nblocks(chunk: &[u8]) -> Result<usize, &'static str> {
    vl_chunk_block_count(chunk)
}

/// C-style VL-block count query.
///
/// This mirrors C-Blosc2's header-only `blosc2_vlchunk_get_nblocks`: it does
/// not validate or walk the VL payload layout.
pub fn blosc2_vlchunk_get_nblocks_c(src: &[u8], srcsize: i32) -> (i32, i32) {
    let srcsize = match checked_c_chunk_src_len(srcsize, src.len()) {
        Ok(size) => size,
        Err(code) => return (code, 0),
    };
    let header = match ChunkHeader::read(&src[..srcsize]) {
        Ok(header) => header,
        Err(err) => return (blosc2_error_code(err), 0),
    };
    if !header.vl_blocks() {
        return (BLOSC2_ERROR_INVALID_PARAM, 0);
    }
    (BLOSC2_ERROR_SUCCESS, header.blocksize)
}

/// Decompress one block from a VL-block chunk.
pub fn decompress_vl_block(chunk: &[u8], nblock: usize) -> Result<Vec<u8>, &'static str> {
    decompress_vl_block_with_dparams(chunk, nblock, &DParams::default())
}

/// Backwards-compatible alias for [`decompress_vl_block`].
pub fn vldecompress_block(chunk: &[u8], nblock: usize) -> Result<Vec<u8>, &'static str> {
    decompress_vl_block(chunk, nblock)
}

/// Decompress a single VL block using the supplied decompression parameters.
pub(crate) fn decompress_vl_block_with_dparams(
    chunk: &[u8],
    nblock: usize,
    dparams: &DParams,
) -> Result<Vec<u8>, &'static str> {
    let header = normalize_regular_header_blocksize(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    let mut normalized_dparams = dparams.clone();
    set_chunk_dparams_typesize(&mut normalized_dparams, &header);
    let dparams = &normalized_dparams;
    if !header.vl_blocks() {
        return Err("Chunk does not use VL-blocks");
    }
    let max_bsize = validate_vl_layout(chunk, &header)?;
    let dict = embedded_codec_dictionary(chunk, &header)?.map(codecs::CodecDict::new);
    decompress_validated_vl_block(chunk, &header, max_bsize, nblock, dict, dparams)
}

/// Decompress one block of a VL-block chunk into `dest`, which can be larger than the block.
///
/// Returns the size of the block, which [`vl_block_size`] tells beforehand. If `dest` is
/// smaller, this fails before anything is allocated for the block.
pub fn decompress_vl_block_into(
    chunk: &[u8],
    nblock: usize,
    dest: &mut [u8],
) -> Result<usize, &'static str> {
    decompress_vl_block_into_with_dparams(chunk, nblock, dest, &DParams::default())
}

fn decompress_vl_block_into_with_dparams(
    chunk: &[u8],
    nblock: usize,
    dest: &mut [u8],
    dparams: &DParams,
) -> Result<usize, &'static str> {
    if vl_block_size(chunk, nblock)? > dest.len() {
        return Err("Destination too small");
    }
    let header = normalize_regular_header_blocksize(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    let max_bsize = validate_vl_layout(chunk, &header)?;
    let dict = embedded_codec_dictionary(chunk, &header)?.map(codecs::CodecDict::new);
    let mut dparams = dparams.clone();
    set_chunk_dparams_typesize(&mut dparams, &header);
    decompress_validated_vl_block_into(chunk, &header, max_bsize, nblock, dict, &dparams, dest)
}

/// Decompress one block of a VL-block chunk whose layout has been validated.
///
/// `max_bsize` is the largest uncompressed block size and `dparams.typesize` must
/// already be normalized to the chunk.
fn decompress_validated_vl_block(
    chunk: &[u8],
    header: &ChunkHeader,
    max_bsize: usize,
    nblock: usize,
    dict: Option<codecs::CodecDict<'_>>,
    dparams: &DParams,
) -> Result<Vec<u8>, &'static str> {
    if nblock >= header.blocksize as usize {
        return Err("VL-block index out of range");
    }
    // A masked block stays zero. C leaves its contents undefined.
    let mut block = vec![0; vl_block_nbytes(chunk, header, nblock)?];
    decompress_validated_vl_block_into(
        chunk, header, max_bsize, nblock, dict, dparams, &mut block,
    )?;
    Ok(block)
}

/// [`decompress_validated_vl_block`] into `dest`, which can be larger than the block.
/// Returns the size of the block. A masked block leaves `dest` as it is.
#[allow(clippy::too_many_arguments)]
fn decompress_validated_vl_block_into(
    chunk: &[u8],
    header: &ChunkHeader,
    max_bsize: usize,
    nblock: usize,
    dict: Option<codecs::CodecDict<'_>>,
    dparams: &DParams,
    dest: &mut [u8],
) -> Result<usize, &'static str> {
    let nblocks = header.blocksize as usize;
    let maskout = validated_block_maskout(dparams, nblocks)?;
    if nblock >= nblocks {
        return Err("VL-block index out of range");
    }
    let span = vl_block_span(chunk, header, nblock)?;
    let bsize = vl_block_nbytes(chunk, header, nblock)?;
    let dest = dest.get_mut(..bsize).ok_or("Destination too small")?;
    if block_is_masked(maskout, nblock) {
        return Ok(bsize);
    }

    let payload = &span[4..];
    let typesize = header.typesize as usize;

    let mut filtered = vec![0u8; bsize];
    if payload.len() == bsize {
        filtered.copy_from_slice(payload);
    } else {
        let codec_dparams = codec_dparams_context(dparams);
        let dsize = match dict {
            Some(dict) => codecs::decompress_block_with_chunk_dict(
                header.compcode(),
                payload,
                &mut filtered,
                dict,
            ),
            None => codecs::decompress_block_with_context(
                header.compcode(),
                header.compcode_meta,
                payload,
                &mut filtered,
                Some(codecs::CodecCallbackContext {
                    compcode: header.compcode(),
                    complib: None,
                    meta: header.compcode_meta,
                    clevel: 0,
                    cparams: None,
                    dparams: Some(&codec_dparams),
                    chunk: codecs::CodecChunkContext {
                        schunk: dparams.schunk,
                        nchunk: dparams.nchunk,
                        nblock: nblock as i32,
                        chunk_source: chunk.as_ptr() as usize,
                        block_offset: 0,
                        blocksize: max_bsize,
                        bsize,
                    },
                    b2nd_metalayer: dparams.b2nd_metalayer.as_deref(),
                    user_data: dparams.postfilter_user_data,
                }),
            ),
        };
        if dsize < 0 || dsize as usize != bsize {
            return Err("Codec decompression failed");
        }
    }

    let mut scratch = vec![0u8; bsize];
    let filter_dparams = filter_dparams_context(dparams);
    let result_buf = filters::apply_filter_pipeline_for_decompression_with_schunk_typesize(
        &mut filtered,
        &mut scratch,
        bsize,
        &header.filters,
        &header.filters_meta,
        header.version,
        typesize,
        0,
        None,
        1,
        Some(filters::FilterPipelineContext {
            cparams: None,
            dparams: Some(&filter_dparams),
            chunk: filters::FilterChunkContext {
                schunk: dparams.schunk,
                nchunk: dparams.nchunk,
                nblock: nblock as i32,
                block_offset: 0,
                blocksize: max_bsize,
                bsize,
            },
            b2nd_metalayer: dparams.b2nd_metalayer.as_deref(),
            user_data: dparams.postfilter_user_data,
        }),
        schunk_filter_typesize(dparams.schunk, dparams.typesize),
    );
    let input = if result_buf == 1 {
        &filtered[..]
    } else if result_buf == 2 {
        &scratch[..]
    } else {
        return Err("Filter pipeline failed");
    };
    let postfilter_offset = nblock
        .checked_mul(max_bsize)
        .ok_or("VL-block postfilter offset overflow")?;
    apply_postfilter(dparams, input, dest, postfilter_offset, nblock, 0)?;
    Ok(bsize)
}

/// Decompress a VL-block chunk into individual block buffers.
pub fn decompress_vl_blocks(chunk: &[u8]) -> Result<Vec<Vec<u8>>, &'static str> {
    decompress_vl_blocks_with_dparams(chunk, &DParams::default())
}

/// Backwards-compatible alias for [`decompress_vl_blocks`].
pub fn vldecompress(chunk: &[u8]) -> Result<Vec<Vec<u8>>, &'static str> {
    decompress_vl_blocks(chunk)
}

/// Decompress every VL block in `chunk` using the supplied decompression parameters.
fn decompress_vl_blocks_with_dparams(
    chunk: &[u8],
    dparams: &DParams,
) -> Result<Vec<Vec<u8>>, &'static str> {
    let header = normalize_regular_header_blocksize(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    if !header.vl_blocks() {
        return Err("Chunk does not use VL-blocks");
    }
    let max_bsize = validate_vl_layout(chunk, &header)?;

    let nblocks = header.blocksize as usize;
    validated_block_maskout(dparams, nblocks)?;
    let mut normalized_dparams = dparams.clone();
    set_chunk_dparams_typesize(&mut normalized_dparams, &header);
    let dparams = &normalized_dparams;
    let dict = embedded_codec_dictionary(chunk, &header)?.map(codecs::CodecDict::new);
    (0..nblocks)
        .map(|nblock| {
            decompress_validated_vl_block(chunk, &header, max_bsize, nblock, dict, dparams)
        })
        .collect()
}

/// Extract `nitems` logical items starting at `start` from a compressed chunk.
///
/// `start` and `nitems` are item counts, not byte offsets. Only the compressed
/// blocks intersecting the requested byte range are decompressed.
///
/// The item size is the typesize in the chunk header. That is 1 for a chunk
/// compressed with a typesize over 255, so `start` and `nitems` then count bytes.
pub fn get_items(chunk: &[u8], start: usize, nitems: usize) -> Result<Vec<u8>, &'static str> {
    get_items_with_dparams(chunk, start, nitems, &DParams::default())
}

/// Backwards-compatible alias for [`get_items`].
pub fn getitem(chunk: &[u8], start: usize, nitems: usize) -> Result<Vec<u8>, &'static str> {
    get_items(chunk, start, nitems)
}

/// Extract `nitems` logical items using the supplied decompression parameters.
pub fn get_items_with_dparams(
    chunk: &[u8],
    start: usize,
    nitems: usize,
    dparams: &DParams,
) -> Result<Vec<u8>, &'static str> {
    let header = normalize_header_for_regular_decompression(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    let typesize = header.typesize as usize;
    if typesize == 0 {
        return Err("Invalid typesize");
    }

    let byte_len = nitems.checked_mul(typesize).ok_or("Item range overflow")?;
    if header.vl_blocks() {
        return Err("getitem is not supported for VL-block chunks");
    }
    if byte_len == 0 {
        return Ok(Vec::new());
    }
    let byte_start = start.checked_mul(typesize).ok_or("Item range overflow")?;
    let byte_end = byte_start
        .checked_add(byte_len)
        .ok_or("Item range overflow")?;
    if byte_end > header.nbytes as usize {
        return Err("Item range out of bounds");
    }

    let nbytes = header.nbytes as usize;
    let payload_start = embedded_payload_start(chunk, &header)?;
    let special = header.special_type();
    if special != BLOSC2_NO_SPECIAL {
        return getitem_special_with_dparams(
            chunk,
            &header,
            nbytes,
            payload_start,
            byte_start,
            byte_len,
            dparams,
        );
    }

    if dparams.postfilter.is_some() {
        let data = decompress_with_dparams(chunk, dparams)?;
        return Ok(data[byte_start..byte_end].to_vec());
    }

    if header.memcpyed() {
        let payload_start = payload_start
            .checked_add(byte_start)
            .ok_or("Item range overflow")?;
        let payload_end = payload_start
            .checked_add(byte_len)
            .ok_or("Item range overflow")?;
        if payload_end > header.cbytes as usize || payload_end > chunk.len() {
            return Err("Chunk too small for memcpyed data");
        }
        return Ok(chunk[payload_start..payload_end].to_vec());
    }

    let blocksize = header.blocksize as usize;
    if blocksize == 0 {
        return Err("Invalid blocksize");
    }
    let first_block = byte_start / blocksize;
    let last_block = (byte_end - 1) / blocksize;
    let nblocks = header.nblocks();
    if last_block >= nblocks {
        return Err("Item range out of bounds");
    }

    let dict = embedded_codec_dictionary(chunk, &header)?.map(codecs::CodecDict::new);
    let has_delta = header.filters.contains(&BLOSC_DELTA);
    let mut effective_dparams = dparams.clone();
    set_chunk_dparams_typesize(&mut effective_dparams, &header);
    // A few blocks are cheaper to locate by scanning the table than by indexing all of it.
    let block_limits = if last_block - first_block > 1 {
        Some(validate_block_layout(chunk, &header)?)
    } else {
        None
    };
    let block0_ref = if has_delta {
        let block0_end = blocksize.min(nbytes);
        Some(decompress_block_data(
            chunk,
            0,
            0,
            block0_end,
            blocksize,
            nblocks == 1 && block0_end < blocksize,
            &header,
            None,
            dict,
            &effective_dparams,
            block_limits.as_deref(),
        )?)
    } else {
        None
    };

    let mut out = Vec::with_capacity(byte_len);
    for block_idx in first_block..=last_block {
        let block_start = block_idx * blocksize;
        let block_end = (block_start + blocksize).min(nbytes);
        let bsize = block_end - block_start;
        let is_leftover = block_idx == nblocks - 1 && bsize < blocksize;

        let block_data = if has_delta && block_idx == 0 {
            block0_ref
                .as_ref()
                .ok_or("Missing delta reference block")?
                .clone()
        } else {
            decompress_block_data(
                chunk,
                block_idx,
                block_start,
                bsize,
                blocksize,
                is_leftover,
                &header,
                block0_ref.as_deref(),
                dict,
                &effective_dparams,
                block_limits.as_deref(),
            )?
        };

        let local_start = byte_start.saturating_sub(block_start);
        let local_end = byte_end.min(block_end) - block_start;
        out.extend_from_slice(&block_data[local_start..local_end]);
    }

    Ok(out)
}

/// Extract `nbytes` bytes from byte `start` on, without decompressing the whole chunk.
///
/// Both must be multiples of the typesize in the chunk header. That is 1 if the items have
/// more than 255 bytes, for which [`get_items`] therefore counts bytes: use this function to
/// not depend on that.
pub fn get_item_bytes(chunk: &[u8], start: usize, nbytes: usize) -> Result<Vec<u8>, &'static str> {
    get_item_bytes_with_dparams(chunk, start, nbytes, &DParams::default())
}

/// [`get_item_bytes`] with decompression parameters.
pub fn get_item_bytes_with_dparams(
    chunk: &[u8],
    start: usize,
    nbytes: usize,
    dparams: &DParams,
) -> Result<Vec<u8>, &'static str> {
    let (start, nitems) = byte_range_to_items(chunk, start, nbytes)?;
    get_items_with_dparams(chunk, start, nitems, dparams)
}

fn byte_range_to_items(
    chunk: &[u8],
    start: usize,
    nbytes: usize,
) -> Result<(usize, usize), &'static str> {
    let typesize = usize::from(ChunkHeader::read(chunk)?.typesize);
    if typesize == 0 {
        return Err("Invalid typesize");
    }
    if !start.is_multiple_of(typesize) || !nbytes.is_multiple_of(typesize) {
        return Err("Byte range does not consist of whole items");
    }
    Ok((start / typesize, nbytes / typesize))
}

fn item_range_byte_len(chunk: &[u8], start: usize, nitems: usize) -> Result<usize, &'static str> {
    let header = normalize_regular_header_blocksize(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    let typesize = header.typesize as usize;
    if typesize == 0 {
        return Err("Invalid typesize");
    }
    let byte_len = nitems.checked_mul(typesize).ok_or("Item range overflow")?;
    if header.vl_blocks() {
        return Err("getitem is not supported for VL-block chunks");
    }
    if byte_len == 0 {
        return Ok(0);
    }
    let byte_start = start.checked_mul(typesize).ok_or("Item range overflow")?;
    let byte_end = byte_start
        .checked_add(byte_len)
        .ok_or("Item range overflow")?;
    if byte_end > header.nbytes as usize {
        return Err("Item range out of bounds");
    }
    Ok(byte_len)
}

/// Fill `dest`, which starts `range_start` bytes into the chunk, with repetitions of `value`.
///
/// Values above 255 bytes are stored with a header typesize of 1, so neither block nor
/// item boundaries have to line up with the value.
fn fill_repeated_value(value: &[u8], range_start: usize, dest: &mut [u8]) {
    let phase = range_start % value.len();
    let head_len = ((value.len() - phase) % value.len()).min(dest.len());
    let (head, rest) = dest.split_at_mut(head_len);
    head.copy_from_slice(&value[phase..phase + head_len]);
    let mut filled = value.len().min(rest.len());
    rest[..filled].copy_from_slice(&value[..filled]);
    while filled < rest.len() {
        let len = filled.min(rest.len() - filled);
        rest.copy_within(..len, filled);
        filled += len;
    }
}

fn write_special_item_range(
    chunk: &[u8],
    header: &ChunkHeader,
    nbytes: usize,
    payload_start: usize,
    range_start: usize,
    dest: &mut [u8],
) -> Result<(), &'static str> {
    if header.special_type() != BLOSC2_SPECIAL_VALUE {
        return write_special_range(chunk, header, nbytes, payload_start, range_start, dest);
    }

    let stored_value_size = (header.cbytes as usize)
        .checked_sub(payload_start)
        .ok_or("Invalid special value size")?;
    let value_end = payload_start
        .checked_add(stored_value_size)
        .ok_or("Invalid special value size")?;
    if stored_value_size == 0 || value_end > chunk.len() {
        return Err("Invalid special value size");
    }
    if !nbytes.is_multiple_of(stored_value_size) {
        return Err("Invalid special value nbytes");
    }

    fill_repeated_value(&chunk[payload_start..value_end], range_start, dest);
    Ok(())
}

fn getitem_special_with_dparams(
    chunk: &[u8],
    header: &ChunkHeader,
    nbytes: usize,
    payload_start: usize,
    byte_start: usize,
    byte_len: usize,
    dparams: &DParams,
) -> Result<Vec<u8>, &'static str> {
    let byte_end = byte_start
        .checked_add(byte_len)
        .ok_or("Item range overflow")?;

    if dparams.postfilter.is_none() {
        let mut data = vec![0u8; byte_len];
        write_special_item_range(chunk, header, nbytes, payload_start, byte_start, &mut data)?;
        return Ok(data);
    }

    let blocksize = header.blocksize as usize;
    if blocksize == 0 {
        return Err("Invalid blocksize");
    }
    let first_block = byte_start / blocksize;
    let last_block = (byte_end - 1) / blocksize;
    let nblocks = header.nblocks();
    if last_block >= nblocks {
        return Err("Item range out of bounds");
    }

    let mut effective_dparams = dparams.clone();
    effective_dparams.typesize = i32::from(header.typesize);
    let mut out = Vec::with_capacity(byte_len);
    for block_idx in first_block..=last_block {
        let block_start = block_idx * blocksize;
        let block_end = (block_start + blocksize).min(nbytes);
        let bsize = block_end - block_start;
        let mut block = vec![0u8; bsize];
        write_special_item_range(
            chunk,
            header,
            nbytes,
            payload_start,
            block_start,
            &mut block,
        )?;
        let input = block.clone();
        apply_postfilter(
            &effective_dparams,
            &input,
            &mut block,
            block_start,
            block_idx,
            0,
        )?;

        let local_start = byte_start.saturating_sub(block_start);
        let local_end = byte_end.min(block_end) - block_start;
        out.extend_from_slice(&block[local_start..local_end]);
    }

    Ok(out)
}

/// Read one block's compressed payload byte range from the block-offset table.
///
/// `min_payload_start` is the smallest legal payload offset (header end plus block
/// table and any embedded dictionary). Used by [`replace_aligned_blocks`].
fn read_block_payload_span(
    chunk: &[u8],
    header: &ChunkHeader,
    block_idx: usize,
    min_payload_start: usize,
    block_limits: &[usize],
) -> Result<std::ops::Range<usize>, &'static str> {
    let chunk_limit = header.cbytes as usize;
    let bstart_pos = header
        .header_len()
        .checked_add(block_idx.checked_mul(4).ok_or("Invalid block table size")?)
        .ok_or("Invalid block table offset")?;
    let bstart_end = bstart_pos
        .checked_add(4)
        .ok_or("Invalid block table offset")?;
    if bstart_end > chunk_limit || bstart_end > chunk.len() {
        return Err("Chunk too small for bstarts");
    }

    let start_i32 = i32::from_le_bytes(chunk[bstart_pos..bstart_end].try_into().unwrap());
    if start_i32 < 0 {
        return Err("Invalid negative block offset");
    }
    let start = start_i32 as usize;
    if start < min_payload_start || start > chunk_limit || start > chunk.len() {
        return Err("Invalid block offset");
    }

    let end = *block_limits.get(block_idx).ok_or("Invalid block index")?;

    if end <= start || end > chunk_limit || end > chunk.len() {
        return Err("Invalid block offset order");
    }
    Ok(start..end)
}

/// Replace a byte range by recompressing only the compressed blocks it touches.
///
/// Returns `Ok(None)` when callers should fall back to a full chunk rewrite.
///
/// Partly replaced blocks have to be decoded first. Registered filters and codecs then
/// get `cparams.prefilter_user_data`, so it must also be the value for reading the chunk.
pub fn replace_aligned_blocks(
    chunk: &[u8],
    byte_start: usize,
    data: &[u8],
    cparams: &CParams,
) -> Result<Option<Vec<u8>>, &'static str> {
    let decode_user_data = cparams.prefilter_user_data;
    replace_aligned_blocks_with_user_data(chunk, byte_start, data, cparams, decode_user_data)
}

/// [`replace_aligned_blocks`] for a chunk that is read with `decode_user_data` as
/// `postfilter_user_data`.
pub(crate) fn replace_aligned_blocks_with_user_data(
    chunk: &[u8],
    byte_start: usize,
    data: &[u8],
    cparams: &CParams,
    decode_user_data: usize,
) -> Result<Option<Vec<u8>>, &'static str> {
    let header = normalize_header_for_regular_decompression(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    let layout = validate_chunk_layout(chunk, &header)?;
    if data.is_empty() {
        return Ok(Some(chunk[..header.cbytes as usize].to_vec()));
    }

    let nbytes = header.nbytes as usize;
    let byte_end = byte_start
        .checked_add(data.len())
        .ok_or("Item range overflow")?;
    if byte_end > nbytes {
        return Err("Item range out of bounds");
    }
    if header.vl_blocks() || header.special_type() != BLOSC2_NO_SPECIAL {
        return Ok(None);
    }
    if cparams.prefilter.is_some() {
        return Ok(None);
    }

    let header_len = header.header_len();
    let payload_start = embedded_payload_start(chunk, &header)?;
    if header.memcpyed() {
        let payload_start = payload_start
            .checked_add(byte_start)
            .ok_or("Item range overflow")?;
        let payload_end = payload_start
            .checked_add(data.len())
            .ok_or("Item range overflow")?;
        if payload_end > header.cbytes as usize || payload_end > chunk.len() {
            return Err("Chunk too small for memcpyed data");
        }
        let mut updated = chunk[..header.cbytes as usize].to_vec();
        updated[payload_start..payload_end].copy_from_slice(data);
        return Ok(Some(updated));
    }

    // Rewritten chunks get an extended header, so Blosc1 chunks need a full rewrite.
    if !header.is_extended() {
        return Ok(None);
    }

    let blocksize = header.blocksize as usize;
    if blocksize == 0 {
        return Ok(None);
    }
    let first_block = byte_start / blocksize;
    let last_block = (byte_end - 1) / blocksize;

    let nblocks = header.nblocks();
    if last_block >= nblocks {
        return Err("Item range out of bounds");
    }
    if cparams.compcode != header.compcode()
        || cparams.compcode_meta != header.compcode_meta
        || normalized_typesize(cparams.typesize) as u8 != header.typesize
        || cparams.filters != header.filters
        || cparams.filters_meta != header.filters_meta
    {
        return Ok(None);
    }
    validate_cparams(cparams, nbytes)?;
    // Such a chunk cannot be read, not even to store it in another way.
    filters::check_filters_can_be_undone(
        &cparams.filters,
        &cparams.filters_meta,
        cparams.b2nd_metalayer.as_deref(),
    )?;

    let has_delta = header.filters.contains(&BLOSC_DELTA);
    if has_delta && first_block == 0 {
        let block0_end = blocksize.min(nbytes);
        if byte_start != 0 || byte_end < block0_end || last_block + 1 < nblocks {
            return Ok(None);
        }
    }

    let dict = embedded_codec_dictionary(chunk, &header)?.map(codecs::CodecDict::new);
    let table_end = header_len
        .checked_add(nblocks.checked_mul(4).ok_or("Invalid block table size")?)
        .ok_or("Invalid block table size")?;
    let min_payload_start = table_end
        .checked_add(dict.map_or(0, |dict| 4 + dict.len()))
        .ok_or("Invalid dictionary size")?;

    let block_dparams = DParams {
        typesize: cparams.typesize,
        nchunk: cparams.nchunk,
        schunk: cparams.schunk,
        b2nd_metalayer: cparams.b2nd_metalayer.clone(),
        postfilter_user_data: decode_user_data,
        ..DParams::default()
    };
    // Partially replaced blocks still have to be decoded against the old block 0,
    // while replaced blocks are encoded against the new one.
    let old_delta_ref = if has_delta && (first_block != 0 || byte_end < nbytes) {
        let block0_end = blocksize.min(nbytes);
        let block0 = decompress_block_data(
            chunk,
            0,
            0,
            block0_end,
            blocksize,
            nblocks == 1 && block0_end < blocksize,
            &header,
            Some(&vec![0u8; blocksize.min(nbytes)]),
            dict,
            &block_dparams,
            Some(&layout.block_limits),
        )?;
        Some(block0)
    } else {
        None
    };
    let delta_ref = if has_delta && first_block == 0 {
        let block0 = &data[..blocksize.min(data.len())];
        if nblocks > 1 && delta_follows_lossy_filter(&header.filters) {
            match decoded_delta_reference(
                block0,
                cparams,
                header.typesize as usize,
                schunk_filter_typesize(cparams.schunk, cparams.typesize),
                decode_user_data,
            ) {
                Ok(decoded) => Some(decoded),
                Err(err) if failure_is_stored_raw(err, cparams, nbytes, nblocks) => {
                    return Ok(None);
                }
                Err(err) => return Err(err),
            }
        } else {
            Some(block0.to_vec())
        }
    } else {
        old_delta_ref.clone()
    };

    let mut output = Vec::with_capacity(chunk.len());
    output.extend_from_slice(&chunk[..header_len]);
    output.resize(table_end, 0);
    output.extend_from_slice(&chunk[table_end..min_payload_start]);
    let single_shuffle = single_shuffle_filter(
        &header.filters,
        &header.filters_meta,
        header.typesize as usize,
    );
    let mut buf1: Vec<u8> = Vec::new();
    let mut buf2: Vec<u8> = Vec::new();
    let mut compress_scratch: Vec<u8> = Vec::new();
    for block_idx in 0..nblocks {
        let old_span = read_block_payload_span(
            chunk,
            &header,
            block_idx,
            min_payload_start,
            &layout.block_limits,
        )?;
        let payload_offset = i32::try_from(output.len()).map_err(|_| "Chunk too large")?;
        let bstart_offset = header_len + block_idx * 4;
        output[bstart_offset..bstart_offset + 4].copy_from_slice(&payload_offset.to_le_bytes());
        if block_idx < first_block || block_idx > last_block {
            output.extend_from_slice(&chunk[old_span]);
            continue;
        }

        let block_start = block_idx * blocksize;
        let block_end = (block_start + blocksize).min(nbytes);
        let bsize = block_end - block_start;
        let is_leftover = block_idx == nblocks - 1 && bsize < blocksize;
        let mut block_data;
        let replacement_start = byte_start.max(block_start);
        let replacement_end = byte_end.min(block_end);
        let local_start = replacement_start - block_start;
        let local_end = replacement_end - block_start;

        if local_start == 0 && local_end == bsize {
            let data_start = replacement_start - byte_start;
            block_data = data[data_start..data_start + bsize].to_vec();
        } else {
            let old_block = decompress_block_data(
                chunk,
                block_idx,
                block_start,
                bsize,
                blocksize,
                is_leftover,
                &header,
                old_delta_ref.as_deref(),
                dict,
                &block_dparams,
                Some(&layout.block_limits),
            )?;
            block_data = old_block;
            let data_start = replacement_start - byte_start;
            block_data[local_start..local_end]
                .copy_from_slice(&data[data_start..data_start + (local_end - local_start)]);
        }

        let filtered = if let Some(shuffle_typesize) = single_shuffle {
            ensure_scratch_len_uninit(&mut buf1, bsize);
            filters::shuffle(shuffle_typesize, &block_data, &mut buf1[..bsize]);
            &buf1[..bsize]
        } else {
            buf1.resize(bsize, 0);
            buf2.resize(bsize, 0);
            let filter_cparams = filter_cparams_context(cparams, blocksize as i32);
            let filtered_buf = filters::apply_filter_pipeline_for_compression_with_schunk_typesize(
                &block_data,
                &mut buf1[..bsize],
                &mut buf2[..bsize],
                &header.filters,
                &header.filters_meta,
                header.typesize as usize,
                block_start,
                delta_ref.as_deref(),
                Some(filters::FilterPipelineContext {
                    cparams: Some(&filter_cparams),
                    dparams: None,
                    chunk: filters::FilterChunkContext {
                        schunk: cparams.schunk,
                        nchunk: cparams.nchunk,
                        nblock: block_idx as i32,
                        block_offset: block_start,
                        blocksize,
                        bsize,
                    },
                    b2nd_metalayer: cparams.b2nd_metalayer.as_deref(),
                    user_data: cparams.prefilter_user_data,
                }),
                schunk_filter_typesize(cparams.schunk, cparams.typesize),
            );
            match filtered_buf {
                1 => &buf1[..bsize],
                2 => &buf2[..bsize],
                _ => {
                    let err = "Filter pipeline failed";
                    // A full rewrite stores the chunk raw.
                    if failure_is_stored_raw(err, cparams, nbytes, nblocks) {
                        return Ok(None);
                    }
                    return Err(err);
                }
            }
        };
        ensure_scratch_len_uninit(
            &mut compress_scratch,
            stored_block_len(
                header.dont_split(),
                is_leftover,
                header.typesize as usize,
                bsize,
            ),
        );
        let compressed = compress_pre_filtered_block_with_scratch(
            filtered,
            block_data.as_ptr(),
            cparams,
            header.dont_split(),
            header.typesize as usize,
            is_leftover,
            dict,
            block_start,
            blocksize,
            block_idx as i32,
            &mut compress_scratch,
            None,
            ChunkFormat::Blosc2,
        );
        let block_len = match compressed {
            Ok((block_len, _, _)) => block_len,
            Err(err) if failure_is_stored_raw(err, cparams, nbytes, nblocks) => return Ok(None),
            Err(err) => return Err(err),
        };
        output.extend_from_slice(&compress_scratch[..block_len]);
    }

    if output.len() > i32::MAX as usize {
        return Err("Chunk too large");
    }
    // A full rewrite stores such a chunk uncompressed.
    if has_many_tiny_blocks(blocksize, nblocks)
        && output.len() > BLOSC_EXTENDED_HEADER_LENGTH + nbytes
    {
        return Ok(None);
    }

    let mut updated_header = header;
    updated_header.cbytes = output.len() as i32;
    updated_header.try_write(&mut output[..header_len])?;
    if output.len() > BLOSC_EXTENDED_HEADER_LENGTH + nbytes {
        // Store raw what does not compress. Decode here, because the caller's full
        // rewrite would go through a postfilter.
        let data = decompress_chunk_with_dparams(&output, &block_dparams)?;
        return Ok(Some(memcpy_chunk(
            &data,
            &normalized_cparams_cow(cparams),
            blocksize,
        )));
    }
    Ok(Some(output))
}

/// Blosc1-style compression wrapper.
///
/// The codec defaults to the process-wide value set via [`blosc1_set_compressor`]
/// (initially `BLOSC_BLOSCLZ`). Caller arguments `clevel`, `doshuffle`, and
/// `typesize` can be overridden by the `BLOSC_CLEVEL`, `BLOSC_SHUFFLE`, and
/// `BLOSC_TYPESIZE` environment variables respectively; the `BLOSC_COMPRESSOR`
/// env var can override the codec using C's lowercase codec names.
///
/// `doshuffle` accepts `BLOSC_NOFILTER`, `BLOSC_SHUFFLE`, or
/// `BLOSC_BITSHUFFLE`. The compressed chunk is written into `dest`, and the
/// number of bytes written is returned.
///
/// Returns `Ok(0)` if the chunk does not fit in `dest`, but an error if `dest` is
/// shorter than `BLOSC2_MAX_OVERHEAD` (32) bytes.
///
/// With the `BLOSC_BLOSC1_COMPAT` environment variable set, the chunk is written in the
/// format of Blosc1, which C-Blosc 1.x can read; see [`CContext::set_blosc1_format`].
/// DELTA (see [`blosc2_set_delta`]) is an error then.
pub fn blosc1_compress(
    clevel: u8,
    doshuffle: u8,
    typesize: i32,
    src: &[u8],
    dest: &mut [u8],
) -> Result<usize, &'static str> {
    blosc1_compress_i32(clevel as i32, doshuffle as i32, typesize, src, dest)
}

fn blosc1_compress_i32(
    clevel: i32,
    doshuffle: i32,
    typesize: i32,
    src: &[u8],
    dest: &mut [u8],
) -> Result<usize, &'static str> {
    let mut clevel = clevel;
    let mut doshuffle = doshuffle as u8;
    let mut typesize = typesize;
    let mut compcode = blosc1_get_compressor_code_i32();
    apply_blosc_env_overrides(&mut clevel, &mut doshuffle, &mut typesize, &mut compcode)?;
    blosc1_compress_i32_prepared(clevel, doshuffle, typesize, compcode, src, dest)
}

fn blosc1_compress_i32_prepared(
    clevel: i32,
    doshuffle: u8,
    typesize: i32,
    compcode: i32,
    src: &[u8],
    dest: &mut [u8],
) -> Result<usize, &'static str> {
    // Build the filter pipeline the way C's `build_filters` does: terminal
    // shuffle at slot 5 for recognized values, optional delta at slot 4 when
    // `g_delta` is set. Unknown `doshuffle` values are accepted as no-filter,
    // matching C's fall-through behavior.
    let mut filters = [0u8; BLOSC2_MAX_FILTERS];
    if doshuffle == BLOSC_BITSHUFFLE || (doshuffle == BLOSC_SHUFFLE && typesize > 1) {
        filters[BLOSC2_MAX_FILTERS - 1] = doshuffle;
    }
    if blosc2_get_delta() {
        filters[BLOSC2_MAX_FILTERS - 2] = BLOSC_DELTA;
    }

    let nolock = std::env::var_os("BLOSC_NOLOCK").is_some();
    let mut cctx_clevel = if nolock {
        (clevel as u8) as i32
    } else {
        clevel
    };
    let mut cctx_typesize = if nolock {
        (typesize as u8) as i32
    } else {
        typesize
    };
    if nolock {
        if let Ok(v) = std::env::var("BLOSC_CLEVEL") {
            let parsed = parse_c_strtol_prefix(&v);
            if parsed >= 0 {
                cctx_clevel = parsed.min(i32::MAX as i64) as i32;
            }
        }
        if let Ok(v) = std::env::var("BLOSC_TYPESIZE") {
            let parsed = parse_c_strtol_prefix(&v);
            if parsed > 0 {
                cctx_typesize = parsed.min(i32::MAX as i64) as i32;
            }
        }
        if cctx_typesize as usize > BLOSC_MAX_TYPESIZE {
            cctx_typesize = 1;
        }
    }
    if !(0..=9).contains(&cctx_clevel) {
        return Err("Invalid compression level");
    }
    if dest.len() < BLOSC2_MAX_OVERHEAD {
        return Err("Destination too small");
    }
    let cparams = CParams {
        compcode: compcode as u8,
        clevel: cctx_clevel as u8,
        typesize: cctx_typesize,
        blocksize: if nolock { 0 } else { blosc1_get_blocksize() },
        splitmode: blosc1_get_splitmode(),
        nthreads: blosc2_get_nthreads(),
        filters,
        ..Default::default()
    };
    let format = if std::env::var_os("BLOSC_BLOSC1_COMPAT").is_some() {
        ChunkFormat::Blosc1
    } else {
        ChunkFormat::Blosc2
    };
    match compress_chunk_into_limited(src, &cparams, dest, format) {
        Err("Destination too small") => Ok(0),
        result => result,
    }
}

/// Blosc1-style decompression wrapper.
pub fn blosc1_decompress(src: &[u8], dest: &mut [u8]) -> Result<usize, &'static str> {
    let dparams = DParams {
        nthreads: apply_blosc_decompress_env_overrides()?,
        ..Default::default()
    };
    decompress_into_with_dparams(src, dest, &dparams)
}

/// Map this crate's string errors onto the closest C-Blosc2 error code.
///
/// The high-level Rust API intentionally keeps returning `Result`; this mapper is
/// only for C-style adapter functions whose successful return is a byte/count
/// value and whose failure return is a negative `BLOSC2_ERROR_*` code.
pub fn blosc2_error_code(err: &str) -> i32 {
    match err {
        "Destination too small" => BLOSC2_ERROR_WRITE_BUFFER,
        "Buffer too small for header"
        | "Chunk too small"
        | "Chunk too small for header"
        | "Chunk too small for block table"
        | "Chunk too small for compressed block"
        | "Chunk too small for dictionary"
        | "Chunk too small for dictionary size"
        | "Chunk too small for memcpyed data"
        | "Chunk too small for VL-block table"
        | "VL-block span too small" => BLOSC2_ERROR_READ_BUFFER,
        "Unsupported codec"
        | "Unsupported Blosc1 compressor code"
        | "Codec cannot be used in Blosc1 chunks" => BLOSC2_ERROR_CODEC_SUPPORT,
        "Codec compression failed"
        | "Codec decompression failed"
        | BLIZZ_PARAMS_ERROR
        | "Dictionary compression is only supported for Zstd, LZ4, and LZ4HC" => {
            BLOSC2_ERROR_CODEC_PARAM
        }
        "Chunk truncated" => BLOSC2_ERROR_INVALID_HEADER,
        "Dictionary compression failed"
        | "Dictionary decompression failed"
        | "Invalid dictionary size"
        | "Invalid dictionary offset" => BLOSC2_ERROR_CODEC_DICT,
        "Filter pipeline failed"
        | filters::NDMEAN_BLOCKSHAPE_ERROR
        | "Execution of prefilter function failed"
        | "Unsupported filter"
        | "Filter cannot be used in Blosc1 chunks"
        | "Global plugin filter is not supported"
        | "Invalid trunc_prec filter metadata" => BLOSC2_ERROR_FILTER_PIPELINE,
        "Execution of postfilter function failed" => BLOSC2_ERROR_POSTFILTER,
        "NaN special only valid for 4 or 8 byte types"
        | "Split streams do not cover the block"
        | "Maskout length must match the number of blocks"
        | "Maskout is not supported for VL-block chunks" => BLOSC2_ERROR_DATA,
        "Input too large" | "VL-block input too large" | "Too many VL-blocks" => {
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        }
        "Invalid compression level" => BLOSC2_ERROR_CODEC_PARAM,
        "Unsupported Blosc1 shuffle mode"
        | "Invalid blocksize"
        | "Blocksize too large"
        | "Invalid split mode"
        | "Invalid splitmode"
        | "Invalid thread count"
        | "Invalid typesize"
        | "Item range out of bounds"
        | "Byte range does not consist of whole items"
        | "Item range overflow"
        | "Chunk does not use VL-blocks"
        | "Dictionaries cannot be used in Blosc1 chunks"
        | "VL-blocks cannot be used in Blosc1 chunks"
        | "VL-block input cannot be empty"
        | "VL-blocks cannot be empty"
        | "getitem is not supported for VL-block chunks"
        | "VL-block index out of range" => BLOSC2_ERROR_INVALID_PARAM,
        err if err.contains("version") || err.contains("Version") => BLOSC2_ERROR_VERSION_SUPPORT,
        err if err.contains("out of bounds") || err.contains("overflow") => {
            BLOSC2_ERROR_INVALID_PARAM
        }
        err if err.contains("too small") => BLOSC2_ERROR_READ_BUFFER,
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

fn usize_to_c_return(value: usize) -> i32 {
    i32::try_from(value).unwrap_or(BLOSC2_ERROR_2GB_LIMIT)
}

fn result_len_to_c(result: Result<usize, &'static str>) -> i32 {
    match result {
        Ok(value) => usize_to_c_return(value),
        Err(err) => blosc2_error_code(err),
    }
}

fn checked_c_buffer_len(size: i32, available: usize) -> Result<usize, i32> {
    let size = usize::try_from(size).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    if size > available {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    Ok(size)
}

fn checked_c_chunk_src_len(srcsize: i32, available: usize) -> Result<usize, i32> {
    if srcsize < 0 {
        return Err(BLOSC2_ERROR_READ_BUFFER);
    }
    let srcsize = srcsize as usize;
    if srcsize > available {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    if srcsize < BLOSC_MIN_HEADER_LENGTH {
        return Err(BLOSC2_ERROR_READ_BUFFER);
    }
    Ok(srcsize)
}

fn checked_c_declared_chunk(src: &[u8], srcsize: i32) -> Result<&[u8], i32> {
    if srcsize < 0 {
        return Err(BLOSC2_ERROR_READ_BUFFER);
    }
    let declared = srcsize as usize;
    if declared < BLOSC_MIN_HEADER_LENGTH {
        return Err(BLOSC2_ERROR_READ_BUFFER);
    }
    let minimal = match ChunkHeader::read_minimal(src) {
        Ok(header) => header,
        Err(err) => return Err(cbuffer_header_error_code(err)),
    };
    if minimal.is_extended() && declared < BLOSC_EXTENDED_HEADER_LENGTH {
        return Err(BLOSC2_ERROR_READ_BUFFER);
    }
    let header = match ChunkHeader::read(src) {
        Ok(header) => header,
        Err(err) => return Err(cbuffer_header_error_code(err)),
    };
    if header.cbytes < BLOSC_MIN_HEADER_LENGTH as i32 {
        return Err(BLOSC2_ERROR_INVALID_HEADER);
    }
    let cbytes = header.cbytes as usize;
    if cbytes > declared {
        return Err(BLOSC2_ERROR_INVALID_HEADER);
    }
    if cbytes > src.len() {
        return Err(BLOSC2_ERROR_READ_BUFFER);
    }
    Ok(&src[..cbytes])
}

/// C-style compression adapter: returns bytes written, or a negative
/// `BLOSC2_ERROR_*` code on failure.
pub fn blosc1_compress_c(
    clevel: i32,
    doshuffle: i32,
    typesize: i32,
    src: &[u8],
    dest: &mut [u8],
) -> i32 {
    let mut clevel = clevel;
    let mut doshuffle = doshuffle as u8;
    let mut typesize = typesize;
    let mut compcode = blosc1_get_compressor_code_i32();
    if let Err(err) =
        apply_blosc_env_overrides(&mut clevel, &mut doshuffle, &mut typesize, &mut compcode)
    {
        return blosc2_error_code(err);
    }
    if dest.len() < BLOSC2_MAX_OVERHEAD {
        return BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED;
    }
    match blosc1_compress_i32_prepared(clevel, doshuffle, typesize, compcode, src, dest) {
        Ok(value) => usize_to_c_return(value),
        Err("Destination too small") => 0,
        Err(err) => blosc2_error_code(err),
    }
}

/// C-style non-context Blosc2 compression adapter with explicit buffer sizes.
pub fn blosc2_compress(
    clevel: i32,
    doshuffle: i32,
    typesize: i32,
    src: &[u8],
    srcsize: i32,
    dest: &mut [u8],
    destsize: i32,
) -> i32 {
    let mut clevel = clevel;
    let mut doshuffle = doshuffle as u8;
    let mut typesize = typesize;
    let mut compcode = blosc1_get_compressor_code_i32();
    if let Err(err) =
        apply_blosc_env_overrides(&mut clevel, &mut doshuffle, &mut typesize, &mut compcode)
    {
        return blosc2_error_code(err);
    }
    let srcsize = match checked_c_buffer_len(srcsize, src.len()) {
        Ok(size) => size,
        Err(code) => return code,
    };
    if destsize < 0 {
        return BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED;
    }
    let destsize = match checked_c_buffer_len(destsize, dest.len()) {
        Ok(size) => size,
        Err(code) => return code,
    };
    if destsize < BLOSC2_MAX_OVERHEAD {
        return BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED;
    }
    match blosc1_compress_i32_prepared(
        clevel,
        doshuffle,
        typesize,
        compcode,
        &src[..srcsize],
        &mut dest[..destsize],
    ) {
        Ok(value) => usize_to_c_return(value),
        Err("Destination too small") => 0,
        Err(err) => blosc2_error_code(err),
    }
}

/// C-style decompression adapter: returns bytes written, or a negative
/// `BLOSC2_ERROR_*` code on failure.
pub fn blosc1_decompress_c(src: &[u8], dest: &mut [u8]) -> i32 {
    result_len_to_c(blosc1_decompress(src, dest))
}

/// C-style non-context Blosc2 decompression adapter with explicit buffer sizes.
pub fn blosc2_decompress(src: &[u8], srcsize: i32, dest: &mut [u8], destsize: i32) -> i32 {
    if let Err(err) = apply_blosc_decompress_env_overrides() {
        return blosc2_error_code(err);
    }
    let chunk = match checked_c_declared_chunk(src, srcsize) {
        Ok(chunk) => chunk,
        Err(code) => return code,
    };
    if destsize < 0 {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    let destsize = match checked_c_buffer_len(destsize, dest.len()) {
        Ok(size) => size,
        Err(code) => return code,
    };
    result_len_to_c(blosc1_decompress(chunk, &mut dest[..destsize]))
}

/// C-style chunk validation adapter: returns `BLOSC2_ERROR_SUCCESS` on success,
/// or a negative `BLOSC2_ERROR_*` code on failure.
pub fn cbuffer_validate_c(chunk: &[u8]) -> i32 {
    if chunk.len() < BLOSC_MIN_HEADER_LENGTH {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    match blosc1_cbuffer_validate_shallow(chunk) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(Blosc1ValidateError::ReadBuffer) => BLOSC2_ERROR_READ_BUFFER,
        Err(Blosc1ValidateError::InvalidHeader) => BLOSC2_ERROR_INVALID_HEADER,
        Err(Blosc1ValidateError::MemoryAlloc) => BLOSC2_ERROR_MEMORY_ALLOC,
    }
}

/// C-style getitem adapter: writes into `dest` and returns bytes written, or a
/// negative `BLOSC2_ERROR_*` code on failure.
pub fn getitem_c(chunk: &[u8], start: i32, nitems: i32, dest: &mut [u8]) -> i32 {
    if nitems == 0 {
        return getitem_zero_items_c(chunk);
    }
    if nitems < 0 {
        let header = match ChunkHeader::read(chunk) {
            Ok(header) => header,
            Err(err) => return cbuffer_header_error_code(err),
        };
        if header.vl_blocks() {
            return blosc2_error_code("getitem is not supported for VL-block chunks");
        }
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if start < 0 {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if let Some(required) = getitem_required_dest_len(chunk, nitems as usize) {
        if dest.len() < required {
            return BLOSC2_ERROR_WRITE_BUFFER;
        }
    }
    match getitem_special_uninit_len_c(chunk, start as usize, nitems as usize) {
        Ok(Some(len)) => return usize_to_c_return(len),
        Ok(None) => {}
        Err(err) => return blosc2_error_code(err),
    }
    match getitem(chunk, start as usize, nitems as usize) {
        Ok(items) => {
            if dest.len() < items.len() {
                return BLOSC2_ERROR_WRITE_BUFFER;
            }
            dest[..items.len()].copy_from_slice(&items);
            usize_to_c_return(items.len())
        }
        Err(err) => blosc2_error_code(err),
    }
}

fn getitem_zero_items_c(chunk: &[u8]) -> i32 {
    let header = match ChunkHeader::read(chunk) {
        Ok(header) => header,
        Err(err) => return cbuffer_header_error_code(err),
    };
    if header.vl_blocks() {
        return blosc2_error_code("getitem is not supported for VL-block chunks");
    }
    0
}

fn checked_getitem_c_header(chunk: &[u8]) -> Result<(), i32> {
    let header = ChunkHeader::read(chunk).map_err(cbuffer_header_error_code)?;
    if header.vl_blocks() {
        return Err(blosc2_error_code(
            "getitem is not supported for VL-block chunks",
        ));
    }
    Ok(())
}

fn getitem_required_dest_len(chunk: &[u8], nitems: usize) -> Option<usize> {
    let header = ChunkHeader::read_minimal(chunk).ok()?;
    validate_minimal_header(&header).ok()?;
    (header.typesize as usize).checked_mul(nitems)
}

fn getitem_special_uninit_len_c(
    chunk: &[u8],
    start: usize,
    nitems: usize,
) -> Result<Option<usize>, &'static str> {
    let header = normalize_header_for_regular_decompression(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    if header.vl_blocks() {
        return Err("getitem is not supported for VL-block chunks");
    }
    if header.special_type() != BLOSC2_SPECIAL_UNINIT {
        return Ok(None);
    }
    let typesize = header.typesize as usize;
    if typesize == 0 {
        return Err("Invalid typesize");
    }
    let byte_start = start.checked_mul(typesize).ok_or("Item range overflow")?;
    let byte_len = nitems.checked_mul(typesize).ok_or("Item range overflow")?;
    let byte_end = byte_start
        .checked_add(byte_len)
        .ok_or("Item range overflow")?;
    if byte_end > header.nbytes as usize {
        return Err("Item range out of bounds");
    }
    Ok(Some(byte_len))
}

/// C-style `blosc2_getitem` adapter with explicit source and destination sizes.
pub fn blosc2_getitem_c(
    chunk: &[u8],
    srcsize: i32,
    start: i32,
    nitems: i32,
    dest: &mut [u8],
    destsize: i32,
) -> i32 {
    let chunk = match checked_c_declared_chunk(chunk, srcsize) {
        Ok(chunk) => chunk,
        Err(code) => return code,
    };
    if let Err(code) = checked_getitem_c_header(chunk) {
        return code;
    }
    if nitems == 0 {
        return 0;
    }
    let header = match ChunkHeader::read(chunk) {
        Ok(header) => header,
        Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
    };
    if nitems < 0 {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let (start64, nitems64) = (i64::from(start), i64::from(nitems));
    let (typesize, nbytes) = (i64::from(header.typesize), i64::from(header.nbytes));
    if nitems64 * typesize > i64::from(destsize) {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    if start < 0 || (start64 + nitems64) * typesize > nbytes {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let destsize = destsize as usize;
    if destsize > dest.len() {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if let Some(required) = getitem_required_dest_len(chunk, nitems as usize) {
        if destsize < required {
            return BLOSC2_ERROR_WRITE_BUFFER;
        }
    }
    getitem_c(chunk, start, nitems, &mut dest[..destsize])
}

/// C-style `blosc2_getitem_ctx` adapter with explicit source and destination sizes.
pub fn blosc2_getitem_ctx_c(
    dctx: &DContext,
    chunk: &[u8],
    srcsize: i32,
    start: i32,
    nitems: i32,
    dest: &mut [u8],
    destsize: i32,
) -> i32 {
    let chunk = match checked_c_declared_chunk(chunk, srcsize) {
        Ok(chunk) => chunk,
        Err(code) => return code,
    };
    if let Err(code) = checked_getitem_c_header(chunk) {
        return code;
    }
    if nitems == 0 {
        return 0;
    }
    let header = match ChunkHeader::read(chunk) {
        Ok(header) => header,
        Err(_) => return BLOSC2_ERROR_INVALID_PARAM,
    };
    if nitems < 0 {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let (start64, nitems64) = (i64::from(start), i64::from(nitems));
    let (typesize, nbytes) = (i64::from(header.typesize), i64::from(header.nbytes));
    if nitems64 * typesize > i64::from(destsize) {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    if start < 0 || (start64 + nitems64) * typesize > nbytes {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let destsize = destsize as usize;
    if destsize > dest.len() {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    if let Some(required) = getitem_required_dest_len(chunk, nitems as usize) {
        if destsize < required {
            return BLOSC2_ERROR_WRITE_BUFFER;
        }
    }
    match getitem_special_uninit_len_c(chunk, start as usize, nitems as usize) {
        Ok(Some(len)) => return usize_to_c_return(len),
        Ok(None) => {}
        Err(err) => return blosc2_error_code(err),
    }
    result_len_to_c(dctx.get_items_into(
        chunk,
        start as usize,
        nitems as usize,
        &mut dest[..destsize],
    ))
}

/// C-style adapter for [`DContext::get_item_bytes_into`]: `nbytes`, or a negative
/// `BLOSC2_ERROR_*` code.
pub fn blosc2_getitem_bytes_ctx(
    dctx: &DContext,
    chunk: &[u8],
    srcsize: i32,
    start: i32,
    nbytes: i32,
    dest: &mut [u8],
    destsize: i32,
) -> i32 {
    let chunk = match checked_c_declared_chunk(chunk, srcsize) {
        Ok(chunk) => chunk,
        Err(code) => return code,
    };
    if let Err(code) = checked_getitem_c_header(chunk) {
        return code;
    }
    let (Ok(start), Ok(nbytes)) = (usize::try_from(start), usize::try_from(nbytes)) else {
        return BLOSC2_ERROR_INVALID_PARAM;
    };
    match byte_range_to_items(chunk, start, nbytes) {
        Ok((start, nitems)) => blosc2_getitem_ctx_c(
            dctx,
            chunk,
            srcsize,
            start as i32,
            nitems as i32,
            dest,
            destsize,
        ),
        Err(err) => blosc2_error_code(err),
    }
}

/// Decompress a Blosc2 chunk using the specified number of threads.
pub fn decompress_chunk_with_threads(chunk: &[u8], nthreads: i16) -> Result<Vec<u8>, &'static str> {
    let dparams = DParams {
        nthreads,
        ..Default::default()
    };
    decompress_chunk_with_dparams(chunk, &dparams)
}

/// Backwards-compatible alias for [`decompress_chunk_with_threads`].
pub fn decompress_with_threads(chunk: &[u8], nthreads: i16) -> Result<Vec<u8>, &'static str> {
    decompress_chunk_with_threads(chunk, nthreads)
}

/// Decompress a Blosc2 chunk into a caller-provided destination buffer using the specified
/// number of threads. Returns the number of bytes written.
pub fn decompress_chunk_into_with_threads(
    chunk: &[u8],
    dest: &mut [u8],
    nthreads: i16,
) -> Result<usize, &'static str> {
    let dparams = DParams {
        nthreads,
        ..Default::default()
    };
    decompress_chunk_into_with_dparams(chunk, dest, &dparams)
}

/// Backwards-compatible alias for [`decompress_chunk_into_with_threads`].
pub fn decompress_into_with_threads(
    chunk: &[u8],
    dest: &mut [u8],
    nthreads: i16,
) -> Result<usize, &'static str> {
    decompress_chunk_into_with_threads(chunk, dest, nthreads)
}

/// Decompress a Blosc2 chunk using the supplied decompression parameters.
pub fn decompress_chunk_with_dparams(
    chunk: &[u8],
    dparams: &DParams,
) -> Result<Vec<u8>, &'static str> {
    if dparams.nthreads < 1 {
        return Err("Invalid thread count");
    }

    let header = normalize_header_for_regular_decompression(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    let layout = validate_chunk_layout(chunk, &header)?;
    let nbytes = header.nbytes as usize;
    // Postfilters and registered codecs are safe functions that may read their
    // output buffer, or claim more bytes than they wrote.
    let mut output = decompression_output_buffer(
        nbytes,
        header.special_type() == BLOSC2_SPECIAL_UNINIT
            || dparams.block_maskout.is_some()
            || dparams.postfilter.is_some()
            || !core_builtin_codec(header.compcode()),
    )?;
    let written = decompress_chunk_into_with_header(chunk, &header, &layout, &mut output, dparams)?;
    debug_assert_eq!(written, nbytes);
    Ok(output)
}

/// Backwards-compatible alias for [`decompress_chunk_with_dparams`].
pub fn decompress_with_dparams(chunk: &[u8], dparams: &DParams) -> Result<Vec<u8>, &'static str> {
    decompress_chunk_with_dparams(chunk, dparams)
}

/// Decompress a Blosc2 chunk into a caller-provided destination buffer using the supplied
/// decompression parameters. Returns the number of bytes written.
pub fn decompress_chunk_into_with_dparams(
    chunk: &[u8],
    dest: &mut [u8],
    dparams: &DParams,
) -> Result<usize, &'static str> {
    if dparams.nthreads < 1 {
        return Err("Invalid thread count");
    }

    let header = normalize_header_for_regular_decompression(ChunkHeader::read(chunk)?);
    validate_header(&header, chunk.len())?;
    let layout = validate_chunk_layout(chunk, &header)?;
    decompress_chunk_into_with_header(chunk, &header, &layout, dest, dparams)
}

/// Backwards-compatible alias for [`decompress_chunk_into_with_dparams`].
pub fn decompress_into_with_dparams(
    chunk: &[u8],
    dest: &mut [u8],
    dparams: &DParams,
) -> Result<usize, &'static str> {
    decompress_chunk_into_with_dparams(chunk, dest, dparams)
}

/// The unmasked blocks of a chunk, from [`decompress_unmasked_blocks`].
pub(crate) struct ChunkBlocks {
    /// The stored blocks one after another, or the whole chunk.
    data: Vec<u8>,
    /// `None` if `data` is the whole chunk.
    stored: Option<StoredBlocks>,
}

struct StoredBlocks {
    /// Uncompressed size of the whole chunk.
    nbytes: usize,
    blocksize: usize,
    /// Index of each block of the chunk among those in `data`, or `MASKED`.
    positions: Vec<u32>,
}

impl StoredBlocks {
    const MASKED: u32 = u32::MAX;
}

impl From<Vec<u8>> for ChunkBlocks {
    /// `data` is a whole chunk.
    fn from(data: Vec<u8>) -> Self {
        Self { data, stored: None }
    }
}

impl ChunkBlocks {
    /// Uncompressed size of the whole chunk.
    pub(crate) fn len(&self) -> usize {
        self.stored
            .as_ref()
            .map_or(self.data.len(), |stored| stored.nbytes)
    }

    /// Bytes `range` of the chunk. Fails if they are not all in unmasked blocks.
    pub(crate) fn get(&self, range: std::ops::Range<usize>) -> Result<&[u8], &'static str> {
        const ERROR: &str = "Chunk range is masked out or out of bounds";
        let Some(stored) = &self.stored else {
            return self.data.get(range).ok_or(ERROR);
        };
        if range.start >= range.end || range.end > stored.nbytes {
            return if range.start == range.end && range.end <= stored.nbytes {
                Ok(&[])
            } else {
                Err(ERROR)
            };
        }
        let first = range.start / stored.blocksize;
        let last = (range.end - 1) / stored.blocksize;
        let (first_pos, last_pos) = (stored.positions[first], stored.positions[last]);
        // Positions go up by one per unmasked block, so a masked block in between shows.
        if first_pos == StoredBlocks::MASKED
            || last_pos == StoredBlocks::MASKED
            || (last_pos - first_pos) as usize != last - first
        {
            return Err(ERROR);
        }
        let start = first_pos as usize * stored.blocksize + range.start % stored.blocksize;
        self.data.get(start..start + range.len()).ok_or(ERROR)
    }

    /// The whole chunk, with zeros for the masked blocks.
    pub(crate) fn into_vec(self) -> Vec<u8> {
        let Some(stored) = self.stored else {
            return self.data;
        };
        let mut out = vec![0; stored.nbytes];
        for (dest, &pos) in out.chunks_mut(stored.blocksize).zip(&stored.positions) {
            if pos != StoredBlocks::MASKED {
                let start = pos as usize * stored.blocksize;
                dest.copy_from_slice(&self.data[start..start + dest.len()]);
            }
        }
        out
    }
}

/// Like [`decompress_chunk_with_dparams`], but without room for the masked blocks, which
/// can be nearly all of a large chunk.
///
/// The whole chunk is decoded into one buffer if nothing is masked, if it has VL-blocks,
/// and if user callbacks run, since those can see where a block is stored. Also if the
/// blocks are so small that the tables of them would take more memory than they save.
pub(crate) fn decompress_unmasked_blocks(
    chunk: &[u8],
    dparams: &DParams,
) -> Result<ChunkBlocks, &'static str> {
    if dparams.nthreads < 1 {
        return Err("Invalid thread count");
    }
    let header = normalize_header_for_regular_decompression(ChunkHeader::read(chunk)?);
    let maskout = dparams.block_maskout.as_deref().unwrap_or(&[]);
    if dparams.postfilter.is_some() || !has_single_blocks(chunk, &header, maskout) {
        return decompress_chunk_with_dparams(chunk, dparams).map(ChunkBlocks::from);
    }
    validate_header(&header, chunk.len())?;
    let layout = validate_chunk_layout(chunk, &header)?;
    let maskout = validated_block_maskout(dparams, header.nblocks())?.unwrap_or(&[]);
    decode_blocks(chunk, &header, &layout.block_limits, None, maskout, dparams)
}

/// Whether the blocks of a chunk are decoded one by one with this mask. Only the header is
/// used from `chunk`.
fn has_single_blocks(chunk: &[u8], header: &ChunkHeader, maskout: &[bool]) -> bool {
    const MIN_BLOCKSIZE: i32 = 64;
    maskout.contains(&true)
        && !header.vl_blocks()
        && header.nbytes != 0
        && header.blocksize >= MIN_BLOCKSIZE
        && chunk_uses_only_builtin_codecs_and_filters(chunk)
}

/// Give each block of a chunk that is not set in `maskout` to `use_block`, together with its
/// index, in the thread that decodes it. That is faster than a buffer for the whole chunk,
/// because the block is still in the cache then.
///
/// Returns false, and does nothing, if one thread has to do all, since a buffer is as fast
/// then, if the chunk is not divided like `nbytes` and `blocksize` say, and for chunks that
/// need all of their blocks or user callbacks, or no decoding.
/// After an error, some of the other blocks may have been used.
pub(crate) fn decompress_each_block<E: From<&'static str> + Send>(
    chunk: &[u8],
    (nbytes, blocksize): (usize, usize),
    maskout: Option<&[bool]>,
    dparams: &DParams,
    use_block: impl Fn(usize, &[u8]) -> Result<(), E> + Sync,
) -> Result<bool, E> {
    let header = normalize_header_for_regular_decompression(ChunkHeader::read(chunk)?);
    let Some(pool) = pool_for_each_block(chunk, &header, (nbytes, blocksize), maskout, dparams)
    else {
        return Ok(false);
    };
    validate_header(&header, chunk.len())?;
    let limits = validate_chunk_layout(chunk, &header)?.block_limits;
    decode_each_block(
        chunk, &header, &limits, None, maskout, dparams, pool, use_block,
    )?;
    Ok(true)
}

/// The threads for [`decompress_each_block`], or `None` if it is not for this chunk. Only the
/// header is used from `chunk`.
fn pool_for_each_block(
    chunk: &[u8],
    header: &ChunkHeader,
    (nbytes, blocksize): (usize, usize),
    maskout: Option<&[bool]>,
    dparams: &DParams,
) -> Option<(Arc<rayon::ThreadPool>, i16)> {
    let is_possible = dparams.nthreads > 1
        && dparams.postfilter.is_none()
        && dparams.block_maskout.is_none()
        && !header.vl_blocks()
        && header.special_type() == BLOSC2_NO_SPECIAL
        && !header.filters.contains(&BLOSC_DELTA)
        && nbytes != 0
        && header.nbytes as usize == nbytes
        && header.blocksize as usize == blocksize
        && blocksize >= TINY_BLOCKSIZE
        && maskout.is_none_or(|maskout| maskout.len() == header.nblocks())
        && chunk_uses_only_builtin_codecs_and_filters(chunk);
    if !is_possible {
        return None;
    }
    let jobs = maskout.map_or(header.nblocks(), |maskout| {
        maskout.iter().filter(|&&masked| !masked).count()
    });
    thread_pool_for_jobs(dparams.nthreads, jobs)
}

/// [`decompress_each_block`] with the arguments of [`decode_blocks`].
#[allow(clippy::too_many_arguments)]
fn decode_each_block<E: From<&'static str> + Send>(
    chunk: &[u8],
    header: &ChunkHeader,
    limits: &[usize],
    starts: Option<&[usize]>,
    maskout: Option<&[bool]>,
    dparams: &DParams,
    (pool, threads): (Arc<rayon::ThreadPool>, i16),
    use_block: impl Fn(usize, &[u8]) -> Result<(), E> + Sync,
) -> Result<(), E> {
    let dparams = &*chunk_dparams(dparams, header);
    let nbytes = header.nbytes as usize;
    let blocksize = header.blocksize as usize;
    let blocks: Vec<usize> = (0..header.nblocks())
        .filter(|&block_idx| !block_is_masked(maskout, block_idx))
        .collect();
    let payload_start = embedded_payload_start(chunk, header)?;
    let dict = match header.memcpyed() {
        true => None,
        false => embedded_codec_dictionary(chunk, header)?.map(codecs::CodecDict::new),
    };

    let next = AtomicUsize::new(0);
    // Of the first bad block, as in `decompress_chunk_into_with_header`.
    let first_err = std::sync::Mutex::new(None::<(usize, E)>);
    let work = || {
        let one_block = |block_idx: usize, block: &mut [u8], scratch: [&mut [u8]; 2]| {
            let block_start = block_idx * blocksize;
            let len = blocksize.min(nbytes - block_start);
            if header.memcpyed() {
                let start = starts.map_or(payload_start + block_start, |at| at[block_idx]);
                let block = chunk.get(start..start + len);
                return use_block(block_idx, block.ok_or("Chunk too small for memcpyed data")?);
            }
            let [scratch1, scratch2] = scratch;
            decompress_block_into(
                chunk,
                block_idx,
                block_start,
                &mut block[..len],
                blocksize,
                len < blocksize,
                header,
                None,
                dict,
                dparams,
                scratch1,
                scratch2,
                0,
                limits[block_idx],
            )?;
            use_block(block_idx, &block[..len])
        };
        let run = |scratch1: &mut [u8], scratch2: &mut [u8]| -> Result<(), (usize, E)> {
            let mut block = Vec::new();
            while let Some(&block_idx) = blocks.get(next.fetch_add(1, Ordering::Relaxed)) {
                if block.is_empty() && !header.memcpyed() {
                    // As in `decompress_chunk_with_dparams`.
                    let zeroed = !core_builtin_codec(header.compcode());
                    block = decompression_output_buffer(blocksize, zeroed)
                        .map_err(|err| (block_idx, err.into()))?;
                }
                one_block(block_idx, &mut block, [&mut *scratch1, &mut *scratch2])
                    .map_err(|err| (block_idx, err))?;
            }
            Ok(())
        };
        if let Err(err) = with_decompress_scratch(blocksize, run) {
            next.store(blocks.len(), Ordering::Relaxed);
            let mut first = first_err.lock().unwrap();
            if first
                .as_ref()
                .is_none_or(|(block_idx, _)| err.0 < *block_idx)
            {
                *first = Some(err);
            }
        }
    };
    pool.in_place_scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|_| work());
        }
    });
    match first_err.into_inner().unwrap() {
        Some((_, err)) => Err(err),
        None => Ok(()),
    }
}

/// Decode the blocks that are not set in `maskout`. `limits` has the ends of all blocks in
/// `chunk`, and `starts` where they begin if it does not hold the others, see [`parts::ChunkPart`].
fn decode_blocks(
    chunk: &[u8],
    header: &ChunkHeader,
    limits: &[usize],
    starts: Option<&[usize]>,
    maskout: &[bool],
    dparams: &DParams,
) -> Result<ChunkBlocks, &'static str> {
    let dparams = chunk_dparams(dparams, header);
    let dparams: &DParams = &dparams;

    let nbytes = header.nbytes as usize;
    let blocksize = header.blocksize as usize;
    let nblocks = header.nblocks();
    let block_len = |block_idx: usize| blocksize.min(nbytes - block_idx * blocksize);
    let mut blocks = Vec::new();
    let mut positions = vec![StoredBlocks::MASKED; nblocks];
    for (block_idx, _) in maskout.iter().enumerate().filter(|(_, &masked)| !masked) {
        positions[block_idx] = blocks.len() as u32;
        blocks.push(block_idx);
    }
    // Only the last block of a chunk can be shorter, and that is also the last one here.
    let data_len = blocks
        .last()
        .map_or(0, |&last| (blocks.len() - 1) * blocksize + block_len(last));
    // As in `decompress_chunk_with_dparams`.
    let mut data = decompression_output_buffer(
        data_len,
        header.special_type() == BLOSC2_SPECIAL_UNINIT || !core_builtin_codec(header.compcode()),
    )?;

    let payload_start = embedded_payload_start(chunk, header)?;
    if header.special_type() != BLOSC2_NO_SPECIAL {
        for (&block_idx, dest) in blocks.iter().zip(data.chunks_mut(blocksize)) {
            let start = block_idx * blocksize;
            write_special_range(chunk, header, nbytes, payload_start, start, dest)?;
        }
    } else if header.memcpyed() {
        for (&block_idx, dest) in blocks.iter().zip(data.chunks_mut(blocksize)) {
            let start = starts.map_or(payload_start + block_idx * blocksize, |at| at[block_idx]);
            let src = chunk.get(start..start + dest.len());
            dest.copy_from_slice(src.ok_or("Chunk too small for memcpyed data")?);
        }
    } else {
        let dict = embedded_codec_dictionary(chunk, header)?.map(codecs::CodecDict::new);
        let decode = |blocks: &[usize], dest: &mut [u8], dref: Option<&[u8]>| {
            with_decompress_scratch(blocksize, |scratch1, scratch2| {
                for (&block_idx, dest) in blocks.iter().zip(dest.chunks_mut(blocksize)) {
                    let is_leftover = dest.len() < blocksize;
                    decompress_block_into(
                        chunk,
                        block_idx,
                        block_idx * blocksize,
                        dest,
                        blocksize,
                        is_leftover,
                        header,
                        dref,
                        dict,
                        dparams,
                        scratch1,
                        scratch2,
                        0,
                        limits[block_idx],
                    )?;
                }
                Ok(())
            })
        };

        let mut blocks = &blocks[..];
        let mut dest = &mut data[..];
        let block0;
        let mut dref = None;
        if header.filters.contains(&BLOSC_DELTA) && blocks.last().is_some_and(|&last| last > 0) {
            // The other blocks refer to block 0, also when that one is masked.
            if blocks[0] == 0 {
                let (first, rest) = dest.split_at_mut(blocksize);
                decode(&[0], first, None)?;
                dref = Some(&*first);
                blocks = &blocks[1..];
                dest = rest;
            } else {
                let mut buf = vec![0; block_len(0)];
                decode(&[0], &mut buf, None)?;
                block0 = buf;
                dref = Some(&block0[..]);
            }
        }
        if let Some((pool, threads)) = thread_pool_for_jobs(dparams.nthreads, blocks.len()) {
            let part_len = blocks.len().div_ceil(threads as usize);
            let mut results = vec![Ok(()); blocks.len().div_ceil(part_len)];
            pool.in_place_scope(|scope| {
                let parts = blocks
                    .chunks(part_len)
                    .zip(dest.chunks_mut(part_len * blocksize));
                for ((blocks, dest), result) in parts.zip(&mut results) {
                    let decode = &decode;
                    scope.spawn(move |_| *result = decode(blocks, dest, dref));
                }
            });
            results.into_iter().collect::<Result<(), _>>()?;
        } else {
            decode(blocks, dest, dref)?;
        }
    }
    Ok(ChunkBlocks {
        data,
        stored: Some(StoredBlocks {
            nbytes,
            blocksize,
            positions,
        }),
    })
}

fn validated_block_maskout(
    dparams: &DParams,
    nblocks: usize,
) -> Result<Option<&[bool]>, &'static str> {
    match dparams.block_maskout.as_deref() {
        Some(maskout) if maskout.len() != nblocks => {
            Err("Maskout length must match the number of blocks")
        }
        Some(maskout) => Ok(Some(maskout)),
        None => Ok(None),
    }
}

fn block_is_masked(maskout: Option<&[bool]>, block_idx: usize) -> bool {
    maskout.is_some_and(|maskout| maskout[block_idx])
}

fn apply_postfilter_to_unmasked_blocks(
    dparams: &DParams,
    dest: &mut [u8],
    nbytes: usize,
    blocksize: usize,
    maskout: Option<&[bool]>,
    tid: i32,
) -> Result<(), &'static str> {
    if maskout.is_none() {
        return apply_postfilter_to_blocks(dparams, dest, nbytes, blocksize, tid);
    }
    if dparams.postfilter.is_none() {
        return Ok(());
    }
    if blocksize == 0 {
        return Err("Invalid blocksize");
    }
    let maskout = maskout.unwrap();
    for (block_idx, &masked) in maskout.iter().enumerate() {
        if masked {
            continue;
        }
        let block_start = block_idx * blocksize;
        let block_end = (block_start + blocksize).min(nbytes);
        let input = dest[block_start..block_end].to_vec();
        apply_postfilter(
            dparams,
            &input,
            &mut dest[block_start..block_end],
            block_start,
            block_idx,
            tid,
        )?;
    }
    Ok(())
}

/// Decompress a chunk given its already-parsed header, writing the output into `dest`.
///
/// Selects the appropriate fast path (special chunks, memcpyed payload, VL blocks,
/// delta-sequential, or block-parallel decoding) based on the header. `layout` is what
/// [`validate_chunk_layout`] returned for this chunk.
fn decompress_chunk_into_with_header(
    chunk: &[u8],
    header: &ChunkHeader,
    layout: &ChunkLayout,
    dest: &mut [u8],
    dparams: &DParams,
) -> Result<usize, &'static str> {
    let normalized_dparams = chunk_dparams(dparams, header);
    let dparams: &DParams = &normalized_dparams;
    let nbytes = header.nbytes as usize;
    if dest.len() < nbytes {
        return Err("Destination too small");
    }

    if nbytes == 0 {
        return Ok(0);
    }

    if header.vl_blocks() {
        let nblocks = header.blocksize as usize;
        let maskout = validated_block_maskout(dparams, nblocks)?;
        let dict = embedded_codec_dictionary(chunk, header)?.map(codecs::CodecDict::new);
        let mut output_len = 0usize;
        for nblock in 0..nblocks {
            let bsize = vl_block_nbytes(chunk, header, nblock)?;
            let end = output_len
                .checked_add(bsize)
                .ok_or("VL-block sizes do not add up to chunk nbytes")?;
            if end > nbytes {
                return Err("VL-block sizes do not add up to chunk nbytes");
            }
            if block_is_masked(maskout, nblock) {
                output_len = end;
                continue;
            }
            let block = decompress_validated_vl_block(
                chunk,
                header,
                layout.max_vl_block_nbytes,
                nblock,
                dict,
                dparams,
            )?;
            if block.len() != bsize {
                return Err("VL-block sizes do not add up to chunk nbytes");
            }
            dest[output_len..end].copy_from_slice(&block);
            output_len = end;
        }
        if output_len != nbytes {
            return Err("VL-block sizes do not add up to chunk nbytes");
        }
        return Ok(output_len);
    }

    let blocksize = header.blocksize as usize;
    let nblocks = header.nblocks();
    let maskout = validated_block_maskout(dparams, nblocks)?;
    let payload_start = embedded_payload_start(chunk, header)?;

    // Handle special values
    let special = header.special_type();
    if special != BLOSC2_NO_SPECIAL {
        // Whole runs of blocks at once: a header of 32 bytes can claim 2^31 of them.
        let mut first = 0;
        while first < nblocks {
            if block_is_masked(maskout, first) {
                first += 1;
                continue;
            }
            let end = maskout.map_or(nblocks, |maskout| {
                let run = maskout[first..].iter().position(|&masked| masked);
                run.map_or(nblocks, |run| first + run)
            });
            let start = first * blocksize;
            write_special_range(
                chunk,
                header,
                nbytes,
                payload_start,
                start,
                &mut dest[start..(end * blocksize).min(nbytes)],
            )?;
            first = end;
        }
        apply_postfilter_to_unmasked_blocks(
            dparams,
            &mut dest[..nbytes],
            nbytes,
            blocksize,
            maskout,
            0,
        )?;
        return Ok(nbytes);
    }

    // Handle memcpyed chunks
    if header.memcpyed() {
        if chunk.len() >= payload_start + nbytes {
            let src = &chunk[payload_start..payload_start + nbytes];
            if let Some(maskout) = maskout {
                for (block_idx, &masked) in maskout.iter().enumerate() {
                    if masked {
                        continue;
                    }
                    let block_start = block_idx * blocksize;
                    let block_end = (block_start + blocksize).min(nbytes);
                    dest[block_start..block_end].copy_from_slice(&src[block_start..block_end]);
                }
                apply_postfilter_to_unmasked_blocks(
                    dparams,
                    &mut dest[..nbytes],
                    nbytes,
                    blocksize,
                    Some(maskout),
                    0,
                )?;
                return Ok(nbytes);
            }
            copy_with_threads(src, &mut dest[..nbytes], dparams.nthreads);
            apply_postfilter_to_blocks(dparams, &mut dest[..nbytes], nbytes, blocksize, 0)?;
            return Ok(nbytes);
        }
        return Err("Chunk too small for memcpyed data");
    }

    let dict = embedded_codec_dictionary(chunk, header)?.map(codecs::CodecDict::new);
    let decode_to_dest = dparams.postfilter.is_none()
        && filters_effectively_noop(
            &header.filters,
            &header.filters_meta,
            header.typesize as usize,
        );

    // Check if delta filter is used (needs sequential block 0 first)
    let has_delta = header.filters.contains(&BLOSC_DELTA);

    // Allocate output without zero-filling. If a maskout is present, callers
    // own the skipped bytes; the allocating wrapper zero-initializes its buffer.
    let output = &mut dest[..nbytes];

    if has_delta {
        // Delta filter requires block 0 decoded first because later blocks
        // reference it. Reuse scratch buffers while writing finished blocks
        // directly into the final output buffer. When block 0 is masked it is
        // decoded into a private buffer, so the reference is still right and the
        // masked output stays untouched (C reads uninitialized output here).
        // With a postfilter the reference is private too, because it has to be the
        // block before postfiltering (C uses the postfiltered one, which is wrong).
        with_decompress_scratch(
            blocksize,
            |scratch1, scratch2| -> Result<(), &'static str> {
                let block0_end = blocksize.min(nbytes);
                let (first_block, rest) = output.split_at_mut(block0_end);
                let block0_masked = block_is_masked(maskout, 0);
                let need_ref = (1..nblocks).any(|idx| !block_is_masked(maskout, idx));
                let private_ref = need_ref && (block0_masked || dparams.postfilter.is_some());
                let mut private_block0 = Vec::new();
                let block0: &mut [u8] = if private_ref {
                    private_block0.resize(block0_end, 0);
                    &mut private_block0
                } else if !block0_masked {
                    &mut *first_block
                } else {
                    &mut []
                };
                let without_postfilter;
                let block0_dparams = if private_ref && dparams.postfilter.is_some() {
                    without_postfilter = DParams {
                        postfilter: None,
                        ..dparams.clone()
                    };
                    &without_postfilter
                } else {
                    dparams
                };
                if !block0.is_empty() {
                    decompress_block_into(
                        chunk,
                        0,
                        0,
                        block0,
                        blocksize,
                        nblocks == 1 && block0_end < blocksize,
                        header,
                        None,
                        dict,
                        block0_dparams,
                        scratch1,
                        scratch2,
                        0,
                        layout.block_limits[0],
                    )?;
                }
                let dref: &[u8] = if private_ref {
                    if !block0_masked {
                        apply_postfilter(dparams, &private_block0, first_block, 0, 0, 0)?;
                    }
                    &private_block0
                } else {
                    first_block
                };

                let decode = |block_idx: usize,
                              block: &mut [u8],
                              scratch1: &mut [u8],
                              scratch2: &mut [u8],
                              tid: i32| {
                    let is_leftover = block.len() < blocksize;
                    decompress_block_into(
                        chunk,
                        block_idx,
                        block_idx * blocksize,
                        block,
                        blocksize,
                        is_leftover,
                        header,
                        Some(dref),
                        dict,
                        dparams,
                        scratch1,
                        scratch2,
                        tid,
                        layout.block_limits[block_idx],
                    )
                };
                let mut rest = (1..nblocks)
                    .zip(rest.chunks_mut(blocksize))
                    .filter(|&(block_idx, _)| !block_is_masked(maskout, block_idx));
                let jobs = if dparams.nthreads <= 1 || has_many_tiny_blocks(blocksize, nblocks) {
                    1
                } else {
                    (1..nblocks)
                        .filter(|&idx| !block_is_masked(maskout, idx))
                        .count()
                };
                let Some((pool, threads)) = thread_pool_for_jobs(dparams.nthreads, jobs) else {
                    return rest.try_for_each(|(block_idx, block)| {
                        decode(block_idx, block, scratch1, scratch2, 0)
                    });
                };

                let mut blocks: Vec<_> = rest.collect();
                let part_len = blocks.len().div_ceil(threads as usize);
                let mut results = vec![Ok(()); blocks.len().div_ceil(part_len)];
                pool.in_place_scope(|scope| {
                    for (part, result) in blocks.chunks_mut(part_len).zip(&mut results) {
                        let decode = &decode;
                        scope.spawn(move |_| {
                            let tid = rayon::current_thread_index().unwrap_or(0) as i32;
                            *result = with_decompress_scratch(blocksize, |scratch1, scratch2| {
                                part.iter_mut().try_for_each(|(block_idx, block)| {
                                    decode(*block_idx, block, scratch1, scratch2, tid)
                                })
                            });
                        });
                    }
                });
                // The error of the first bad block, as with one thread.
                results.into_iter().collect()
            },
        )?;
    } else if let Some((pool, threads)) = thread_pool_for_jobs(dparams.nthreads, nblocks) {
        // Parallel decompression (no delta filter). Threads take the next block when they
        // are done with one, because blocks and cores differ in speed.
        let next_block = AtomicUsize::new(0);
        let output_addr = output.as_mut_ptr() as usize;
        // Of the first bad block, as with one thread: when a block is bad, the blocks before it
        // have been taken already, and each thread finishes the one it has.
        let first_err = std::sync::Mutex::new(None::<(usize, &'static str)>);

        pool.in_place_scope(|scope| {
            for worker_idx in 0..threads as usize {
                let next_block = &next_block;
                let first_err = &first_err;
                scope.spawn(move |_| {
                    let run = |scratch1: &mut [u8],
                               scratch2: &mut [u8]|
                     -> Result<(), (usize, &'static str)> {
                        let mut decompress_one = |block_idx: usize| {
                            let block_start = block_idx * blocksize;
                            let block_end = (block_start + blocksize).min(nbytes);
                            let bsize = block_end - block_start;
                            let is_leftover = block_idx == nblocks - 1 && bsize < blocksize;
                            // SAFETY: `output` has `nbytes` bytes, stays borrowed
                            // until the scope ends and is not used inside it. Blocks
                            // do not overlap, and each goes to one job only, as the
                            // values of the counter differ. The bytes can be
                            // uninitialized only with a built-in codec and no
                            // postfilter, and those write the block before reading it.
                            let block_out = unsafe {
                                std::slice::from_raw_parts_mut(
                                    (output_addr as *mut u8).add(block_start),
                                    bsize,
                                )
                            };
                            decompress_block_into(
                                chunk,
                                block_idx,
                                block_start,
                                block_out,
                                blocksize,
                                is_leftover,
                                header,
                                None,
                                dict,
                                dparams,
                                scratch1,
                                scratch2,
                                worker_idx as i32,
                                layout.block_limits[block_idx],
                            )
                        };

                        loop {
                            let block_idx = next_block.fetch_add(1, Ordering::Relaxed);
                            if block_idx >= nblocks {
                                break;
                            }
                            if block_is_masked(maskout, block_idx) {
                                continue;
                            }
                            decompress_one(block_idx).map_err(|err| (block_idx, err))?;
                        }
                        Ok(())
                    };
                    let result = if decode_to_dest {
                        let mut scratch1 = [];
                        let mut scratch2 = [];
                        run(&mut scratch1, &mut scratch2)
                    } else {
                        with_decompress_scratch(blocksize, run)
                    };

                    if let Err(err) = result {
                        next_block.store(nblocks, Ordering::Relaxed);
                        let mut first = first_err.lock().unwrap();
                        if first.is_none_or(|(block_idx, _)| err.0 < block_idx) {
                            *first = Some(err);
                        }
                    }
                });
            }
        });

        if let Some((_, err)) = first_err.into_inner().unwrap() {
            return Err(err);
        }
    } else {
        // Sequential decompression: reuse scratch buffers and write finished
        // blocks directly into the final output buffer.
        let mut run = |scratch1: &mut [u8], scratch2: &mut [u8]| -> Result<(), &'static str> {
            for block_idx in 0..nblocks {
                if block_is_masked(maskout, block_idx) {
                    continue;
                }
                let block_start = block_idx * blocksize;
                let block_end = (block_start + blocksize).min(nbytes);
                let bsize = block_end - block_start;
                let is_leftover = block_idx == nblocks - 1 && bsize < blocksize;

                decompress_block_into(
                    chunk,
                    block_idx,
                    block_start,
                    &mut output[block_start..block_end],
                    blocksize,
                    is_leftover,
                    header,
                    None,
                    dict,
                    dparams,
                    scratch1,
                    scratch2,
                    0,
                    layout.block_limits[block_idx],
                )?;
            }
            Ok(())
        };
        if decode_to_dest {
            let mut scratch1 = [];
            let mut scratch2 = [];
            run(&mut scratch1, &mut scratch2)?;
        } else {
            with_decompress_scratch(blocksize, run)?;
        }
    }

    Ok(nbytes)
}

fn write_special_range(
    chunk: &[u8],
    header: &ChunkHeader,
    nbytes: usize,
    payload_start: usize,
    range_start: usize,
    dest: &mut [u8],
) -> Result<(), &'static str> {
    match header.special_type() {
        BLOSC2_SPECIAL_ZERO => {
            dest.fill(0);
            Ok(())
        }
        BLOSC2_SPECIAL_UNINIT => Ok(()),
        BLOSC2_SPECIAL_NAN => {
            let typesize = header.typesize as usize;
            if typesize == 0 {
                return Err("Invalid special value nbytes");
            }
            if !nbytes.is_multiple_of(typesize) {
                return Err("Invalid special value nbytes");
            }
            // Blocks can be smaller than an item, and then cut through items.
            let aligned =
                range_start.is_multiple_of(typesize) && dest.len().is_multiple_of(typesize);
            match typesize {
                4 if !aligned => {
                    fill_repeated_value(&f32::NAN.to_le_bytes(), range_start, dest);
                    Ok(())
                }
                8 if !aligned => {
                    fill_repeated_value(&f64::NAN.to_le_bytes(), range_start, dest);
                    Ok(())
                }
                4 => {
                    let nan_bytes = f32::NAN.to_le_bytes();
                    for item in dest.chunks_exact_mut(4) {
                        item.copy_from_slice(&nan_bytes);
                    }
                    Ok(())
                }
                8 => {
                    let nan_bytes = f64::NAN.to_le_bytes();
                    for item in dest.chunks_exact_mut(8) {
                        item.copy_from_slice(&nan_bytes);
                    }
                    Ok(())
                }
                _ => Err("NaN special only valid for 4 or 8 byte types"),
            }
        }
        BLOSC2_SPECIAL_VALUE => {
            let stored_value_size = (header.cbytes as usize)
                .checked_sub(payload_start)
                .ok_or("Invalid special value size")?;
            let stored_value_end = payload_start
                .checked_add(stored_value_size)
                .ok_or("Invalid special value size")?;
            if stored_value_size == 0
                || stored_value_size > BLOSC2_MAXTYPESIZE
                || (nbytes != 0 && stored_value_size > nbytes)
            {
                return Err("Invalid special value size");
            }
            if stored_value_end > header.cbytes as usize || stored_value_end > chunk.len() {
                return Err("Invalid special value size");
            }
            if !nbytes.is_multiple_of(stored_value_size) {
                return Err("Invalid special value nbytes");
            }

            // Like C `blosc_d`: the header byte cannot hold typesizes above 255,
            // so the item size is derived from cbytes.
            fill_repeated_value(&chunk[payload_start..stored_value_end], range_start, dest);
            Ok(())
        }
        _ => Err("Unknown special value type"),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A context without the `BLOSC_*` variables, which other tests set meanwhile.
    fn context_without_env(cparams: CParams) -> CContext {
        CContext {
            cparams,
            format: ChunkFormat::Blosc2,
        }
    }
    use std::sync::atomic::{
        AtomicI32, AtomicU64, AtomicU8, AtomicUsize, Ordering as AtomicOrdering,
    };

    static VL_POSTFILTER_OFFSET_SUM: AtomicI32 = AtomicI32::new(0);
    static PREFILTER_TID_MASK: AtomicU64 = AtomicU64::new(0);
    /// Held by the tests that reset `PREFILTER_TID_MASK`.
    static PREFILTER_TID_LOCK: Mutex<()> = Mutex::new(());
    static POSTFILTER_TID_MASK: AtomicU64 = AtomicU64::new(0);
    static POSTFILTER_CALLS: AtomicI32 = AtomicI32::new(0);
    static COMPRESSION_BUDGET_PREFILTER_CALLS: AtomicUsize = AtomicUsize::new(0);
    static CALLBACK_ABI_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    static FILTER_FORWARD_ID: AtomicU8 = AtomicU8::new(0);
    static FILTER_FORWARD_META: AtomicU8 = AtomicU8::new(0);
    static FILTER_FORWARD_CLEVEL: AtomicU8 = AtomicU8::new(0);
    static FILTER_FORWARD_NCHUNK: AtomicI32 = AtomicI32::new(0);
    static FILTER_FORWARD_NBLOCK: AtomicI32 = AtomicI32::new(0);
    static FILTER_FORWARD_USER_DATA: AtomicUsize = AtomicUsize::new(0);
    static FILTER_BACKWARD_ID: AtomicU8 = AtomicU8::new(0);
    static FILTER_BACKWARD_META: AtomicU8 = AtomicU8::new(0);
    static FILTER_BACKWARD_NCHUNK: AtomicI32 = AtomicI32::new(0);
    static FILTER_BACKWARD_NBLOCK: AtomicI32 = AtomicI32::new(0);
    static FILTER_BACKWARD_USER_DATA: AtomicUsize = AtomicUsize::new(0);
    static CODEC_COMPRESS_CODE: AtomicU8 = AtomicU8::new(0);
    static CODEC_COMPRESS_META: AtomicU8 = AtomicU8::new(0);
    static CODEC_COMPRESS_CLEVEL: AtomicU8 = AtomicU8::new(0);
    static CODEC_COMPRESS_NCHUNK: AtomicI32 = AtomicI32::new(0);
    static CODEC_COMPRESS_NBLOCK: AtomicI32 = AtomicI32::new(0);
    static CODEC_COMPRESS_USER_DATA: AtomicUsize = AtomicUsize::new(0);
    static CODEC_COMPRESS_CODEC_PARAMS: AtomicUsize = AtomicUsize::new(0);
    static CODEC_COMPRESS_BLOCKSIZE: AtomicI32 = AtomicI32::new(0);
    static CODEC_COMPRESS_CHUNK_ARG: AtomicUsize = AtomicUsize::new(0);
    static CODEC_COMPRESS_PREPARAMS: AtomicUsize = AtomicUsize::new(0);
    static CODEC_DECOMPRESS_CODE: AtomicU8 = AtomicU8::new(0);
    static CODEC_DECOMPRESS_META: AtomicU8 = AtomicU8::new(0);
    static CODEC_DECOMPRESS_NCHUNK: AtomicI32 = AtomicI32::new(0);
    static CODEC_DECOMPRESS_NBLOCK: AtomicI32 = AtomicI32::new(0);
    static CODEC_DECOMPRESS_USER_DATA: AtomicUsize = AtomicUsize::new(0);
    static CODEC_DECOMPRESS_CHUNK_ARG: AtomicUsize = AtomicUsize::new(0);
    static CODEC_DECOMPRESS_POSTPARAMS: AtomicUsize = AtomicUsize::new(0);

    fn xor_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        for (dst, src) in params.output.iter_mut().zip(params.input.iter().copied()) {
            *dst = src ^ 0x5A;
        }
        0
    }

    fn budget_probe_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        COMPRESSION_BUDGET_PREFILTER_CALLS.fetch_add(1, AtomicOrdering::SeqCst);
        params.output.copy_from_slice(params.input);
        0
    }

    fn failing_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        params.output.copy_from_slice(params.input);
        1
    }

    fn record_prefilter_tid(params: &mut PrefilterParams<'_>) -> i32 {
        if (0..64).contains(&params.tid) {
            PREFILTER_TID_MASK.fetch_or(1u64 << params.tid, AtomicOrdering::SeqCst);
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
        params.output.copy_from_slice(params.input);
        0
    }

    fn disposable_failing_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        params.output.fill(0xa5);
        1
    }

    fn disposable_success_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        params.output.fill(0xa5);
        0
    }

    fn xor_postfilter(params: &mut PostfilterParams<'_>) -> i32 {
        for (dst, src) in params.output.iter_mut().zip(params.input.iter().copied()) {
            *dst = src ^ 0x5A;
        }
        0
    }

    fn record_vl_postfilter_offset(params: &mut PostfilterParams<'_>) -> i32 {
        VL_POSTFILTER_OFFSET_SUM.fetch_add(params.offset, AtomicOrdering::SeqCst);
        params.output.copy_from_slice(params.input);
        0
    }

    fn xor_user_filter_with_offset(
        meta: u8,
        _typesize: usize,
        block_offset: usize,
        src: &[u8],
        dest: &mut [u8],
    ) {
        let key = meta ^ (block_offset as u8);
        for (dst, src) in dest.iter_mut().zip(src.iter().copied()) {
            *dst = src ^ key;
        }
    }

    fn record_postfilter_tid(params: &mut PostfilterParams<'_>) -> i32 {
        if (0..64).contains(&params.tid) {
            POSTFILTER_TID_MASK.fetch_or(1u64 << params.tid, AtomicOrdering::SeqCst);
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
        params.output.copy_from_slice(params.input);
        0
    }

    fn require_typesize_two_postfilter(params: &mut PostfilterParams<'_>) -> i32 {
        if params.typesize != 2 {
            return 1;
        }
        params.output.copy_from_slice(params.input);
        0
    }

    fn fill_uninit_postfilter(params: &mut PostfilterParams<'_>) -> i32 {
        POSTFILTER_CALLS.fetch_add(1, AtomicOrdering::SeqCst);
        params.output.fill(0x7b);
        0
    }

    #[test]
    fn test_compress_decompress_roundtrip() {
        let data: Vec<u8> = (0..10000u32).flat_map(|i| i.to_le_bytes()).collect();

        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        assert!(compressed.len() < data.len(), "Should compress");

        let decompressed = decompress(&compressed).unwrap();
        assert_eq!(data, decompressed);
    }

    #[test]
    fn test_cbuffer_metadata_and_getitem() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..256u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let compressed = compress(&data, &cparams).unwrap();

        let (nbytes, cbytes, blocksize) = chunk_sizes(&compressed).unwrap();
        assert_eq!(nbytes, data.len());
        assert_eq!(cbytes, compressed.len());
        assert!(blocksize > 0);
        assert_eq!(
            chunk_sizes(&compressed[..BLOSC_MIN_HEADER_LENGTH]).unwrap(),
            (data.len(), compressed.len(), blocksize)
        );
        assert_eq!(
            blosc1_cbuffer_sizes(&compressed[..BLOSC_MIN_HEADER_LENGTH]).unwrap(),
            (data.len(), compressed.len(), blocksize)
        );
        assert_eq!(
            blosc_cbuffer_sizes(&compressed[..BLOSC_MIN_HEADER_LENGTH]).unwrap(),
            (data.len(), compressed.len(), blocksize)
        );
        assert_eq!(
            cbuffer_sizes_c(&compressed[..BLOSC_MIN_HEADER_LENGTH]),
            (
                BLOSC2_ERROR_SUCCESS,
                data.len() as i32,
                compressed.len() as i32,
                blocksize as i32
            )
        );
        assert_eq!(
            blosc2_cbuffer_sizes(&compressed[..BLOSC_MIN_HEADER_LENGTH]),
            cbuffer_sizes_c(&compressed[..BLOSC_MIN_HEADER_LENGTH])
        );
        let mut oversized_blocksize = compressed[..BLOSC_MIN_HEADER_LENGTH].to_vec();
        oversized_blocksize[BLOSC2_CHUNK_BLOCKSIZE..BLOSC2_CHUNK_BLOCKSIZE + 4]
            .copy_from_slice(&((data.len() as i32) + 4).to_le_bytes());
        assert_eq!(
            cbuffer_sizes_c(&oversized_blocksize),
            (
                BLOSC2_ERROR_SUCCESS,
                data.len() as i32,
                compressed.len() as i32,
                data.len() as i32
            )
        );
        assert_eq!(
            chunk_sizes(&oversized_blocksize).unwrap(),
            (data.len(), compressed.len(), data.len())
        );

        let (typesize, compcode, filters) = chunk_metainfo(&compressed).unwrap();
        assert_eq!(typesize, 4);
        assert_eq!(compcode, BLOSC_LZ4);
        assert_eq!(filters, cparams.filters);
        assert!(chunk_metainfo(&compressed[..BLOSC_MIN_HEADER_LENGTH]).is_err());
        assert_eq!(
            chunk_metainfo_flags(&compressed[..BLOSC_MIN_HEADER_LENGTH]).unwrap(),
            (4, compressed[BLOSC2_CHUNK_FLAGS])
        );
        assert_eq!(
            blosc1_cbuffer_metainfo(&compressed[..BLOSC_MIN_HEADER_LENGTH]).unwrap(),
            (4, compressed[BLOSC2_CHUNK_FLAGS])
        );
        assert_eq!(
            blosc_cbuffer_metainfo(&compressed[..BLOSC_MIN_HEADER_LENGTH]).unwrap(),
            (4, compressed[BLOSC2_CHUNK_FLAGS])
        );
        assert_eq!(
            chunk_versions(&compressed[..BLOSC_MIN_HEADER_LENGTH]).unwrap(),
            (
                compressed[BLOSC2_CHUNK_VERSION],
                compressed[BLOSC2_CHUNK_VERSIONLZ]
            )
        );
        assert_eq!(
            cbuffer_metainfo_flags_c(&compressed[..BLOSC_MIN_HEADER_LENGTH]),
            (
                BLOSC2_ERROR_SUCCESS,
                4,
                compressed[BLOSC2_CHUNK_FLAGS] as i32
            )
        );
        assert_eq!(
            blosc2_cbuffer_metainfo2_c(&compressed),
            (BLOSC2_ERROR_SUCCESS, 4, BLOSC_LZ4 as i32, cparams.filters)
        );
        assert_eq!(
            cbuffer_versions_c(&compressed[..BLOSC_MIN_HEADER_LENGTH]),
            (
                BLOSC2_ERROR_SUCCESS,
                compressed[BLOSC2_CHUNK_VERSION] as i32,
                compressed[BLOSC2_CHUNK_VERSIONLZ] as i32
            )
        );
        assert_eq!(
            blosc2_cbuffer_versions(&compressed[..BLOSC_MIN_HEADER_LENGTH]),
            cbuffer_versions_c(&compressed[..BLOSC_MIN_HEADER_LENGTH])
        );
        assert_eq!(
            blosc_cbuffer_versions(&compressed[..BLOSC_MIN_HEADER_LENGTH]),
            (
                BLOSC2_ERROR_SUCCESS,
                compressed[BLOSC2_CHUNK_VERSION] as i32,
                compressed[BLOSC2_CHUNK_VERSIONLZ] as i32
            )
        );
        assert_eq!(chunk_compressor_library(&compressed), Some("LZ4"));
        assert_eq!(blosc2_cbuffer_complib(&compressed), Some("LZ4"));
        assert_eq!(blosc_cbuffer_complib(&compressed), Some("LZ4"));
        let mut invalid_prefix = compressed[..BLOSC_MIN_HEADER_LENGTH].to_vec();
        invalid_prefix[BLOSC2_CHUNK_TYPESIZE] = 0;
        assert!(chunk_metainfo_flags(&invalid_prefix).is_err());
        assert!(chunk_versions(&invalid_prefix).is_err());
        assert_eq!(
            cbuffer_sizes_c(&invalid_prefix),
            (BLOSC2_ERROR_INVALID_HEADER, 0, 0, 0)
        );
        assert_eq!(
            cbuffer_metainfo_flags_c(&invalid_prefix),
            (BLOSC2_ERROR_INVALID_HEADER, 0, 0)
        );
        assert_eq!(
            blosc2_cbuffer_metainfo2_c(&invalid_prefix),
            (BLOSC2_ERROR_INVALID_HEADER, 0, 0, [0; BLOSC2_MAX_FILTERS])
        );
        assert_eq!(
            cbuffer_versions_c(&invalid_prefix),
            (BLOSC2_ERROR_INVALID_HEADER, 0, 0)
        );
        assert_eq!(chunk_compressor_library(&invalid_prefix), None);

        let mut negative_nbytes_prefix = compressed[..BLOSC_MIN_HEADER_LENGTH].to_vec();
        negative_nbytes_prefix[BLOSC2_CHUNK_NBYTES..BLOSC2_CHUNK_NBYTES + 4]
            .copy_from_slice(&(-1i32).to_le_bytes());
        assert!(chunk_sizes(&negative_nbytes_prefix).is_err());
        assert_eq!(
            cbuffer_sizes_c(&negative_nbytes_prefix),
            (
                BLOSC2_ERROR_SUCCESS,
                -1,
                compressed.len() as i32,
                blocksize as i32
            )
        );
        assert_eq!(
            blosc2_cbuffer_sizes(&negative_nbytes_prefix),
            (
                BLOSC2_ERROR_SUCCESS,
                -1,
                compressed.len() as i32,
                blocksize as i32
            )
        );
        assert_eq!(
            cbuffer_metainfo_flags_c(&negative_nbytes_prefix),
            (
                BLOSC2_ERROR_SUCCESS,
                4,
                compressed[BLOSC2_CHUNK_FLAGS] as i32
            )
        );
        assert_eq!(
            cbuffer_versions_c(&negative_nbytes_prefix),
            (
                BLOSC2_ERROR_SUCCESS,
                compressed[BLOSC2_CHUNK_VERSION] as i32,
                compressed[BLOSC2_CHUNK_VERSIONLZ] as i32
            )
        );
        assert_eq!(
            chunk_compressor_library(&negative_nbytes_prefix),
            Some("LZ4")
        );
        assert!(validate_chunk(&compressed).is_ok());
        assert_eq!(blosc1_cbuffer_validate(&compressed).unwrap(), data.len());
        assert_eq!(blosc_cbuffer_validate(&compressed).unwrap(), data.len());

        let items = getitem(&compressed, 10, 20).unwrap();
        assert_eq!(items, data[10 * 4..30 * 4]);
        assert!(getitem(&compressed, 250, 10).is_err());
        let mut zero_dest = [];
        assert_eq!(getitem_c(&compressed, -1, 0, &mut zero_dest), 0);
        assert_eq!(
            blosc2_getitem_c(
                &compressed,
                compressed.len() as i32,
                -1,
                0,
                &mut zero_dest,
                0
            ),
            0
        );
        assert_eq!(
            blosc2_getitem_c(
                &compressed,
                compressed.len() as i32,
                (data.len() / 4) as i32 + 1,
                0,
                &mut zero_dest,
                0
            ),
            0
        );
        assert_eq!(
            blosc2_getitem_c(
                &compressed,
                compressed.len() as i32,
                (data.len() / 4) as i32,
                0,
                &mut zero_dest,
                0
            ),
            0
        );
        let dctx = DContext::new(DParams::default());
        assert_eq!(
            blosc2_getitem_ctx_c(
                &dctx,
                &compressed,
                compressed.len() as i32,
                -1,
                0,
                &mut zero_dest,
                0
            ),
            0
        );
        let mut invalid_chunk = compressed.clone();
        invalid_chunk[BLOSC2_CHUNK_TYPESIZE] = 0;
        assert_eq!(
            getitem_c(&invalid_chunk, 0, 0, &mut zero_dest),
            BLOSC2_ERROR_INVALID_HEADER
        );
        assert_eq!(
            blosc2_getitem_c(
                &compressed,
                (compressed.len() - 1) as i32,
                0,
                0,
                &mut zero_dest,
                0
            ),
            BLOSC2_ERROR_INVALID_HEADER
        );
        let vl_blocks: [&[u8]; 2] = [b"alpha", b"beta"];
        let vlchunk = vlcompress(&vl_blocks, &CParams::default()).unwrap();
        assert_eq!(
            getitem_c(&vlchunk, 0, 0, &mut zero_dest),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_getitem_c(&vlchunk, vlchunk.len() as i32, 0, 0, &mut zero_dest, -1),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_getitem_ctx_c(
                &dctx,
                &vlchunk,
                vlchunk.len() as i32,
                0,
                1,
                &mut zero_dest,
                -1
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );

        let mut truncated = compressed.clone();
        truncated.truncate(truncated.len() - 1);
        assert!(validate_chunk(&truncated).is_err());
        assert!(blosc1_cbuffer_validate(&truncated).is_err());
    }

    #[test]
    fn test_getitem_decompresses_only_touched_blocks() {
        let data: Vec<u8> = (0..512u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 128,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(header.nblocks() > 2);

        let block2_bstart = BLOSC_EXTENDED_HEADER_LENGTH + 2 * 4;
        compressed[block2_bstart..block2_bstart + 4].copy_from_slice(&(-1i32).to_le_bytes());
        assert!(decompress(&compressed).is_err());

        let items = getitem(&compressed, 4, 8).unwrap();
        assert_eq!(items, data[4 * 4..12 * 4]);
    }

    #[test]
    fn test_getitem_block_local_with_delta_and_dictionary() {
        let data: Vec<u8> = (0..8192u32).flat_map(|i| (i % 257).to_le_bytes()).collect();
        for (filters, use_dict) in [
            ([0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE], false),
            ([0, 0, 0, 0, 0, BLOSC_SHUFFLE], true),
        ] {
            let cparams = CParams {
                compcode: BLOSC_ZSTD,
                clevel: 5,
                typesize: 4,
                blocksize: 1024,
                splitmode: BLOSC_NEVER_SPLIT,
                filters,
                use_dict,
                ..Default::default()
            };
            let compressed = compress(&data, &cparams).unwrap();
            let items = getitem(&compressed, 300, 600).unwrap();
            assert_eq!(items, data[300 * 4..900 * 4]);
        }
    }

    #[test]
    fn test_getitem_zero_items_matches_c_ordering() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..128u32).flat_map(u32::to_le_bytes).collect();
        let compressed = compress(
            &data,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 4,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            },
        )
        .unwrap();

        assert_eq!(
            getitem(&compressed, data.len() / 4 + 1024, 0).unwrap(),
            Vec::<u8>::new()
        );

        let dctx = DContext::new(DParams::default());
        let mut dest = [];
        assert_eq!(
            dctx.get_items_into(&compressed, data.len() / 4 + 1024, 0, &mut dest)
                .unwrap(),
            0
        );

        let vl_blocks: [&[u8]; 2] = [b"alpha", b"beta"];
        let vlchunk = vlcompress(&vl_blocks, &CParams::default()).unwrap();
        assert!(getitem(&vlchunk, 0, 0).is_err());
        assert!(dctx.get_items_into(&vlchunk, 0, 0, &mut dest).is_err());
    }

    #[test]
    fn test_blosc1_wrappers_roundtrip_and_validate_buffers() {
        // blosc1_compress reads process-wide globals (compressor/blocksize/etc.)
        // that other tests mutate; hold BLOSC_ENV_LOCK so they don't race.
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..1024u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();
        assert!(csize > 0);

        let (nbytes, _, _) = chunk_sizes(&compressed[..csize]).unwrap();
        assert_eq!(nbytes, data.len());

        let mut restored = vec![0u8; data.len()];
        let dsize = blosc1_decompress(&compressed[..csize], &mut restored).unwrap();
        assert_eq!(dsize, data.len());
        assert_eq!(restored, data);

        let mut short_compressed = vec![0u8; 8];
        assert!(blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut short_compressed).is_err());

        let mut short_restored = vec![0u8; data.len() - 1];
        assert!(blosc1_decompress(&compressed[..csize], &mut short_restored).is_err());
        assert!(blosc1_compress(10, BLOSC_SHUFFLE, 4, &data, &mut compressed).is_err());
    }

    #[test]
    fn test_c_style_wrappers_return_c_compatible_codes() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..512u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        let csize = blosc1_compress_c(5, BLOSC_SHUFFLE as i32, 4, &data, &mut compressed);
        assert!(csize > 0);

        let chunk = &compressed[..csize as usize];
        assert_eq!(
            blosc2_cbuffer_metainfo(chunk),
            cbuffer_metainfo_flags_c(chunk)
        );
        let mut compressed2 = vec![0u8; compressed.len()];
        let csize2 = blosc2_compress(
            5,
            BLOSC_SHUFFLE as i32,
            4,
            &data,
            data.len() as i32,
            &mut compressed2,
            compressed.len() as i32,
        );
        assert!(csize2 > 0);
        let mut restored2 = vec![0u8; data.len()];
        assert_eq!(
            blosc2_decompress(&compressed2, csize2, &mut restored2, data.len() as i32),
            data.len() as i32
        );
        assert_eq!(restored2, data);
        assert_eq!(
            blosc2_compress(
                5,
                BLOSC_SHUFFLE as i32,
                4,
                &data,
                -1,
                &mut compressed2,
                compressed.len() as i32,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_compress(
                5,
                BLOSC_SHUFFLE as i32,
                4,
                &data,
                data.len() as i32,
                &mut compressed2,
                -1,
            ),
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );
        assert_eq!(
            blosc2_compress(
                5,
                BLOSC_SHUFFLE as i32,
                4,
                &data,
                data.len() as i32,
                &mut compressed2,
                8,
            ),
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );
        assert_eq!(
            blosc2_decompress(&compressed2, -1, &mut restored2, data.len() as i32),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_decompress(&compressed2, csize2, &mut restored2, -1),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(cbuffer_validate_c(chunk), BLOSC2_ERROR_SUCCESS);
        let strict_chunk = compress(
            &data,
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
        let mut unsupported_filter = strict_chunk;
        unsupported_filter[BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        assert!(validate_chunk(&unsupported_filter).is_err());
        assert_eq!(
            cbuffer_validate_c(&unsupported_filter),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            blosc2_error_code("Execution of prefilter function failed"),
            BLOSC2_ERROR_FILTER_PIPELINE
        );
        assert_eq!(
            blosc2_error_code("Execution of postfilter function failed"),
            BLOSC2_ERROR_POSTFILTER
        );
        assert_eq!(
            blosc2_error_code("NaN special only valid for 4 or 8 byte types"),
            BLOSC2_ERROR_DATA
        );

        let mut restored = vec![0u8; data.len()];
        assert_eq!(blosc1_decompress_c(chunk, &mut restored), data.len() as i32);
        assert_eq!(restored, data);

        let mut short_compressed = vec![0u8; 8];
        assert_eq!(
            blosc1_compress_c(5, BLOSC_SHUFFLE as i32, 4, &data, &mut short_compressed),
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );

        let mut short_restored = vec![0u8; data.len() - 1];
        assert_eq!(
            blosc1_decompress_c(chunk, &mut short_restored),
            BLOSC2_ERROR_WRITE_BUFFER
        );

        let mut items = vec![0u8; 8 * 4];
        assert_eq!(getitem_c(chunk, 10, 8, &mut items), items.len() as i32);
        assert_eq!(items, data[10 * 4..18 * 4]);
        let item_destsize = items.len() as i32;
        items.fill(0);
        assert_eq!(
            blosc2_getitem_c(chunk, chunk.len() as i32, 10, 8, &mut items, item_destsize),
            item_destsize
        );
        assert_eq!(items, data[10 * 4..18 * 4]);
        items.fill(0);
        assert_eq!(blosc1_getitem(chunk, 10, 8, &mut items), item_destsize);
        assert_eq!(items, data[10 * 4..18 * 4]);
        items.fill(0);
        assert_eq!(blosc_getitem(chunk, 10, 8, &mut items), item_destsize);
        assert_eq!(items, data[10 * 4..18 * 4]);
        assert_eq!(
            blosc1_getitem(chunk, -1, 8, &mut items),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert!(
            blosc2_getitem_c(
                chunk,
                (chunk.len() - 1) as i32,
                10,
                8,
                &mut items,
                item_destsize
            ) < 0
        );
        assert_eq!(
            blosc2_getitem_c(chunk, -1, 10, 8, &mut items, item_destsize),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_getitem_c(
                chunk,
                chunk.len() as i32,
                10,
                8,
                &mut items,
                item_destsize - 1
            ),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_getitem_c(
                chunk,
                chunk.len() as i32,
                -1,
                8,
                &mut items,
                item_destsize - 1
            ),
            BLOSC2_ERROR_WRITE_BUFFER
        );

        let dctx = DContext::new(DParams::default());
        items.fill(0);
        assert_eq!(
            blosc2_getitem_ctx_c(
                &dctx,
                chunk,
                chunk.len() as i32,
                10,
                8,
                &mut items,
                item_destsize,
            ),
            item_destsize
        );
        assert_eq!(items, data[10 * 4..18 * 4]);
        assert_eq!(
            blosc2_getitem_ctx_c(
                &dctx,
                chunk,
                chunk.len() as i32,
                -1,
                8,
                &mut items,
                item_destsize - 1,
            ),
            BLOSC2_ERROR_WRITE_BUFFER
        );

        let mut short_items = vec![0u8; items.len() - 1];
        assert_eq!(
            getitem_c(chunk, 10, 8, &mut short_items),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            getitem_c(chunk, -1, 8, &mut items),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            getitem_c(chunk, 0, -1, &mut items),
            BLOSC2_ERROR_INVALID_PARAM
        );
        items.fill(0x5a);
        for rc in [
            getitem_c(chunk, 10, -1, &mut items),
            blosc1_getitem(chunk, 10, -1, &mut items),
        ] {
            assert_eq!(rc, BLOSC2_ERROR_INVALID_PARAM);
        }
        assert_eq!(items, vec![0x5a; 8 * 4]);
        assert_eq!(getitem_c(chunk, -1, 0, &mut items), 0);
        assert_eq!(
            getitem_c(chunk, 10_000, 1, &mut items),
            BLOSC2_ERROR_INVALID_PARAM
        );
        let mut too_short_for_oob = vec![0u8; 2];
        assert_eq!(
            getitem_c(chunk, 10_000, 1, &mut too_short_for_oob),
            BLOSC2_ERROR_WRITE_BUFFER
        );

        let uninit = blosc2_chunk_uninit(data.len(), 4).unwrap();
        let mut uninit_items = vec![0xA5; 8 * 4];
        let uninit_items_len = uninit_items.len() as i32;
        assert_eq!(
            getitem_c(&uninit, 10, 8, &mut uninit_items),
            uninit_items_len
        );
        assert_eq!(uninit_items, vec![0xA5; 8 * 4]);
        assert_eq!(
            blosc2_getitem_c(
                &uninit,
                uninit.len() as i32,
                10,
                8,
                &mut uninit_items,
                item_destsize,
            ),
            item_destsize
        );
        assert_eq!(uninit_items, vec![0xA5; 8 * 4]);
        assert_eq!(
            blosc2_getitem_ctx_c(
                &dctx,
                &uninit,
                uninit.len() as i32,
                10,
                8,
                &mut uninit_items,
                item_destsize,
            ),
            item_destsize
        );
        assert_eq!(uninit_items, vec![0xA5; 8 * 4]);

        let mut truncated = chunk.to_vec();
        truncated.truncate(BLOSC_MIN_HEADER_LENGTH - 1);
        assert_eq!(cbuffer_validate_c(&truncated), BLOSC2_ERROR_WRITE_BUFFER);

        let mut mismatched_cbytes = chunk.to_vec();
        mismatched_cbytes[12..16].copy_from_slice(&((chunk.len() + 1) as i32).to_le_bytes());
        assert_eq!(
            cbuffer_validate_c(&mismatched_cbytes),
            BLOSC2_ERROR_INVALID_HEADER
        );

        let mut oversized_nbytes = chunk.to_vec();
        oversized_nbytes[4..8].copy_from_slice(&(BLOSC2_MAX_BUFFERSIZE + 1).to_le_bytes());
        assert_eq!(
            cbuffer_validate_c(&oversized_nbytes),
            BLOSC2_ERROR_MEMORY_ALLOC
        );

        let mut mismatched_and_oversized = chunk.to_vec();
        mismatched_and_oversized[4..8].copy_from_slice(&(BLOSC2_MAX_BUFFERSIZE + 1).to_le_bytes());
        mismatched_and_oversized[12..16].copy_from_slice(&((chunk.len() + 1) as i32).to_le_bytes());
        assert_eq!(
            cbuffer_validate_c(&mismatched_and_oversized),
            BLOSC2_ERROR_INVALID_HEADER
        );

        let mut zero_typesize = chunk.to_vec();
        zero_typesize[BLOSC2_CHUNK_TYPESIZE] = 0;
        assert_eq!(
            cbuffer_validate_c(&zero_typesize),
            BLOSC2_ERROR_INVALID_HEADER
        );

        let mut zero_blocksize = chunk.to_vec();
        zero_blocksize[BLOSC2_CHUNK_BLOCKSIZE..BLOSC2_CHUNK_BLOCKSIZE + 4]
            .copy_from_slice(&0i32.to_le_bytes());
        assert_eq!(
            cbuffer_validate_c(&zero_blocksize),
            BLOSC2_ERROR_INVALID_HEADER
        );
    }

    #[test]
    fn test_c_chunk_source_size_errors_match_read_chunk_header() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..128u32).flat_map(|i| i.to_le_bytes()).collect();
        let chunk = compress(
            &data,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 4,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            },
        )
        .unwrap();
        let mut dest = vec![0u8; data.len()];
        let mut item_dest = vec![0u8; 16];
        let dest_len = dest.len() as i32;
        let item_dest_len = item_dest.len() as i32;
        let dctx = DContext::new(DParams::default());
        let short = vec![0u8; BLOSC_MIN_HEADER_LENGTH - 1];

        assert_eq!(
            blosc2_decompress(&chunk, i32::MAX, &mut dest, dest_len),
            dest_len
        );
        assert_eq!(dest, data);
        dest.fill(0);
        assert_eq!(
            blosc2_decompress_ctx(&dctx, &chunk, i32::MAX, &mut dest, dest_len),
            dest_len
        );
        assert_eq!(dest, data);
        item_dest.fill(0);
        assert_eq!(
            blosc2_getitem_c(&chunk, i32::MAX, 0, 4, &mut item_dest, item_dest_len),
            item_dest_len
        );
        assert_eq!(item_dest, data[..item_dest.len()]);
        item_dest.fill(0);
        assert_eq!(
            blosc2_getitem_ctx_c(&dctx, &chunk, i32::MAX, 0, 4, &mut item_dest, item_dest_len),
            item_dest_len
        );
        assert_eq!(item_dest, data[..item_dest.len()]);
        item_dest.fill(0);
        assert_eq!(blosc1_getitem(&chunk, 0, 4, &mut item_dest), item_dest_len);
        assert_eq!(item_dest, data[..item_dest.len()]);
        assert_eq!(
            blosc2_decompress(&chunk, chunk.len() as i32 - 1, &mut dest, dest_len),
            BLOSC2_ERROR_INVALID_HEADER
        );
        assert_eq!(
            blosc2_decompress_ctx(&dctx, &chunk, chunk.len() as i32 - 1, &mut dest, dest_len,),
            BLOSC2_ERROR_INVALID_HEADER
        );
        assert_eq!(
            blosc2_getitem_c(
                &chunk,
                chunk.len() as i32 - 1,
                0,
                4,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_INVALID_HEADER
        );
        assert_eq!(
            blosc2_getitem_ctx_c(
                &dctx,
                &chunk,
                chunk.len() as i32 - 1,
                0,
                4,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_INVALID_HEADER
        );

        assert_eq!(
            blosc2_decompress(&chunk, -1, &mut dest, dest_len),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_decompress(&short, short.len() as i32, &mut dest, dest_len),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_decompress(&short, BLOSC_MIN_HEADER_LENGTH as i32, &mut dest, dest_len),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_decompress_ctx(&dctx, &short, short.len() as i32, &mut dest, dest_len),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_decompress_ctx(
                &dctx,
                &short,
                BLOSC_MIN_HEADER_LENGTH as i32,
                &mut dest,
                dest_len,
            ),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_decompress(&chunk, chunk.len() as i32, &mut dest, -1),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_decompress_ctx(&dctx, &chunk, chunk.len() as i32, &mut dest, -1),
            BLOSC2_ERROR_WRITE_BUFFER
        );

        assert_eq!(
            blosc2_getitem_c(&chunk, -1, 0, 1, &mut item_dest, item_dest_len),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_getitem_c(
                &short,
                short.len() as i32,
                0,
                1,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_getitem_c(
                &short,
                BLOSC_MIN_HEADER_LENGTH as i32,
                0,
                1,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_getitem_c(
                &chunk,
                chunk.len() as i32,
                -1,
                1,
                &mut item_dest,
                item_dest_len
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_getitem_c(
                &chunk,
                chunk.len() as i32,
                0,
                -1,
                &mut item_dest,
                item_dest_len
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_getitem_c(
                &short,
                short.len() as i32,
                0,
                -1,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_getitem_c(
                &chunk,
                chunk.len() as i32 - 1,
                0,
                -1,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_INVALID_HEADER
        );
        assert_eq!(
            blosc2_getitem_c(&chunk, chunk.len() as i32, 0, 1, &mut item_dest, -1),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_getitem_c(&chunk, chunk.len() as i32, 0, 0, &mut item_dest, -1),
            0
        );
        assert_eq!(
            blosc2_getitem_ctx_c(&dctx, &chunk, chunk.len() as i32, 0, 1, &mut item_dest, -1),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_getitem_ctx_c(&dctx, &chunk, chunk.len() as i32, 0, 0, &mut item_dest, -1),
            0
        );

        assert_eq!(
            blosc2_getitem_ctx_c(
                &dctx,
                &short,
                short.len() as i32,
                0,
                1,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_getitem_ctx_c(
                &dctx,
                &short,
                BLOSC_MIN_HEADER_LENGTH as i32,
                0,
                1,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_getitem_ctx_c(
                &dctx,
                &short,
                short.len() as i32,
                0,
                -1,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_getitem_ctx_c(
                &dctx,
                &chunk,
                chunk.len() as i32 - 1,
                0,
                -1,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_INVALID_HEADER
        );

        assert_eq!(
            blosc2_vlchunk_get_nblocks_c(&short, -1),
            (BLOSC2_ERROR_READ_BUFFER, 0)
        );
        assert_eq!(
            blosc2_vlchunk_get_nblocks_c(&short, short.len() as i32),
            (BLOSC2_ERROR_READ_BUFFER, 0)
        );
        assert_eq!(
            blosc2_vlchunk_get_nblocks_c(&short, BLOSC_MIN_HEADER_LENGTH as i32),
            (BLOSC2_ERROR_INVALID_PARAM, 0)
        );

        let mut blocks = vec![Vec::new()];
        let mut block_sizes = vec![0i32];
        let vl_input: [&[u8]; 2] = [b"alpha", b"bravo-bravo"];
        let vlchunk = vlcompress(
            &vl_input,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let mut vl_blocks = vec![Vec::new(), Vec::new()];
        let mut vl_block_sizes = vec![0i32; 2];
        assert_eq!(
            blosc2_vldecompress_ctx(&dctx, &vlchunk, i32::MAX).0,
            vl_input.len() as i32
        );
        assert_eq!(
            blosc2_vldecompress_ctx_c(
                &dctx,
                &vlchunk,
                i32::MAX,
                &mut vl_blocks,
                &mut vl_block_sizes,
                vl_input.len() as i32,
            ),
            vl_input.len() as i32
        );
        assert_eq!(vl_blocks, vec![b"alpha".to_vec(), b"bravo-bravo".to_vec()]);
        assert_eq!(vl_block_sizes, vec![5, 11]);
        assert_eq!(
            blosc2_vldecompress_block_ctx(&dctx, &vlchunk, i32::MAX, 1),
            (b"bravo-bravo".len() as i32, Some(b"bravo-bravo".to_vec()))
        );
        item_dest.fill(0);
        assert_eq!(
            blosc2_vldecompress_block_ctx_c(
                &dctx,
                &vlchunk,
                i32::MAX,
                1,
                &mut item_dest,
                item_dest_len,
            ),
            b"bravo-bravo".len() as i32
        );
        assert_eq!(&item_dest[..b"bravo-bravo".len()], b"bravo-bravo");
        assert_eq!(
            blosc2_vldecompress_ctx(&dctx, &vlchunk, vlchunk.len() as i32 - 1).0,
            BLOSC2_ERROR_INVALID_HEADER
        );
        assert_eq!(
            blosc2_vldecompress_ctx_c(
                &dctx,
                &vlchunk,
                vlchunk.len() as i32 - 1,
                &mut vl_blocks,
                &mut vl_block_sizes,
                vl_input.len() as i32,
            ),
            BLOSC2_ERROR_INVALID_HEADER
        );
        assert_eq!(
            blosc2_vldecompress_block_ctx(&dctx, &vlchunk, vlchunk.len() as i32 - 1, 1).0,
            BLOSC2_ERROR_INVALID_HEADER
        );
        assert_eq!(
            blosc2_vldecompress_block_ctx_c(
                &dctx,
                &vlchunk,
                vlchunk.len() as i32 - 1,
                1,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_INVALID_HEADER
        );

        assert_eq!(
            blosc2_vldecompress_ctx_c(
                &dctx,
                &short,
                short.len() as i32,
                &mut blocks,
                &mut block_sizes,
                0,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vldecompress_ctx(&dctx, &short, short.len() as i32).0,
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_vldecompress_ctx_c(
                &dctx,
                &short,
                short.len() as i32,
                &mut blocks,
                &mut block_sizes,
                1,
            ),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_vldecompress_block_ctx(&dctx, &short, short.len() as i32, 0).0,
            BLOSC2_ERROR_READ_BUFFER
        );
        assert_eq!(
            blosc2_vldecompress_block_ctx_c(
                &dctx,
                &short,
                short.len() as i32,
                0,
                &mut item_dest,
                item_dest_len,
            ),
            BLOSC2_ERROR_READ_BUFFER
        );
    }

    // Env-var tests mutate the process environment, so they must run serially, also with
    // the tests that call functions which read it (the Blosc1 calls, `blosc2_compress`,
    // `blosc2_decompress`, creating a context and `blosc2_chunk_*` with cparams).
    // We also restore the prior value on exit to avoid cross-test bleed.
    pub(crate) static BLOSC_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct EnvGuard {
        key: &'static str,
        prev: Option<std::ffi::OsString>,
    }

    impl EnvGuard {
        fn set(key: &'static str, value: &str) -> Self {
            let prev = std::env::var_os(key);
            // Safety: test runs under BLOSC_ENV_LOCK; no other thread reads/writes this var concurrently.
            unsafe { std::env::set_var(key, value) };
            EnvGuard { key, prev }
        }

        fn remove(key: &'static str) -> Self {
            let prev = std::env::var_os(key);
            // Safety: test runs under BLOSC_ENV_LOCK; no other thread reads/writes this var concurrently.
            unsafe { std::env::remove_var(key) };
            EnvGuard { key, prev }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            // Safety: same as set; guarded by BLOSC_ENV_LOCK.
            unsafe {
                match &self.prev {
                    Some(v) => std::env::set_var(self.key, v),
                    None => std::env::remove_var(self.key),
                }
            }
        }
    }

    #[test]
    fn test_blosc1_compress_honors_blosc_compressor_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..1024u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        let _g = EnvGuard::set("BLOSC_COMPRESSOR", "lz4");
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();

        let (_, compcode, _) = chunk_metainfo(&compressed[..csize]).unwrap();
        assert_eq!(
            compcode, BLOSC_LZ4,
            "BLOSC_COMPRESSOR=lz4 should have selected LZ4, got compcode={compcode}"
        );

        // Roundtrip still works regardless of codec choice.
        let mut restored = vec![0u8; data.len()];
        let dsize = blosc1_decompress(&compressed[..csize], &mut restored).unwrap();
        assert_eq!(dsize, data.len());
        assert_eq!(restored, data);
    }

    #[test]
    fn test_blosc1_compress_honors_blosc1_compat_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _compat = EnvGuard::set("BLOSC_BLOSC1_COMPAT", "0");
        let _nolock = EnvGuard::remove("BLOSC_NOLOCK");
        let data: Vec<u8> = (0..4096u32).flat_map(|i| (i % 257).to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC_MIN_HEADER_LENGTH];

        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();
        let chunk = &compressed[..csize];
        let header = ChunkHeader::read(chunk).unwrap();
        assert!(!header.is_extended());
        assert_eq!(header.header_len(), BLOSC_MIN_HEADER_LENGTH);
        assert_eq!(header.version, BLOSC1_VERSION_FORMAT);
        assert_eq!(header.cbytes, csize as i32);
        assert_eq!(header.nbytes, data.len() as i32);
        assert_eq!(header.flags & BLOSC_DOSHUFFLE, BLOSC_DOSHUFFLE);
        assert_eq!(header.flags & BLOSC_DOBITSHUFFLE, 0);

        let nblocks = header.nblocks();
        let first_bstart = i32::from_le_bytes(
            chunk[BLOSC_MIN_HEADER_LENGTH..BLOSC_MIN_HEADER_LENGTH + 4]
                .try_into()
                .unwrap(),
        );
        assert_eq!(first_bstart as usize, BLOSC_MIN_HEADER_LENGTH + nblocks * 4);

        let mut restored = vec![0u8; data.len()];
        let dsize = blosc1_decompress(chunk, &mut restored).unwrap();
        assert_eq!(dsize, data.len());
        assert_eq!(restored, data);
    }

    #[test]
    fn test_blosc1_compat_memcpy_and_zero_inputs_use_legacy_header() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _compat = EnvGuard::set("BLOSC_BLOSC1_COMPAT", "");
        let _nolock = EnvGuard::remove("BLOSC_NOLOCK");
        let _compressor = EnvGuard::set("BLOSC_COMPRESSOR", "zstd");

        let small = b"tiny payload";
        let mut compressed =
            vec![0u8; (small.len() + BLOSC_MIN_HEADER_LENGTH).max(BLOSC2_MAX_OVERHEAD)];
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, small, &mut compressed).unwrap();
        let chunk = &compressed[..csize];
        let header = ChunkHeader::read(chunk).unwrap();
        assert!(!header.is_extended());
        assert!(header.memcpyed());
        assert_eq!(header.compcode(), BLOSC_BLOSCLZ);
        assert_eq!(chunk_compressor_library(chunk), Some("BloscLZ"));
        assert_eq!(csize, small.len() + BLOSC_MIN_HEADER_LENGTH);
        assert_eq!(&chunk[BLOSC_MIN_HEADER_LENGTH..], small);
        assert_eq!(decompress(chunk).unwrap(), small);

        let empty: &[u8] = &[];
        let mut compressed = vec![0u8; BLOSC2_MAX_OVERHEAD];
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, empty, &mut compressed).unwrap();
        let chunk = &compressed[..csize];
        let header = ChunkHeader::read(chunk).unwrap();
        assert!(!header.is_extended());
        assert!(header.memcpyed());
        assert_eq!(header.compcode(), BLOSC_BLOSCLZ);
        assert_eq!(chunk_compressor_library(chunk), Some("BloscLZ"));
        assert_eq!(csize, BLOSC_MIN_HEADER_LENGTH);
        assert_eq!(decompress(chunk).unwrap(), empty);

        let zeroes = vec![0u8; 4096];
        let mut compressed = vec![0u8; zeroes.len() + BLOSC_MIN_HEADER_LENGTH];
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &zeroes, &mut compressed).unwrap();
        let chunk = &compressed[..csize];
        let header = ChunkHeader::read(chunk).unwrap();
        assert!(!header.is_extended());
        assert_eq!(header.special_type(), BLOSC2_NO_SPECIAL);
        assert!(!header.memcpyed());
        assert!(csize < zeroes.len());
        assert_eq!(decompress(chunk).unwrap(), zeroes);
    }

    #[test]
    fn test_blosc1_compat_bitshuffle_and_nolock_flags() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _compat = EnvGuard::set("BLOSC_BLOSC1_COMPAT", "TRUE");
        let _nolock = EnvGuard::remove("BLOSC_NOLOCK");
        let data: Vec<u8> = (0..2048u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC_MIN_HEADER_LENGTH];

        let csize = blosc1_compress(5, BLOSC_BITSHUFFLE, 4, &data, &mut compressed).unwrap();
        let header = ChunkHeader::read(&compressed[..csize]).unwrap();
        assert!(!header.is_extended());
        assert_eq!(header.flags & BLOSC_DOSHUFFLE, 0);
        assert_eq!(header.flags & BLOSC_DOBITSHUFFLE, BLOSC_DOBITSHUFFLE);
        assert_eq!(decompress(&compressed[..csize]).unwrap(), data);

        let _nolock_set = EnvGuard::set("BLOSC_NOLOCK", "1");
        let mut same = vec![0u8; compressed.len()];
        let len = blosc1_compress(5, BLOSC_BITSHUFFLE, 4, &data, &mut same).unwrap();
        assert_eq!(same[..len], compressed[..csize]);

        let _clevel = EnvGuard::set("BLOSC_CLEVEL", "256");
        assert!(blosc1_compress(5, BLOSC_BITSHUFFLE, 4, &data, &mut same).is_err());
    }

    #[test]
    fn test_blosc1_compressor_names_are_case_sensitive() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        blosc1_set_compressor_code(BLOSC_BLOSCLZ);
        assert_eq!(blosc2_compcode_to_compname(BLOSC_LZ4HC), Some("lz4hc"));
        assert_eq!(blosc2_compname_to_compcode("lz4hc"), Some(BLOSC_LZ4HC));
        assert_eq!(blosc2_compcode_to_compname(BLOSC_CODEC_NDLZ), Some("ndlz"));
        let zfp_acc_registered =
            blosc2_compcode_to_compname(BLOSC_CODEC_ZFP_FIXED_ACCURACY) == Some("zfp_acc");
        if zfp_acc_registered {
            assert_eq!(
                blosc2_compname_to_compcode("zfp_acc"),
                Some(BLOSC_CODEC_ZFP_FIXED_ACCURACY)
            );
            assert_eq!(
                blosc2_get_complib_info("zfp_acc"),
                Some((BLOSC_CODEC_ZFP_FIXED_ACCURACY, "zfp_acc", "unknown"))
            );
        } else {
            assert_eq!(blosc2_compname_to_compcode("zfp_acc"), None);
            assert_eq!(blosc2_get_complib_info("zfp_acc"), None);
        }
        assert_eq!(
            blosc2_compcode_to_compname(BLOSC_CODEC_ZFP_FIXED_PRECISION),
            Some("zfp_prec")
        );
        assert_eq!(
            blosc2_compcode_to_compname(BLOSC_CODEC_ZFP_FIXED_RATE),
            Some("zfp_rate")
        );
        assert_eq!(
            blosc2_compcode_to_compname(BLOSC_CODEC_OPENHTJ2K),
            Some("openhtj2k")
        );
        assert_eq!(blosc2_compcode_to_compname(BLOSC_CODEC_GROK), Some("grok"));
        assert_eq!(
            blosc2_compcode_to_compname(BLOSC_CODEC_OPENZL),
            Some("openzl")
        );
        assert_eq!(blosc2_compname_to_compcode("ndlz"), Some(BLOSC_CODEC_NDLZ));
        assert_eq!(
            blosc2_compname_to_compcode("zfp_prec"),
            Some(BLOSC_CODEC_ZFP_FIXED_PRECISION)
        );
        assert_eq!(
            blosc2_compname_to_compcode("zfp_rate"),
            Some(BLOSC_CODEC_ZFP_FIXED_RATE)
        );
        assert_eq!(
            blosc2_compname_to_compcode("openhtj2k"),
            Some(BLOSC_CODEC_OPENHTJ2K)
        );
        assert_eq!(blosc2_compname_to_compcode("grok"), Some(BLOSC_CODEC_GROK));
        assert_eq!(
            blosc2_compname_to_compcode("openzl"),
            Some(BLOSC_CODEC_OPENZL)
        );
        assert_eq!(
            blosc2_list_compressors(),
            "blosclz,lz4,lz4hc,zlib,zstd,blizz"
        );
        assert_eq!(
            blosc2_get_complib_info("lz4hc"),
            Some((BLOSC_LZ4_FORMAT, "LZ4", "1.11.1"))
        );
        assert_eq!(
            blosc2_get_complib_info("blosclz"),
            Some((BLOSC_BLOSCLZ_FORMAT, "BloscLZ", "2.7.2"))
        );
        assert_eq!(
            blosc2_get_complib_info("zlib"),
            Some((BLOSC_ZLIB_FORMAT, "Zlib", "2.0.7"))
        );
        assert_eq!(
            blosc2_get_complib_info("zstd"),
            Some((BLOSC_ZSTD_FORMAT, "Zstd", "1.6.0"))
        );
        assert_eq!(blosc2_get_complib_info("LZ4"), None);
        assert_eq!(blosc2_compname_to_compcode_c("lz4"), BLOSC_LZ4 as i32);
        assert_eq!(blosc2_compname_to_compcode_c("LZ4"), -1);
        assert_eq!(
            blosc2_compcode_to_compname_c(BLOSC_LZ4),
            (BLOSC_LZ4 as i32, Some("lz4"))
        );
        assert_eq!(blosc2_compcode_to_compname_c(250), (-1, None));
        assert_eq!(
            blosc2_compcode_to_compname_int_c(BLOSC_ZSTD as i32),
            (BLOSC_ZSTD as i32, Some("zstd"))
        );
        codecs::register_named_codec(
            210,
            "int-codec-lookup-user-codec",
            sequence_codec_compress,
            sequence_codec_decompress,
        )
        .unwrap();
        assert_eq!(
            blosc2_compcode_to_compname_int_c(210),
            (210, Some("int-codec-lookup-user-codec"))
        );
        assert_eq!(blosc2_compcode_to_compname_int_c(-1), (-1, None));
        assert_eq!(blosc2_compcode_to_compname_int_c(256), (-1, None));
        assert_eq!(blosc2_get_version_string(), BLOSC2_VERSION_STRING);
        assert!(blosc1_set_compressor("LZ4").is_err());
        assert_eq!(blosc1_get_compressor_code(), 255);
        blosc1_set_compressor_code(BLOSC_BLOSCLZ);
        assert_eq!(
            blosc1_set_compressor("zfp_rate"),
            Err("Unsupported Blosc1 compressor code")
        );
        assert_eq!(blosc1_get_compressor_code(), BLOSC_BLOSCLZ);
        assert_eq!(blosc1_set_compressor_c("LZ4"), -1);
        assert_eq!(blosc1_get_compressor_code(), 255);
        blosc1_set_compressor_code(BLOSC_BLOSCLZ);
        assert_eq!(
            blosc1_set_compressor_c("zfp_rate"),
            BLOSC2_ERROR_CODEC_SUPPORT
        );
        assert_eq!(blosc1_get_compressor_code(), BLOSC_BLOSCLZ);
        assert_eq!(blosc1_set_compressor_c("lz4"), BLOSC_LZ4 as i32);
        assert_eq!(blosc1_get_compressor_code(), BLOSC_LZ4);
        blosc1_set_compressor_code(BLOSC_BLOSCLZ);
        assert_eq!(blosc1_get_compressor_code(), BLOSC_BLOSCLZ);

        let _g = EnvGuard::set("BLOSC_COMPRESSOR", "LZ4");
        let mut clevel = 5;
        let mut doshuffle = BLOSC_SHUFFLE;
        let mut typesize = 4;
        let mut compcode = blosc1_get_compressor_code_i32();
        apply_blosc_env_overrides(&mut clevel, &mut doshuffle, &mut typesize, &mut compcode)
            .unwrap();
        assert_eq!(compcode, -1);
        assert_eq!(blosc1_get_compressor_code(), 255);
        blosc1_set_compressor_code(BLOSC_BLOSCLZ);
        assert_eq!(
            compress(
                b"payload",
                &CParams {
                    compcode: compcode as u8,
                    ..CParams::default()
                }
            ),
            Err("Unsupported codec")
        );
    }

    #[test]
    fn test_known_global_plugin_codecs_validate_static_support() {
        let data = b"plugin codec validation";
        for compcode in [
            BLOSC_CODEC_OPENHTJ2K,
            BLOSC_CODEC_GROK,
            BLOSC_CODEC_OPENZL,
            BLOSC_CODEC_J2K,
            BLOSC_CODEC_HTJ2K,
        ] {
            let err = compress(
                data,
                &CParams {
                    compcode,
                    ..CParams::default()
                },
            )
            .unwrap_err();
            assert_eq!(err, "Global plugin codec is not supported");
        }
    }

    #[test]
    fn test_context_wrappers_forward_to_existing_apis() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _clevel = EnvGuard::remove("BLOSC_CLEVEL");
        let _shuffle = EnvGuard::remove("BLOSC_SHUFFLE");
        let _typesize = EnvGuard::remove("BLOSC_TYPESIZE");
        let _blocksize = EnvGuard::remove("BLOSC_BLOCKSIZE");
        let _nthreads = EnvGuard::remove("BLOSC_NTHREADS");
        let _splitmode = EnvGuard::remove("BLOSC_SPLITMODE");
        let prev_delta = blosc2_get_delta();
        blosc2_set_delta(0);

        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 256,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            nthreads: 2,
            ..Default::default()
        };
        let cctx = CContext::new(cparams.clone());
        assert_eq!(cctx.cparams().blocksize, 256);
        let cctx_c = blosc2_create_cctx(cparams.clone()).unwrap();
        let (cctx_rc, cctx_from_c) = blosc2_create_cctx_c(cparams.clone());
        assert_eq!(cctx_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(cctx_from_c.as_ref().unwrap().cparams().blocksize, 256);
        assert_eq!(blosc2_free_ctx_c(cctx_from_c), BLOSC2_ERROR_SUCCESS);
        let (rc, returned_cparams) = blosc2_ctx_get_cparams(&cctx_c);
        assert_eq!(rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(returned_cparams.blocksize, 256);
        assert!(blosc2_create_cctx(CParams {
            filters: [0, 0, 0, 0, 0, BLOSC2_GLOBAL_REGISTERED_FILTERS_START - 1],
            ..cparams.clone()
        })
        .is_err());
        for filter in [BLOSC_FILTER_NDCELL, BLOSC_FILTER_NDMEAN] {
            if !filters::is_static_global_filter_enabled(filter) {
                assert!(blosc2_create_cctx(CParams {
                    filters: [0, 0, 0, 0, 0, filter],
                    ..cparams.clone()
                })
                .is_err());
                continue;
            }
            assert!(blosc2_create_cctx(CParams {
                filters: [0, 0, 0, 0, 0, filter],
                ..cparams.clone()
            })
            .is_ok());
            assert_eq!(
                blosc2_create_cctx_c(CParams {
                    filters: [0, 0, 0, 0, 0, filter],
                    ..cparams.clone()
                })
                .0,
                BLOSC2_ERROR_SUCCESS
            );
            assert_eq!(
                compress(
                    b"hello world hello world",
                    &CParams {
                        filters: [0, 0, 0, 0, 0, filter],
                        ..cparams.clone()
                    }
                )
                .unwrap_err(),
                "Filter pipeline failed"
            );
            assert!(filters::is_registered_filter(filter));
            assert!(filters::registered_filter_info(filter).is_some());
        }
        for filter in [
            BLOSC_FILTER_BYTEDELTA_BUGGY,
            BLOSC_FILTER_BYTEDELTA,
            BLOSC_FILTER_INT_TRUNC,
        ] {
            if !filters::is_static_global_filter_enabled(filter) {
                assert!(blosc2_create_cctx(CParams {
                    filters: [0, 0, 0, 0, 0, filter],
                    ..cparams.clone()
                })
                .is_err());
                continue;
            }
            assert!(blosc2_create_cctx(CParams {
                filters: [0, 0, 0, 0, 0, filter],
                filters_meta: [0, 0, 0, 0, 0, 4],
                ..cparams.clone()
            })
            .is_ok());
            assert!(compress(
                b"hello world hello world",
                &CParams {
                    filters: [0, 0, 0, 0, 0, filter],
                    filters_meta: [0, 0, 0, 0, 0, 4],
                    ..cparams.clone()
                }
            )
            .is_ok());
            assert!(filters::is_registered_filter(filter));
            assert!(filters::registered_filter_info(filter).is_some());
        }
        assert!(blosc2_create_cctx(CParams {
            filters: [0, 0, 0, 0, 0, BLOSC_FILTER_INT_TRUNC + 1],
            ..cparams.clone()
        })
        .is_err());
        assert!(
            blosc2_create_cctx_c(CParams {
                filters: [0, 0, 0, 0, 0, BLOSC_FILTER_INT_TRUNC + 1],
                ..cparams.clone()
            })
            .0 < 0
        );
        fn noop_filter(_meta: u8, _typesize: usize, _offset: usize, src: &[u8], dest: &mut [u8]) {
            dest.copy_from_slice(src);
        }
        filters::register_global_filter(BLOSC_FILTER_INT_TRUNC + 1, noop_filter, noop_filter)
            .unwrap();
        let (registered_global_rc, registered_global_ctx) = blosc2_create_cctx_c(CParams {
            filters: [0, 0, 0, 0, 0, BLOSC_FILTER_INT_TRUNC + 1],
            ..cparams.clone()
        });
        assert_ne!(registered_global_rc, BLOSC2_ERROR_SUCCESS);
        assert!(registered_global_ctx.is_none());
        let unregistered_user_filter = (BLOSC2_USER_REGISTERED_FILTERS_START
            ..=BLOSC2_USER_REGISTERED_FILTERS_STOP)
            .find(|&filter| !filters::is_registered_filter(filter))
            .unwrap();
        let (user_filter_rc, user_filter_ctx) = blosc2_create_cctx_c(CParams {
            filters: [0, 0, 0, 0, 0, unregistered_user_filter],
            ..cparams.clone()
        });
        assert_eq!(user_filter_rc, BLOSC2_ERROR_SUCCESS);
        let user_filter_ctx = user_filter_ctx.unwrap();
        let mut user_filter_dest = vec![0u8; 256];
        assert_eq!(
            blosc2_compress_ctx(
                &user_filter_ctx,
                b"hello world hello world",
                23,
                &mut user_filter_dest,
                256
            ),
            BLOSC2_ERROR_FILTER_PIPELINE
        );
        {
            let _shuffle_override = EnvGuard::set("BLOSC_SHUFFLE", "NOSHUFFLE");
            assert!(blosc2_create_cctx(CParams {
                filters: [0, 0, 0, 0, 0, BLOSC_FILTER_INT_TRUNC + 1],
                ..cparams.clone()
            })
            .is_err());
        }
        let data: Vec<u8> = (0..1024u32).flat_map(|i| i.to_le_bytes()).collect();
        let chunk = cctx.compress(&data).unwrap();
        assert_eq!(decompress(&chunk).unwrap(), data);
        let mut short_dest = vec![0u8; BLOSC2_MAX_OVERHEAD - 1];
        assert_eq!(
            cctx.compress_chunk_into(&data, &mut short_dest),
            Err("Destination too small")
        );
        let mut dest = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];
        let dest_len = dest.len() as i32;
        let written = cctx.compress_chunk_into(&data, &mut dest).unwrap();
        assert_eq!(decompress(&dest[..written]).unwrap(), data);
        dest.fill(0);
        let written_c = blosc2_compress_ctx(&cctx_c, &data, data.len() as i32, &mut dest, dest_len);
        assert!(written_c > 0);
        assert_eq!(decompress(&dest[..written_c as usize]).unwrap(), data);
        let dict_unsupported_ctx = CContext::new(CParams {
            compcode: BLOSC_ZLIB,
            clevel: 5,
            typesize: 4,
            use_dict: true,
            ..cparams.clone()
        });
        assert_eq!(
            blosc2_compress_ctx(
                &dict_unsupported_ctx,
                &data,
                data.len() as i32,
                &mut dest,
                dest_len
            ),
            BLOSC2_ERROR_CODEC_PARAM
        );
        let short_dest_len = short_dest.len() as i32;
        assert_eq!(
            blosc2_compress_ctx(
                &cctx_c,
                &data,
                data.len() as i32,
                &mut short_dest,
                short_dest_len
            ),
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );
        assert_eq!(
            blosc2_compress_ctx(&cctx_c, &data, -1, &mut dest, dest_len),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_compress_ctx(&cctx_c, &data, data.len() as i32, &mut dest, -1),
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );

        let budgeted_cctx = CContext::new(CParams {
            clevel: 5,
            typesize: 1,
            blocksize: 16,
            filters: [0; BLOSC2_MAX_FILTERS],
            prefilter: Some(budget_probe_prefilter),
            ..Default::default()
        });
        let budgeted_data = vec![7u8; 128];
        let mut overhead_only = vec![0u8; BLOSC2_MAX_OVERHEAD];
        COMPRESSION_BUDGET_PREFILTER_CALLS.store(0, AtomicOrdering::SeqCst);
        assert_eq!(
            budgeted_cctx.compress_chunk_into(&budgeted_data, &mut overhead_only),
            Err("Destination too small")
        );
        assert_eq!(
            COMPRESSION_BUDGET_PREFILTER_CALLS.load(AtomicOrdering::SeqCst),
            0
        );
        COMPRESSION_BUDGET_PREFILTER_CALLS.store(0, AtomicOrdering::SeqCst);
        assert_eq!(
            blosc2_compress_ctx(
                &budgeted_cctx,
                &budgeted_data,
                budgeted_data.len() as i32,
                &mut overhead_only,
                BLOSC2_MAX_OVERHEAD as i32
            ),
            0
        );
        assert_eq!(
            COMPRESSION_BUDGET_PREFILTER_CALLS.load(AtomicOrdering::SeqCst),
            0
        );

        let dparams = DParams {
            nthreads: 2,
            ..Default::default()
        };
        let dctx = DContext::new(dparams.clone());
        assert_eq!(dctx.dparams().nthreads, 2);
        let dctx_c = blosc2_create_dctx(dparams).unwrap();
        let (dctx_rc, dctx_from_c) = blosc2_create_dctx_c(DParams {
            nthreads: 2,
            ..Default::default()
        });
        assert_eq!(dctx_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(dctx_from_c.as_ref().unwrap().dparams().nthreads, 2);
        assert_eq!(blosc2_free_ctx_c(dctx_from_c), BLOSC2_ERROR_SUCCESS);
        let (rc, returned_dparams) = blosc2_ctx_get_dparams(&dctx_c);
        assert_eq!(rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(returned_dparams.nthreads, 2);
        let zero_thread_dctx = blosc2_create_dctx(DParams {
            nthreads: 0,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(zero_thread_dctx.dparams().nthreads, 0);
        assert_eq!(dctx.decompress(&chunk).unwrap(), data);
        let mut restored = vec![0u8; data.len()];
        assert_eq!(
            blosc2_decompress_ctx(
                &dctx_c,
                &chunk,
                chunk.len() as i32,
                &mut restored,
                data.len() as i32
            ),
            data.len() as i32
        );
        assert_eq!(restored, data);
        let mut short_restored = vec![0u8; data.len() - 1];
        assert!(
            blosc2_decompress_ctx(
                &dctx_c,
                &chunk,
                chunk.len() as i32,
                &mut short_restored,
                (data.len() - 1) as i32
            ) < 0
        );
        assert_eq!(dctx.get_items(&chunk, 3, 5).unwrap(), data[12..32]);
        let mut item_dest = vec![0u8; 20];
        assert_eq!(
            dctx.get_items_into(&chunk, 3, 5, &mut item_dest).unwrap(),
            20
        );
        assert_eq!(item_dest, data[12..32]);
        let mut short_items = vec![0u8; 19];
        assert_eq!(
            dctx.get_items_into(&chunk, 3, 5, &mut short_items),
            Err("Destination too small")
        );

        let blocks: [&[u8]; 3] = [b"first", b"second-block", b"third"];
        let vlchunk = cctx.compress_vl_blocks(&blocks).unwrap();
        let mut vl_dest = vec![0u8; 1024];
        let vl_written = blosc2_vlcompress_ctx(&cctx_c, &blocks, &mut vl_dest, 1024);
        assert!(vl_written > 0);
        let short_vl_destsize = (vl_written - 1).max(BLOSC2_MAX_OVERHEAD as i32);
        let mut short_vl_dest = vec![0u8; short_vl_destsize as usize];
        assert_eq!(
            blosc2_vlcompress_ctx(&cctx_c, &blocks, &mut short_vl_dest, short_vl_destsize),
            0
        );
        let vl_written_c =
            blosc2_vlcompress_ctx_c(&cctx_c, &blocks, &[5, 12, 5], 3, &mut vl_dest, 1024);
        assert!(vl_written_c > 0);
        assert_eq!(
            blosc2_vlcompress_ctx_c(&cctx_c, &blocks, &[5, 12, 5], -1, &mut vl_dest, 1024),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vlcompress_ctx_c(&cctx_c, &blocks, &[5, 12, 5], 0, &mut vl_dest, 1024),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vlcompress_ctx_c(&cctx_c, &blocks, &[5, 0, 5], 3, &mut vl_dest, 1024),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vlcompress_ctx_c(&cctx_c, &blocks, &[5, 99, 5], 3, &mut vl_dest, 1024),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vlcompress_ctx(
                &cctx_c,
                &blocks,
                &mut vl_dest,
                (BLOSC2_MAX_OVERHEAD - 1) as i32
            ),
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );
        assert_eq!(
            blosc2_vlcompress_ctx_c(&cctx_c, &blocks, &[5, 12, 5], 3, &mut vl_dest, -1),
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );
        let budgeted_vl_cctx = CContext::new(CParams {
            clevel: 5,
            typesize: 1,
            filters: [0; BLOSC2_MAX_FILTERS],
            prefilter: Some(budget_probe_prefilter),
            ..Default::default()
        });
        let budgeted_blocks: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
        COMPRESSION_BUDGET_PREFILTER_CALLS.store(0, AtomicOrdering::SeqCst);
        assert_eq!(
            blosc2_vlcompress_ctx(
                &budgeted_vl_cctx,
                &budgeted_blocks,
                &mut overhead_only,
                BLOSC2_MAX_OVERHEAD as i32
            ),
            0
        );
        assert_eq!(
            COMPRESSION_BUDGET_PREFILTER_CALLS.load(AtomicOrdering::SeqCst),
            0
        );
        let zlib_dict_cctx = context_without_env(CParams {
            compcode: BLOSC_ZLIB,
            clevel: 5,
            typesize: 1,
            use_dict: true,
            ..Default::default()
        });
        let zlib_vl_blocks: Vec<Vec<u8>> = (0..8)
            .map(|idx| format!("zlib-dict-fallback-block-{idx:02}-payload").into_bytes())
            .collect();
        let zlib_vl_refs: Vec<&[u8]> = zlib_vl_blocks.iter().map(Vec::as_slice).collect();
        let mut zlib_vl_dest = vec![0u8; 4096];
        let zlib_dict_written =
            blosc2_vlcompress_ctx(&zlib_dict_cctx, &zlib_vl_refs, &mut zlib_vl_dest, 4096);
        assert!(zlib_dict_written > 0, "{zlib_dict_written}");
        let zlib_dict_header =
            ChunkHeader::read(&zlib_vl_dest[..zlib_dict_written as usize]).unwrap();
        assert!(!zlib_dict_header.use_dict());
        assert_eq!(
            dctx.decompress_vl_blocks(&vl_dest[..vl_written as usize])
                .unwrap(),
            blocks
                .iter()
                .map(|block| block.to_vec())
                .collect::<Vec<_>>()
        );
        let (vl_count, vl_blocks) =
            blosc2_vldecompress_ctx(&dctx_c, &vl_dest[..vl_written as usize], vl_written);
        assert_eq!(vl_count, 3);
        assert_eq!(
            vl_blocks.unwrap(),
            blocks
                .iter()
                .map(|block| block.to_vec())
                .collect::<Vec<_>>()
        );
        let mut decoded_blocks = vec![Vec::new(), Vec::new(), Vec::new()];
        let mut decoded_sizes = vec![0; 3];
        assert_eq!(
            blosc2_vldecompress_ctx_c(
                &dctx_c,
                &vl_dest[..vl_written as usize],
                vl_written,
                &mut decoded_blocks,
                &mut decoded_sizes,
                3,
            ),
            3
        );
        assert_eq!(
            decoded_blocks,
            blocks
                .iter()
                .map(|block| block.to_vec())
                .collect::<Vec<_>>()
        );
        assert_eq!(decoded_sizes, vec![5, 12, 5]);
        assert_eq!(
            blosc2_vldecompress_ctx_c(
                &dctx_c,
                &vl_dest[..vl_written as usize],
                vl_written,
                &mut decoded_blocks[..2],
                &mut decoded_sizes[..2],
                2,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            dctx.decompress_vl_blocks(&vlchunk).unwrap(),
            blocks
                .iter()
                .map(|block| block.to_vec())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            dctx.decompress_vl_block(&vlchunk, 1).unwrap(),
            b"second-block"
        );
        assert_eq!(
            blosc2_vldecompress_block_ctx(&dctx_c, &vlchunk, vlchunk.len() as i32, 1),
            (b"second-block".len() as i32, Some(b"second-block".to_vec()))
        );
        let mut block_dest = vec![0u8; 16];
        block_dest.fill(0);
        let block_dest_len = block_dest.len() as i32;
        assert_eq!(
            blosc2_vldecompress_block_ctx_c(
                &dctx_c,
                &vlchunk,
                vlchunk.len() as i32,
                1,
                &mut block_dest,
                b"second-block".len() as i32
            ),
            b"second-block".len() as i32
        );
        assert_eq!(&block_dest[..b"second-block".len()], b"second-block");
        assert_eq!(
            blosc2_vldecompress_block_ctx_c(
                &dctx_c,
                &vlchunk,
                vlchunk.len() as i32,
                -1,
                &mut block_dest,
                block_dest_len
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vldecompress_block_ctx_c(
                &dctx_c,
                &vlchunk,
                vlchunk.len() as i32,
                1,
                &mut block_dest,
                -1
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vldecompress_block_ctx_c(
                &dctx_c,
                &vlchunk,
                vlchunk.len() as i32,
                1,
                &mut block_dest,
                4
            ),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert!(blosc2_vldecompress_ctx(&dctx_c, &chunk, chunk.len() as i32).0 < 0);
        assert!(blosc2_vldecompress_block_ctx(&dctx_c, &chunk, chunk.len() as i32, 0).0 < 0);
        blosc2_free_ctx(cctx_c);
        blosc2_free_ctx(dctx_c);
        blosc2_set_delta_enabled(prev_delta);
    }

    #[test]
    fn test_context_creation_stores_c_like_env_overrides() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _shuffle = EnvGuard::remove("BLOSC_SHUFFLE");
        let _typesize = EnvGuard::remove("BLOSC_TYPESIZE");
        let _blocksize = EnvGuard::remove("BLOSC_BLOCKSIZE");
        let _splitmode = EnvGuard::remove("BLOSC_SPLITMODE");
        let _compressor = EnvGuard::remove("BLOSC_COMPRESSOR");
        let _delta = EnvGuard::remove("BLOSC_DELTA");
        let _clevel = EnvGuard::set("BLOSC_CLEVEL", "300");
        let _nthreads = EnvGuard::set("BLOSC_NTHREADS", "65537");

        let cctx = blosc2_create_cctx(CParams {
            clevel: 5,
            nthreads: 4,
            ..Default::default()
        })
        .unwrap();
        let (rc, cparams) = blosc2_ctx_get_cparams(&cctx);
        assert_eq!(rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(cparams.clevel, u8::MAX);
        assert_eq!(cparams.nthreads, 1);

        let data = b"context env payload";
        let mut dest = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];
        let dest_len = dest.len() as i32;
        assert_eq!(
            blosc2_compress_ctx(&cctx, data, data.len() as i32, &mut dest, dest_len),
            BLOSC2_ERROR_CODEC_PARAM
        );

        let dctx = blosc2_create_dctx(DParams {
            nthreads: 4,
            ..Default::default()
        })
        .unwrap();
        let (rc, dparams) = blosc2_ctx_get_dparams(&dctx);
        assert_eq!(rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(dparams.nthreads, 1);
    }

    #[test]
    fn test_context_creation_rejects_env_selected_user_codec() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _shuffle = EnvGuard::remove("BLOSC_SHUFFLE");
        let _typesize = EnvGuard::remove("BLOSC_TYPESIZE");
        let _blocksize = EnvGuard::remove("BLOSC_BLOCKSIZE");
        let _splitmode = EnvGuard::remove("BLOSC_SPLITMODE");
        let _delta = EnvGuard::remove("BLOSC_DELTA");
        let _clevel = EnvGuard::remove("BLOSC_CLEVEL");
        let _nthreads = EnvGuard::remove("BLOSC_NTHREADS");

        let codec = codecs::Blosc2Codec {
            compcode: 209,
            compname: "env_codec_209",
            complib: BLOSC_UDCODEC_FORMAT,
            version: 1,
            encoder: sequence_codec_compress,
            decoder: sequence_codec_decompress,
        };
        assert_eq!(codecs::blosc2_register_codec(&codec), BLOSC2_ERROR_SUCCESS);

        let compressor = EnvGuard::set("BLOSC_COMPRESSOR", "env_codec_209");
        assert!(matches!(
            blosc2_create_cctx(CParams::default()),
            Err("Unsupported Blosc1 compressor code")
        ));
        drop(compressor);
        let _compressor = EnvGuard::remove("BLOSC_COMPRESSOR");
        assert!(blosc2_create_cctx(CParams {
            compcode: 209,
            typesize: 1,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        })
        .is_ok());
    }

    #[test]
    fn test_context_creation_preserves_unknown_env_compressor_code() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _shuffle = EnvGuard::remove("BLOSC_SHUFFLE");
        let _typesize = EnvGuard::remove("BLOSC_TYPESIZE");
        let _blocksize = EnvGuard::remove("BLOSC_BLOCKSIZE");
        let _splitmode = EnvGuard::remove("BLOSC_SPLITMODE");
        let _delta = EnvGuard::remove("BLOSC_DELTA");
        let _clevel = EnvGuard::remove("BLOSC_CLEVEL");
        let _nthreads = EnvGuard::remove("BLOSC_NTHREADS");
        let _compressor = EnvGuard::set("BLOSC_COMPRESSOR", "missing_codec_name");

        let (rc, cctx) = blosc2_create_cctx_c(CParams::default());
        assert_eq!(rc, BLOSC2_ERROR_SUCCESS);
        let cctx = cctx.expect("unknown compressor should still create a C context");
        let (_, cparams) = blosc2_ctx_get_cparams(&cctx);
        assert_eq!(cparams.compcode, u8::MAX);
        assert_eq!(
            blosc2_compress_ctx(&cctx, &[1, 2, 3, 4], 4, &mut [0; 64], 64),
            BLOSC2_ERROR_CODEC_SUPPORT
        );
    }

    #[test]
    fn test_dcontext_maskout_is_one_shot_and_leaves_blocks_untouched() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..512u32).map(|i| (i & 0xff) as u8).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 128,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let chunk = compress(&data, &cparams).unwrap();
        let maskout = [false, true, false, true];
        let dctx = DContext::new(DParams::default());
        dctx.set_maskout(&maskout).unwrap();

        let mut dest = vec![0xA5; data.len()];
        assert_eq!(dctx.decompress_into(&chunk, &mut dest).unwrap(), data.len());
        assert_eq!(&dest[..128], &data[..128]);
        assert_eq!(&dest[128..256], &[0xA5; 128]);
        assert_eq!(&dest[256..384], &data[256..384]);
        assert_eq!(&dest[384..512], &[0xA5; 128]);

        dctx.set_maskout(&maskout).unwrap();
        dest.fill(0xA5);
        assert_eq!(
            blosc2_decompress_ctx(
                &dctx,
                &chunk,
                chunk.len() as i32,
                &mut dest,
                data.len() as i32
            ),
            data.len() as i32
        );
        assert_eq!(&dest[..128], &data[..128]);
        assert_eq!(&dest[128..256], &[0xA5; 128]);
        assert_eq!(&dest[256..384], &data[256..384]);
        assert_eq!(&dest[384..512], &[0xA5; 128]);

        assert_eq!(dctx.decompress_into(&chunk, &mut dest).unwrap(), data.len());
        assert_eq!(dest, data);
    }

    #[test]
    fn test_blosc2_decompress_ctx_consumes_maskout_on_error_returns() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..512u32).map(|i| (i & 0xff) as u8).collect();
        let chunk = compress(
            &data,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                blocksize: 128,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();
        let dctx = DContext::new(DParams::default());
        let mut dest = vec![0xA5; data.len()];
        let dest_len = dest.len() as i32;

        dctx.set_maskout(&[true, false, false, false]).unwrap();
        assert_eq!(
            blosc2_decompress_ctx(&dctx, &chunk, -1, &mut dest, dest_len),
            BLOSC2_ERROR_READ_BUFFER
        );
        assert!(dctx.dparams().block_maskout.is_none());

        dctx.set_maskout(&[true, false, false, false]).unwrap();
        assert_eq!(
            blosc2_decompress_ctx(&dctx, &chunk, chunk.len() as i32, &mut dest, -1),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert!(dctx.dparams().block_maskout.is_none());

        dctx.set_maskout(&[true, false, false, false]).unwrap();
        assert_eq!(
            blosc2_decompress_ctx(&dctx, &chunk, chunk.len() as i32, &mut dest, dest_len + 1,),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert!(dctx.dparams().block_maskout.is_none());

        assert_eq!(
            blosc2_decompress_ctx(&dctx, &chunk, chunk.len() as i32, &mut dest, dest_len),
            dest_len
        );
        assert_eq!(dest, data);
    }

    /// Pseudo-random numbers below the argument.
    fn random_below(mut state: u64) -> impl FnMut(usize) -> usize {
        move |limit| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 16) as usize % limit
        }
    }

    /// Chunk parameters that reach the different paths of the compressor and decompressor.
    fn random_cparams(below: &mut impl FnMut(usize) -> usize) -> CParams {
        let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        for filter in &mut filters[3..] {
            *filter = [
                BLOSC_NOFILTER,
                BLOSC_NOFILTER,
                BLOSC_SHUFFLE,
                BLOSC_BITSHUFFLE,
                BLOSC_DELTA,
                BLOSC_FILTER_BYTEDELTA,
            ][below(6)];
        }
        let typesize = [1, 2, 4, 8, 13, 255, 300][below(7)];
        CParams {
            compcode: [
                BLOSC_BLOSCLZ,
                BLOSC_LZ4,
                BLOSC_LZ4HC,
                BLOSC_ZLIB,
                BLOSC_ZSTD,
            ][below(5)],
            clevel: [0, 1, 5, 9][below(4)],
            typesize,
            blocksize: [0, 24, 256, 1000, 4096][below(5)],
            splitmode: [BLOSC_ALWAYS_SPLIT, BLOSC_NEVER_SPLIT][below(2)],
            use_dict: below(4) == 0,
            filters,
            // Only makes typesizes over 255 known to the filters.
            schunk: below(2),
            ..Default::default()
        }
    }

    fn random_data(below: &mut impl FnMut(usize) -> usize) -> Vec<u8> {
        let len = [1, 20, 700, 5000, 20_000, 66_000][below(6)] + below(9);
        let kind = below(4);
        let mut data = noisy_bytes(len + 1);
        data.remove(0);
        for (i, byte) in data.iter_mut().enumerate() {
            match kind {
                0 => {}
                1 => *byte = 0,
                2 => *byte = (i / 50) as u8,
                _ if i / 3000 % 2 == 0 => {}
                _ => *byte = (i % 7) as u8,
            }
        }
        data
    }

    #[test]
    fn test_unmasked_blocks_match_a_masked_chunk() {
        let mut below = random_below(1);
        let (mut compact, mut failed) = (0, 0);
        for round in 0..if cfg!(miri) { 20 } else { 4000 } {
            let mut cparams = random_cparams(&mut below);
            let data = random_data(&mut below);
            let chunk = match below(8) {
                0 => {
                    cparams.use_dict = false;
                    let nbytes = data.len() / 300 * 300;
                    let special = below(4) as u8 + 1;
                    let value = &noisy_bytes(cparams.typesize as usize)[..];
                    let value = (special == BLOSC2_SPECIAL_VALUE).then_some(value);
                    special_chunk_with_cparams(special, nbytes, &cparams, value)
                }
                1 => compress_vl_blocks(&[&data, &data[..1]], &cparams),
                _ => compress(&data, &cparams),
            };
            // Not all parameters go together.
            let Ok(mut chunk) = chunk else {
                continue;
            };
            if below(6) == 0 {
                let pos = below(chunk.len());
                chunk[pos] ^= 1 << below(8);
            }
            let Ok(header) = ChunkHeader::read(&chunk) else {
                continue;
            };
            let nblocks = if header.vl_blocks() {
                header.blocksize as usize
            } else {
                header.nblocks()
            };
            if nblocks > 1 << 20 || header.nbytes > 1 << 20 {
                continue;
            }
            // Mostly few blocks, but also all, none, and a wrong number of them.
            let density = [1, 2, 20, nblocks.max(1)][below(4)];
            let mut maskout: Vec<bool> = (0..nblocks).map(|_| below(density) != 0).collect();
            if below(100) == 0 {
                maskout.push(true);
            }
            let dparams = DParams {
                nthreads: [1, 1, 4][below(3)],
                typesize: cparams.typesize,
                schunk: cparams.schunk,
                block_maskout: Some(maskout.clone()),
                postfilter: (below(20) == 0).then_some(xor_postfilter as PostfilterFn),
                ..Default::default()
            };
            let expected = decompress_chunk_with_dparams(&chunk, &dparams);
            let blocks = match decompress_unmasked_blocks(&chunk, &dparams) {
                Ok(blocks) => blocks,
                Err(err) => {
                    // With threads any of several errors can come first.
                    assert!(expected.is_err(), "round {round}: {err}");
                    if dparams.nthreads == 1 {
                        assert_eq!(expected, Err(err), "round {round}");
                    }
                    failed += 1;
                    continue;
                }
            };
            let expected = expected.unwrap();
            assert_eq!(blocks.len(), expected.len());
            if let Some(stored) = &blocks.stored {
                compact += 1;
                let count = maskout.iter().filter(|&&masked| !masked).count();
                assert!(blocks.data.len() <= count * stored.blocksize);
                assert_eq!(blocks.data.capacity(), blocks.data.len());
                for _ in 0..20 {
                    let start = below(expected.len() + 1);
                    let end = start + below(expected.len() + 2 - start);
                    let is_stored = end <= expected.len()
                        && (start == end
                            || !maskout[start / stored.blocksize..=(end - 1) / stored.blocksize]
                                .contains(&true));
                    match blocks.get(start..end) {
                        Ok(bytes) => {
                            assert!(is_stored && bytes == &expected[start..end], "round {round}")
                        }
                        Err(_) => assert!(!is_stored, "round {round}"),
                    }
                }
            }
            assert!(blocks.into_vec() == expected, "round {round}");
        }
        if !cfg!(miri) {
            assert!(compact > 500 && failed > 50, "{compact} {failed}");
        }
    }

    #[test]
    fn test_compress_into_matches_compress_with_a_limit() {
        fn prefilter(params: &mut PrefilterParams<'_>) -> i32 {
            for (dst, src) in params.output.iter_mut().zip(params.input) {
                *dst = src ^ 0x5A;
            }
            // Fail for some data, after other blocks were filtered.
            i32::from(params.input.first() == Some(&3))
        }
        let mut below = random_below(2);
        let (mut raw, mut too_small) = (0, 0);
        for round in 0..if cfg!(miri) { 20 } else { 2000 } {
            let mut cparams = random_cparams(&mut below);
            cparams.nthreads = [1, 1, 3][below(3)];
            cparams.prefilter = (below(4) == 0).then_some(prefilter as PrefilterFn);
            let data = random_data(&mut below);
            let len = [
                data.len() + BLOSC2_MAX_OVERHEAD,
                data.len() + BLOSC2_MAX_OVERHEAD - 1,
                data.len() + 5000,
                below(data.len() + 100),
            ][below(4)];
            let mut dest = vec![0xA5; len];
            let context = context_without_env(cparams.clone());
            let written = context.compress_into(&data, &mut dest);
            match compress_chunk_with_output_limit(&data, &cparams, Some(len)) {
                Ok(chunk) => {
                    assert_eq!(written, Ok(chunk.len()), "round {round}");
                    assert!(dest[..chunk.len()] == chunk[..], "round {round}");
                    raw += usize::from(ChunkHeader::read(&chunk).unwrap().memcpyed());
                }
                Err(err) => {
                    assert_eq!(written, Err(err), "round {round}");
                    too_small += 1;
                }
            }
        }
        if !cfg!(miri) {
            assert!(raw > 300 && too_small > 100, "{raw} {too_small}");
        }
    }

    /// Large enough for the blocks to be put together by several threads.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn test_blocks_are_put_together_as_with_one_thread() {
        let len = 5 * PARALLEL_COPY_MIN_BYTES_PER_THREAD + 77;
        let mut raw = 0;
        let noise = noisy_bytes(len);
        let mixed: Vec<u8> = noise
            .iter()
            .enumerate()
            .map(|(i, &byte)| if i / 50_000 % 3 == 0 { 7 } else { byte })
            .collect();
        for (data, blocksize) in [
            (&noise, 1 << 18),
            (&mixed, 1 << 18),
            (&mixed, 4096),
            (&mixed, 1 << 20),
        ] {
            let cparams = |nthreads| CParams {
                compcode: BLOSC_LZ4,
                typesize: 4,
                blocksize,
                nthreads,
                ..Default::default()
            };
            let expected = compress(data, &cparams(1)).unwrap();
            let limits = [
                expected.len() - 1,
                expected.len(),
                len + BLOSC2_MAX_OVERHEAD - 1,
                len + BLOSC2_MAX_OVERHEAD,
                len + 5000,
            ];
            let write = |nthreads, limit| {
                let mut dest = vec![0xA5; limit];
                let context = context_without_env(cparams(nthreads));
                (context.compress_into(data, &mut dest), dest)
            };
            let serial = limits.map(|limit| write(1, limit));
            for (_, dest) in &serial {
                raw += usize::from(ChunkHeader::read(dest).is_ok_and(|h| h.memcpyed()));
            }
            for nthreads in [2, 3, 8] {
                let chunk = compress_chunk_impl(
                    data,
                    &cparams(nthreads),
                    None,
                    None,
                    false,
                    0,
                    ChunkFormat::Blosc2,
                )
                .unwrap();
                assert!(chunk.into_vec(data, &cparams(nthreads)).unwrap() == expected);
                for (limit, serial) in limits.into_iter().zip(&serial) {
                    let (written, dest) = write(nthreads, limit);
                    assert_eq!(written, serial.0, "{nthreads} threads, {limit}");
                    // The rest of `dest` can have anything.
                    let len = written.unwrap_or(0);
                    assert!(
                        dest[..len] == serial.1[..len],
                        "{nthreads} threads, {limit}"
                    );
                }
            }
        }
        assert!(raw >= 2, "{raw}");
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Miri can be too slow for the second thread to show up.
    fn test_delta_chunks_are_decoded_by_several_threads() {
        static TIDS: Mutex<Vec<i32>> = Mutex::new(Vec::new());
        fn postfilter(params: &mut PostfilterParams<'_>) -> i32 {
            params.output.copy_from_slice(params.input);
            if params.nblock == 0 {
                return 0;
            }
            // Wait for a second thread, so that one cannot do all the work.
            let start = std::time::Instant::now();
            loop {
                let mut tids = TIDS.lock().unwrap();
                if !tids.contains(&params.tid) {
                    tids.push(params.tid);
                }
                if tids.len() > 1 || start.elapsed().as_secs() >= 5 {
                    return 0;
                }
                drop(tids);
                std::thread::yield_now();
            }
        }
        // Not all noise, so that the chunk is not stored uncompressed.
        let mut data = noisy_bytes(5 * 4096);
        for (i, byte) in data.iter_mut().enumerate() {
            if i % 4 != 0 {
                *byte = 0;
            }
        }
        let cparams = CParams {
            blocksize: 4096,
            filters: [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
            typesize: 4,
            ..Default::default()
        };
        let chunk = compress(&data, &cparams).unwrap();
        assert!(!ChunkHeader::read(&chunk).unwrap().memcpyed());
        let dparams = DParams {
            nthreads: 2,
            postfilter: Some(postfilter),
            ..Default::default()
        };
        assert!(decompress_chunk_with_dparams(&chunk, &dparams).unwrap() == data);
        assert_eq!(TIDS.lock().unwrap().len(), 2);
    }

    #[test]
    fn test_delta_chunks_decode_the_same_with_threads() {
        const FILTER_ID: u8 = 217;
        fn forward(_meta: u8, _typesize: usize, _start: usize, src: &[u8], dest: &mut [u8]) -> i32 {
            for (dst, src) in dest.iter_mut().zip(src) {
                *dst = src ^ 0x33;
            }
            0
        }
        fn backward(meta: u8, typesize: usize, start: usize, src: &[u8], dest: &mut [u8]) -> i32 {
            forward(meta, typesize, start, src, dest);
            // Fail for some blocks.
            i32::from(src.first() == Some(&(b'x' ^ 0x33)))
        }
        fn postfilter(params: &mut PostfilterParams<'_>) -> i32 {
            for (dst, src) in params.output.iter_mut().zip(params.input) {
                *dst = src ^ params.nblock as u8;
            }
            i32::from(params.input.first() == Some(&5))
        }
        crate::filters::register_fallible_filter(FILTER_ID, forward, backward).unwrap();
        let caller_pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let mut below = random_below(3);
        let (mut decoded, mut failures) = (0, std::collections::BTreeSet::new());
        for round in 0..if cfg!(miri) { 20 } else { 1500 } {
            let mut cparams = random_cparams(&mut below);
            cparams.filters[2 + below(4)] = BLOSC_DELTA;
            if below(3) == 0 {
                cparams.filters[2 + below(4)] = FILTER_ID;
            }
            if cparams
                .filters
                .iter()
                .filter(|&&f| f == BLOSC_DELTA)
                .count()
                != 1
            {
                continue;
            }
            let data = random_data(&mut below);
            let Ok(mut chunk) = compress(&data, &cparams) else {
                continue;
            };
            for _ in 0..[0, 0, 1, 5][below(4)] {
                let pos = BLOSC_EXTENDED_HEADER_LENGTH.min(chunk.len() - 1);
                let pos = pos + below(chunk.len() - pos);
                chunk[pos] ^= 1 << below(8);
            }
            let Ok(header) = ChunkHeader::read(&chunk) else {
                continue;
            };
            let nblocks = header.nblocks();
            let density = [2, 20][below(2)];
            let maskout = (0..nblocks).map(|_| below(density) == 0).collect();
            let mut dparams = DParams {
                typesize: cparams.typesize,
                schunk: cparams.schunk,
                block_maskout: (below(3) == 0).then_some(maskout),
                postfilter: (below(4) == 0).then_some(postfilter as PostfilterFn),
                ..Default::default()
            };
            // Masked blocks stay as they are.
            let decode = |dparams: &DParams| {
                let mut dest = vec![0xA5; data.len()];
                decompress_chunk_into_with_dparams(&chunk, &mut dest, dparams).map(|_| dest)
            };
            let expected = decode(&dparams);
            dparams.nthreads = [2, 3, 8][below(3)];
            assert!(decode(&dparams) == expected, "round {round}");
            if below(10) == 0 {
                let nested = caller_pool.install(|| decode(&dparams));
                assert!(nested == expected, "round {round}");
            }
            match expected {
                Ok(_) => decoded += 1,
                Err(err) => {
                    failures.insert(err);
                }
            }
        }
        if !cfg!(miri) {
            assert!(
                decoded > 300 && failures.len() > 2,
                "{decoded} {failures:?}"
            );
        }
    }

    #[test]
    fn test_maskout_direct_params_serial_parallel_special_and_memcpy() {
        let data: Vec<u8> = (0..512u32).map(|i| (i & 0xff) as u8).collect();
        let maskout = vec![false, true, false, true];
        let base_cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 128,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };

        for nthreads in [1, 4] {
            let chunk = compress(&data, &base_cparams).unwrap();
            let dparams = DParams {
                nthreads,
                block_maskout: Some(maskout.clone()),
                ..Default::default()
            };
            let mut dest = vec![0xA5; data.len()];
            assert_eq!(
                decompress_into_with_dparams(&chunk, &mut dest, &dparams).unwrap(),
                data.len()
            );
            assert_eq!(&dest[..128], &data[..128]);
            assert_eq!(&dest[128..256], &[0xA5; 128]);
            assert_eq!(&dest[256..384], &data[256..384]);
            assert_eq!(&dest[384..512], &[0xA5; 128]);

            let allocated = decompress_with_dparams(&chunk, &dparams).unwrap();
            assert_eq!(&allocated[..128], &data[..128]);
            assert_eq!(&allocated[128..256], &[0; 128]);
            assert_eq!(&allocated[256..384], &data[256..384]);
            assert_eq!(&allocated[384..512], &[0; 128]);
        }

        let memcpy_chunk = compress(
            &data,
            &CParams {
                clevel: 0,
                ..base_cparams.clone()
            },
        )
        .unwrap();
        let dparams = DParams {
            block_maskout: Some(maskout.clone()),
            ..Default::default()
        };
        let mut dest = vec![0xA5; data.len()];
        assert_eq!(
            decompress_into_with_dparams(&memcpy_chunk, &mut dest, &dparams).unwrap(),
            data.len()
        );
        assert_eq!(&dest[..128], &data[..128]);
        assert_eq!(&dest[128..256], &[0xA5; 128]);

        let special_chunk = compress(&vec![0u8; data.len()], &base_cparams).unwrap();
        let mut dest = vec![0xA5; data.len()];
        assert_eq!(
            decompress_into_with_dparams(&special_chunk, &mut dest, &dparams).unwrap(),
            data.len()
        );
        assert_eq!(&dest[..128], &[0; 128]);
        assert_eq!(&dest[128..256], &[0xA5; 128]);
    }

    #[test]
    fn test_delta_maskout_masked_block_zero_still_decodes_reference() {
        let data: Vec<u8> = (0..512u32)
            .flat_map(|i| i.wrapping_mul(17).to_le_bytes())
            .collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 512,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let chunk = compress(&data, &cparams).unwrap();
        let dparams = DParams {
            block_maskout: Some(vec![true, false, false, false]),
            ..Default::default()
        };
        let mut dest = vec![0xA5; data.len()];

        assert_eq!(
            decompress_into_with_dparams(&chunk, &mut dest, &dparams).unwrap(),
            data.len()
        );
        assert_eq!(&dest[..512], &[0xA5; 512]);
        assert_eq!(&dest[512..], &data[512..]);

        let allocated = decompress_with_dparams(&chunk, &dparams).unwrap();
        assert_eq!(&allocated[..512], &[0; 512]);
        assert_eq!(&allocated[512..], &data[512..]);
    }

    #[test]
    fn test_maskout_rejects_wrong_length() {
        let data: Vec<u8> = (0..512u32).map(|i| (i & 0xff) as u8).collect();
        let chunk = compress(
            &data,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                blocksize: 128,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();
        let dparams = DParams {
            block_maskout: Some(vec![false, true]),
            ..Default::default()
        };
        let mut dest = vec![0u8; data.len()];
        assert_eq!(
            decompress_into_with_dparams(&chunk, &mut dest, &dparams),
            Err("Maskout length must match the number of blocks")
        );
        assert_eq!(
            blosc2_error_code("Maskout length must match the number of blocks"),
            BLOSC2_ERROR_DATA
        );
    }

    #[test]
    fn test_vl_context_calls_honor_maskout_without_consuming_state() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..128u32).map(|i| (i & 0xff) as u8).collect();
        let regular = compress(
            &data,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                blocksize: data.len() as i32,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();
        let blocks: [&[u8]; 2] = [b"alpha-block", b"beta-block"];
        let vlchunk = vlcompress(&blocks, &CParams::default()).unwrap();
        let vl_dparams = DParams {
            block_maskout: Some(vec![true, false]),
            ..Default::default()
        };
        let mut vl_dest = vec![0xA5; b"alpha-block".len() + b"beta-block".len()];
        let vl_dest_len = vl_dest.len();
        assert_eq!(
            decompress_into_with_dparams(&vlchunk, &mut vl_dest, &vl_dparams).unwrap(),
            vl_dest_len
        );
        assert_eq!(&vl_dest[..b"alpha-block".len()], &[0xA5; 11]);
        assert_eq!(&vl_dest[b"alpha-block".len()..], b"beta-block");
        let vl_allocated = decompress_with_dparams(&vlchunk, &vl_dparams).unwrap();
        assert_eq!(&vl_allocated[..b"alpha-block".len()], &[0; 11]);
        assert_eq!(&vl_allocated[b"alpha-block".len()..], b"beta-block");

        let dctx = DContext::new(DParams::default());
        dctx.set_maskout(&[true, false]).unwrap();
        assert_eq!(
            dctx.decompress_vl_blocks(&vlchunk).unwrap(),
            vec![vec![0; b"alpha-block".len()], b"beta-block".to_vec()]
        );
        assert_eq!(dctx.dparams().block_maskout, Some(vec![true, false]));
        dctx.set_maskout(&[false]).unwrap();
        assert_eq!(dctx.decompress(&regular).unwrap(), data);
        assert!(dctx.dparams().block_maskout.is_none());

        dctx.set_maskout(&[true, false]).unwrap();
        assert_eq!(
            dctx.decompress_vl_block(&vlchunk, 0).unwrap(),
            vec![0; b"alpha-block".len()]
        );
        assert_eq!(dctx.dparams().block_maskout, Some(vec![true, false]));

        assert_eq!(
            blosc2_vldecompress_ctx(&dctx, &vlchunk, vlchunk.len() as i32).0,
            2
        );
        assert_eq!(dctx.dparams().block_maskout, Some(vec![true, false]));

        assert_eq!(
            blosc2_vldecompress_block_ctx(&dctx, &vlchunk, vlchunk.len() as i32, 0,),
            (
                b"alpha-block".len() as i32,
                Some(vec![0; b"alpha-block".len()])
            )
        );
        assert_eq!(dctx.dparams().block_maskout, Some(vec![true, false]));

        let mut block_dest = vec![0xA5; b"alpha-block".len()];
        assert_eq!(
            blosc2_vldecompress_block_ctx_into(
                &dctx,
                &vlchunk,
                vlchunk.len() as i32,
                0,
                &mut block_dest,
            ),
            b"alpha-block".len() as i32
        );
        assert_eq!(block_dest, vec![0xA5; b"alpha-block".len()]);

        let mut blocks_out = vec![b"keep-alpha".to_vec(), b"keep-beta".to_vec()];
        let mut block_sizes = vec![111, 222];
        assert_eq!(
            blosc2_vldecompress_ctx_c(
                &dctx,
                &vlchunk,
                vlchunk.len() as i32,
                &mut blocks_out,
                &mut block_sizes,
                2,
            ),
            2
        );
        assert_eq!(blocks_out[0], vec![0; b"alpha-block".len()]);
        assert_eq!(block_sizes[0], b"alpha-block".len() as i32);
        assert_eq!(blocks_out[1], b"beta-block".to_vec());
        assert_eq!(block_sizes[1], b"beta-block".len() as i32);
        assert_eq!(dctx.dparams().block_maskout, Some(vec![true, false]));
    }

    #[test]
    fn test_masked_vl_decompress_returns_full_block_sizes() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let blocks: [&[u8]; 3] = [b"a", b"masked-variable-block", b"tail"];
        let vlchunk = vlcompress(
            &blocks,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let dparams = DParams {
            block_maskout: Some(vec![false, true, false]),
            ..Default::default()
        };

        let decoded = decompress_vl_blocks_with_dparams(&vlchunk, &dparams).unwrap();
        assert_eq!(
            decoded.iter().map(Vec::len).collect::<Vec<_>>(),
            blocks.iter().map(|block| block.len()).collect::<Vec<_>>()
        );
        assert_eq!(decoded[1], vec![0; blocks[1].len()]);
        assert_eq!(
            decompress_vl_block_with_dparams(&vlchunk, 1, &dparams).unwrap(),
            vec![0; blocks[1].len()]
        );

        let dctx = DContext::new(dparams);
        let (count, ctx_blocks) = blosc2_vldecompress_ctx(&dctx, &vlchunk, vlchunk.len() as i32);
        assert_eq!(count, blocks.len() as i32);
        let ctx_blocks = ctx_blocks.unwrap();
        assert_eq!(ctx_blocks[1].len(), blocks[1].len());
        assert_eq!(ctx_blocks[1], vec![0; blocks[1].len()]);

        let mut blocks_out = vec![Vec::new(), Vec::new(), Vec::new()];
        let mut block_sizes = vec![0; 3];
        assert_eq!(
            blosc2_vldecompress_ctx_c(
                &dctx,
                &vlchunk,
                vlchunk.len() as i32,
                &mut blocks_out,
                &mut block_sizes,
                3,
            ),
            3
        );
        assert_eq!(
            block_sizes,
            blocks
                .iter()
                .map(|block| block.len() as i32)
                .collect::<Vec<_>>()
        );
        assert_eq!(blocks_out[1], vec![0; blocks[1].len()]);
    }

    #[test]
    fn test_context_creation_honors_env_overrides() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_blocksize = blosc1_get_blocksize();
        let prev_splitmode = blosc1_get_splitmode();
        let prev_nthreads = blosc2_get_nthreads();
        let prev_compcode = blosc1_get_compressor_code();
        let prev_delta = blosc2_get_delta();

        let _clevel = EnvGuard::set("BLOSC_CLEVEL", "3");
        let _shuffle = EnvGuard::set("BLOSC_SHUFFLE", "NOSHUFFLE");
        let _delta = EnvGuard::set("BLOSC_DELTA", "1");
        let _typesize = EnvGuard::set("BLOSC_TYPESIZE", "2");
        let _compressor = EnvGuard::set("BLOSC_COMPRESSOR", "zstd");
        let _blocksize = EnvGuard::set("BLOSC_BLOCKSIZE", "128");
        let _nthreads = EnvGuard::set("BLOSC_NTHREADS", "2");
        let _splitmode = EnvGuard::set("BLOSC_SPLITMODE", "NEVER");

        let cctx = CContext::new(CParams::default());
        let cparams = cctx.cparams();
        assert_eq!(cparams.clevel, 3);
        assert_eq!(cparams.typesize, 2);
        assert_eq!(cparams.compcode, BLOSC_ZSTD);
        assert_eq!(cparams.blocksize, 128);
        assert_eq!(cparams.nthreads, 2);
        assert_eq!(cparams.splitmode, BLOSC_NEVER_SPLIT);
        assert_eq!(cparams.filters[BLOSC2_MAX_FILTERS - 1], BLOSC_NOFILTER);
        assert_eq!(cparams.filters[BLOSC2_MAX_FILTERS - 2], BLOSC_DELTA);

        let dctx = DContext::new(DParams::default());
        assert_eq!(dctx.dparams().nthreads, 2);

        assert_eq!(blosc1_get_blocksize(), prev_blocksize);
        assert_eq!(blosc1_get_splitmode(), prev_splitmode);
        assert_eq!(blosc2_get_nthreads(), prev_nthreads);
        assert_eq!(blosc1_get_compressor_code(), prev_compcode);
        assert_eq!(blosc2_get_delta(), prev_delta);

        blosc1_set_blocksize(prev_blocksize);
        blosc1_set_splitmode(prev_splitmode);
        let _ = blosc2_set_nthreads(prev_nthreads);
        blosc1_set_compressor_code(prev_compcode);
        blosc2_set_delta_enabled(prev_delta);
    }

    #[test]
    fn test_context_creation_checks_env_nthreads_after_i16_cast() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _compressor = EnvGuard::remove("BLOSC_COMPRESSOR");
        let _nthreads = EnvGuard::set("BLOSC_NTHREADS", "40000");

        let cctx = blosc2_create_cctx(CParams {
            nthreads: 7,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(cctx.cparams().nthreads, 7);

        let dctx = blosc2_create_dctx(DParams {
            nthreads: 7,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(dctx.dparams().nthreads, 7);

        drop(_nthreads);
        let _nthreads = EnvGuard::set("BLOSC_NTHREADS", "65537");
        let expected = 65537_i32 as i16;

        let cctx = blosc2_create_cctx(CParams::default()).unwrap();
        assert_eq!(cctx.cparams().nthreads, expected);

        let dctx = blosc2_create_dctx(DParams::default()).unwrap();
        assert_eq!(dctx.dparams().nthreads, expected);
    }

    #[test]
    fn test_context_creation_preserves_filters_without_env_shuffle() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _shuffle = EnvGuard::remove("BLOSC_SHUFFLE");
        let _delta = EnvGuard::remove("BLOSC_DELTA");

        let cctx = CContext::new(CParams {
            typesize: 1,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        });
        assert_eq!(
            cctx.cparams().filters[BLOSC2_MAX_FILTERS - 1],
            BLOSC_SHUFFLE
        );

        let _shuffle = EnvGuard::set("BLOSC_SHUFFLE", "SHUFFLE");
        let cctx = CContext::new(CParams {
            typesize: 1,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        });
        assert_eq!(
            cctx.cparams().filters[BLOSC2_MAX_FILTERS - 1],
            BLOSC_SHUFFLE
        );

        let _shuffle = EnvGuard::set("BLOSC_SHUFFLE", "BITSHUFFLE");
        let cctx = CContext::new(CParams {
            typesize: 1,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        });
        assert_eq!(
            cctx.cparams().filters[BLOSC2_MAX_FILTERS - 1],
            BLOSC_BITSHUFFLE
        );

        let _delta = EnvGuard::set("BLOSC_DELTA", "0");
        let cctx = CContext::new(CParams {
            filters: [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
            ..Default::default()
        });
        assert_eq!(cctx.cparams().filters[BLOSC2_MAX_FILTERS - 2], BLOSC_DELTA);
    }

    #[test]
    fn test_dcontext_getitem_honors_postfilter() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..128u8).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 32,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let chunk = compress(&data, &cparams).unwrap();
        let dctx = DContext::new(DParams {
            postfilter: Some(xor_postfilter),
            typesize: 1,
            ..Default::default()
        });
        let expected: Vec<u8> = data[10..30].iter().map(|byte| byte ^ 0x5a).collect();
        assert_eq!(dctx.get_items(&chunk, 10, 20).unwrap(), expected);

        let zero = blosc2_chunk_zeros(64, 1).unwrap();
        assert_eq!(dctx.get_items(&zero, 8, 4).unwrap(), vec![0x5a; 4]);
    }

    #[test]
    fn test_blosc1_compress_honors_blosc_clevel_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        // Use somewhat compressible data so level differences are observable.
        let data: Vec<u8> = (0..8192u32).flat_map(|i| (i % 37).to_le_bytes()).collect();
        let mut a = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        // clevel=0 → roundtrip must still succeed; we test that the env var is applied
        // by verifying output differs from a default caller-level run.
        let csize_default = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut a).unwrap();

        let _g = EnvGuard::set("BLOSC_CLEVEL", "0");
        let mut b = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];
        let csize_env = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut b).unwrap();

        assert_ne!(
            csize_env, csize_default,
            "BLOSC_CLEVEL=0 should change output size compared to caller-requested clevel=5"
        );

        let mut restored = vec![0u8; data.len()];
        let dsize = blosc1_decompress(&b[..csize_env], &mut restored).unwrap();
        assert_eq!(dsize, data.len());
        assert_eq!(restored, data);

        drop(_g);
        let _g = EnvGuard::set("BLOSC_CLEVEL", "0junk");
        let csize_env = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut b).unwrap();
        let header = ChunkHeader::read(&b[..csize_env]).unwrap();
        assert!(header.memcpyed());
    }

    #[test]
    fn test_blosc1_compress_rejects_invalid_blosc_clevel_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data = b"compressible payload";
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        let _g = EnvGuard::set("BLOSC_CLEVEL", "10");
        assert!(blosc1_compress(5, BLOSC_SHUFFLE, 4, data, &mut compressed).is_err());
        assert_eq!(
            blosc1_compress_c(5, BLOSC_SHUFFLE as i32, 4, data, &mut compressed),
            BLOSC2_ERROR_CODEC_PARAM
        );
        drop(_g);

        let _g = EnvGuard::set("BLOSC_CLEVEL", "300");
        assert!(blosc1_compress(5, BLOSC_SHUFFLE, 4, data, &mut compressed).is_err());
        assert_eq!(
            blosc1_compress_c(5, BLOSC_SHUFFLE as i32, 4, data, &mut compressed),
            BLOSC2_ERROR_CODEC_PARAM
        );
        drop(_g);

        let _g = EnvGuard::set("BLOSC_CLEVEL", "junk");
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, data, &mut compressed).unwrap();
        let header = ChunkHeader::read(&compressed[..csize]).unwrap();
        assert!(header.memcpyed());
    }

    #[test]
    fn test_c_compress_negative_clevel_can_be_overridden_by_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data = b"abcdabcdabcdabcd";
        let mut compressed = vec![0u8; 128];

        let _g = EnvGuard::set("BLOSC_CLEVEL", "5");
        assert!(blosc1_compress_c(-1, BLOSC_SHUFFLE as i32, 1, data, &mut compressed,) > 0);
        assert!(
            blosc2_compress(
                -1,
                BLOSC_SHUFFLE as i32,
                1,
                data,
                data.len() as i32,
                &mut compressed,
                128,
            ) > 0
        );
    }

    #[test]
    fn test_blosc1_compress_honors_blosc_shuffle_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..1024u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        let _g = EnvGuard::set("BLOSC_SHUFFLE", "BITSHUFFLE");
        // Caller asks for BLOSC_SHUFFLE; env should override to BITSHUFFLE.
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();

        let (_, _, filters) = chunk_metainfo(&compressed[..csize]).unwrap();
        // Last filter slot is the primary filter in blosc1 wrappers.
        assert_eq!(
            filters[BLOSC2_MAX_FILTERS - 1],
            BLOSC_BITSHUFFLE,
            "BLOSC_SHUFFLE=BITSHUFFLE env should override caller-specified SHUFFLE"
        );
    }

    #[test]
    fn test_blosc1_small_dest_returns_zero_before_special_zero() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_nt = blosc2_get_nthreads();
        let data = vec![0u8; 4096];
        let mut too_small = vec![0u8; BLOSC2_MAX_OVERHEAD - 1];

        assert!(blosc1_compress(5, BLOSC_SHUFFLE, 1, &data, &mut too_small).is_err());
        let _nthreads = EnvGuard::set("BLOSC_NTHREADS", "4");
        blosc2_set_nthreads(1);
        assert_eq!(
            blosc1_compress_c(5, BLOSC_SHUFFLE as i32, 1, &data, &mut too_small),
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );
        assert_eq!(blosc2_get_nthreads(), 4);
        drop(_nthreads);

        let data: Vec<u8> = (0..512u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD - 1];

        assert_eq!(
            blosc1_compress(0, BLOSC_NOFILTER, 1, &data, &mut compressed).unwrap(),
            0
        );
        assert_eq!(
            blosc1_compress_c(0, BLOSC_NOFILTER as i32, 1, &data, &mut compressed),
            0
        );

        let _ = blosc2_set_nthreads(prev_nt);
    }

    #[test]
    fn test_blosc1_c_adapter_accepts_c_int_arguments() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..1024u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        assert_eq!(
            blosc1_compress_c(-1, BLOSC_SHUFFLE as i32, 4, &data, &mut compressed),
            BLOSC2_ERROR_CODEC_PARAM
        );
        assert_eq!(
            blosc1_compress_c(256, BLOSC_SHUFFLE as i32, 4, &data, &mut compressed),
            BLOSC2_ERROR_CODEC_PARAM
        );
        let csize = blosc1_compress_c(5, 300, 4, &data, &mut compressed);
        assert!(csize > 0);
        let (_, _, filters) = chunk_metainfo(&compressed[..csize as usize]).unwrap();
        assert_eq!(filters[BLOSC2_MAX_FILTERS - 1], BLOSC_NOFILTER);
    }

    #[test]
    fn test_blosc1_shuffle_typesize_one_is_nofilter() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..=255u8).cycle().take(4096).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 1, &data, &mut compressed).unwrap();
        let (_, _, filters) = chunk_metainfo(&compressed[..csize]).unwrap();
        assert_eq!(filters[BLOSC2_MAX_FILTERS - 1], BLOSC_NOFILTER);
        assert_eq!(decompress(&compressed[..csize]).unwrap(), data);

        let csize = blosc1_compress(5, BLOSC_BITSHUFFLE, 1, &data, &mut compressed).unwrap();
        let (_, _, filters) = chunk_metainfo(&compressed[..csize]).unwrap();
        assert_eq!(filters[BLOSC2_MAX_FILTERS - 1], BLOSC_BITSHUFFLE);
        assert_eq!(decompress(&compressed[..csize]).unwrap(), data);
    }

    #[test]
    fn test_blosc1_unknown_doshuffle_falls_back_to_nofilter() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _shuffle = EnvGuard::remove("BLOSC_SHUFFLE");
        let data: Vec<u8> = (0..1024u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        let csize = blosc1_compress(5, 99, 4, &data, &mut compressed).unwrap();
        let (_, _, filters) = chunk_metainfo(&compressed[..csize]).unwrap();
        assert_eq!(filters[BLOSC2_MAX_FILTERS - 1], BLOSC_NOFILTER);
        assert_eq!(decompress(&compressed[..csize]).unwrap(), data);
    }

    #[test]
    fn test_blosc1_set_compressor_changes_codec() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        // Ensure env override isn't also in play.
        let _unset = EnvGuard {
            key: "BLOSC_COMPRESSOR",
            prev: std::env::var_os("BLOSC_COMPRESSOR"),
        };
        unsafe { std::env::remove_var("BLOSC_COMPRESSOR") };

        let data: Vec<u8> = (0..1024u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        let prev = blosc1_get_compressor_code();
        let selected = blosc1_set_compressor("zstd").expect("zstd is a recognized codec name");
        assert_eq!(selected, BLOSC_ZSTD);
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();
        let (_, compcode, _) = chunk_metainfo(&compressed[..csize]).unwrap();
        assert_eq!(compcode, BLOSC_ZSTD);

        // Restore.
        blosc1_set_compressor_code(prev);
    }

    #[test]
    fn test_blosc1_set_compressor_rejects_named_user_codecs() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev = blosc1_get_compressor_code();
        let user_codec_id = 205;
        codecs::register_named_codec(
            user_codec_id,
            "blosc1-rejected-user-codec",
            sequence_codec_compress,
            sequence_codec_decompress,
        )
        .unwrap();

        assert_eq!(
            blosc2_compname_to_compcode("blosc1-rejected-user-codec"),
            Some(user_codec_id)
        );
        assert_eq!(
            blosc1_set_compressor("blosc1-rejected-user-codec"),
            Err("Unsupported Blosc1 compressor code")
        );
        assert_eq!(
            blosc1_set_compressor_c("blosc1-rejected-user-codec"),
            BLOSC2_ERROR_CODEC_SUPPORT
        );
        assert_eq!(blosc1_set_compressor_c("missing-codec"), -1);
        assert_eq!(blosc1_get_compressor_code(), 255);
        assert_eq!(blosc1_get_compressor(), None);
        assert_eq!(blosc_get_compressor(), None);
        assert_eq!(blosc1_get_compressor_or_unknown(), "unknown");
        blosc1_set_compressor_code(user_codec_id);
        assert_eq!(blosc1_get_compressor(), Some("blosc1-rejected-user-codec"));
        assert_eq!(blosc_get_compressor(), Some("blosc1-rejected-user-codec"));
        assert_eq!(
            blosc1_get_compressor_or_unknown(),
            "blosc1-rejected-user-codec"
        );
        blosc1_set_compressor_code(prev);
    }

    #[test]
    fn test_blosc1_get_compressor_returns_name() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev = blosc1_get_compressor_code();
        let selected = blosc1_set_compressor("lz4").unwrap();
        assert_eq!(selected, BLOSC_LZ4);
        assert_eq!(blosc1_get_compressor(), Some("lz4"));
        assert_eq!(blosc1_get_compressor_or_unknown(), "lz4");
        blosc1_set_compressor_code(prev);
    }

    #[test]
    fn test_blosc1_compress_honors_blosc_delta_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_delta = blosc2_get_delta();
        let data: Vec<u8> = (0..2048u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        // Ensure the global starts off.
        blosc2_set_delta(0);

        let _g = EnvGuard::set("BLOSC_DELTA", "1");
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();

        // Env var should have flipped the global on, and the chunk header
        // should reflect a BLOSC_DELTA filter at slot 4.
        assert!(blosc2_get_delta(), "BLOSC_DELTA=1 must set the global");
        blosc2_set_delta(2);
        assert!(blosc2_get_delta());
        blosc2_set_delta(-1);
        assert!(blosc2_get_delta());
        blosc2_set_delta(0);
        assert!(!blosc2_get_delta());
        blosc2_set_delta(1);
        let (_, _, filters) = chunk_metainfo(&compressed[..csize]).unwrap();
        assert_eq!(
            filters[BLOSC2_MAX_FILTERS - 2],
            BLOSC_DELTA,
            "delta filter must land in slot 4 of the chunk filters array"
        );

        // Roundtrip must still work.
        let mut restored = vec![0u8; data.len()];
        let dsize = blosc1_decompress(&compressed[..csize], &mut restored).unwrap();
        assert_eq!(dsize, data.len());
        assert_eq!(restored, data);

        // Restore.
        blosc2_set_delta_enabled(prev_delta);
    }

    #[test]
    fn test_blosc1_compress_honors_blosc_blocksize_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_bs = blosc1_get_blocksize();
        blosc1_set_blocksize(0); // start from automatic

        let data: Vec<u8> = (0..16384u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        let _nolock = EnvGuard::remove("BLOSC_NOLOCK");
        let _g = EnvGuard::set("BLOSC_BLOCKSIZE", "4096");
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();

        let (_, _, blocksize) = chunk_sizes(&compressed[..csize]).unwrap();
        assert_eq!(
            blocksize, 4096,
            "BLOSC_BLOCKSIZE=4096 must be reflected in the chunk header"
        );

        let _nolock_set = EnvGuard::set("BLOSC_NOLOCK", "1");
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();
        let header = ChunkHeader::read(&compressed[..csize]).unwrap();
        let (_, _, blocksize) = chunk_sizes(&compressed[..csize]).unwrap();
        assert!(header.is_extended());
        assert_ne!(
            blocksize, 4096,
            "BLOSC_NOLOCK takes C's context path and ignores g_force_blocksize"
        );
        drop(_nolock_set);
        drop(_g);

        let _g = EnvGuard::set("BLOSC_BLOCKSIZE", "1000000000");
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();
        let (_, _, blocksize) = chunk_sizes(&compressed[..csize]).unwrap();
        assert_eq!(
            blocksize,
            data.len(),
            "oversized positive BLOSC_BLOCKSIZE is tuned down to nbytes"
        );

        blosc1_set_blocksize(prev_bs);
    }

    #[test]
    fn test_blosc1_nolock_casts_typesize_like_c() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _nolock = EnvGuard::set("BLOSC_NOLOCK", "1");
        let _typesize = EnvGuard::set("BLOSC_TYPESIZE", "300");
        let _compat = EnvGuard::remove("BLOSC_BLOSC1_COMPAT");

        let data = vec![7u8; 44 * 4];
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 1, &data, &mut compressed).unwrap();
        let header = ChunkHeader::read(&compressed[..csize]).unwrap();
        assert!(header.is_extended());
        assert_eq!(header.typesize, 1);
        assert_eq!(decompress(&compressed[..csize]).unwrap(), data);
    }

    #[test]
    fn test_blosc1_nolock_rechecks_env_clevel_like_cctx() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _nolock = EnvGuard::set("BLOSC_NOLOCK", "1");
        let _clevel = EnvGuard::set("BLOSC_CLEVEL", "256");
        let _compat = EnvGuard::remove("BLOSC_BLOSC1_COMPAT");

        let data = b"compressible payload";
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];
        assert!(blosc1_compress(5, BLOSC_SHUFFLE, 1, data, &mut compressed).is_err());
        assert_eq!(
            blosc1_compress_c(5, BLOSC_SHUFFLE as i32, 1, data, &mut compressed),
            BLOSC2_ERROR_CODEC_PARAM
        );
    }

    #[test]
    fn test_bounded_compress_ctx_uses_memcpy_last_chance_like_c() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..96u32)
            .map(|i| ((i.wrapping_mul(1_103_515_245).wrapping_add(12_345)) >> 16) as u8)
            .collect();
        let cctx = blosc2_create_cctx(CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 1,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        })
        .unwrap();
        let mut compressed = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH + data.len()];

        let csize = blosc2_compress_ctx(
            &cctx,
            &data,
            data.len() as i32,
            &mut compressed,
            (BLOSC_EXTENDED_HEADER_LENGTH + data.len()) as i32,
        );

        assert_eq!(csize, (BLOSC_EXTENDED_HEADER_LENGTH + data.len()) as i32);
        let header = ChunkHeader::read(&compressed[..csize as usize]).unwrap();
        assert!(header.memcpyed());
        assert_eq!(decompress(&compressed[..csize as usize]).unwrap(), data);
    }

    #[test]
    fn test_block_encoder_reports_destination_too_small_like_c_blosc_c() {
        let data: Vec<u8> = (0..128u32)
            .map(|i| ((i.wrapping_mul(1_103_515_245).wrapping_add(12_345)) >> 16) as u8)
            .collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: data.len() as i32,
            filters: [0; BLOSC2_MAX_FILTERS],
            nthreads: 1,
            ..Default::default()
        };
        let mut buf1 = Vec::new();
        let mut buf2 = Vec::new();
        let mut compress_buf = vec![0; data.len() + 4];
        let mut prefilter_buf = Vec::new();

        assert_eq!(
            compress_block_with_scratch(
                &data,
                &data,
                None,
                0,
                data.len(),
                false,
                &cparams,
                true,
                1,
                None,
                &mut buf1,
                &mut buf2,
                &mut prefilter_buf,
                &mut compress_buf,
                0,
                Some(4),
                ChunkFormat::Blosc2,
            ),
            Err("Destination too small")
        );
    }

    #[test]
    fn test_bounded_memcpy_last_chance_runs_prefilter_like_c() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..96u32)
            .map(|i| ((i.wrapping_mul(1_103_515_245).wrapping_add(12_345)) >> 16) as u8)
            .collect();
        let cctx = blosc2_create_cctx(CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 64,
            filters: [0; BLOSC2_MAX_FILTERS],
            prefilter: Some(xor_prefilter),
            ..Default::default()
        })
        .unwrap();
        let mut compressed = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH + data.len()];

        let csize = blosc2_compress_ctx(
            &cctx,
            &data,
            data.len() as i32,
            &mut compressed,
            (BLOSC_EXTENDED_HEADER_LENGTH + data.len()) as i32,
        );

        assert_eq!(csize, (BLOSC_EXTENDED_HEADER_LENGTH + data.len()) as i32);
        let chunk = &compressed[..csize as usize];
        let header = ChunkHeader::read(chunk).unwrap();
        assert!(header.memcpyed());
        let expected: Vec<u8> = data.iter().map(|byte| byte ^ 0x5a).collect();
        assert_eq!(decompress(chunk).unwrap(), expected);
    }

    #[test]
    fn test_bounded_header_table_memcpy_fallback_flags_like_c() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let data: Vec<u8> = (0..96u32)
            .map(|i| ((i.wrapping_mul(1_103_515_245).wrapping_add(12_345)) >> 16) as u8)
            .collect();
        let cctx = blosc2_create_cctx(CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 1,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        })
        .unwrap();
        let mut compressed = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH + data.len()];

        let csize = blosc2_compress_ctx(
            &cctx,
            &data,
            data.len() as i32,
            &mut compressed,
            (BLOSC_EXTENDED_HEADER_LENGTH + data.len()) as i32,
        );

        assert_eq!(csize, (BLOSC_EXTENDED_HEADER_LENGTH + data.len()) as i32);
        assert_eq!(
            compressed[BLOSC2_CHUNK_FLAGS] & (BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE),
            BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE
        );
        assert_eq!(decompress(&compressed[..csize as usize]).unwrap(), data);
    }

    #[test]
    fn test_blosc1_compress_honors_blosc_splitmode_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_sm = blosc1_get_splitmode();
        // Sanity: `NEVER` is observable via the `BLOSC_DONT_SPLIT` flag in the header.
        // Use a codec/typesize combination that *would* otherwise split.
        let data: Vec<u8> = (0..16384u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        let _g = EnvGuard::set("BLOSC_SPLITMODE", "NEVER");
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();

        let header = ChunkHeader::read(&compressed[..csize]).unwrap();
        assert!(
            header.dont_split(),
            "BLOSC_SPLITMODE=NEVER must set the DONT_SPLIT flag"
        );

        blosc1_set_splitmode(prev_sm);
    }

    #[test]
    fn test_blosc1_compress_honors_blosc_nthreads_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_nt = blosc2_get_nthreads();
        blosc2_set_nthreads(1);

        let data: Vec<u8> = (0..32768u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut compressed = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD + 1024];

        let _g = EnvGuard::set("BLOSC_NTHREADS", "4");
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();

        // Observable effect: the env var mutated the global.
        assert_eq!(
            blosc2_get_nthreads(),
            4,
            "BLOSC_NTHREADS=4 must set the global"
        );

        // And the data still roundtrips regardless of thread count.
        let mut restored = vec![0u8; data.len()];
        let dsize = blosc1_decompress(&compressed[..csize], &mut restored).unwrap();
        assert_eq!(dsize, data.len());
        assert_eq!(restored, data);

        drop(_g);
        let _g = EnvGuard::set("BLOSC_NTHREADS", "65537");
        blosc2_set_nthreads(4);
        let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();
        assert_eq!(
            blosc2_get_nthreads(),
            1,
            "C parses BLOSC_NTHREADS as long, then casts to int16_t"
        );
        drop(_g);
        let dsize = blosc1_decompress(&compressed[..csize], &mut restored).unwrap();
        assert_eq!(dsize, data.len());
        assert_eq!(restored, data);

        blosc2_set_nthreads(prev_nt);
    }

    #[test]
    fn test_blosc2_compress_applies_env_before_destsize_validation() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_nt = blosc2_get_nthreads();
        let _g = EnvGuard::set("BLOSC_NTHREADS", "4");
        blosc2_set_nthreads(1);

        let data = [0u8; 32];
        let mut dest = [0u8; BLOSC2_MAX_OVERHEAD];
        assert_eq!(
            blosc2_compress(5, BLOSC_SHUFFLE as i32, 1, &data, 32, &mut dest, 1),
            BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED
        );
        assert_eq!(
            blosc2_get_nthreads(),
            4,
            "C processes BLOSC_NTHREADS before rejecting a too-small destsize"
        );

        let _ = blosc2_set_nthreads(prev_nt);
    }

    #[test]
    fn test_blosc1_decompress_honors_blosc_nthreads_env() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_nt = blosc2_get_nthreads();
        let data: Vec<u8> = (0..8192u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let compressed = compress(&data, &cparams).unwrap();
        let _g = EnvGuard::set("BLOSC_NTHREADS", "4");
        let mut restored = vec![0u8; data.len()];
        let dsize = blosc1_decompress(&compressed, &mut restored).unwrap();
        assert_eq!(dsize, data.len());
        assert_eq!(restored, data);
        assert_eq!(blosc2_get_nthreads(), 4);
        let _ = blosc2_set_nthreads(prev_nt);
    }

    #[test]
    fn test_blosc2_decompress_c_invalid_env_nthreads_is_invalid_param() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_nt = blosc2_get_nthreads();
        let data: Vec<u8> = (0..256u32).flat_map(|i| i.to_le_bytes()).collect();
        let chunk = compress(
            &data,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 4,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            },
        )
        .unwrap();
        let _g = EnvGuard::set("BLOSC_NTHREADS", "0");
        let mut restored = vec![0u8; data.len()];

        assert_eq!(
            blosc2_decompress(&chunk, chunk.len() as i32, &mut restored, data.len() as i32,),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_decompress(
                &chunk[..BLOSC_MIN_HEADER_LENGTH - 1],
                (BLOSC_MIN_HEADER_LENGTH - 1) as i32,
                &mut restored,
                data.len() as i32,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_decompress(
                &chunk[..BLOSC_MIN_HEADER_LENGTH - 1],
                BLOSC_MIN_HEADER_LENGTH as i32,
                &mut restored,
                data.len() as i32,
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );

        let _ = blosc2_set_nthreads(prev_nt);
    }

    #[test]
    fn test_prefilter_postfilter_roundtrip() {
        let data: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            prefilter: Some(xor_prefilter),
            ..Default::default()
        };
        let compressed = compress(&data, &cparams).unwrap();
        let dparams = DParams {
            nthreads: 1,
            postfilter: Some(xor_postfilter),
            typesize: 4,
            ..Default::default()
        };
        let decompressed = decompress_with_dparams(&compressed, &dparams).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_prefilter_delta_roundtrips_with_inverse_postfilter() {
        let data: Vec<u8> = (0..2048u32)
            .flat_map(|i| i.wrapping_mul(17).to_le_bytes())
            .collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 256,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
            prefilter: Some(xor_prefilter),
            ..Default::default()
        };
        let compressed = compress(&data, &cparams).unwrap();
        let dparams = DParams {
            nthreads: 1,
            postfilter: Some(xor_postfilter),
            typesize: 4,
            ..Default::default()
        };

        assert_eq!(
            decompress_with_dparams(&compressed, &dparams).unwrap(),
            data
        );
    }

    fn add_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        for (dst, src) in params.output.iter_mut().zip(params.input) {
            *dst = src.wrapping_add(0x11);
        }
        0
    }

    fn triple_postfilter(params: &mut PostfilterParams<'_>) -> i32 {
        for (dst, src) in params.output.iter_mut().zip(params.input) {
            *dst = src.wrapping_mul(3);
        }
        0
    }

    // Blocks after the first one are decoded against block 0 as the filters see it:
    // after the prefilter and before the postfilter.
    #[test]
    fn test_delta_reference_with_prefilter_and_with_postfilter() {
        let data: Vec<u8> = (0..16384u32)
            .flat_map(|i| (i / 100 * 0x0102_0305).to_le_bytes())
            .collect();
        let added: Vec<u8> = data.iter().map(|byte| byte.wrapping_add(0x11)).collect();
        let blocksize = 4096;
        for filters in [
            [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
            [0, 0, 0, 0, BLOSC_SHUFFLE, BLOSC_DELTA],
            [0, 0, 0, 0, BLOSC_DELTA, 0],
        ] {
            for use_dict in [false, true] {
                for (prefilter, stored) in [(None, &data), (Some(add_prefilter as _), &added)] {
                    let mut cparams = CParams {
                        compcode: BLOSC_ZSTD,
                        typesize: 4,
                        blocksize: blocksize as i32,
                        filters,
                        use_dict,
                        prefilter,
                        ..Default::default()
                    };
                    let chunk = compress(&data, &cparams).unwrap();
                    let header = ChunkHeader::read(&chunk).unwrap();
                    assert!(!header.memcpyed(), "{filters:?}");
                    assert_eq!(header.use_dict(), use_dict);
                    assert!(decompress(&chunk).unwrap() == *stored);
                    cparams.nthreads = 4;
                    assert!(compress(&data, &cparams).unwrap() == chunk);

                    let tripled: Vec<u8> = stored.iter().map(|b| b.wrapping_mul(3)).collect();
                    let mut dparams = DParams {
                        nthreads: 4,
                        postfilter: Some(triple_postfilter),
                        ..Default::default()
                    };
                    assert!(decompress_with_dparams(&chunk, &dparams).unwrap() == tripled);
                    // Items 1000..3000 span blocks 0 to 2, items 9000..9100 are in block 8.
                    for (start, nitems) in [(1000, 2000), (9000, 100)] {
                        let items = get_items_with_dparams(&chunk, start, nitems, &dparams);
                        assert!(items.unwrap() == tripled[start * 4..(start + nitems) * 4]);
                    }
                    for masked in [[0, 5], [1, 15]] {
                        let maskout: Vec<bool> = (0..16).map(|i| masked.contains(&i)).collect();
                        dparams.block_maskout = Some(maskout.clone());
                        let mut dest = vec![0xEE; data.len()];
                        decompress_into_with_dparams(&chunk, &mut dest, &dparams).unwrap();
                        for (idx, block) in dest.chunks(blocksize).enumerate() {
                            if maskout[idx] {
                                assert!(block.iter().all(|&byte| byte == 0xEE));
                            } else {
                                assert!(block == &tripled[idx * blocksize..][..blocksize]);
                            }
                        }
                    }
                }
            }
        }
    }

    static COUNTING_PREFILTER_CALLS: AtomicU8 = AtomicU8::new(0);

    fn counting_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        let call = COUNTING_PREFILTER_CALLS.fetch_add(1, AtomicOrdering::SeqCst);
        for (dst, src) in params.output.iter_mut().zip(params.input) {
            *dst = src.wrapping_add(call);
        }
        0
    }

    // The delta reference and the stored block 0 come from the same call.
    #[test]
    fn test_prefilter_runs_once_per_block_with_delta() {
        let data: Vec<u8> = (0..16384u32)
            .flat_map(|i| (i / 100 * 0x0102_0305).to_le_bytes())
            .collect();
        for (nthreads, use_dict) in [(1, false), (4, false), (1, true)] {
            COUNTING_PREFILTER_CALLS.store(0, AtomicOrdering::SeqCst);
            let cparams = CParams {
                compcode: BLOSC_ZSTD,
                typesize: 4,
                blocksize: 4096,
                filters: [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
                use_dict,
                nthreads,
                prefilter: Some(counting_prefilter),
                ..Default::default()
            };
            let chunk = compress(&data, &cparams).unwrap();
            let header = ChunkHeader::read(&chunk).unwrap();
            assert!(!header.memcpyed());
            assert_eq!(header.use_dict(), use_dict);
            assert_eq!(COUNTING_PREFILTER_CALLS.load(AtomicOrdering::SeqCst), 16);
            let decoded = decompress(&chunk).unwrap();
            for (block, original) in decoded.chunks(4096).zip(data.chunks(4096)) {
                let call = block[0].wrapping_sub(original[0]);
                assert!(block
                    .iter()
                    .zip(original)
                    .all(|(a, b)| a.wrapping_sub(*b) == call));
            }
        }
    }

    // Without a limit, such chunks used to take 8 bytes per byte of data, and many times
    // that in memory while compressing.
    #[test]
    fn test_many_tiny_blocks_do_not_inflate_chunk() {
        let mut data = vec![0u8; 1 << 20];
        data[5] = 1;
        for blocksize in [1, 8] {
            for nthreads in [1, 4] {
                for use_dict in [false, true] {
                    let cparams = CParams {
                        compcode: BLOSC_LZ4,
                        typesize: 1,
                        blocksize,
                        filters: [0; BLOSC2_MAX_FILTERS],
                        nthreads,
                        use_dict,
                        ..Default::default()
                    };
                    let chunk = compress(&data, &cparams).unwrap();
                    assert_eq!(chunk.len(), BLOSC_EXTENDED_HEADER_LENGTH + data.len());
                    assert!(ChunkHeader::read(&chunk).unwrap().memcpyed());
                    assert_eq!(decompress(&chunk).unwrap(), data);
                }
            }
        }
    }

    // Each block sees the prefilter once, and once more if the chunk is stored uncompressed
    // after compressing some blocks (all of them are then prefiltered again).
    #[test]
    fn test_prefilter_with_many_tiny_blocks() {
        fn inverting_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
            for (dst, src) in params.output.iter_mut().zip(params.input) {
                *dst = !src;
            }
            let calls = unsafe { &*(params.user_data as *const AtomicUsize) };
            calls.fetch_add(1, Ordering::SeqCst);
            0
        }
        let runs: Vec<u8> = (0..200_000u32).map(|i| (i / 3000) as u8).collect();
        let noise: Vec<u8> = (0..200_000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        for (data, blocksize, memcpyed) in
            [(&runs, 1, true), (&runs, 32, false), (&noise, 32, true)]
        {
            for filters in [[0; BLOSC2_MAX_FILTERS], [0, 0, 0, 0, BLOSC_DELTA, 0]] {
                let calls = AtomicUsize::new(0);
                let cparams = CParams {
                    compcode: BLOSC_LZ4,
                    typesize: 1,
                    blocksize,
                    filters,
                    nthreads: 4,
                    prefilter: Some(inverting_prefilter),
                    prefilter_user_data: &calls as *const AtomicUsize as usize,
                    ..Default::default()
                };
                let chunk = compress(data, &cparams).unwrap();
                let expected: Vec<u8> = data.iter().map(|byte| !byte).collect();
                assert_eq!(decompress(&chunk).unwrap(), expected);
                assert_eq!(ChunkHeader::read(&chunk).unwrap().memcpyed(), memcpyed);
                let nblocks = data.len().div_ceil(blocksize as usize);
                let calls = calls.load(Ordering::SeqCst);
                if blocksize == 1 || !memcpyed {
                    assert_eq!(calls, nblocks);
                } else {
                    assert!((nblocks + 1..=2 * nblocks).contains(&calls), "{calls}");
                }
            }
        }
    }

    #[test]
    fn test_replace_aligned_blocks_with_many_tiny_blocks() {
        let mut data: Vec<u8> = (0..200_000u32).map(|i| (i / 3000) as u8).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            typesize: 1,
            blocksize: 32,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let chunk = compress(&data, &cparams).unwrap();
        assert!(!ChunkHeader::read(&chunk).unwrap().memcpyed());

        let replacement = [9u8; 100];
        let updated = replace_aligned_blocks(&chunk, 70_001, &replacement, &cparams)
            .unwrap()
            .unwrap();
        data[70_001..70_101].copy_from_slice(&replacement);
        assert_eq!(updated, compress(&data, &cparams).unwrap());

        // Noise makes the chunk larger than its data, so it has to be rewritten.
        let noise: Vec<u8> = (0..200_000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        assert!(replace_aligned_blocks(&chunk, 0, &noise, &cparams)
            .unwrap()
            .is_none());
    }

    fn third_block_failing_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        params.output.copy_from_slice(params.input);
        i32::from(params.nblock == 2)
    }

    // With a dictionary only the discarded blocks become zeros, not the whole chunk.
    #[test]
    fn test_discarded_prefilter_block_with_delta_and_dictionary() {
        let mut data: Vec<u8> = (1..=16384u32)
            .flat_map(|i| (i / 100 + 1).to_le_bytes())
            .collect();
        let cparams = CParams {
            compcode: BLOSC_ZSTD,
            typesize: 4,
            blocksize: 4096,
            filters: [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
            use_dict: true,
            prefilter: Some(third_block_failing_prefilter),
            prefilter_output_is_disposable: true,
            ..Default::default()
        };
        let chunk = compress(&data, &cparams).unwrap();
        assert!(ChunkHeader::read(&chunk).unwrap().use_dict());
        data[2 * 4096..3 * 4096].fill(0);
        assert!(decompress(&chunk).unwrap() == data);
    }

    #[test]
    fn test_blocksize_above_the_format_limit_is_rejected() {
        let limit = BLOSC2_MAXBLOCKSIZE as i32;
        let cparams = |blocksize, typesize| CParams {
            blocksize,
            typesize,
            ..Default::default()
        };
        let error = Err("Blocksize too large");
        assert_eq!(checked_blocksize(&cparams(limit, 1), i32::MAX), Ok(limit));
        assert_eq!(checked_blocksize(&cparams(limit + 1, 1), i32::MAX), error);
        assert_eq!(checked_blocksize(&cparams(i32::MAX, 8), 600_000_000), error);
        // What counts is the resulting blocksize.
        assert_eq!(checked_blocksize(&cparams(i32::MAX, 1), 1000), Ok(1000));
        assert_eq!(
            checked_blocksize(&cparams(limit + 1, 7), i32::MAX),
            Ok(limit / 7 * 7)
        );
        for typesize in [1, 4, 16, 255] {
            for clevel in 0..=9 {
                for compcode in [BLOSC_BLOSCLZ, BLOSC_LZ4HC, BLOSC_ZSTD] {
                    let auto = CParams {
                        compcode,
                        clevel,
                        ..cparams(0, typesize)
                    };
                    assert!(checked_blocksize(&auto, BLOSC2_MAX_BUFFERSIZE).is_ok());
                }
            }
        }

        // Rejected before the (never touched) input is read.
        let data = vec![0u8; limit as usize + 1];
        let cparams = cparams(limit + 1, 1);
        assert_eq!(compress(&data, &cparams), Err("Blocksize too large"));
        let zeros = special_chunk_with_cparams_no_env;
        assert_eq!(
            zeros(BLOSC2_SPECIAL_ZERO, data.len(), &cparams, None),
            Err("Blocksize too large")
        );
        assert_eq!(
            blosc2_error_code("Blocksize too large"),
            BLOSC2_ERROR_INVALID_PARAM
        );
    }

    #[test]
    fn test_nan_chunk_with_blocks_smaller_than_an_item() {
        for (typesize, blocksize) in [(4, 2), (8, 4), (8, 3)] {
            let cparams = CParams {
                typesize,
                blocksize,
                ..Default::default()
            };
            let chunk =
                special_chunk_with_cparams_no_env(BLOSC2_SPECIAL_NAN, 80, &cparams, None).unwrap();
            assert_eq!(ChunkHeader::read(&chunk).unwrap().blocksize, blocksize);
            let expected = if typesize == 4 {
                f32::NAN.to_le_bytes().repeat(20)
            } else {
                f64::NAN.to_le_bytes().repeat(10)
            };
            assert_eq!(decompress(&chunk).unwrap(), expected);
            let item = typesize as usize;
            assert_eq!(getitem(&chunk, 3, 2).unwrap(), expected[..2 * item]);
        }
    }

    fn last_block_failing_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        params.output.copy_from_slice(params.input);
        i32::from(params.nblock as usize == params.user_data)
    }

    #[test]
    fn test_memcpy_fallback_reports_prefilter_error() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        // The output is full before the last block, so only the fallback gets there.
        let data = noisy_bytes(1 << 16);
        let cctx = CContext::new(CParams {
            compcode: BLOSC_LZ4,
            typesize: 1,
            blocksize: 256,
            filters: [0; BLOSC2_MAX_FILTERS],
            prefilter: Some(last_block_failing_prefilter),
            prefilter_user_data: data.len() / 256 - 1,
            ..Default::default()
        });
        let mut dest = vec![0u8; data.len() + BLOSC2_MAX_OVERHEAD];
        assert_eq!(
            cctx.compress_into(&data, &mut dest),
            Err("Execution of prefilter function failed")
        );
    }

    #[test]
    fn test_delta_reference_stays_raw_with_filters_before_delta() {
        let data: Vec<u8> = (0..2048u32)
            .flat_map(|i| i.wrapping_mul(31).rotate_left(7).to_le_bytes())
            .collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 256,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, BLOSC_SHUFFLE, BLOSC_DELTA],
            ..Default::default()
        };
        let compressed = compress(&data, &cparams).unwrap();

        assert_eq!(decompress(&compressed).unwrap(), data);
    }

    #[test]
    fn test_delta_pipeline_preserves_partial_typesize_tail() {
        let data: Vec<u8> = (0..4097usize)
            .map(|i| (i.wrapping_mul(31).wrapping_add(17)) as u8)
            .collect();
        let cparams = CParams {
            compcode: BLOSC_BLOSCLZ,
            clevel: 1,
            typesize: 4,
            blocksize: 0,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, BLOSC_NOFILTER, BLOSC_DELTA, BLOSC_SHUFFLE],
            nthreads: 1,
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();

        assert_eq!(decompress(&compressed).unwrap(), data);
    }

    #[test]
    fn test_all_zero_partial_typesize_chunk_uses_special_zero() {
        let data = vec![0u8; 4097];
        let cparams = CParams {
            compcode: BLOSC_BLOSCLZ,
            clevel: 1,
            typesize: 4,
            blocksize: 0,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, BLOSC_NOFILTER, BLOSC_DELTA, BLOSC_SHUFFLE],
            nthreads: 1,
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();

        assert_eq!(header.special_type(), BLOSC2_SPECIAL_ZERO);
        assert_eq!(decompress(&compressed).unwrap(), data);
    }

    #[test]
    fn test_vl_context_filter_sees_the_same_block_when_decoding() {
        fn key(ctx: &filters::FilterCallbackContext<'_>) -> u8 {
            (ctx.chunk.nblock as u8)
                .wrapping_mul(7)
                .wrapping_add(ctx.chunk.blocksize as u8)
        }
        fn forward(
            ctx: &mut filters::FilterCallbackContext<'_>,
            src: &[u8],
            out: &mut [u8],
        ) -> i32 {
            let key = key(ctx);
            out.iter_mut().zip(src).for_each(|(o, i)| *o = i ^ key);
            0
        }
        filters::register_context_filter(239, forward, forward).unwrap();
        let blocks: Vec<Vec<u8>> = (0..40usize)
            .map(|len| (0..1000 + len).map(|i| (i * i / 7 % 23) as u8).collect())
            .collect();
        let refs: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
        for (use_dict, nthreads) in [(false, 1), (false, 4), (true, 1)] {
            let cparams = CParams {
                compcode: BLOSC_ZSTD,
                typesize: 1,
                filters: [0, 0, 0, 0, 0, 239],
                use_dict,
                nthreads,
                ..Default::default()
            };
            let chunk = compress_vl_blocks(&refs, &cparams).unwrap();
            assert_eq!(decompress_vl_blocks(&chunk).unwrap(), blocks);
            assert_eq!(decompress_vl_block(&chunk, 17).unwrap(), blocks[17]);
        }
    }

    #[test]
    fn test_items_above_255_bytes_are_blocked_like_single_bytes() {
        let data: Vec<u8> = (0..600_000u32).map(|i| (i % 300 / 3) as u8).collect();
        for (blocksize, expected) in [(0, 65_536), (1000, 1000), (900, 900)] {
            let cparams = CParams {
                compcode: BLOSC_LZ4,
                typesize: 300,
                blocksize,
                ..Default::default()
            };
            let chunk = compress(&data, &cparams).unwrap();
            assert_eq!(chunk_sizes(&chunk).unwrap().2, expected);
            assert_eq!(decompress(&chunk).unwrap(), data);
            let bytes = CParams {
                typesize: 1,
                ..cparams.clone()
            };
            assert_eq!(chunk, compress(&data, &bytes).unwrap());
            let zeros =
                special_chunk_with_cparams_no_env(BLOSC2_SPECIAL_ZERO, data.len(), &cparams, None)
                    .unwrap();
            assert_eq!(chunk_sizes(&zeros).unwrap().2, expected);
        }

        let cparams = CParams {
            clevel: 9,
            typesize: BLOSC2_MAXTYPESIZE as i32,
            splitmode: BLOSC_ALWAYS_SPLIT,
            ..Default::default()
        };
        assert_eq!(compute_blocksize(&cparams, i32::MAX), 512 * 1024);

        // Chunks with the blocks of older versions, which held whole items, can still be
        // changed in place.
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            typesize: 300,
            ..Default::default()
        };
        let old_cparams = CParams {
            blocksize: 130_800,
            ..cparams.clone()
        };
        let old = compress(&data, &old_cparams).unwrap();
        assert_eq!(chunk_sizes(&old).unwrap().2, 130_800);
        let updated = replace_aligned_blocks(&old, 65_400, &[9; 300], &cparams)
            .unwrap()
            .unwrap();
        let mut expected = data.clone();
        expected[65_400..65_700].fill(9);
        assert_eq!(decompress(&updated).unwrap(), expected);

        let mut schunk = crate::schunk::Schunk::new(cparams, DParams::default());
        schunk.append_buffer(&data).unwrap();
        schunk.set_slice(65_400, &[9; 300]).unwrap();
        assert_eq!(schunk.decompress_chunk(0).unwrap(), expected);
    }

    #[test]
    fn test_schunk_stores_raw_what_does_not_compress() {
        let noise = noisy_bytes(8 * 5000);
        let max_len = noise.len() + BLOSC2_MAX_OVERHEAD;
        let delta = [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE];
        for (filters, prefilter, use_dict) in [
            ([0, 0, 0, 0, 0, BLOSC_SHUFFLE], None, false),
            (delta, None, false),
            (delta, None, true),
            (delta, Some(xor_prefilter as PrefilterFn), false),
        ] {
            for nthreads in [1, 4] {
                let cparams = CParams {
                    compcode: BLOSC_LZ4,
                    typesize: 8,
                    blocksize: 512,
                    filters,
                    prefilter,
                    use_dict,
                    nthreads,
                    ..Default::default()
                };
                assert!(compress(&noise, &cparams).unwrap().len() > max_len);
                let mut schunk = crate::schunk::Schunk::new(cparams, DParams::default());
                schunk.append_buffer(&noise).unwrap();
                schunk.append_buffer(&vec![0; noise.len()]).unwrap();
                let mut expected = noise.clone();
                if prefilter.is_some() {
                    expected.iter_mut().for_each(|byte| *byte ^= 0x5A);
                }
                assert_eq!(schunk.chunk(0).unwrap().len(), max_len);
                assert_eq!(schunk.decompress_chunk(0).unwrap(), expected);

                // Writing noise over a chunk that compresses.
                if prefilter.is_none() {
                    schunk.update_buffer(1, &vec![7; noise.len()]).unwrap();
                    assert!(schunk.chunk(1).unwrap().len() < max_len);
                    schunk.set_slice(noise.len() + 8, &noise[8..]).unwrap();
                    assert_eq!(schunk.chunk(1).unwrap().len(), max_len);
                    expected[..8].fill(7);
                    assert_eq!(schunk.decompress_chunk(1).unwrap(), expected);
                }
            }
        }
    }

    #[test]
    fn test_limited_output_is_the_same_with_threads() {
        fn seen_threads(params: &mut PrefilterParams<'_>) -> i32 {
            // SAFETY: the test passes the address of a set that outlives the calls.
            let ids = unsafe {
                &*(params.user_data
                    as *const Mutex<std::collections::HashSet<std::thread::ThreadId>>)
            };
            ids.lock().unwrap().insert(std::thread::current().id());
            params.output.copy_from_slice(params.input);
            0
        }
        let mut data = noisy_bytes(60_000);
        data.extend((0..60_000u32).map(|i| (i / 400) as u8));
        for blocksize in [1 << 18, 1000, 8192] {
            for filters in [[0; 6], [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE]] {
                let mut cparams = CParams {
                    compcode: BLOSC_LZ4,
                    typesize: 4,
                    blocksize,
                    filters,
                    ..Default::default()
                };
                let full = compress(&data, &cparams).unwrap().len();
                let raw_len = data.len() + BLOSC2_MAX_OVERHEAD;
                for limit in [100, 5000, full - 1, full, full + 1, raw_len, 200_000] {
                    cparams.nthreads = 1;
                    let serial = compress_chunk_with_output_limit(&data, &cparams, Some(limit));
                    cparams.nthreads = 4;
                    let threaded = compress_chunk_with_output_limit(&data, &cparams, Some(limit));
                    assert_eq!(serial, threaded, "limit {limit}");
                }
            }
        }

        let ids = Mutex::new(std::collections::HashSet::<std::thread::ThreadId>::new());
        let context = context_without_env(CParams {
            typesize: 4,
            blocksize: 1000,
            nthreads: 4,
            prefilter: Some(seen_threads),
            prefilter_user_data: &ids as *const _ as usize,
            ..Default::default()
        });
        let mut dest = vec![0; 200_000];
        context.compress_into(&data, &mut dest).unwrap();
        let on_caller = ids.lock().unwrap().contains(&std::thread::current().id());
        assert_eq!(on_caller, usable_nthreads(4) == 1);
    }

    #[test]
    fn test_registered_filter_that_gives_zeros_is_undone() {
        fn forward(_: u8, _: usize, _: usize, src: &[u8], out: &mut [u8]) {
            out.iter_mut()
                .zip(src)
                .for_each(|(o, i)| *o = i.wrapping_sub(100));
        }
        fn backward(_: u8, _: usize, _: usize, src: &[u8], out: &mut [u8]) {
            out.iter_mut()
                .zip(src)
                .for_each(|(o, i)| *o = i.wrapping_add(100));
        }
        fn context_forward(
            _: &mut filters::FilterCallbackContext<'_>,
            src: &[u8],
            out: &mut [u8],
        ) -> i32 {
            forward(0, 1, 0, src, out);
            0
        }
        fn context_backward(
            _: &mut filters::FilterCallbackContext<'_>,
            src: &[u8],
            out: &mut [u8],
        ) -> i32 {
            backward(0, 1, 0, src, out);
            0
        }
        unsafe extern "C" fn c_forward(
            src: *const u8,
            out: *mut u8,
            len: i32,
            _: u8,
            _: *mut filters::Blosc2CParams,
            _: u8,
        ) -> i32 {
            // SAFETY: the pipeline passes two separate buffers of `len` bytes.
            unsafe {
                let src = std::slice::from_raw_parts(src, len as usize);
                let out = std::slice::from_raw_parts_mut(out, len as usize);
                forward(0, 1, 0, src, out);
            }
            0
        }
        unsafe extern "C" fn c_backward(
            src: *const u8,
            out: *mut u8,
            len: i32,
            _: u8,
            _: *mut filters::Blosc2DParams,
            _: u8,
        ) -> i32 {
            // SAFETY: the pipeline passes two separate buffers of `len` bytes.
            unsafe {
                let src = std::slice::from_raw_parts(src, len as usize);
                let out = std::slice::from_raw_parts_mut(out, len as usize);
                backward(0, 1, 0, src, out);
            }
            0
        }
        fn copy_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
            params.output.copy_from_slice(params.input);
            0
        }
        fn codec_compress(clevel: u8, _: u8, src: &[u8], out: &mut [u8]) -> i32 {
            codecs::compress_block(BLOSC_LZ4, clevel, src, out)
        }
        fn codec_decompress(_: u8, src: &[u8], out: &mut [u8]) -> i32 {
            codecs::decompress_block(BLOSC_LZ4, src, out)
        }

        codecs::register_codec(230, codec_compress, codec_decompress).unwrap();
        filters::register_filter(226, forward, backward).unwrap();
        filters::register_context_filter(227, context_forward, context_backward).unwrap();
        let descriptor = filters::Blosc2FilterAbi {
            id: 228,
            name: c"minus100".as_ptr().cast_mut(),
            version: 1,
            forward: Some(c_forward),
            backward: Some(c_backward),
        };
        // SAFETY: the descriptor and its callbacks are valid for the whole program.
        assert_eq!(unsafe { filters::blosc2_register_filter(&descriptor) }, 0);

        let constant = vec![100u8; 100_000];
        let mut mixed = constant.clone();
        mixed[50_000..60_000].fill(7);
        mixed[70_001] = 0;
        let zeros = vec![0u8; 100_000];
        for filter in [226, 227, 228] {
            for (filters, prefilter, compcode, nthreads) in [
                ([0, 0, 0, 0, 0, filter], None, BLOSC_LZ4, 1),
                ([0, 0, 0, 0, filter, BLOSC_SHUFFLE], None, BLOSC_ZSTD, 4),
                ([BLOSC_DELTA, 0, 0, 0, filter, 0], None, BLOSC_LZ4, 1),
                ([0, 0, 0, 0, 0, filter], Some(copy_prefilter), 230, 4),
                ([0, 0, 0, 0, 0, BLOSC_SHUFFLE], None, 230, 1),
            ] {
                let mut cparams = CParams {
                    compcode,
                    typesize: 4,
                    blocksize: 4096,
                    filters,
                    prefilter: prefilter.map(|prefilter| prefilter as PrefilterFn),
                    nthreads,
                    ..Default::default()
                };
                for data in [&constant, &mixed, &zeros] {
                    let chunk = compress(data, &cparams).unwrap();
                    assert!(chunk.len() < 2000);
                    assert!(decompress(&chunk).unwrap() == *data);
                    assert_eq!(get_items(&chunk, 5000, 10).unwrap(), data[20_000..20_040]);
                    let mut schunk =
                        crate::schunk::Schunk::new(cparams.clone(), DParams::default());
                    schunk.append_buffer(data).unwrap();
                    assert!(schunk.decompress_chunk(0).unwrap() == *data);
                }

                // Nothing to store for a disposable prefilter: still a chunk of zeros.
                cparams.prefilter = Some(copy_prefilter);
                cparams.prefilter_output_is_disposable = true;
                let chunk = compress(&constant, &cparams).unwrap();
                assert_eq!(chunk.len(), BLOSC_EXTENDED_HEADER_LENGTH);
            }
        }
    }

    #[cfg(all(feature = "plugin-ndmean", feature = "plugin-int-trunc"))]
    #[test]
    fn test_delta_after_a_lossy_filter_uses_the_decoded_reference() {
        // Keeps the high four bits, and loses the rest only when undone.
        fn forward(_: u8, _: usize, _: usize, src: &[u8], out: &mut [u8]) {
            out.copy_from_slice(src);
        }
        fn backward(_: u8, _: usize, _: usize, src: &[u8], out: &mut [u8]) {
            out.iter_mut().zip(src).for_each(|(o, i)| *o = i & 0xf0);
        }
        filters::register_filter(223, forward, backward).unwrap();

        let meta = crate::b2nd::B2ndMeta::new(vec![64; 2], vec![64; 2], vec![16; 2], "<f4", 0);
        // Only block 0, a row of 16 items repeated, is not constant.
        let item = |i: i32| {
            if i < 256 {
                (i % 16 * 7919 % 2001) as f32 / 1e3 - 1.0
            } else {
                1000.0
            }
        };
        let data: Vec<u8> = (0..4096).flat_map(|i| item(i).to_le_bytes()).collect();
        let base = CParams {
            typesize: 4,
            blocksize: 1024,
            b2nd_metalayer: Some(meta.unwrap().serialize().unwrap()),
            ..Default::default()
        };
        let read = |chunk: &[u8]| {
            let dparams = DParams {
                b2nd_metalayer: base.b2nd_metalayer.clone(),
                ..Default::default()
            };
            decompress_with_dparams(chunk, &dparams).unwrap()
        };
        let mut used_dict = false;
        for (lossy, filter_meta) in [
            (BLOSC_FILTER_NDMEAN, 4),
            (BLOSC_TRUNC_PREC, 10),
            (BLOSC_FILTER_INT_TRUNC, 20),
            (223, 0),
        ] {
            for (nthreads, use_dict, prefilter) in [
                (1, false, None),
                (4, false, None),
                (1, true, None),
                (1, false, Some(xor_prefilter as PrefilterFn)),
                (4, true, Some(xor_prefilter as PrefilterFn)),
            ] {
                let without_delta = CParams {
                    compcode: BLOSC_LZ4,
                    nthreads,
                    use_dict,
                    prefilter,
                    filters: [0, 0, 0, 0, 0, lossy],
                    filters_meta: [0, 0, 0, 0, 0, filter_meta],
                    ..base.clone()
                };
                let expected = read(&compress(&data, &without_delta).unwrap());
                for last in [BLOSC_NOFILTER, BLOSC_SHUFFLE] {
                    let cparams = CParams {
                        filters: [0, 0, 0, lossy, BLOSC_DELTA, last],
                        filters_meta: [0, 0, 0, filter_meta, 0, 0],
                        ..without_delta.clone()
                    };
                    let chunk = compress(&data, &cparams).unwrap();
                    let header = ChunkHeader::read(&chunk).unwrap();
                    used_dict |= header.use_dict();
                    assert!(!header.memcpyed());
                    let same = read(&chunk) == expected;
                    assert!(same, "{lossy} {nthreads} {use_dict} {last}");

                    if prefilter.is_none() {
                        // Replace everything, block 0 included, and then only a part.
                        let old = compress(&vec![3; data.len()], &cparams).unwrap();
                        assert!(!ChunkHeader::read(&old).unwrap().memcpyed());
                        let updated = replace_aligned_blocks(&old, 0, &data, &cparams);
                        let updated = updated.unwrap().unwrap();
                        assert!(!ChunkHeader::read(&updated).unwrap().memcpyed());
                        assert!(read(&updated) == expected, "{lossy} {use_dict} {last}");
                        let part =
                            replace_aligned_blocks(&updated, 2048, &data[2048..4096], &cparams);
                        let part = read(&part.unwrap().unwrap());
                        assert!(part == expected, "{lossy} {use_dict} {last}");
                    }
                }
            }
        }
        assert!(used_dict);
    }

    #[test]
    fn test_delta_after_a_filter_that_cannot_be_undone_is_refused() {
        fn forward(_: &mut filters::FilterCallbackContext<'_>, src: &[u8], out: &mut [u8]) -> i32 {
            out.copy_from_slice(src);
            0
        }
        fn backward(_: &mut filters::FilterCallbackContext<'_>, _: &[u8], _: &mut [u8]) -> i32 {
            -1
        }
        filters::register_context_filter(222, forward, backward).unwrap();
        let mut data = vec![5u8; 10_000];
        let old_data = data.clone();
        data[..100].fill(7);
        for nthreads in [1, 4] {
            for use_dict in [false, true] {
                let cparams = CParams {
                    compcode: BLOSC_LZ4,
                    typesize: 4,
                    blocksize: 1000,
                    nthreads,
                    use_dict,
                    filters: [0, 0, 0, 0, 222, BLOSC_DELTA],
                    ..Default::default()
                };
                assert_eq!(compress(&data, &cparams), Err("Filter pipeline failed"));
                let nofilter = CParams {
                    filters: [0; BLOSC2_MAX_FILTERS],
                    ..cparams.clone()
                };
                let mut old = compress(&old_data, &nofilter).unwrap();
                old[BLOSC2_CHUNK_FILTER_CODES..][..6].copy_from_slice(&cparams.filters);
                let updated = replace_aligned_blocks(&old, 0, &data, &cparams);
                assert_eq!(updated, Err("Filter pipeline failed"));
            }
        }
    }

    /// Registered filters and codecs that depend on `user_data`, also with another value for
    /// decoding than for encoding.
    #[test]
    fn test_writes_decode_with_the_user_data_of_the_reader() {
        use crate::b2nd::{B2ndArray, B2ndMeta};
        use crate::schunk::Schunk;

        // Adds the key when encoding. The value for decoding holds the key times two.
        fn key(user_data: usize, encoding: bool) -> u8 {
            if encoding {
                user_data as u8
            } else {
                (user_data / 2) as u8
            }
        }
        fn forward(
            ctx: &mut filters::FilterCallbackContext<'_>,
            src: &[u8],
            out: &mut [u8],
        ) -> i32 {
            let key = key(ctx.user_data, true);
            assert_eq!(ctx.cparams.unwrap().user_data, ctx.user_data);
            out.iter_mut()
                .zip(src)
                .for_each(|(o, i)| *o = i.wrapping_add(key));
            0
        }
        fn backward(
            ctx: &mut filters::FilterCallbackContext<'_>,
            src: &[u8],
            out: &mut [u8],
        ) -> i32 {
            let key = key(ctx.user_data, false);
            assert_eq!(ctx.dparams.unwrap().user_data, ctx.user_data);
            out.iter_mut()
                .zip(src)
                .for_each(|(o, i)| *o = i.wrapping_sub(key));
            0
        }
        // Stores every eighth byte, plus the key.
        fn encode(ctx: &mut codecs::CodecCallbackContext<'_>, src: &[u8], out: &mut [u8]) -> i32 {
            for (o, i) in out.iter_mut().zip(src.iter().step_by(8)) {
                *o = i.wrapping_add(key(ctx.user_data, true));
            }
            src.len().div_ceil(8) as i32
        }
        fn decode(ctx: &mut codecs::CodecCallbackContext<'_>, src: &[u8], out: &mut [u8]) -> i32 {
            for (o, i) in out.chunks_mut(8).zip(src) {
                o.fill(i.wrapping_sub(key(ctx.user_data, false)));
            }
            out.len() as i32
        }
        filters::register_context_filter(221, forward, backward).unwrap();
        codecs::register_context_codec(238, encode, decode).unwrap();

        // Runs of 40 bytes, so also after the updates every 8 bytes are equal.
        let data: Vec<u8> = (0..20_000).map(|i| (i / 40) as u8).collect();
        let part = [9; 80];
        let mut changed = data.clone();
        changed[5120..5200].copy_from_slice(&part);
        for (compcode, filters) in [
            (BLOSC_LZ4, [0, 0, 0, 0, 0, 221]),
            (BLOSC_LZ4, [0, 0, 0, 0, 221, BLOSC_SHUFFLE]),
            (BLOSC_LZ4, [0, 0, 0, 0, 221, BLOSC_DELTA]),
            (BLOSC_LZ4, [0, 0, 0, 0, BLOSC_DELTA, 221]),
            (238, [0; BLOSC2_MAX_FILTERS]),
        ] {
            let cparams = CParams {
                compcode,
                typesize: 4,
                blocksize: 1000,
                splitmode: BLOSC_NEVER_SPLIT,
                filters,
                prefilter_user_data: 77,
                ..Default::default()
            };
            let dparams = DParams {
                postfilter_user_data: 154,
                ..Default::default()
            };
            let mut schunk = Schunk::new(cparams.clone(), dparams.clone());
            schunk.append_buffer(&data).unwrap();
            schunk.insert_buffer(0, &data).unwrap();
            for nchunk in 0..2 {
                assert!(!schunk.chunk_header(nchunk).unwrap().memcpyed());
                assert!(
                    schunk.decompress_chunk(nchunk).unwrap() == data,
                    "{filters:?}"
                );
            }
            // Part of a block, then whole blocks including the first one.
            schunk.set_slice(5120, &part).unwrap();
            assert!(
                schunk.decompress_chunk(0).unwrap() == changed,
                "{filters:?}"
            );
            schunk.set_slice(20_000, &changed).unwrap();
            assert!(
                schunk.decompress_chunk(1).unwrap() == changed,
                "{filters:?}"
            );
            schunk.update_buffer(1, &data).unwrap();
            assert!(schunk.decompress_chunk(1).unwrap() == data, "{filters:?}");
            let copy = schunk.copy_schunk_with_params(cparams.clone(), dparams.clone());
            assert!(copy.unwrap().decompress_all().unwrap() == [&changed[..], &data].concat());

            let meta = B2ndMeta::new(vec![5000], vec![5000], vec![250], "<i4", 0).unwrap();
            let mut array = B2ndArray::from_dense_buffer(meta, &data, cparams, dparams).unwrap();
            assert!(array.to_dense_buffer().unwrap() == data, "{filters:?}");
            array.set_slice(&[1280], &[1300], &part).unwrap();
            assert!(array.to_dense_buffer().unwrap() == changed, "{filters:?}");
        }
    }

    #[test]
    fn test_writes_without_dparams_decode_with_the_prefilter_user_data() {
        fn xor(ctx: &mut filters::FilterCallbackContext<'_>, src: &[u8], out: &mut [u8]) -> i32 {
            let key = ctx.user_data as u8;
            out.iter_mut().zip(src).for_each(|(o, i)| *o = i ^ key);
            0
        }
        fn encode(ctx: &mut codecs::CodecCallbackContext<'_>, src: &[u8], out: &mut [u8]) -> i32 {
            for (o, i) in out.iter_mut().zip(src.iter().step_by(8)) {
                *o = i ^ ctx.user_data as u8;
            }
            src.len().div_ceil(8) as i32
        }
        fn decode(ctx: &mut codecs::CodecCallbackContext<'_>, src: &[u8], out: &mut [u8]) -> i32 {
            for (o, i) in out.chunks_mut(8).zip(src) {
                o.fill(i ^ ctx.user_data as u8);
            }
            out.len() as i32
        }
        filters::register_context_filter(220, xor, xor).unwrap();
        codecs::register_context_codec(237, encode, decode).unwrap();
        let data: Vec<u8> = (0..20_000).map(|i| (i / 40) as u8).collect();
        let mut changed = data.clone();
        changed[5120..5200].fill(9);
        for (compcode, filters) in [
            (BLOSC_LZ4, [0, 0, 0, 0, 0, 220]),
            (BLOSC_LZ4, [0, 0, 0, 0, 220, BLOSC_DELTA]),
            (BLOSC_LZ4, [0, 0, 0, 0, BLOSC_DELTA, 220]),
            (237, [0; BLOSC2_MAX_FILTERS]),
        ] {
            for (nthreads, use_dict) in [(1, false), (4, false), (1, compcode == BLOSC_LZ4)] {
                let cparams = CParams {
                    compcode,
                    typesize: 4,
                    blocksize: 1000,
                    nthreads,
                    use_dict,
                    filters,
                    prefilter_user_data: 77,
                    ..Default::default()
                };
                let dparams = DParams {
                    postfilter_user_data: 77,
                    ..Default::default()
                };
                let chunk = compress(&data, &cparams).unwrap();
                let header = ChunkHeader::read(&chunk).unwrap();
                assert!(!header.memcpyed() && header.use_dict() == use_dict);
                assert!(decompress_with_dparams(&chunk, &dparams).unwrap() == data);
                let updated = replace_aligned_blocks(&chunk, 5120, &[9; 80], &cparams);
                let updated = updated.unwrap().unwrap();
                let read = decompress_with_dparams(&updated, &dparams).unwrap();
                assert!(read == changed, "{compcode} {filters:?}");
            }
        }
    }

    #[test]
    fn test_registered_codec_does_not_get_old_scratch_bytes() {
        fn encode(_: u8, _: u8, _: &[u8], out: &mut [u8]) -> i32 {
            out[..4].fill(1);
            4
        }
        fn decode(_: u8, _: &[u8], out: &mut [u8]) -> i32 {
            out.len() as i32
        }
        codecs::register_codec(232, encode, decode).unwrap();
        let secret = noisy_bytes(4096);
        let mut cparams = CParams {
            compcode: BLOSC_LZ4,
            typesize: 4,
            blocksize: 1024,
            splitmode: BLOSC_NEVER_SPLIT,
            ..Default::default()
        };
        let other = compress(&secret, &cparams).unwrap();
        assert!(!ChunkHeader::read(&other).unwrap().memcpyed());
        cparams.compcode = 232;
        let chunk = compress(&secret, &cparams).unwrap();
        assert!(!ChunkHeader::read(&chunk).unwrap().memcpyed());
        assert_eq!(decompress(&other).unwrap(), secret);
        assert_eq!(decompress(&chunk).unwrap(), vec![0; 4096]);
    }

    #[test]
    fn test_less_than_an_item_is_stored_raw() {
        for (len, typesize) in [(250, 251), (100, 255), (40, 41)] {
            for data in [vec![0; len], vec![7; len], noisy_bytes(len)] {
                let cparams = CParams {
                    typesize,
                    ..Default::default()
                };
                let mut limited = vec![0; len + BLOSC2_MAX_OVERHEAD];
                let written = context_without_env(cparams.clone())
                    .compress_into(&data, &mut limited)
                    .unwrap();
                let chunk = compress(&data, &cparams).unwrap();
                assert_eq!(chunk, limited[..written]);
                assert_eq!(chunk.len(), len + BLOSC2_MAX_OVERHEAD);
                assert_eq!(decompress(&chunk).unwrap(), data);
            }
        }
    }

    #[test]
    fn test_replace_aligned_blocks_checks_cparams() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            ..Default::default()
        };
        let chunk = compress(&[1; 1000], &cparams).unwrap();
        assert!(replace_aligned_blocks(&chunk, 8, &[2; 8], &cparams)
            .unwrap()
            .is_some());
        let invalid = CParams {
            clevel: 10,
            ..cparams
        };
        assert!(replace_aligned_blocks(&chunk, 8, &[2; 8], &invalid).is_err());
    }

    #[cfg(all(feature = "plugin-ndlz", feature = "plugin-ndcell"))]
    #[test]
    fn test_failure_with_tiny_blocks_is_stored_raw() {
        fn codec_fails(_: u8, _: u8, _: &[u8], _: &mut [u8]) -> i32 {
            -1
        }
        fn codec_decompress(_: u8, _: &[u8], _: &mut [u8]) -> i32 {
            -1
        }
        fn filter_fails(_: &mut filters::FilterCallbackContext<'_>, _: &[u8], _: &mut [u8]) -> i32 {
            -1
        }
        fn copy_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
            params.output.copy_from_slice(params.input);
            0
        }
        fn prefilter_fails(_: &mut PrefilterParams<'_>) -> i32 {
            -1
        }
        codecs::register_codec(231, codec_fails, codec_decompress).unwrap();
        filters::register_context_filter(225, filter_fails, filter_fails).unwrap();

        let b2nd_metalayer = |shape: [i32; 2], blockshape: [i32; 2], dtype: &str| {
            let dims = shape.map(i64::from).to_vec();
            crate::b2nd::B2ndMeta::new(dims, shape.to_vec(), blockshape.to_vec(), dtype, 0)
                .unwrap()
                .serialize()
                .unwrap()
        };
        let ndlz = CParams {
            compcode: BLOSC_CODEC_NDLZ,
            compcode_meta: 4,
            typesize: 1,
            blocksize: 4,
            filters: [0; 6],
            b2nd_metalayer: Some(b2nd_metalayer([3, 9], [1, 4], "|u1")),
            ..Default::default()
        };
        let ndcell = CParams {
            compcode: BLOSC_LZ4,
            typesize: 2,
            blocksize: 2,
            filters: [0, 0, 0, 0, 0, BLOSC_FILTER_NDCELL],
            filters_meta: [0, 0, 0, 0, 0, 3],
            b2nd_metalayer: Some(b2nd_metalayer([8, 2], [1, 1], "<i2")),
            ..Default::default()
        };
        // Padded to whole blocks, 3x9 has 3 * 3 of them.
        let data: Vec<u8> = (0..36).collect();
        for cparams in [&ndlz, &ndcell] {
            for (nthreads, use_dict) in [(1, false), (4, false), (1, true)] {
                for prefilter in [None, Some(copy_prefilter as PrefilterFn)] {
                    let cparams = CParams {
                        nthreads,
                        use_dict: use_dict && cparams.compcode == BLOSC_LZ4,
                        prefilter,
                        ..cparams.clone()
                    };
                    let chunk = compress(&data, &cparams).unwrap();
                    assert_eq!(chunk.len(), BLOSC_EXTENDED_HEADER_LENGTH + data.len());
                    assert_eq!(decompress(&chunk).unwrap(), data);
                    let limited = |limit| compress_chunk_with_output_limit(&data, &cparams, limit);
                    assert_eq!(limited(Some(chunk.len())).unwrap(), chunk);
                    assert_eq!(limited(Some(1000)).unwrap(), chunk);
                    assert_eq!(limited(Some(chunk.len() - 1)), Err("Destination too small"));
                }
            }
        }

        // An update of a chunk that was compressed before asks for a full rewrite.
        let runs = compress(&[7; 36], &ndlz).unwrap();
        assert!(!ChunkHeader::read(&runs).unwrap().memcpyed());
        let updated = replace_aligned_blocks(&runs, 4, &data[..8], &ndlz);
        assert_eq!(updated, Ok(None));

        // User callbacks and invalid parameters.
        for nthreads in [1, 4] {
            let cparams = CParams {
                typesize: 1,
                blocksize: 4,
                nthreads,
                ..Default::default()
            };
            let user_codec = CParams {
                compcode: 231,
                ..cparams.clone()
            };
            let user_filter = CParams {
                filters: [0, 0, 0, 0, 0, 225],
                ..cparams
            };
            let mixed_filters = CParams {
                filters: [0, 0, 0, 0, 225, BLOSC_FILTER_NDCELL],
                nthreads,
                ..ndcell.clone()
            };
            let user_prefilter = CParams {
                prefilter: Some(prefilter_fails),
                nthreads,
                ..ndlz.clone()
            };
            let no_b2nd = CParams {
                b2nd_metalayer: None,
                nthreads,
                ..ndcell.clone()
            };
            for (cparams, err) in [
                (user_codec, "Codec compression failed"),
                (user_filter, "Filter pipeline failed"),
                (mixed_filters, "Filter pipeline failed"),
                (user_prefilter, "Execution of prefilter function failed"),
                (no_b2nd, "Filter pipeline failed"),
            ] {
                assert_eq!(compress(&data, &cparams), Err(err));
            }
        }

        // With larger blocks a failure stays an error.
        let data = vec![1u8; 8 * 32];
        let large_blocks = CParams {
            blocksize: 16,
            b2nd_metalayer: Some(b2nd_metalayer([32, 4], [2, 4], "<i2")),
            ..ndcell
        };
        assert_eq!(
            compress(&data, &large_blocks),
            Err("Filter pipeline failed")
        );
    }

    #[test]
    fn test_blocks_smaller_than_an_item_are_marked_unsplit() {
        let data = noisy_bytes(255 * 100);
        let cparams = CParams {
            typesize: 255,
            blocksize: 129,
            splitmode: BLOSC_ALWAYS_SPLIT,
            ..Default::default()
        };
        let chunk = compress(&data, &cparams).unwrap();
        assert!(ChunkHeader::read(&chunk).unwrap().dont_split());
        assert_eq!(decompress(&chunk).unwrap(), data);
    }

    #[test]
    fn test_delta_alone_in_last_slot_is_kept() {
        let data: Vec<u8> = (0..20_003u32).map(|i| (i / 4 % 251) as u8).collect();
        for typesize in [1, 2, 4, 8, 16] {
            let cparams = CParams {
                typesize,
                blocksize: 4096,
                filters: [0, 0, 0, 0, 0, BLOSC_DELTA],
                ..Default::default()
            };
            let chunk = compress(&data, &cparams).unwrap();
            assert_eq!(ChunkHeader::read(&chunk).unwrap().filters, cparams.filters);
            for nthreads in [1, 4] {
                assert_eq!(decompress_with_threads(&chunk, nthreads).unwrap(), data);
            }
        }
    }

    #[test]
    fn test_delta_last_with_limited_output_keeps_a_chunk_that_fits() {
        let mut data = vec![5u8; 40_000];
        data[1000..3000].copy_from_slice(&noisy_bytes(2000));
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            typesize: 4,
            blocksize: 1000,
            filters: [0, 0, 0, 0, BLOSC_SHUFFLE, BLOSC_DELTA],
            ..Default::default()
        };
        let chunk = compress_chunk_with_output_limit(&data, &cparams, Some(39_000)).unwrap();
        assert!(chunk.len() < 39_000);
        assert_eq!(decompress(&chunk).unwrap(), data);
    }

    #[test]
    fn test_delta_with_three_or_more_filters_round_trips() {
        let mut state = 0x9E37_79B9u32;
        let noisy: Vec<u8> = (0..32768u32)
            .flat_map(|_| {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                state.to_le_bytes()
            })
            .collect();
        let sequential: Vec<u8> = (0..32768u32).flat_map(|i| (i * 3).to_le_bytes()).collect();
        for filters in [
            [BLOSC_DELTA, BLOSC_SHUFFLE, BLOSC_BITSHUFFLE, 0, 0, 0],
            [0, BLOSC_DELTA, BLOSC_SHUFFLE, 0, BLOSC_SHUFFLE, 0],
            [
                BLOSC_DELTA,
                BLOSC_SHUFFLE,
                BLOSC_BITSHUFFLE,
                BLOSC_SHUFFLE,
                0,
                0,
            ],
        ] {
            for data in [&sequential, &noisy] {
                for (nthreads, use_dict) in [(1, false), (3, false), (1, true)] {
                    let cparams = CParams {
                        compcode: BLOSC_LZ4,
                        typesize: 4,
                        blocksize: 4096,
                        filters,
                        nthreads,
                        use_dict,
                        ..Default::default()
                    };
                    let chunk = compress(data, &cparams).unwrap();
                    assert!(decompress(&chunk).unwrap() == *data, "{filters:?}");
                    let limit = Some(data.len() + BLOSC2_MAX_OVERHEAD);
                    let chunk = compress_chunk_with_output_limit(data, &cparams, limit).unwrap();
                    assert!(decompress(&chunk).unwrap() == *data, "{filters:?}");
                }
            }
        }
    }

    fn noisy_bytes(len: usize) -> Vec<u8> {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut data = Vec::with_capacity(len + 8);
        while data.len() < len {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            data.extend_from_slice(&state.wrapping_mul(0x2545_F491_4F6C_DD1D).to_le_bytes());
        }
        data.truncate(len);
        data
    }

    #[test]
    #[ignore = "needs about 7 GB of memory"]
    fn test_incompressible_chunk_near_two_gb_falls_back_to_memcpy() {
        let data = noisy_bytes(BLOSC2_MAX_BUFFERSIZE as usize);
        for (nthreads, use_dict) in [(8, false), (1, false), (1, true)] {
            let cparams = CParams {
                compcode: BLOSC_LZ4,
                typesize: 4,
                nthreads,
                use_dict,
                ..Default::default()
            };
            let chunk = compress(&data, &cparams).unwrap();
            assert!(ChunkHeader::read(&chunk).unwrap().memcpyed());
            assert!(decompress(&chunk).unwrap() == data);
        }
    }

    #[test]
    fn test_delta_last_with_raw_blocks_keeps_prefilter_output() {
        let data = noisy_bytes(1 << 16);
        let mut cparams = CParams {
            typesize: 4,
            filters: [0, 0, 0, 0, BLOSC_SHUFFLE, BLOSC_DELTA],
            prefilter: Some(xor_prefilter),
            ..Default::default()
        };
        let chunk = compress(&data, &cparams).unwrap();
        // The plain no-filter pipeline is the reference for what the prefilter produces.
        cparams.filters = [0; BLOSC2_MAX_FILTERS];
        let reference = compress(&data, &cparams).unwrap();
        assert!(decompress(&reference).unwrap() != data);
        assert!(decompress(&chunk).unwrap() == decompress(&reference).unwrap());
    }

    fn reentrant_roundtrip(nthreads: i16) -> i32 {
        let data: Vec<u8> = (0..65536u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            typesize: 4,
            blocksize: 16384,
            nthreads,
            ..Default::default()
        };
        let chunk = compress(&data, &cparams).unwrap();
        let roundtrip = decompress_with_threads(&chunk, nthreads).unwrap();
        i32::from(roundtrip != data)
    }

    fn reentrant_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        params.output.copy_from_slice(params.input);
        reentrant_roundtrip(params.user_data as i16)
    }

    fn reentrant_postfilter(params: &mut PostfilterParams<'_>) -> i32 {
        params.output.copy_from_slice(params.input);
        reentrant_roundtrip(params.user_data as i16)
    }

    #[test]
    fn test_callbacks_may_reenter_compress_and_decompress() {
        let data: Vec<u8> = (0..65536u32).flat_map(|i| i.to_le_bytes()).collect();
        for (nthreads, inner_threads) in [(1, 1), (1, 3), (3, 1), (3, 3), (3, 2)] {
            let cparams = CParams {
                typesize: 4,
                blocksize: 16384,
                nthreads,
                prefilter: Some(reentrant_prefilter),
                prefilter_user_data: inner_threads,
                ..Default::default()
            };
            let chunk = compress(&data, &cparams).unwrap();
            let dparams = DParams {
                nthreads,
                postfilter: Some(reentrant_postfilter),
                postfilter_user_data: inner_threads,
                ..Default::default()
            };
            assert!(decompress_with_dparams(&chunk, &dparams).unwrap() == data);
        }
    }

    #[test]
    fn test_repeatval_above_255_bytes_uses_whole_value() {
        let value: Vec<u8> = (0..300u32).map(|i| (i * 7 + 1) as u8).collect();
        // The second size spans several blocks that are no multiple of the value size.
        for repeats in [10, 10_000] {
            let expected = value.repeat(repeats);
            let chunk = blosc2_chunk_repeatval(expected.len(), &value).unwrap();
            assert!(decompress(&chunk).unwrap() == expected);
            // Items are header-typesize (1 byte) units here, as in C.
            assert_eq!(getitem(&chunk, 5, 700).unwrap(), &expected[5..705]);
            assert_eq!(getitem(&chunk, 299, 2).unwrap(), &expected[299..301]);
            let dparams = DParams {
                postfilter: Some(xor_postfilter),
                ..Default::default()
            };
            let plain = decompress_with_dparams(&chunk, &dparams).unwrap();
            let items = get_items_with_dparams(&chunk, 5, 700, &dparams).unwrap();
            assert_eq!(items, &plain[5..705]);
        }
    }

    #[test]
    fn test_special_chunk_rejects_truncating_typesize() {
        #[cfg(target_pointer_width = "64")]
        assert!(blosc2_chunk_zeros(16, (1usize << 32) + 8).is_err());
    }

    #[test]
    fn test_dict_compression_falls_back_to_memcpy_within_max_overhead() {
        let data = noisy_bytes(65536);
        for compcode in [BLOSC_LZ4, BLOSC_LZ4HC, BLOSC_ZSTD] {
            for len in [2, 40, 1000, 4000, 65536] {
                let cparams = CParams {
                    compcode,
                    typesize: 4,
                    use_dict: true,
                    ..Default::default()
                };
                let limit = Some(len + BLOSC2_MAX_OVERHEAD);
                let chunk =
                    compress_chunk_with_output_limit(&data[..len], &cparams, limit).unwrap();
                assert!(decompress(&chunk).unwrap() == data[..len]);
            }
        }
    }

    #[test]
    fn test_replace_aligned_blocks_uses_raw_delta_reference_with_prefix_filters() {
        let mut data: Vec<u8> = (0..2048u32)
            .flat_map(|i| i.wrapping_mul(31).rotate_left(7).to_le_bytes())
            .collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 256,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, BLOSC_SHUFFLE, BLOSC_DELTA],
            ..Default::default()
        };
        let compressed = compress(&data, &cparams).unwrap();
        let replacement: Vec<u8> = (0..64u32)
            .flat_map(|i| i.wrapping_mul(97).rotate_left(3).to_le_bytes())
            .collect();
        data[256..512].copy_from_slice(&replacement);

        let updated = replace_aligned_blocks(&compressed, 256, &replacement, &cparams)
            .unwrap()
            .unwrap();

        assert_eq!(decompress(&updated).unwrap(), data);
    }

    #[test]
    fn test_prefilter_preserves_non_typesize_aligned_tail() {
        let data: Vec<u8> = (0..1003).map(|i| (i % 251) as u8).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            prefilter: Some(xor_prefilter),
            ..Default::default()
        };
        let compressed = compress(&data, &cparams).unwrap();
        let dparams = DParams {
            nthreads: 1,
            postfilter: Some(xor_postfilter),
            typesize: 4,
            ..Default::default()
        };
        assert_eq!(
            decompress_with_dparams(&compressed, &dparams).unwrap(),
            data
        );
    }

    #[test]
    fn test_prefilter_rejects_mismatched_output_typesize() {
        let data: Vec<u8> = (0..128).map(|i| i as u8).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            prefilter: Some(xor_prefilter),
            prefilter_output_typesize: 8,
            ..Default::default()
        };
        assert_eq!(
            compress(&data, &cparams),
            Err("Unsupported prefilter output typesize")
        );
    }

    #[test]
    fn test_memcpy_prefilter_materializes_callback_output() {
        for (clevel, data) in [
            (0, (0..512).map(|i| (i % 251) as u8).collect::<Vec<_>>()),
            (5, b"tiny memcpy input".to_vec()),
        ] {
            let cparams = CParams {
                compcode: BLOSC_LZ4,
                clevel,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                prefilter: Some(xor_prefilter),
                ..Default::default()
            };
            let compressed = compress(&data, &cparams).unwrap();
            assert!(ChunkHeader::read(&compressed).unwrap().memcpyed());
            let expected: Vec<u8> = data.iter().map(|byte| byte ^ 0x5a).collect();
            assert_eq!(decompress(&compressed).unwrap(), expected);
        }
    }

    #[test]
    fn test_shuffle_meta_makes_typesize_one_non_noop() {
        let data: Vec<u8> = (0..16).collect();
        let mut shuffled = vec![0u8; data.len()];
        filters::shuffle(4, &data, &mut shuffled);

        let header_len = BLOSC_EXTENDED_HEADER_LENGTH;
        let block_start = header_len + 4;
        let cbytes = block_start + 4 + shuffled.len();
        let mut chunk = vec![0u8; cbytes];
        let mut filters = [0u8; BLOSC2_MAX_FILTERS];
        let mut filters_meta = [0u8; BLOSC2_MAX_FILTERS];
        filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_SHUFFLE;
        filters_meta[BLOSC2_MAX_FILTERS - 1] = 4;
        let header = ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: compcode_to_version(BLOSC_LZ4),
            flags: BLOSC_DOSHUFFLE
                | BLOSC_DOBITSHUFFLE
                | BLOSC_DONT_SPLIT
                | (compcode_to_compformat(BLOSC_LZ4) << 5),
            typesize: 1,
            nbytes: data.len() as i32,
            blocksize: data.len() as i32,
            cbytes: cbytes as i32,
            filters,
            filters_meta,
            ..Default::default()
        };
        header.try_write(&mut chunk[..header_len]).unwrap();
        chunk[header_len..header_len + 4].copy_from_slice(&(block_start as i32).to_le_bytes());
        chunk[block_start..block_start + 4].copy_from_slice(&(shuffled.len() as i32).to_le_bytes());
        chunk[block_start + 4..].copy_from_slice(&shuffled);

        assert_eq!(decompress(&chunk).unwrap(), data);
    }

    #[test]
    fn test_postfilter_typesize_comes_from_chunk_header() {
        let data: Vec<u8> = (0..2048u16).flat_map(u16::to_le_bytes).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let dparams = DParams {
            postfilter: Some(require_typesize_two_postfilter),
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        assert_eq!(
            decompress_with_dparams(&compressed, &dparams).unwrap(),
            data
        );
    }

    #[test]
    fn test_decompress_normalizes_oversized_regular_blocksize_like_c() {
        let data: Vec<u8> = (0..2048u32)
            .flat_map(|idx| (idx % 257).to_le_bytes())
            .collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: data.len() as i32,
            splitmode: BLOSC_ALWAYS_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut chunk = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&chunk).unwrap();
        assert!(!header.memcpyed());
        assert!(!header.dont_split());
        assert_eq!(header.nblocks(), 1);

        let oversized_blocksize = (data.len() as i32) + cparams.typesize;
        chunk[BLOSC2_CHUNK_BLOCKSIZE..BLOSC2_CHUNK_BLOCKSIZE + 4]
            .copy_from_slice(&oversized_blocksize.to_le_bytes());
        assert_eq!(
            chunk_sizes(&chunk).unwrap(),
            (data.len(), chunk.len(), data.len())
        );
        assert_eq!(decompress(&chunk).unwrap(), data);

        let mut dest = vec![0u8; data.len()];
        assert_eq!(decompress_into(&chunk, &mut dest).unwrap(), data.len());
        assert_eq!(dest, data);
        assert_eq!(getitem(&chunk, 7, 23).unwrap(), data[28..120].to_vec());

        chunk[BLOSC2_CHUNK_BLOCKSIZE..BLOSC2_CHUNK_BLOCKSIZE + 4]
            .copy_from_slice(&i32::MAX.to_le_bytes());
        assert!(validate_chunk(&chunk).is_err());
        assert!(decompress(&chunk).is_err());
    }

    #[test]
    fn test_special_uninit_runs_postfilter() {
        POSTFILTER_CALLS.store(0, AtomicOrdering::SeqCst);
        let data = vec![0u8; 4096];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 1024,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let mut compressed = compress(&data, &cparams).unwrap();
        compressed[BLOSC2_CHUNK_BLOSC2_FLAGS] = (compressed[BLOSC2_CHUNK_BLOSC2_FLAGS]
            & !(BLOSC2_SPECIAL_MASK << 4))
            | (BLOSC2_SPECIAL_UNINIT << 4);
        let dparams = DParams {
            postfilter: Some(fill_uninit_postfilter),
            ..Default::default()
        };

        assert_eq!(
            decompress_with_dparams(&compressed, &dparams).unwrap(),
            vec![0x7b; data.len()]
        );
        assert_eq!(POSTFILTER_CALLS.load(AtomicOrdering::SeqCst), 4);
    }

    #[test]
    fn test_parallel_prefilter_failure_returns_error() {
        let data: Vec<u8> = (0..8192u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 1024,
            nthreads: 2,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            prefilter: Some(failing_prefilter),
            ..Default::default()
        };

        assert_eq!(
            compress(&data, &cparams),
            Err("Execution of prefilter function failed")
        );
    }

    #[test]
    fn test_parallel_decompression_reports_the_first_bad_block() {
        let data: Vec<u8> = (0..400_000u32).map(|i| (i / 9) as u8).collect();
        let cparams = CParams {
            typesize: 1,
            blocksize: 4096,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let mut chunk = compress(&data, &cparams).unwrap();
        let start_of_block = |chunk: &[u8], block: usize| {
            let entry = BLOSC_EXTENDED_HEADER_LENGTH + 4 * block;
            i32::from_le_bytes(chunk[entry..entry + 4].try_into().unwrap()) as usize
        };
        // The codec needs some time to fail for the first block; the size of the second one
        // is wrong already.
        let (first, second) = (start_of_block(&chunk, 0), start_of_block(&chunk, 1));
        chunk[first + 4..first + 40].fill(0xff);
        chunk[second..second + 4].copy_from_slice(&(-300i32).to_le_bytes());
        let expected = decompress(&chunk).unwrap_err();
        chunk[first..first + 4].copy_from_slice(&(-300i32).to_le_bytes());
        assert_ne!(decompress(&chunk).unwrap_err(), expected);
        chunk[first..first + 4].copy_from_slice(&((second - first - 4) as i32).to_le_bytes());
        for _ in 0..500 {
            assert_eq!(decompress_chunk_with_threads(&chunk, 8), Err(expected));
        }
    }

    #[test]
    fn test_parallel_prefilter_receives_worker_tid() {
        let _lock = PREFILTER_TID_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        PREFILTER_TID_MASK.store(0, AtomicOrdering::SeqCst);
        let data: Vec<u8> = (0..32768u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 1024,
            nthreads: 4,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            prefilter: Some(record_prefilter_tid),
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        assert_eq!(decompress(&compressed).unwrap(), data);
        assert!(PREFILTER_TID_MASK.load(AtomicOrdering::SeqCst).count_ones() > 1);
    }

    #[test]
    fn test_nofilter_incompressible_chunk_stays_regular_after_successful_compression() {
        let mut data = Vec::with_capacity(256 * 1024);
        let mut state = 0x1234_5678_u32;
        for i in 0..((256 * 1024) / 4) {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let noise = ((state >> 8) as f32 / 16_777_216.0 - 0.5) * 0.01;
            let x = (i as f32 * 0.01).sin() + (i as f32 * 0.001).sin() * 0.25 + noise;
            data.extend_from_slice(&x.to_le_bytes());
        }
        let cparams = CParams {
            compcode: BLOSC_BLOSCLZ,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(
            !header.memcpyed(),
            "C-Blosc2 does not convert a successfully compressed regular chunk to memcpy solely because it is larger"
        );

        let restored = decompress(&compressed).unwrap();
        assert_eq!(restored, data);
    }

    #[test]
    fn test_late_compressible_blocks_prevent_memcpy_fallback() {
        let blocksize = 4096;
        let mut data = Vec::with_capacity(blocksize * 8);
        let mut state = 0x1234_5678_u32;
        for _ in 0..blocksize {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            data.push((state >> 24) as u8);
        }
        data.extend(std::iter::repeat_n(0u8, blocksize * 7));
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: blocksize as i32,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(!header.memcpyed());
        assert_eq!(decompress(&compressed).unwrap(), data);
    }

    #[test]
    fn test_shuffle_literal_streams_stay_regular_like_c() {
        let mut data = Vec::with_capacity(64 * 1024);
        let mut state = 0x8765_4321_u32;
        for _ in 0..((64 * 1024) / 4) {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            data.extend_from_slice(&((state >> 16) as u8 as u32).to_le_bytes());
        }
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 4096,
            splitmode: BLOSC_ALWAYS_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(
            !header.memcpyed(),
            "C-Blosc2 stores literal streams inside regular shuffled blocks instead of converting the whole chunk to memcpy"
        );
        assert!(
            compressed.len() < BLOSC_EXTENDED_HEADER_LENGTH + data.len(),
            "shuffle should still let the zero byte streams compress"
        );
        assert_eq!(
            compressed[BLOSC2_CHUNK_FLAGS] & 0xe0,
            compcode_to_compformat(BLOSC_LZ4) << 5
        );
        assert_eq!(header.compcode(), BLOSC_LZ4);
        assert_eq!(chunk_compressor_library(&compressed), Some("LZ4"));
        assert_eq!(decompress(&compressed).unwrap(), data);
    }

    #[test]
    fn test_blosc2_setters_roundtrip_previous_values() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());

        // blosc2_set_nthreads mirrors C's global setter, including its
        // historical zero/negative return behavior.
        let n0 = blosc2_set_nthreads(3);
        let n1 = blosc2_set_nthreads(7);
        assert_eq!(n1, 3, "second set must see first set's value as previous");
        assert_eq!(blosc_get_nthreads(), 7);
        assert_eq!(blosc_set_nthreads(5), 7);
        assert_eq!(blosc2_get_nthreads(), 5);
        blosc2_set_nthreads(n0); // restore

        // blosc1_set_blocksize is a void setter in C.
        let b0 = blosc1_get_blocksize();
        blosc1_set_blocksize(16384);
        assert_eq!(blosc1_get_blocksize(), 16384);
        assert_eq!(blosc_get_blocksize(), 16384);
        blosc1_set_blocksize(8192);
        assert_eq!(blosc1_get_blocksize(), 8192);
        blosc_set_blocksize(4096);
        assert_eq!(blosc1_get_blocksize(), 4096);
        blosc1_set_blocksize(b0);

        // blosc1_set_splitmode is a void setter in C.
        let s0 = blosc1_get_splitmode();
        blosc1_set_splitmode(BLOSC_ALWAYS_SPLIT);
        assert_eq!(blosc1_get_splitmode(), BLOSC_ALWAYS_SPLIT);
        blosc_set_splitmode(BLOSC_AUTO_SPLIT);
        assert_eq!(blosc1_get_splitmode(), BLOSC_AUTO_SPLIT);
        blosc1_set_splitmode(BLOSC_NEVER_SPLIT);
        assert_eq!(blosc1_get_splitmode(), BLOSC_NEVER_SPLIT);
        blosc1_set_splitmode(s0);

        let compressor0 = blosc1_get_compressor_code();
        assert_eq!(blosc_set_compressor("lz4"), BLOSC_LZ4 as i32);
        assert_eq!(blosc_get_compressor(), Some("lz4"));
        assert_eq!(blosc_compname_to_compcode("zstd"), Some(BLOSC_ZSTD));
        assert_eq!(blosc_compcode_to_compname(BLOSC_ZLIB), Some("zlib"));
        assert!(blosc_list_compressors().contains("blosclz"));
        assert!(!blosc_get_version_string().is_empty());
        assert_eq!(blosc_get_complib_info("lz4").unwrap().0, BLOSC_LZ4_FORMAT);
        blosc1_set_compressor_code(compressor0);

        let sample = b"legacy alias roundtrip".repeat(16);
        let mut compressed = vec![0; sample.len() + BLOSC2_MAX_OVERHEAD + 128];
        let cbytes = blosc_compress(5, BLOSC_SHUFFLE, 1, &sample, &mut compressed).unwrap();
        let mut restored = vec![0; sample.len()];
        assert_eq!(
            blosc_decompress(&compressed[..cbytes], &mut restored).unwrap(),
            sample.len()
        );
        assert_eq!(restored, sample);

        let current = blosc2_get_nthreads();
        assert!(current > 0);
        assert_eq!(blosc2_set_nthreads(3), current);
        for nthreads in [0, -1, i16::MIN] {
            assert_eq!(
                blosc2_set_nthreads(nthreads),
                BLOSC2_ERROR_INVALID_PARAM as i16
            );
            assert_eq!(blosc2_get_nthreads(), 3);
        }
        let _ = blosc2_set_nthreads(n0);

        let default_cparams = blosc2_get_blosc2_cparams_defaults();
        assert_eq!(default_cparams.compcode, CParams::default().compcode);
        assert_eq!(default_cparams.clevel, CParams::default().clevel);
        assert_eq!(default_cparams.typesize, CParams::default().typesize);
        let default_dparams = blosc2_get_blosc2_dparams_defaults();
        assert_eq!(default_dparams.nthreads, DParams::default().nthreads);
        assert_eq!(default_dparams.typesize, DParams::default().typesize);
    }

    #[test]
    fn test_thread_pool_cache_reuses_same_pool_for_same_thread_count() {
        // A private cache, because other tests use the global one at the same time.
        let cache = Mutex::new(Vec::new());
        let pool_a = thread_pool_from(&cache, 4).expect("expected cached thread pool");
        let pool_b = thread_pool_from(&cache, 4).expect("expected cached thread pool");
        assert!(Arc::ptr_eq(&pool_a, &pool_b));

        let pool_c = thread_pool_from(&cache, 2).expect("expected cached thread pool");
        assert!(!Arc::ptr_eq(&pool_a, &pool_c));
    }

    // One pool per job count would not fit in the cache and be started over and over.
    #[test]
    fn test_varying_job_counts_reuse_cached_thread_pools() {
        let requested = 20;
        let usable = usable_nthreads(requested);
        if usable < 2 {
            return;
        }
        let cache = Mutex::new(Vec::new());
        let get = |jobs| thread_pool_for_jobs_from(&cache, requested, jobs);
        let first: Vec<_> = (2..=30).map(|jobs| get(jobs).unwrap()).collect();
        for (jobs, (pool, threads)) in (2..=30).zip(&first) {
            assert_eq!(*threads as usize, jobs.min(usable as usize));
            let size = pool.current_num_threads();
            assert!((*threads as usize..=usable as usize).contains(&size));
            assert!(Arc::ptr_eq(pool, &get(jobs).unwrap().0), "{jobs} jobs");
        }
        assert!(get(1).is_none());
        assert!(thread_pool_for_jobs_from(&cache, 1, 20).is_none());
    }

    #[test]
    fn test_thread_pool_cache_keeps_the_most_recently_used_pools() {
        let cache = Mutex::new(Vec::new());
        for nthreads in 2..=9 {
            // Used every time, so never evicted.
            thread_pool_from(&cache, 2).unwrap();
            thread_pool_from(&cache, nthreads).unwrap();
        }
        let counts: Vec<i16> = lock_thread_pools(&cache).iter().map(|p| p.0).collect();
        assert_eq!(counts, [7, 8, 2, 9]);
        assert_eq!(counts.len(), MAX_CACHED_THREAD_POOLS);
    }

    #[test]
    fn test_free_cached_resources_works_while_a_thread_ends() {
        static OUTCOMES: Mutex<Vec<bool>> = Mutex::new(Vec::new());
        struct FreeOnDrop;
        impl Drop for FreeOnDrop {
            fn drop(&mut self) {
                // Caught, since a panic in here would end the whole process.
                let result = std::panic::catch_unwind(free_cached_resources);
                OUTCOMES.lock().unwrap().push(result.is_ok());
            }
        }
        thread_local! {
            static GUARD: FreeOnDrop = const { FreeOnDrop };
        }
        fn use_buffers() {
            let data = noisy_bytes(4096);
            let chunk = compress(&data, &CParams::default()).unwrap();
            assert!(decompress(&chunk).unwrap() == data);
        }
        // Thread-local values can be dropped in either order.
        for guard_first in [true, false] {
            std::thread::spawn(move || {
                if guard_first {
                    GUARD.with(|_| ());
                }
                use_buffers();
                GUARD.with(|_| ());
            })
            .join()
            .unwrap();
        }
        assert_eq!(*OUTCOMES.lock().unwrap(), [true, true]);
    }

    #[test]
    fn test_free_cached_resources_clears_thread_pool_cache() {
        let pool_a = thread_pool_from(THREAD_POOLS.get(), 3).expect("expected cached thread pool");
        free_cached_resources();
        let pool_b = thread_pool_from(THREAD_POOLS.get(), 3).expect("expected fresh thread pool");
        assert!(!Arc::ptr_eq(&pool_a, &pool_b));
    }

    thread_local! {
        static LOOP_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    static LOOP_MAX_TID: AtomicI32 = AtomicI32::new(0);

    fn loop_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
        LOOP_MAX_TID.fetch_max(params.tid, AtomicOrdering::SeqCst);
        params.output.copy_from_slice(params.input);
        0
    }

    fn loop_postfilter(params: &mut PostfilterParams<'_>) -> i32 {
        LOOP_MAX_TID.fetch_max(params.tid, AtomicOrdering::SeqCst);
        params.output.copy_from_slice(params.input);
        0
    }

    // A worker that waits for another pool runs further items of the loop on top of the
    // current one, which overflowed the stack for long loops.
    #[test]
    fn test_calls_from_rayon_loops_do_not_nest() {
        let data: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            typesize: 4,
            blocksize: 2048,
            nthreads: 2,
            prefilter: Some(loop_prefilter),
            ..Default::default()
        };
        let dparams = DParams {
            nthreads: 2,
            postfilter: Some(loop_postfilter),
            ..Default::default()
        };
        let blocks: Vec<&[u8]> = data.chunks(2048).collect();
        let chunk = compress(&data, &cparams).unwrap();
        let memcpyed = compress(
            &data,
            &CParams {
                clevel: 0,
                ..cparams.clone()
            },
        )
        .unwrap();
        let mut schunk = crate::schunk::Schunk::new(cparams.clone(), dparams.clone());
        for _ in 0..4 {
            schunk.append_buffer(&data).unwrap();
        }

        let compress_one = || assert!(compress(&data, &cparams).unwrap() == chunk);
        let compress_all = || assert_eq!(compress_many(&blocks, &cparams).unwrap().len(), 8);
        let compress_vl = || assert!(compress_vl_blocks(&blocks, &cparams).is_ok());
        let decompress_one = || assert!(decompress_with_dparams(&chunk, &dparams).unwrap() == data);
        let postfilter_memcpyed =
            || assert!(decompress_with_dparams(&memcpyed, &dparams).unwrap() == data);
        let decompress_all = || assert_eq!(schunk.decompress_all().unwrap().len(), 4 * data.len());
        let calls: [(&str, &(dyn Fn() + Sync)); 6] = [
            ("compress", &compress_one),
            ("compress_many", &compress_all),
            ("compress_vl_blocks", &compress_vl),
            ("decompress", &decompress_one),
            ("memcpyed postfilter", &postfilter_memcpyed),
            ("decompress_all", &decompress_all),
        ];

        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        LOOP_MAX_TID.store(0, AtomicOrdering::SeqCst);
        for (name, call) in calls {
            // Few enough items that even full nesting fits on a default stack.
            let max_depth = pool.install(|| {
                (0..200)
                    .into_par_iter()
                    .map(|_| {
                        let depth = LOOP_DEPTH.get() + 1;
                        LOOP_DEPTH.set(depth);
                        call();
                        LOOP_DEPTH.set(depth - 1);
                        depth
                    })
                    .max()
            });
            assert_eq!(max_depth, Some(1), "{name}");
        }
        // The indices of the caller's own pool must not leak into the callbacks.
        assert_eq!(LOOP_MAX_TID.load(AtomicOrdering::SeqCst), 0);
    }

    #[test]
    fn test_copy_with_threads_copies_everything() {
        for len in [
            0,
            1,
            PARALLEL_COPY_MIN_BYTES - 1,
            PARALLEL_COPY_MIN_BYTES,
            2 * PARALLEL_COPY_MIN_BYTES + 77,
        ] {
            let src = noisy_bytes(len);
            for nthreads in [1, 2, 3, 8] {
                let mut dest = vec![0; len];
                copy_with_threads(&src, &mut dest, nthreads);
                assert!(dest == src, "{len} bytes, {nthreads} threads");
            }
        }
    }

    // Fuzz-style: mutate every byte of the first 32 (header) and ensure public
    // decompress/validate/getitem entry points return Err instead of panicking.
    #[test]
    fn test_header_mutation_never_panics() {
        let data: Vec<u8> = (0..2048u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let good = compress(&data, &cparams).unwrap();
        let header_bytes = 32.min(good.len());

        for i in 0..header_bytes {
            for v in [0u8, 0xff, 0x7f, 0x80, 0xAA, 0x55] {
                let mut bad = good.clone();
                bad[i] = v;
                // None of these must panic — they must return a Result.
                let _ = std::panic::catch_unwind(|| decompress(&bad))
                    .unwrap_or_else(|_| panic!("decompress panicked at byte={i} val={v:#x}"));
                let _ = std::panic::catch_unwind(|| validate_chunk(&bad))
                    .unwrap_or_else(|_| panic!("validate_chunk panicked at byte={i} val={v:#x}"));
                let _ = std::panic::catch_unwind(|| chunk_sizes(&bad))
                    .unwrap_or_else(|_| panic!("chunk_sizes panicked at byte={i} val={v:#x}"));
                let _ = std::panic::catch_unwind(|| chunk_metainfo(&bad))
                    .unwrap_or_else(|_| panic!("chunk_metainfo panicked at byte={i} val={v:#x}"));
                let _ = std::panic::catch_unwind(|| getitem(&bad, 10, 5))
                    .unwrap_or_else(|_| panic!("getitem panicked at byte={i} val={v:#x}"));
            }
        }
    }

    #[test]
    fn test_body_mutation_never_panics() {
        let data: Vec<u8> = (0..2048u32).flat_map(|i| i.to_le_bytes()).collect();
        // Mix of codecs and filter combinations — exercises different
        // decompression paths (splits, shuffle, bitshuffle, memcpy fallback).
        let cparam_matrix = [
            (BLOSC_LZ4, BLOSC_SHUFFLE, BLOSC_NEVER_SPLIT),
            (BLOSC_LZ4, BLOSC_BITSHUFFLE, BLOSC_ALWAYS_SPLIT),
            (BLOSC_BLOSCLZ, BLOSC_SHUFFLE, BLOSC_FORWARD_COMPAT_SPLIT),
            (BLOSC_ZSTD, BLOSC_NOFILTER, BLOSC_NEVER_SPLIT),
            (BLOSC_ZLIB, BLOSC_BITSHUFFLE, BLOSC_NEVER_SPLIT),
        ];
        // Simple deterministic PRNG — xorshift — so the test is reproducible
        // without pulling in a dependency.
        let mut state: u64 = 0xdead_beef_cafe_babe;
        let mut rand_u32 = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u32
        };

        for (codec, filter, split) in cparam_matrix {
            let cparams = CParams {
                compcode: codec,
                clevel: 5,
                typesize: 4,
                splitmode: split,
                filters: [0, 0, 0, 0, 0, filter],
                ..Default::default()
            };
            let good = match compress(&data, &cparams) {
                Ok(c) => c,
                Err(_) => continue, // skip if compression not available
            };

            for _ in 0..200 {
                let mut bad = good.clone();
                // Flip 1..=4 random bytes anywhere in the chunk.
                let n = (rand_u32() % 4 + 1) as usize;
                for _ in 0..n {
                    let idx = rand_u32() as usize % bad.len();
                    bad[idx] ^= (rand_u32() & 0xFF) as u8;
                }
                // None of these must panic.
                let _ = std::panic::catch_unwind(|| decompress(&bad)).unwrap_or_else(|_| {
                    panic!("decompress panicked for codec={codec} filter={filter}")
                });
                let _ = std::panic::catch_unwind(|| validate_chunk(&bad)).unwrap_or_else(|_| {
                    panic!("validate_chunk panicked for codec={codec} filter={filter}")
                });
                let _ = std::panic::catch_unwind(|| getitem(&bad, 0, 10)).unwrap_or_else(|_| {
                    panic!("getitem panicked for codec={codec} filter={filter}")
                });
            }
        }
    }

    #[test]
    fn test_truncation_never_panics() {
        let data: Vec<u8> = (0..2048u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let good = compress(&data, &cparams).unwrap();

        let mut cuts: Vec<usize> = (0..=good.len()).collect();
        cuts.extend_from_slice(&[0, 1, 3, 15, 16, 17, 31, 32, 33]);
        cuts.sort();
        cuts.dedup();

        for &take in &cuts {
            if take > good.len() {
                continue;
            }
            let bad = &good[..take];
            let _ = std::panic::catch_unwind(|| decompress(bad))
                .unwrap_or_else(|_| panic!("decompress panicked at truncation={take}"));
            let _ = std::panic::catch_unwind(|| validate_chunk(bad))
                .unwrap_or_else(|_| panic!("validate_chunk panicked at truncation={take}"));
            let _ = std::panic::catch_unwind(|| chunk_sizes(bad))
                .unwrap_or_else(|_| panic!("chunk_sizes panicked at truncation={take}"));
            let _ = std::panic::catch_unwind(|| getitem(bad, 0, 1))
                .unwrap_or_else(|_| panic!("getitem panicked at truncation={take}"));
        }
    }

    #[test]
    fn test_compress_all_codecs() {
        let data: Vec<u8> = b"Test data for compression with various codecs and filters! "
            .iter()
            .cycle()
            .take(50000)
            .copied()
            .collect();

        let codecs = vec![
            BLOSC_BLOSCLZ,
            BLOSC_LZ4,
            BLOSC_LZ4HC,
            BLOSC_ZLIB,
            BLOSC_ZSTD,
        ];

        for compcode in codecs {
            let cparams = CParams {
                compcode,
                clevel: 5,
                typesize: 1,
                splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            };

            let compressed = compress(&data, &cparams).unwrap();
            let decompressed = decompress(&compressed).unwrap();
            assert_eq!(
                data, decompressed,
                "Roundtrip failed for compcode={compcode}"
            );
        }
    }

    #[test]
    fn test_disposable_prefilter_failure_discards_output() {
        let data: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 1024,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            prefilter: Some(disposable_failing_prefilter),
            prefilter_output_is_disposable: true,
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        assert_eq!(decompress(&compressed).unwrap(), vec![0; data.len()]);
    }

    #[test]
    fn test_disposable_prefilter_success_discards_output_like_c() {
        let data: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 1024,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            prefilter: Some(disposable_success_prefilter),
            prefilter_output_is_disposable: true,
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        assert_eq!(decompress(&compressed).unwrap(), vec![0; data.len()]);
    }

    #[test]
    fn test_compress_empty() {
        let cparams = CParams {
            compcode: BLOSC_ZSTD,
            ..Default::default()
        };
        let compressed = compress(&[], &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(header.memcpyed());
        assert_eq!(compressed[BLOSC2_CHUNK_FLAGS] & 0xe0, 0);
        assert_eq!(header.compcode(), BLOSC_BLOSCLZ);
        assert_eq!(chunk_compressor_library(&compressed), Some("BloscLZ"));
        let decompressed = decompress(&compressed).unwrap();
        assert!(decompressed.is_empty());
    }

    #[test]
    fn test_zero_byte_chunks_still_validate_special_flags() {
        let empty = compress(&[], &CParams::default()).unwrap();
        assert_eq!(decompress(&empty).unwrap(), Vec::<u8>::new());

        let mut zero_special_value = empty.clone();
        zero_special_value[BLOSC2_CHUNK_BLOSC2_FLAGS] = BLOSC2_SPECIAL_VALUE << 4;
        assert_eq!(
            validate_chunk(&zero_special_value),
            Err("Invalid special value typesize")
        );
        assert_eq!(
            decompress(&zero_special_value),
            Err("Invalid special value typesize")
        );

        let mut zero_unknown_special = empty;
        zero_unknown_special[BLOSC2_CHUNK_BLOSC2_FLAGS] = 0xf0;
        assert_eq!(
            validate_chunk(&zero_unknown_special),
            Err("Unknown special value type")
        );
        assert_eq!(
            decompress(&zero_unknown_special),
            Err("Unknown special value type")
        );
    }

    #[test]
    fn test_invalid_compression_params_return_errors() {
        let data = [1u8, 2, 3, 4];

        for typesize in [0, -1, BLOSC2_MAXTYPESIZE as i32 + 1] {
            let cparams = CParams {
                typesize,
                ..Default::default()
            };
            assert!(compress(&data, &cparams).is_err());
        }

        let bad_cases = [
            CParams {
                clevel: 10,
                ..Default::default()
            },
            CParams {
                blocksize: -1,
                ..Default::default()
            },
            CParams {
                compcode: 99,
                ..Default::default()
            },
            CParams {
                filters: [0, 0, 0, 0, 0, 99],
                ..Default::default()
            },
            CParams {
                nthreads: 0,
                ..Default::default()
            },
        ];

        for cparams in bad_cases {
            assert!(compress(&data, &cparams).is_err());
        }
        let forward_compatible_split = CParams {
            splitmode: 99,
            ..Default::default()
        };
        assert!(compress(&data, &forward_compatible_split).is_ok());
    }

    #[test]
    fn test_large_typesize_normalizes_to_byte_stream() {
        let data: Vec<u8> = (0..4096).map(|idx| (idx % 251) as u8).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: BLOSC_MAX_TYPESIZE as i32 + 1,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert_eq!(header.typesize, 1);
        assert_eq!(decompress(&compressed).unwrap(), data);
    }

    #[test]
    fn test_malformed_headers_return_errors() {
        let data: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 256,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let chunk = compress(&data, &cparams).unwrap();

        let header = ChunkHeader::read(&chunk).unwrap();
        assert!(header.nblocks() > 1);
        let header_len = header.header_len();
        let first_bstart = chunk[header_len..header_len + 4].to_vec();
        let mut duplicate_bstart = chunk.clone();
        duplicate_bstart[header_len + 4..header_len + 8].copy_from_slice(&first_bstart);
        assert!(validate_chunk(&duplicate_bstart).is_err());
        assert!(decompress(&duplicate_bstart).is_err());
        assert!(replace_aligned_blocks(&duplicate_bstart, 0, &data[..4], &cparams).is_err());

        let mut negative_nbytes = chunk.clone();
        negative_nbytes[4..8].copy_from_slice(&(-1i32).to_le_bytes());
        assert!(decompress(&negative_nbytes).is_err());

        let mut zero_blocksize = chunk.clone();
        zero_blocksize[8..12].copy_from_slice(&0i32.to_le_bytes());
        assert!(decompress(&zero_blocksize).is_err());

        let mut unsupported_filter = chunk.clone();
        unsupported_filter[BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        assert!(decompress(&unsupported_filter).is_err());

        let mut reserved_compformat = chunk.clone();
        reserved_compformat[BLOSC2_CHUNK_FLAGS] =
            (reserved_compformat[BLOSC2_CHUNK_FLAGS] & !0xe0) | (2 << 5);
        assert!(validate_chunk(&reserved_compformat).is_err());
        assert!(decompress(&reserved_compformat).is_err());

        let memcpy = compress(
            &data,
            &CParams {
                compcode: BLOSC_ZSTD,
                clevel: 0,
                typesize: 4,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(chunk_compressor_library(&memcpy), Some("BloscLZ"));
        let mut memcpy_bad_filter = memcpy.clone();
        memcpy_bad_filter[BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        assert!(validate_chunk(&memcpy_bad_filter).is_ok());
        assert_eq!(decompress(&memcpy_bad_filter).unwrap(), data);

        let special_zero = compress(
            &[0u8; 4096],
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();
        for compformat in [5, BLOSC_UDCODEC_FORMAT] {
            let mut mutated_memcpy = memcpy.clone();
            mutated_memcpy[BLOSC2_CHUNK_FLAGS] =
                (mutated_memcpy[BLOSC2_CHUNK_FLAGS] & !0xe0) | (compformat << 5);
            assert!(validate_chunk(&mutated_memcpy).is_ok());
            assert_eq!(decompress(&mutated_memcpy).unwrap(), data);

            let mut mutated_special = special_zero.clone();
            mutated_special[BLOSC2_CHUNK_FLAGS] =
                (mutated_special[BLOSC2_CHUNK_FLAGS] & !0xe0) | (compformat << 5);
            assert!(validate_chunk(&mutated_special).is_ok());
            assert_eq!(decompress(&mutated_special).unwrap(), vec![0u8; 4096]);
        }

        let mut bad_nan_special = chunk.clone();
        bad_nan_special[BLOSC2_CHUNK_TYPESIZE] = 2;
        bad_nan_special[BLOSC2_CHUNK_BLOSC2_FLAGS] = BLOSC2_SPECIAL_NAN << 4;
        assert!(decompress(&bad_nan_special).is_err());

        let mut future_compatible = chunk.clone();
        future_compatible[BLOSC2_CHUNK_VERSION] = BLOSC2_VERSION_FORMAT + 1;
        future_compatible[BLOSC2_CHUNK_BLOSC2_FLAGS2] = 0;
        assert_eq!(decompress(&future_compatible).unwrap(), data);

        let blocks: [&[u8]; 2] = [b"future-vl-alpha", b"future-vl-beta"];
        let mut future_vl_compatible = vlcompress(&blocks, &CParams::default()).unwrap();
        future_vl_compatible[BLOSC2_CHUNK_VERSION] = BLOSC2_VERSION_FORMAT + 1;
        assert_eq!(
            vldecompress(&future_vl_compatible).unwrap(),
            blocks
                .iter()
                .map(|block| block.to_vec())
                .collect::<Vec<_>>()
        );

        let mut future_unknown_flags2 = chunk.clone();
        future_unknown_flags2[BLOSC2_CHUNK_VERSION] = BLOSC2_VERSION_FORMAT + 1;
        future_unknown_flags2[BLOSC2_CHUNK_BLOSC2_FLAGS2] = 0x80;
        assert!(decompress(&future_unknown_flags2).is_err());

        for (flag_offset, flag) in [
            (BLOSC2_CHUNK_BLOSC2_FLAGS, BLOSC2_USEDICT),
            (BLOSC2_CHUNK_BLOSC2_FLAGS, BLOSC2_INSTR_CODEC),
            (BLOSC2_CHUNK_BLOSC2_FLAGS, BLOSC2_LAZY_CHUNK),
            (BLOSC2_CHUNK_BLOSC2_FLAGS2, BLOSC2_VL_BLOCKS),
        ] {
            let mut unsupported = chunk.clone();
            unsupported[flag_offset] |= flag;
            assert!(decompress(&unsupported).is_err());
        }

        let mut oversized_cbytes = chunk.clone();
        oversized_cbytes[12..16].copy_from_slice(&((chunk.len() + 1) as i32).to_le_bytes());
        assert!(decompress(&oversized_cbytes).is_err());

        let mut understated_cbytes = chunk.clone();
        understated_cbytes[12..16].copy_from_slice(&((chunk.len() - 1) as i32).to_le_bytes());
        assert!(decompress(&understated_cbytes).is_err());

        let mut negative_bstart = chunk.clone();
        negative_bstart[BLOSC_EXTENDED_HEADER_LENGTH..BLOSC_EXTENDED_HEADER_LENGTH + 4]
            .copy_from_slice(&(-1i32).to_le_bytes());
        assert!(decompress(&negative_bstart).is_err());

        let data_two_blocks: Vec<u8> = (0..8192)
            .map(|i: usize| (i.wrapping_mul(31).wrapping_add(7) % 251) as u8)
            .collect();
        let cparams_two_blocks = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 4096,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut bad_block_boundary = compress(&data_two_blocks, &cparams_two_blocks).unwrap();
        assert!(!ChunkHeader::read(&bad_block_boundary).unwrap().memcpyed());
        let second_bstart_pos = BLOSC_EXTENDED_HEADER_LENGTH + 4;
        let second_bstart = i32::from_le_bytes(
            bad_block_boundary[second_bstart_pos..second_bstart_pos + 4]
                .try_into()
                .unwrap(),
        );
        bad_block_boundary[second_bstart_pos..second_bstart_pos + 4]
            .copy_from_slice(&(second_bstart + 1).to_le_bytes());
        assert!(decompress(&bad_block_boundary).is_err());

        let payload = [1u8, 2, 3, 4];
        let mut bad_memcpyed = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH + payload.len()];
        let header = ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: 1,
            flags: BLOSC_DOSHUFFLE | BLOSC_MEMCPYED | BLOSC_DOBITSHUFFLE,
            typesize: 1,
            nbytes: payload.len() as i32,
            blocksize: payload.len() as i32,
            cbytes: (BLOSC_EXTENDED_HEADER_LENGTH + payload.len() - 1) as i32,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        header.write(&mut bad_memcpyed[..BLOSC_EXTENDED_HEADER_LENGTH]);
        bad_memcpyed[BLOSC_EXTENDED_HEADER_LENGTH..].copy_from_slice(&payload);
        assert!(decompress(&bad_memcpyed).is_err());

        assert!(decompress_with_threads(&chunk, 0).is_err());
    }

    #[test]
    fn test_special_value_repeats_payload() {
        let repeated = 0xA1B2C3D4u32.to_le_bytes();
        let typesize = repeated.len();
        let nitems = 10usize;
        let mut chunk = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH + typesize];
        let header = ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: 1,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
            typesize: typesize as u8,
            nbytes: (nitems * typesize) as i32,
            blocksize: (nitems * typesize) as i32,
            cbytes: chunk.len() as i32,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            blosc2_flags: BLOSC2_SPECIAL_VALUE << 4,
            ..Default::default()
        };
        header.write(&mut chunk[..BLOSC_EXTENDED_HEADER_LENGTH]);
        chunk[BLOSC_EXTENDED_HEADER_LENGTH..].copy_from_slice(&repeated);

        let decompressed = decompress(&chunk).unwrap();
        for item in decompressed.chunks_exact(typesize) {
            assert_eq!(item, repeated);
        }

        let mut truncated = chunk.clone();
        truncated[12..16].copy_from_slice(&(BLOSC_EXTENDED_HEADER_LENGTH as i32).to_le_bytes());
        assert!(decompress(&truncated).is_err());
    }

    #[test]
    fn test_public_special_chunk_constructors() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _typesize = EnvGuard::remove("BLOSC_TYPESIZE");
        let _blocksize = EnvGuard::remove("BLOSC_BLOCKSIZE");

        let zero = blosc2_chunk_zeros(16, 4).unwrap();
        let zero_header = ChunkHeader::read(&zero).unwrap();
        assert_eq!(zero_header.special_type(), BLOSC2_SPECIAL_ZERO);
        assert_eq!(zero_header.cbytes as usize, BLOSC_EXTENDED_HEADER_LENGTH);
        assert_eq!(decompress(&zero).unwrap(), vec![0u8; 16]);

        let nans = blosc2_chunk_nans(16, 8).unwrap();
        let nan_header = ChunkHeader::read(&nans).unwrap();
        assert_eq!(nan_header.special_type(), BLOSC2_SPECIAL_NAN);
        for item in decompress(&nans).unwrap().chunks_exact(8) {
            assert!(f64::from_le_bytes(item.try_into().unwrap()).is_nan());
        }

        let repeated = blosc2_chunk_repeatval(12, &[1, 2, 3]).unwrap();
        let repeated_header = ChunkHeader::read(&repeated).unwrap();
        assert_eq!(repeated_header.special_type(), BLOSC2_SPECIAL_VALUE);
        assert_eq!(
            repeated_header.cbytes as usize,
            BLOSC_EXTENDED_HEADER_LENGTH + 3
        );
        assert_eq!(decompress(&repeated).unwrap(), [1, 2, 3].repeat(4));

        let uninit = blosc2_chunk_uninit(8, 2).unwrap();
        let uninit_header = ChunkHeader::read(&uninit).unwrap();
        assert_eq!(uninit_header.special_type(), BLOSC2_SPECIAL_UNINIT);
        assert_eq!(decompress(&uninit).unwrap(), vec![0u8; 8]);

        let mut dest = vec![0xAA; 8];
        assert_eq!(decompress_into(&uninit, &mut dest).unwrap(), 8);
        assert_eq!(dest, vec![0xAA; 8]);

        let mut dest = vec![0xAA; 8];
        assert_eq!(
            decompress_into_with_threads(&uninit, &mut dest, 2).unwrap(),
            8
        );
        assert_eq!(dest, vec![0xAA; 8]);

        let blocked_uninit = blosc2_chunk_uninit_with_cparams(
            16,
            &CParams {
                typesize: 1,
                blocksize: 4,
                ..Default::default()
            },
        )
        .unwrap();
        let mut dest = vec![0xAA; 16];
        let dparams = DParams {
            block_maskout: Some(vec![false, true, false, true]),
            ..Default::default()
        };
        assert_eq!(
            decompress_into_with_dparams(&blocked_uninit, &mut dest, &dparams).unwrap(),
            16
        );
        assert_eq!(&dest[..4], &[0xAA; 4]);
        assert_eq!(&dest[4..8], &[0xAA; 4]);
        assert_eq!(&dest[8..12], &[0xAA; 4]);
        assert_eq!(&dest[12..], &[0xAA; 4]);

        assert!(blosc2_chunk_zeros(10, 4).is_err());
        let nans_u16 = blosc2_chunk_nans(16, 2).unwrap();
        let nans_u16_header = ChunkHeader::read(&nans_u16).unwrap();
        assert_eq!(nans_u16_header.special_type(), BLOSC2_SPECIAL_NAN);
        assert_eq!(nans_u16_header.typesize, 2);
        assert_eq!(
            decompress(&nans_u16),
            Err("NaN special only valid for 4 or 8 byte types")
        );
        assert!(blosc2_chunk_repeatval(2, &[1, 2, 3]).is_err());
    }

    #[test]
    fn test_special_chunk_c_adapters() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _clevel = EnvGuard::remove("BLOSC_CLEVEL");
        let _shuffle = EnvGuard::remove("BLOSC_SHUFFLE");
        let _typesize = EnvGuard::remove("BLOSC_TYPESIZE");
        let _blocksize = EnvGuard::remove("BLOSC_BLOCKSIZE");
        let _nthreads = EnvGuard::remove("BLOSC_NTHREADS");
        let _splitmode = EnvGuard::remove("BLOSC_SPLITMODE");
        let _compressor = EnvGuard::remove("BLOSC_COMPRESSOR");
        let cparams = CParams {
            typesize: 4,
            ..Default::default()
        };
        let mut dest = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH + 4];

        let zero_len = blosc2_chunk_zeros_c(cparams.clone(), 16, &mut dest, 32);
        assert_eq!(zero_len, BLOSC_EXTENDED_HEADER_LENGTH as i32);
        assert_eq!(
            ChunkHeader::read(&dest[..zero_len as usize])
                .unwrap()
                .special_type(),
            BLOSC2_SPECIAL_ZERO
        );
        assert_eq!(
            decompress(&dest[..zero_len as usize]).unwrap(),
            vec![0u8; 16]
        );

        let uninit_len = blosc2_chunk_uninit_c(cparams.clone(), 16, &mut dest, 32);
        assert_eq!(uninit_len, BLOSC_EXTENDED_HEADER_LENGTH as i32);
        assert_eq!(
            ChunkHeader::read(&dest[..uninit_len as usize])
                .unwrap()
                .special_type(),
            BLOSC2_SPECIAL_UNINIT
        );

        let nan_len = blosc2_chunk_nans_c(cparams.clone(), 16, &mut dest, 32);
        assert_eq!(nan_len, BLOSC_EXTENDED_HEADER_LENGTH as i32);
        assert_eq!(
            ChunkHeader::read(&dest[..nan_len as usize])
                .unwrap()
                .special_type(),
            BLOSC2_SPECIAL_NAN
        );

        let repeated = [1, 2, 3, 4];
        let repeat_len = blosc2_chunk_repeatval_c(cparams.clone(), 16, &mut dest, 36, &repeated);
        assert_eq!(repeat_len, (BLOSC_EXTENDED_HEADER_LENGTH + 4) as i32);
        assert_eq!(
            decompress(&dest[..repeat_len as usize]).unwrap(),
            repeated.repeat(4)
        );
        // C makes a chunk here that neither library can read.
        let before = dest.clone();
        assert_eq!(
            blosc2_chunk_repeatval_c(cparams.clone(), 0, &mut dest, 36, &repeated),
            BLOSC2_ERROR_DATA
        );
        assert_eq!(dest, before);
        assert!(blosc2_chunk_repeatval(0, &repeated).is_err());
        assert!(blosc2_chunk_repeatval_with_cparams(0, &repeated, &cparams).is_err());

        let short_len = (BLOSC_EXTENDED_HEADER_LENGTH - 1) as i32;
        assert_eq!(
            blosc2_chunk_zeros_c(cparams.clone(), 16, &mut dest, short_len),
            BLOSC2_ERROR_DATA
        );
        assert_eq!(
            blosc2_chunk_zeros_c(cparams.clone(), 16, &mut dest, -1),
            BLOSC2_ERROR_DATA
        );
        assert_eq!(
            blosc2_chunk_repeatval_c(cparams.clone(), 16, &mut dest, 32, &repeated),
            BLOSC2_ERROR_DATA
        );
        assert_eq!(
            blosc2_chunk_zeros_c(cparams.clone(), 10, &mut dest, 32),
            BLOSC2_ERROR_DATA
        );
        let negative_zero_len = blosc2_chunk_zeros_c(cparams.clone(), -1, &mut dest, 32);
        assert_eq!(negative_zero_len, BLOSC_EXTENDED_HEADER_LENGTH as i32);
        let negative_zero_header = ChunkHeader::read_minimal(&dest[..negative_zero_len as usize])
            .expect("negative zero special header should be written");
        assert_eq!(negative_zero_header.nbytes, -1);
        assert_eq!(negative_zero_header.blocksize, 1);
        assert_eq!(dest[BLOSC2_CHUNK_BLOSC2_FLAGS], BLOSC2_SPECIAL_ZERO << 4);
        assert_eq!(
            blosc2_chunk_uninit_c(cparams.clone(), -1, &mut dest, 32),
            BLOSC2_ERROR_DATA
        );
        assert_eq!(
            blosc2_chunk_nans_c(cparams.clone(), -1, &mut dest, 32),
            BLOSC2_ERROR_DATA
        );
        assert_eq!(
            blosc2_chunk_repeatval_c(cparams.clone(), -1, &mut dest, 36, &repeated),
            BLOSC2_ERROR_DATA
        );
        let negative_uninit_len = blosc2_chunk_uninit_c(cparams.clone(), -4, &mut dest, 32);
        assert_eq!(negative_uninit_len, BLOSC_EXTENDED_HEADER_LENGTH as i32);
        let negative_uninit_header =
            ChunkHeader::read_minimal(&dest[..negative_uninit_len as usize])
                .expect("negative uninit special header should be written");
        assert_eq!(negative_uninit_header.nbytes, -4);
        assert_eq!(dest[BLOSC2_CHUNK_BLOSC2_FLAGS], BLOSC2_SPECIAL_UNINIT << 4);
        let negative_nan_len = blosc2_chunk_nans_c(cparams.clone(), -4, &mut dest, 32);
        assert_eq!(negative_nan_len, BLOSC_EXTENDED_HEADER_LENGTH as i32);
        let negative_nan_header = ChunkHeader::read_minimal(&dest[..negative_nan_len as usize])
            .expect("negative NaN special header should be written");
        assert_eq!(negative_nan_header.nbytes, -4);
        assert_eq!(dest[BLOSC2_CHUNK_BLOSC2_FLAGS], BLOSC2_SPECIAL_NAN << 4);
        let negative_repeat_len =
            blosc2_chunk_repeatval_c(cparams.clone(), -4, &mut dest, 36, &repeated);
        assert_eq!(
            negative_repeat_len,
            (BLOSC_EXTENDED_HEADER_LENGTH + repeated.len()) as i32
        );
        let negative_repeat_header =
            ChunkHeader::read_minimal(&dest[..negative_repeat_len as usize])
                .expect("negative repeat-value special header should be written");
        assert_eq!(negative_repeat_header.nbytes, -4);
        assert_eq!(dest[BLOSC2_CHUNK_BLOSC2_FLAGS], BLOSC2_SPECIAL_VALUE << 4);
        assert_eq!(
            &dest[BLOSC_EXTENDED_HEADER_LENGTH..negative_repeat_len as usize],
            repeated
        );
        assert_eq!(
            blosc2_chunk_repeatval_c(cparams.clone(), 16, &mut dest, 36, &[1, 2]),
            BLOSC2_ERROR_DATA
        );
        let mut invalid_filter = cparams;
        invalid_filter.filters[BLOSC2_MAX_FILTERS - 1] = BLOSC2_GLOBAL_REGISTERED_FILTERS_START - 1;
        assert_eq!(
            blosc2_chunk_zeros_c(invalid_filter, 16, &mut dest, 32),
            BLOSC2_ERROR_NULL_POINTER
        );
    }

    #[test]
    fn test_special_chunk_constructors_with_cparams_honor_context_overrides() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_blocksize = blosc1_get_blocksize();
        let _typesize = EnvGuard::set("BLOSC_TYPESIZE", "4");
        let _blocksize = EnvGuard::set("BLOSC_BLOCKSIZE", "64");

        let cparams = CParams {
            typesize: 2,
            blocksize: 32,
            ..Default::default()
        };
        let zero = blosc2_chunk_zeros_with_cparams(128, &cparams).unwrap();
        let zero_header = ChunkHeader::read(&zero).unwrap();
        assert_eq!(zero_header.special_type(), BLOSC2_SPECIAL_ZERO);
        assert_eq!(zero_header.typesize, 4);
        assert_eq!(zero_header.blocksize, 64);
        assert_eq!(decompress(&zero).unwrap(), vec![0u8; 128]);

        let repeated = blosc2_chunk_repeatval_with_cparams(12, &[1, 2], &cparams).unwrap();
        let repeated_header = ChunkHeader::read(&repeated).unwrap();
        assert_eq!(repeated_header.special_type(), BLOSC2_SPECIAL_VALUE);
        assert_eq!(repeated_header.typesize, 4);
        assert_eq!(repeated_header.blocksize, 12);
        assert_eq!(
            repeated_header.cbytes as usize,
            BLOSC_EXTENDED_HEADER_LENGTH + 2
        );
        assert_eq!(decompress(&repeated).unwrap(), [1, 2].repeat(6));
        let mut repeated_dest = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH + 4];
        assert_eq!(
            blosc2_chunk_repeatval_c(
                cparams.clone(),
                12,
                &mut repeated_dest,
                (BLOSC_EXTENDED_HEADER_LENGTH + 4) as i32,
                &[1, 2, 9, 9],
            ),
            (BLOSC_EXTENDED_HEADER_LENGTH + 2) as i32
        );
        assert_eq!(
            decompress(&repeated_dest[..BLOSC_EXTENDED_HEADER_LENGTH + 2]).unwrap(),
            [1, 2].repeat(6)
        );

        assert!(blosc2_chunk_nans_with_cparams(16, &cparams).is_ok());
        assert!(blosc2_chunk_uninit_with_cparams(16, &cparams).is_ok());

        blosc1_set_blocksize(prev_blocksize);
    }

    #[test]
    fn test_special_chunk_no_env_constructor_ignores_context_overrides() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let prev_blocksize = blosc1_get_blocksize();
        let _typesize = EnvGuard::set("BLOSC_TYPESIZE", "4");
        let _blocksize = EnvGuard::set("BLOSC_BLOCKSIZE", "64");

        let cparams = CParams {
            typesize: 2,
            blocksize: 32,
            ..Default::default()
        };
        let zero =
            special_chunk_with_cparams_no_env(BLOSC2_SPECIAL_ZERO, 128, &cparams, None).unwrap();
        let zero_header = ChunkHeader::read(&zero).unwrap();
        assert_eq!(zero_header.special_type(), BLOSC2_SPECIAL_ZERO);
        assert_eq!(zero_header.typesize, 2);
        assert_eq!(zero_header.blocksize, 32);
        assert_eq!(decompress(&zero).unwrap(), vec![0u8; 128]);

        let repeated =
            special_chunk_with_cparams_no_env(BLOSC2_SPECIAL_VALUE, 12, &cparams, Some(&[1, 2]))
                .unwrap();
        let repeated_header = ChunkHeader::read(&repeated).unwrap();
        assert_eq!(repeated_header.special_type(), BLOSC2_SPECIAL_VALUE);
        assert_eq!(repeated_header.typesize, 2);
        assert_eq!(decompress(&repeated).unwrap(), [1, 2].repeat(6));

        blosc1_set_blocksize(prev_blocksize);
    }

    #[test]
    fn test_special_chunk_large_typesize_validates_before_normalization() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _compressor = EnvGuard::remove("BLOSC_COMPRESSOR");
        let _typesize = EnvGuard::remove("BLOSC_TYPESIZE");
        let _blocksize = EnvGuard::remove("BLOSC_BLOCKSIZE");

        let cparams = CParams {
            typesize: 256,
            ..Default::default()
        };
        assert_eq!(
            blosc2_chunk_zeros_with_cparams(257, &cparams),
            Err("Invalid special value nbytes")
        );
        assert_eq!(
            blosc2_chunk_nans_with_cparams(257, &cparams),
            Err("Invalid special value nbytes")
        );
        assert_eq!(
            blosc2_chunk_uninit_with_cparams(257, &cparams),
            Err("Invalid special value nbytes")
        );
        let zero = blosc2_chunk_zeros_with_cparams(512, &cparams).unwrap();
        let header = ChunkHeader::read(&zero).unwrap();
        assert_eq!(header.typesize, 1);
        assert_eq!(decompress(&zero).unwrap(), vec![0u8; 512]);
        let repeat_value = vec![7u8; 256];
        let repeated = blosc2_chunk_repeatval_with_cparams(512, &repeat_value, &cparams).unwrap();
        let repeated_header = ChunkHeader::read(&repeated).unwrap();
        assert_eq!(repeated_header.typesize, 1);
        assert_eq!(
            repeated_header.cbytes as usize,
            BLOSC_EXTENDED_HEADER_LENGTH + 256
        );
    }

    #[test]
    fn test_special_chunk_with_cparams_allows_dict_for_special_chunks() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let cparams = CParams {
            compcode: BLOSC_BLOSCLZ,
            typesize: 1,
            use_dict: true,
            ..Default::default()
        };
        let zero = blosc2_chunk_zeros_with_cparams(8, &cparams).unwrap();
        let header = ChunkHeader::read(&zero).unwrap();
        assert_eq!(header.special_type(), BLOSC2_SPECIAL_ZERO);
        assert!(!header.use_dict());
        assert_eq!(decompress(&zero).unwrap(), vec![0u8; 8]);
    }

    #[test]
    fn test_special_chunk_cparams_skip_unused_codec_and_user_filter_execution() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let mut dest = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH];
        let unsupported_codec = CParams {
            compcode: 250,
            typesize: 4,
            ..Default::default()
        };
        let len = blosc2_chunk_zeros_c(unsupported_codec, 16, &mut dest, 32);
        assert_eq!(len, BLOSC_EXTENDED_HEADER_LENGTH as i32);
        assert_eq!(
            ChunkHeader::read(&dest[..len as usize])
                .unwrap()
                .special_type(),
            BLOSC2_SPECIAL_ZERO
        );

        let mut user_filter = CParams {
            typesize: 4,
            ..Default::default()
        };
        user_filter.filters[BLOSC2_MAX_FILTERS - 1] = BLOSC2_USER_REGISTERED_FILTERS_START;
        let len = blosc2_chunk_uninit_c(user_filter, 16, &mut dest, 32);
        assert_eq!(len, BLOSC_EXTENDED_HEADER_LENGTH as i32);
        assert_eq!(
            ChunkHeader::read(&dest[..len as usize])
                .unwrap()
                .special_type(),
            BLOSC2_SPECIAL_UNINIT
        );
    }

    #[test]
    fn test_special_repeatval_with_large_cparams_typesize_decodes_whole_value_like_c() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _compressor = EnvGuard::remove("BLOSC_COMPRESSOR");
        let _typesize = EnvGuard::remove("BLOSC_TYPESIZE");
        let _blocksize = EnvGuard::remove("BLOSC_BLOCKSIZE");

        let value: Vec<u8> = (0..300).map(|idx| (idx % 251) as u8).collect();
        let cparams = CParams {
            typesize: value.len() as i32,
            ..Default::default()
        };

        let repeated = blosc2_chunk_repeatval_with_cparams(value.len() * 2, &value, &cparams)
            .expect("large repeat-value payload should be accepted");
        let header = ChunkHeader::read(&repeated).unwrap();
        assert_eq!(header.special_type(), BLOSC2_SPECIAL_VALUE);
        assert_eq!(header.typesize, 1);
        assert_eq!(
            header.cbytes as usize,
            BLOSC_EXTENDED_HEADER_LENGTH + value.len()
        );
        // C decodes the whole stored value, although the header typesize is 1.
        assert_eq!(decompress(&repeated).unwrap(), value.repeat(2));

        assert!(
            blosc2_chunk_repeatval_with_cparams(value.len() * 2, &value[..299], &cparams).is_err()
        );
        assert!(
            blosc2_chunk_repeatval_with_cparams(value.len() * 2 - 1, &value, &cparams).is_err()
        );
    }

    #[test]
    fn test_zero_length_special_repeatval_validation_allows_c_header() {
        let mut repeated = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH + 4];
        let header = ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: BLOSC_BLOSCLZ_VERSION_FORMAT,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
            typesize: 4,
            nbytes: 0,
            blocksize: 1,
            cbytes: repeated.len() as i32,
            blosc2_flags: BLOSC2_SPECIAL_VALUE << 4,
            ..Default::default()
        };
        header
            .try_write(&mut repeated[..BLOSC_EXTENDED_HEADER_LENGTH])
            .unwrap();
        repeated[BLOSC_EXTENDED_HEADER_LENGTH..].copy_from_slice(&[1, 2, 3, 4]);

        validate_header(&header, repeated.len()).unwrap();
        assert_eq!(header.special_type(), BLOSC2_SPECIAL_VALUE);
        assert_eq!(header.nbytes, 0);
        assert_eq!(header.cbytes as usize, BLOSC_EXTENDED_HEADER_LENGTH + 4);
        let mut dest = [];
        write_special_range(
            &repeated,
            &header,
            0,
            BLOSC_EXTENDED_HEADER_LENGTH,
            0,
            &mut dest,
        )
        .unwrap();
    }

    #[test]
    fn test_getitem_large_special_repeatval_matches_decompressed_bytes() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _compressor = EnvGuard::remove("BLOSC_COMPRESSOR");
        let _typesize = EnvGuard::remove("BLOSC_TYPESIZE");
        let _blocksize = EnvGuard::remove("BLOSC_BLOCKSIZE");

        let value: Vec<u8> = (0..300).map(|idx| (idx % 251) as u8).collect();
        let cparams = CParams {
            typesize: value.len() as i32,
            ..Default::default()
        };
        let repeated = blosc2_chunk_repeatval_with_cparams(value.len() * 2, &value, &cparams)
            .expect("large repeat-value payload should be accepted");

        // C decodes the whole stored value, although the header typesize is 1.
        assert_eq!(decompress(&repeated).unwrap(), value.repeat(2));
        // Items are 1 byte, as in C. Unlike C's getitem, which then repeats the first byte
        // of the value, they are the bytes that a full decompression gives.
        assert_eq!(getitem(&repeated, 0, 6).unwrap(), &value[..6]);
        assert_eq!(getitem(&repeated, 10, 4).unwrap(), &value[10..14]);

        let dctx = DContext::new(DParams {
            postfilter: Some(xor_postfilter),
            typesize: 1,
            ..Default::default()
        });
        assert_eq!(
            dctx.get_items(&repeated, 10, 4).unwrap(),
            [10u8, 11, 12, 13].map(|byte| byte ^ 0x5a)
        );
        let mut dest = vec![0u8; 4];
        assert_eq!(
            blosc2_getitem_ctx_c(&dctx, &repeated, repeated.len() as i32, 10, 4, &mut dest, 4,),
            4
        );
        assert_eq!(dest, [10u8, 11, 12, 13].map(|byte| byte ^ 0x5a));
    }

    #[test]
    fn test_special_zero_ignores_trailing_bytes() {
        let nbytes = 16usize;
        let mut chunk = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH + 1];
        let header = ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: 1,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
            typesize: 4,
            nbytes: nbytes as i32,
            blocksize: nbytes as i32,
            cbytes: chunk.len() as i32,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            blosc2_flags: BLOSC2_SPECIAL_ZERO << 4,
            ..Default::default()
        };
        header.write(&mut chunk[..BLOSC_EXTENDED_HEADER_LENGTH]);
        chunk[BLOSC_EXTENDED_HEADER_LENGTH] = 0xA5;

        assert_eq!(decompress(&chunk).unwrap(), vec![0; nbytes]);
    }

    #[test]
    fn test_truncated_compressed_stream_returns_error() {
        let data: Vec<u8> = (0..10000u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut chunk = compress(&data, &cparams).unwrap();
        chunk.pop();
        let truncated_len = chunk.len() as i32;
        chunk[12..16].copy_from_slice(&truncated_len.to_le_bytes());

        assert!(decompress(&chunk).is_err());
    }

    #[test]
    fn test_decode_accepts_unordered_regular_block_payloads() {
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| i.wrapping_mul(2654435761).to_le_bytes())
            .collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 32 * 1024,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let chunk = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&chunk).unwrap();
        let nblocks = header.nblocks();
        assert!(nblocks > 3);

        let header_len = header.header_len();
        let table_len = nblocks * 4;
        let mut spans = Vec::with_capacity(nblocks);
        for block_idx in 0..nblocks {
            let bstart_pos = header_len + block_idx * 4;
            let start =
                i32::from_le_bytes(chunk[bstart_pos..bstart_pos + 4].try_into().unwrap()) as usize;
            let end = compressed_block_limit(&chunk, &header, start, nblocks).unwrap();
            spans.push((start, end));
        }

        let mut reordered = chunk[..header_len + table_len].to_vec();
        for block_idx in (0..nblocks).rev() {
            let new_start = reordered.len();
            let bstart_pos = header_len + block_idx * 4;
            reordered[bstart_pos..bstart_pos + 4]
                .copy_from_slice(&(new_start as i32).to_le_bytes());
            let (start, end) = spans[block_idx];
            reordered.extend_from_slice(&chunk[start..end]);
        }
        assert_eq!(reordered.len(), chunk.len());

        assert_ne!(
            i32::from_le_bytes(reordered[header_len..header_len + 4].try_into().unwrap()),
            i32::from_le_bytes(
                reordered[header_len + 4..header_len + 8]
                    .try_into()
                    .unwrap()
            )
        );
        assert_eq!(decompress_with_threads(&reordered, 4).unwrap(), data);

        let replacement = vec![0xA5; cparams.blocksize as usize];
        let updated = replace_aligned_blocks(
            &reordered,
            cparams.blocksize as usize,
            &replacement,
            &cparams,
        )
        .unwrap()
        .expect("regular chunk block replacement should be supported");
        let mut expected = data;
        expected[cparams.blocksize as usize..cparams.blocksize as usize + replacement.len()]
            .copy_from_slice(&replacement);
        assert_eq!(decompress(&updated).unwrap(), expected);
    }

    #[test]
    fn test_always_split_small_block_roundtrip() {
        let data = [1u8, 2, 3];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 8,
            splitmode: BLOSC_ALWAYS_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let decompressed = decompress(&compressed).unwrap();
        assert_eq!(data, decompressed.as_slice());
    }

    #[test]
    fn test_always_split_run_streams_can_grow_output() {
        let data = vec![7u8; 255];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 255,
            blocksize: 255,
            splitmode: BLOSC_ALWAYS_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let decompressed = decompress(&compressed).unwrap();
        assert_eq!(data, decompressed);
    }

    #[test]
    fn test_compress_zeros() {
        let data = vec![0u8; 10000];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let decompressed = decompress(&compressed).unwrap();
        assert_eq!(data, decompressed);
    }

    #[test]
    fn test_compress_various_typesizes() {
        let data: Vec<u8> = (0..20000u16).flat_map(|i| i.to_le_bytes()).collect();

        for typesize in [1, 2, 4, 8] {
            let cparams = CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize,
                splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            };

            let compressed = compress(&data, &cparams).unwrap();
            let decompressed = decompress(&compressed).unwrap();
            assert_eq!(
                data, decompressed,
                "Roundtrip failed for typesize={typesize}"
            );
        }
    }

    #[test]
    fn test_multithreaded_compress() {
        let data: Vec<u8> = (0..100000u32).flat_map(|i| i.to_le_bytes()).collect();

        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            nthreads: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let decompressed = decompress_with_threads(&compressed, 4).unwrap();
        assert_eq!(data, decompressed);
    }

    #[test]
    fn test_zstd_dictionary_chunk_roundtrip() {
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| {
                let value = i % 4096;
                value.to_le_bytes()
            })
            .collect();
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

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(header.use_dict());
        assert!(embedded_codec_dictionary(&compressed, &header)
            .unwrap()
            .is_some());

        let decompressed = decompress_with_threads(&compressed, 4).unwrap();
        assert_eq!(data, decompressed);
    }

    #[test]
    fn test_lz4_dictionary_chunk_roundtrip() {
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| {
                let value = i % 4096;
                value.to_le_bytes()
            })
            .collect();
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

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(header.use_dict());
        assert!(embedded_codec_dictionary(&compressed, &header)
            .unwrap()
            .is_some());

        let decompressed = decompress_with_threads(&compressed, 4).unwrap();
        assert_eq!(data, decompressed);
    }

    #[test]
    fn test_dictionary_chunks_are_the_same_with_threads() {
        // Creating a context reads the environment.
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let mut state = 1u32;
        let mut data: Vec<u8> = (0..15_001u32)
            .flat_map(|i| {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (i / 3 + (state >> 28)).to_le_bytes()
            })
            .collect();
        data[10_000..15_000].fill(0);
        for byte in &mut data[20_000..30_000] {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            *byte = (state >> 24) as u8;
        }
        data.truncate(60_002);
        let mut used_dict = 0;
        for (compcode, splitmode, filter, blocksize, prefilter) in [
            (BLOSC_LZ4, BLOSC_NEVER_SPLIT, BLOSC_SHUFFLE, 1024, false),
            (BLOSC_LZ4, BLOSC_ALWAYS_SPLIT, BLOSC_SHUFFLE, 2048, true),
            (BLOSC_LZ4HC, BLOSC_ALWAYS_SPLIT, BLOSC_DELTA, 4096, false),
            (BLOSC_LZ4HC, BLOSC_NEVER_SPLIT, BLOSC_SHUFFLE, 512, false),
            (BLOSC_ZSTD, BLOSC_NEVER_SPLIT, BLOSC_BITSHUFFLE, 2048, false),
            (BLOSC_ZSTD, BLOSC_ALWAYS_SPLIT, BLOSC_DELTA, 4096, true),
        ] {
            let context = |nthreads| {
                CContext::new(CParams {
                    compcode,
                    clevel: 5,
                    typesize: 4,
                    splitmode,
                    blocksize,
                    filters: [0, 0, 0, 0, 0, filter],
                    use_dict: true,
                    nthreads,
                    prefilter: prefilter.then_some(xor_prefilter as PrefilterFn),
                    ..Default::default()
                })
            };
            let serial = context(1).compress(&data).unwrap();
            let is_dict = ChunkHeader::read(&serial).unwrap().use_dict();
            used_dict += usize::from(is_dict);
            // Around the sizes where the chunk stops to fit, and where it is stored raw.
            let raw = data.len() + BLOSC2_MAX_OVERHEAD;
            let len = serial.len();
            let limits = [100, len / 2, len - 1, len, raw - 1, raw, raw + 9_999];
            let into = |nthreads, limit| {
                let mut dest = vec![0; limit];
                let written = context(nthreads).compress_chunk_into(&data, &mut dest)?;
                dest.truncate(written);
                Ok::<_, &'static str>(dest)
            };
            let expected = limits.map(|limit| into(1, limit));
            assert!(expected[0].is_err() && expected[5].is_ok());
            for nthreads in [2, 7] {
                assert!(context(nthreads).compress(&data).unwrap() == serial);
                for (limit, expected) in limits.iter().zip(&expected) {
                    assert!(into(nthreads, *limit) == *expected, "{compcode} {limit}");
                }
            }
            if !prefilter {
                assert!(decompress(&serial).unwrap() == data);
            }
        }
        assert!(used_dict >= 5);
    }

    #[test]
    fn test_dictionary_all_zero_keeps_usedict_layout() {
        let data = vec![0u8; 256 * 1024];
        for compcode in [BLOSC_LZ4, BLOSC_LZ4HC, BLOSC_ZSTD] {
            let cparams = CParams {
                compcode,
                clevel: 5,
                typesize: 4,
                blocksize: 4096,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                use_dict: true,
                ..Default::default()
            };

            let compressed = compress(&data, &cparams).unwrap();
            let header = ChunkHeader::read(&compressed).unwrap();
            assert_eq!(header.special_type(), BLOSC2_NO_SPECIAL);
            assert!(header.use_dict());
            assert_eq!(decompress(&compressed).unwrap(), data);
        }
    }

    fn add_embedded_dict_to_special_chunk(mut chunk: Vec<u8>, dict: &[u8]) -> Vec<u8> {
        let header = ChunkHeader::read(&chunk).unwrap();
        let header_len = header.header_len();
        let mut rebuilt = chunk[..header_len].to_vec();
        rebuilt.extend_from_slice(&(dict.len() as i32).to_le_bytes());
        rebuilt.extend_from_slice(dict);
        let cbytes = rebuilt.len() as i32;
        rebuilt[12..16].copy_from_slice(&cbytes.to_le_bytes());
        rebuilt[BLOSC2_CHUNK_BLOSC2_FLAGS] |= BLOSC2_USEDICT;
        chunk = rebuilt;
        chunk
    }

    #[test]
    fn test_dictionary_flagged_special_and_memcpy_chunks_are_read_like_c() {
        let dict = vec![7u8; BLOSC2_MINUSEFULDICT];

        let zeros = vec![0u8; 4096];
        let zero_chunk = compress(
            &zeros,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 4,
                blocksize: 4096,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            },
        )
        .unwrap();
        let zero_with_dict = add_embedded_dict_to_special_chunk(zero_chunk, &dict);
        assert!(ChunkHeader::read(&zero_with_dict).unwrap().use_dict());
        assert!(validate_chunk(&zero_with_dict).is_ok());
        assert_eq!(decompress(&zero_with_dict).unwrap(), zeros);

        let data: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let memcpy_chunk = compress(
            &data,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 0,
                typesize: 4,
                blocksize: 4096,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();
        assert!(ChunkHeader::read(&memcpy_chunk).unwrap().memcpyed());
        let mut memcpy_with_fake_bstarts = memcpy_chunk.clone();
        let header = ChunkHeader::read(&memcpy_with_fake_bstarts).unwrap();
        let header_len = header.header_len();
        let raw_payload = memcpy_with_fake_bstarts[header_len..].to_vec();
        memcpy_with_fake_bstarts.truncate(header_len);
        memcpy_with_fake_bstarts.extend(std::iter::repeat_n(0u8, header.nblocks() * 4));
        memcpy_with_fake_bstarts.extend_from_slice(&(dict.len() as i32).to_le_bytes());
        memcpy_with_fake_bstarts.extend_from_slice(&dict);
        memcpy_with_fake_bstarts.extend_from_slice(&raw_payload);
        let cbytes = memcpy_with_fake_bstarts.len() as i32;
        memcpy_with_fake_bstarts[12..16].copy_from_slice(&cbytes.to_le_bytes());
        memcpy_with_fake_bstarts[BLOSC2_CHUNK_BLOSC2_FLAGS] |= BLOSC2_USEDICT;
        assert!(validate_chunk(&memcpy_with_fake_bstarts).is_err());

        let mut memcpy_with_dict_flag = memcpy_chunk;
        memcpy_with_dict_flag[BLOSC2_CHUNK_BLOSC2_FLAGS] |= BLOSC2_USEDICT;
        assert!(validate_chunk(&memcpy_with_dict_flag).is_ok());
        assert_eq!(decompress(&memcpy_with_dict_flag).unwrap(), data);
    }

    fn sequence_codec_compress(_clevel: u8, meta: u8, src: &[u8], dest: &mut [u8]) -> i32 {
        if src.len() < 2 || dest.len() < 3 {
            return 0;
        }
        dest[0] = src[0];
        dest[1] = src[1].wrapping_sub(src[0]);
        dest[2] = meta;
        3
    }

    fn sequence_codec_decompress(meta: u8, src: &[u8], dest: &mut [u8]) -> i32 {
        if src.len() != 3 || src[2] != meta {
            return -1;
        }
        for (idx, byte) in dest.iter_mut().enumerate() {
            *byte = src[0].wrapping_add(src[1].wrapping_mul(idx as u8));
        }
        dest.len() as i32
    }

    fn failing_codec_compress(_clevel: u8, _meta: u8, _src: &[u8], _dest: &mut [u8]) -> i32 {
        -1
    }

    fn failing_codec_decompress(_meta: u8, _src: &[u8], _dest: &mut [u8]) -> i32 {
        -1
    }

    fn unwritten_short_codec_compress(
        _clevel: u8,
        _meta: u8,
        _src: &[u8],
        _dest: &mut [u8],
    ) -> i32 {
        3
    }

    fn unwritten_full_codec_decompress(_meta: u8, _src: &[u8], dest: &mut [u8]) -> i32 {
        dest.len() as i32
    }

    fn context_copy_filter(
        ctx: &mut filters::FilterCallbackContext<'_>,
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        if let Some(cparams) = ctx.cparams {
            for (out, byte) in dest.iter_mut().zip(src) {
                *out = byte.wrapping_add(1);
            }
            FILTER_FORWARD_ID.store(ctx.filter_id, AtomicOrdering::SeqCst);
            FILTER_FORWARD_META.store(ctx.meta, AtomicOrdering::SeqCst);
            FILTER_FORWARD_CLEVEL.store(cparams.clevel, AtomicOrdering::SeqCst);
            FILTER_FORWARD_NCHUNK.store(ctx.chunk.nchunk as i32, AtomicOrdering::SeqCst);
            FILTER_FORWARD_NBLOCK.store(ctx.chunk.nblock, AtomicOrdering::SeqCst);
            FILTER_FORWARD_USER_DATA.store(ctx.user_data, AtomicOrdering::SeqCst);
        }
        if ctx.dparams.is_some() {
            for (out, byte) in dest.iter_mut().zip(src) {
                *out = byte.wrapping_sub(1);
            }
            FILTER_BACKWARD_ID.store(ctx.filter_id, AtomicOrdering::SeqCst);
            FILTER_BACKWARD_META.store(ctx.meta, AtomicOrdering::SeqCst);
            FILTER_BACKWARD_NCHUNK.store(ctx.chunk.nchunk as i32, AtomicOrdering::SeqCst);
            FILTER_BACKWARD_NBLOCK.store(ctx.chunk.nblock, AtomicOrdering::SeqCst);
            FILTER_BACKWARD_USER_DATA.store(ctx.user_data, AtomicOrdering::SeqCst);
        }
        filters::PluginCallbackStatus::Success as i32
    }

    fn context_sequence_codec_compress(
        ctx: &mut codecs::CodecCallbackContext<'_>,
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        if src.len() < 2 || dest.len() < 3 {
            return 0;
        }
        CODEC_COMPRESS_CODE.store(ctx.compcode, AtomicOrdering::SeqCst);
        CODEC_COMPRESS_META.store(ctx.meta, AtomicOrdering::SeqCst);
        CODEC_COMPRESS_CLEVEL.store(ctx.clevel, AtomicOrdering::SeqCst);
        CODEC_COMPRESS_NCHUNK.store(ctx.chunk.nchunk as i32, AtomicOrdering::SeqCst);
        CODEC_COMPRESS_NBLOCK.store(ctx.chunk.nblock, AtomicOrdering::SeqCst);
        CODEC_COMPRESS_USER_DATA.store(ctx.user_data, AtomicOrdering::SeqCst);
        dest[0] = src[0];
        dest[1] = src[1].wrapping_sub(src[0]);
        dest[2] = ctx.meta;
        3
    }

    fn context_sequence_codec_decompress(
        ctx: &mut codecs::CodecCallbackContext<'_>,
        src: &[u8],
        dest: &mut [u8],
    ) -> i32 {
        if src.len() != 3 || src[2] != ctx.meta {
            return -1;
        }
        CODEC_DECOMPRESS_CODE.store(ctx.compcode, AtomicOrdering::SeqCst);
        CODEC_DECOMPRESS_META.store(ctx.meta, AtomicOrdering::SeqCst);
        CODEC_DECOMPRESS_NCHUNK.store(ctx.chunk.nchunk as i32, AtomicOrdering::SeqCst);
        CODEC_DECOMPRESS_NBLOCK.store(ctx.chunk.nblock, AtomicOrdering::SeqCst);
        CODEC_DECOMPRESS_USER_DATA.store(ctx.user_data, AtomicOrdering::SeqCst);
        for (idx, byte) in dest.iter_mut().enumerate() {
            *byte = src[0].wrapping_add(src[1].wrapping_mul(idx as u8));
        }
        dest.len() as i32
    }

    unsafe extern "C" fn c_abi_copy_codec_compress(
        input: *const u8,
        input_len: i32,
        output: *mut u8,
        output_len: i32,
        _meta: u8,
        cparams: *mut codecs::Blosc2CParams,
        _chunk: *const std::ffi::c_void,
    ) -> i32 {
        if input.is_null() || output.is_null() || cparams.is_null() || input_len < 0 {
            return -1;
        }
        if output_len < input_len {
            return 0;
        }
        let cparams = unsafe { &*cparams };
        CODEC_COMPRESS_CODEC_PARAMS.store(cparams.codec_params as usize, AtomicOrdering::SeqCst);
        CODEC_COMPRESS_BLOCKSIZE.store(cparams.blocksize, AtomicOrdering::SeqCst);
        CODEC_COMPRESS_PREPARAMS.store(cparams.preparams as usize, AtomicOrdering::SeqCst);
        unsafe {
            std::ptr::copy_nonoverlapping(input, output, input_len as usize);
        }
        input_len
    }

    unsafe extern "C" fn c_abi_sequence_codec_compress(
        input: *const u8,
        input_len: i32,
        output: *mut u8,
        output_len: i32,
        meta: u8,
        cparams: *mut codecs::Blosc2CParams,
        chunk: *const std::ffi::c_void,
    ) -> i32 {
        if input.is_null() || output.is_null() || input_len < 2 || output_len < 3 {
            return -1;
        }
        if !cparams.is_null() {
            let cparams = unsafe { &*cparams };
            CODEC_COMPRESS_PREPARAMS.store(cparams.preparams as usize, AtomicOrdering::SeqCst);
        }
        CODEC_COMPRESS_CHUNK_ARG.store(chunk as usize, AtomicOrdering::SeqCst);
        unsafe {
            let first = *input;
            let second = *input.add(1);
            *output = first;
            *output.add(1) = second.wrapping_sub(first);
            *output.add(2) = meta;
        }
        3
    }

    unsafe extern "C" fn c_abi_sequence_codec_decompress(
        input: *const u8,
        input_len: i32,
        output: *mut u8,
        output_len: i32,
        meta: u8,
        dparams: *mut codecs::Blosc2DParams,
        chunk: *const std::ffi::c_void,
    ) -> i32 {
        if input.is_null() || output.is_null() || input_len != 3 || output_len < 0 {
            return -1;
        }
        if !dparams.is_null() {
            let dparams = unsafe { &*dparams };
            CODEC_DECOMPRESS_POSTPARAMS.store(dparams.postparams as usize, AtomicOrdering::SeqCst);
        }
        CODEC_DECOMPRESS_CHUNK_ARG.store(chunk as usize, AtomicOrdering::SeqCst);
        unsafe {
            let first = *input;
            let stride = *input.add(1);
            if *input.add(2) != meta {
                return -1;
            }
            for idx in 0..output_len as usize {
                *output.add(idx) = first.wrapping_add(stride.wrapping_mul(idx as u8));
            }
        }
        output_len
    }

    // Codec IDs 161-169 and 220-229 are for tests that search for a free one. All
    // tests share the registry, so tests with fixed IDs must use others.
    fn register_c_abi_sequence_codec(name_prefix: &str) -> u8 {
        (220..=229)
            .find(|&candidate| {
                let name = format!("{name_prefix}-{candidate}\0");
                let name: &'static [u8] = Box::leak(name.into_bytes().into_boxed_slice());
                let codec = codecs::Blosc2CodecAbi {
                    compcode: candidate,
                    compname: name.as_ptr().cast(),
                    complib: candidate,
                    version: 1,
                    encoder: Some(c_abi_sequence_codec_compress),
                    decoder: Some(c_abi_sequence_codec_decompress),
                };
                let status = unsafe { codecs::blosc2_register_codec_abi(&codec) };
                status == BLOSC2_ERROR_SUCCESS
            })
            .expect("test needs an available user codec ID")
    }

    fn register_blosc2_sequence_codec(
        name_prefix: &str,
        complib: u8,
        version: u8,
    ) -> (u8, &'static str) {
        (161..=169)
            .find_map(|candidate| {
                let name: &'static str =
                    Box::leak(format!("{name_prefix}{candidate}").into_boxed_str());
                let codec = codecs::Blosc2Codec {
                    compcode: candidate,
                    compname: name,
                    complib,
                    version,
                    encoder: sequence_codec_compress,
                    decoder: sequence_codec_decompress,
                };
                (codecs::blosc2_register_codec(&codec) == BLOSC2_ERROR_SUCCESS)
                    .then_some((candidate, name))
            })
            .expect("test needs an available user codec ID")
    }

    fn register_legacy_sequence_codec() -> u8 {
        (161..=169)
            .find(|&candidate| {
                codecs::register_codec(
                    candidate,
                    sequence_codec_compress,
                    sequence_codec_decompress,
                )
                .is_ok()
            })
            .expect("test needs an available user codec ID")
    }

    fn register_named_sequence_codec(name_prefix: &str) -> (u8, &'static str) {
        (161..=169)
            .find_map(|candidate| {
                let name: &'static str =
                    Box::leak(format!("{name_prefix}{candidate}").into_boxed_str());
                codecs::register_named_codec(
                    candidate,
                    name,
                    sequence_codec_compress,
                    sequence_codec_decompress,
                )
                .is_ok()
                .then_some((candidate, name))
            })
            .expect("test needs an available user codec ID")
    }

    fn first_unused_complib() -> u8 {
        (44..=159)
            .find(|&complib| codecs::registered_codec_name_by_complib(complib).is_none())
            .expect("test needs an available user codec library ID")
    }

    #[test]
    fn test_context_filter_callbacks_receive_cparams_dparams_and_chunk_context() {
        let _guard = CALLBACK_ABI_LOCK.lock().unwrap();
        const FILTER_ID: u8 = 253;
        filters::register_context_filter(FILTER_ID, context_copy_filter, context_copy_filter)
            .unwrap();

        FILTER_FORWARD_ID.store(0, AtomicOrdering::SeqCst);
        FILTER_BACKWARD_ID.store(0, AtomicOrdering::SeqCst);
        let data: Vec<u8> = (0..16u8).collect();
        let mut filter_ids = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let mut filter_meta = [0; BLOSC2_MAX_FILTERS];
        filter_ids[BLOSC2_MAX_FILTERS - 1] = FILTER_ID;
        filter_meta[BLOSC2_MAX_FILTERS - 1] = 77;
        let cparams_context = filters::FilterCParamsContext {
            compcode: BLOSC_BLOSCLZ,
            compcode_meta: 0,
            clevel: 5,
            use_dict: false,
            typesize: 1,
            blocksize: 16,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: filter_ids,
            filters_meta: filter_meta,
            nthreads: 1,
            nchunk: 11,
            user_data: 0x55,
            preparams: 0x55,
            tuner_id: 0,
            instr_codec: false,
            codec_params: 0,
        };
        let dparams_context = filters::FilterDParamsContext {
            nthreads: 1,
            typesize: 1,
            nchunk: 12,
            user_data: 0x66,
            postparams: 0x66,
        };
        let chunk_context = filters::FilterChunkContext {
            schunk: 0,
            nchunk: 11,
            nblock: 3,
            block_offset: 48,
            blocksize: 16,
            bsize: data.len(),
        };
        let mut forward_buf1 = vec![0; data.len()];
        let mut forward_buf2 = vec![0; data.len()];
        let forward_selected = filters::apply_filter_pipeline_for_compression_with_context(
            &data,
            &mut forward_buf1,
            &mut forward_buf2,
            &filter_ids,
            &filter_meta,
            1,
            48,
            None,
            Some(filters::FilterPipelineContext {
                cparams: Some(&cparams_context),
                dparams: None,
                chunk: chunk_context,
                b2nd_metalayer: None,
                user_data: cparams_context.user_data,
            }),
        );
        assert_eq!(forward_selected, 1);
        let mut backward_buf1 = if forward_selected == 1 {
            forward_buf1
        } else {
            forward_buf2
        };
        let mut backward_buf2 = vec![0; data.len()];
        assert_eq!(
            filters::apply_filter_pipeline_for_decompression_with_context(
                &mut backward_buf1,
                &mut backward_buf2,
                data.len(),
                &filter_ids,
                &filter_meta,
                BLOSC2_VERSION_FORMAT_STABLE,
                1,
                48,
                None,
                1,
                Some(filters::FilterPipelineContext {
                    cparams: None,
                    dparams: Some(&dparams_context),
                    chunk: filters::FilterChunkContext {
                        nchunk: dparams_context.nchunk,
                        ..chunk_context
                    },
                    b2nd_metalayer: None,
                    user_data: dparams_context.user_data,
                }),
            ),
            2
        );
        assert_eq!(backward_buf2, data);
        assert_eq!(FILTER_FORWARD_ID.load(AtomicOrdering::SeqCst), FILTER_ID);
        assert_eq!(FILTER_FORWARD_META.load(AtomicOrdering::SeqCst), 77);
        assert_eq!(FILTER_FORWARD_CLEVEL.load(AtomicOrdering::SeqCst), 5);
        assert_eq!(FILTER_FORWARD_NCHUNK.load(AtomicOrdering::SeqCst), 11);
        assert!(FILTER_FORWARD_NBLOCK.load(AtomicOrdering::SeqCst) >= 0);
        assert_eq!(FILTER_FORWARD_USER_DATA.load(AtomicOrdering::SeqCst), 0x55);
        assert_eq!(FILTER_BACKWARD_ID.load(AtomicOrdering::SeqCst), FILTER_ID);
        assert_eq!(FILTER_BACKWARD_META.load(AtomicOrdering::SeqCst), 77);
        assert_eq!(FILTER_BACKWARD_NCHUNK.load(AtomicOrdering::SeqCst), 12);
        assert!(FILTER_BACKWARD_NBLOCK.load(AtomicOrdering::SeqCst) >= 0);
        assert_eq!(FILTER_BACKWARD_USER_DATA.load(AtomicOrdering::SeqCst), 0x66);
    }

    #[test]
    fn test_context_codec_callbacks_receive_cparams_dparams_and_chunk_context() {
        let _guard = CALLBACK_ABI_LOCK.lock().unwrap();
        const CODEC_ID: u8 = 253;
        codecs::register_context_codec(
            CODEC_ID,
            context_sequence_codec_compress,
            context_sequence_codec_decompress,
        )
        .unwrap();

        CODEC_COMPRESS_CODE.store(0, AtomicOrdering::SeqCst);
        CODEC_DECOMPRESS_CODE.store(0, AtomicOrdering::SeqCst);
        let data: Vec<u8> = (0..128u8).collect();
        let cparams = CParams {
            compcode: CODEC_ID,
            compcode_meta: 91,
            clevel: 6,
            typesize: 1,
            blocksize: 128,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS],
            nchunk: 21,
            prefilter_user_data: 0x77,
            ..Default::default()
        };
        let compressed = compress(&data, &cparams).unwrap();
        let dparams = DParams {
            typesize: 1,
            nchunk: 22,
            postfilter_user_data: 0x88,
            ..Default::default()
        };

        assert_eq!(
            decompress_with_dparams(&compressed, &dparams).unwrap(),
            data
        );
        assert_eq!(CODEC_COMPRESS_CODE.load(AtomicOrdering::SeqCst), CODEC_ID);
        assert_eq!(CODEC_COMPRESS_META.load(AtomicOrdering::SeqCst), 91);
        assert_eq!(CODEC_COMPRESS_CLEVEL.load(AtomicOrdering::SeqCst), 6);
        assert_eq!(CODEC_COMPRESS_NCHUNK.load(AtomicOrdering::SeqCst), 21);
        assert_eq!(CODEC_COMPRESS_NBLOCK.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(CODEC_COMPRESS_USER_DATA.load(AtomicOrdering::SeqCst), 0x77);
        assert_eq!(CODEC_DECOMPRESS_CODE.load(AtomicOrdering::SeqCst), CODEC_ID);
        assert_eq!(CODEC_DECOMPRESS_META.load(AtomicOrdering::SeqCst), 91);
        assert_eq!(CODEC_DECOMPRESS_NCHUNK.load(AtomicOrdering::SeqCst), 22);
        assert_eq!(CODEC_DECOMPRESS_NBLOCK.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(
            CODEC_DECOMPRESS_USER_DATA.load(AtomicOrdering::SeqCst),
            0x88
        );
    }

    #[test]
    fn test_c_abi_codec_prepostparams_do_not_reuse_rust_filter_user_data() {
        let _guard = CALLBACK_ABI_LOCK.lock().unwrap();
        let codec_id = register_c_abi_sequence_codec("raw-codec-null-rust-filter-params");
        let data: Vec<u8> = (0..128u8).collect();
        let cparams = CParams {
            compcode: codec_id,
            compcode_meta: 19,
            typesize: 1,
            blocksize: data.len() as i32,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS],
            prefilter_user_data: 0x77,
            ..Default::default()
        };
        let dparams = DParams {
            typesize: 1,
            postfilter_user_data: 0x88,
            ..Default::default()
        };

        CODEC_COMPRESS_PREPARAMS.store(usize::MAX, AtomicOrdering::SeqCst);
        CODEC_DECOMPRESS_POSTPARAMS.store(usize::MAX, AtomicOrdering::SeqCst);
        let compressed = compress(&data, &cparams).unwrap();

        assert_eq!(
            decompress_with_dparams(&compressed, &dparams).unwrap(),
            data
        );
        assert_eq!(CODEC_COMPRESS_PREPARAMS.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(CODEC_DECOMPRESS_POSTPARAMS.load(AtomicOrdering::SeqCst), 0);
    }

    #[test]
    fn test_cparams_codec_params_reach_c_abi_codec_callbacks() {
        let _guard = CALLBACK_ABI_LOCK.lock().unwrap();
        let codec_id = (220..=229)
            .find(|&candidate| {
                let name = format!("compress-c-abi-codec-params-{candidate}\0");
                let name: &'static [u8] = Box::leak(name.into_bytes().into_boxed_slice());
                let codec = codecs::Blosc2CodecAbi {
                    compcode: candidate,
                    compname: name.as_ptr().cast(),
                    complib: candidate,
                    version: 1,
                    encoder: Some(c_abi_copy_codec_compress),
                    decoder: None,
                };
                let status = unsafe { codecs::blosc2_register_codec_abi(&codec) };
                status == BLOSC2_ERROR_SUCCESS
            })
            .expect("test needs an available user codec ID");

        CODEC_COMPRESS_CODEC_PARAMS.store(0, AtomicOrdering::SeqCst);
        CODEC_COMPRESS_BLOCKSIZE.store(0, AtomicOrdering::SeqCst);
        let data: Vec<u8> = (0..100_000).map(|idx| (idx % 251) as u8).collect();
        let cparams = CParams {
            compcode: codec_id,
            clevel: 5,
            typesize: 1,
            blocksize: 0,
            filters: [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS],
            codec_params: 0xc0decafe,
            ..Default::default()
        };
        let expected_blocksize = compute_blocksize(&cparams, data.len() as i32);
        let _ = compress(&data, &cparams).unwrap();

        assert_eq!(
            CODEC_COMPRESS_CODEC_PARAMS.load(AtomicOrdering::SeqCst),
            0xc0decafe
        );
        assert_eq!(
            CODEC_COMPRESS_BLOCKSIZE.load(AtomicOrdering::SeqCst),
            expected_blocksize
        );
    }

    #[test]
    fn test_c_abi_decoder_receives_regular_chunk_source() {
        let _guard = CALLBACK_ABI_LOCK.lock().unwrap();
        let codec_id = register_c_abi_sequence_codec("regular-decode-chunk-source");
        let data: Vec<u8> = (0..128u8).collect();
        let cparams = CParams {
            compcode: codec_id,
            compcode_meta: 17,
            typesize: 1,
            blocksize: data.len() as i32,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let compressed = compress(&data, &cparams).unwrap();

        CODEC_DECOMPRESS_CHUNK_ARG.store(0, AtomicOrdering::SeqCst);
        assert_eq!(decompress(&compressed).unwrap(), data);
        assert_eq!(
            CODEC_DECOMPRESS_CHUNK_ARG.load(AtomicOrdering::SeqCst),
            compressed.as_ptr() as usize
        );

        CODEC_DECOMPRESS_CHUNK_ARG.store(0, AtomicOrdering::SeqCst);
        let mut dest = vec![0; data.len()];
        assert_eq!(decompress_into(&compressed, &mut dest).unwrap(), data.len());
        assert_eq!(dest, data);
        assert_eq!(
            CODEC_DECOMPRESS_CHUNK_ARG.load(AtomicOrdering::SeqCst),
            compressed.as_ptr() as usize
        );
    }

    #[test]
    fn test_c_abi_decoder_receives_block_data_chunk_source() {
        let _guard = CALLBACK_ABI_LOCK.lock().unwrap();
        let codec_id = register_c_abi_sequence_codec("block-data-decode-chunk-source");
        let data: Vec<u8> = (0..128u8).collect();
        let cparams = CParams {
            compcode: codec_id,
            compcode_meta: 23,
            typesize: 1,
            blocksize: data.len() as i32,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let compressed = compress(&data, &cparams).unwrap();

        CODEC_DECOMPRESS_CHUNK_ARG.store(0, AtomicOrdering::SeqCst);
        assert_eq!(getitem(&compressed, 0, data.len()).unwrap(), data);
        assert_eq!(
            CODEC_DECOMPRESS_CHUNK_ARG.load(AtomicOrdering::SeqCst),
            compressed.as_ptr() as usize
        );
    }

    #[test]
    fn test_c_abi_decoder_receives_vl_chunk_source() {
        let _guard = CALLBACK_ABI_LOCK.lock().unwrap();
        let codec_id = register_c_abi_sequence_codec("vl-decode-chunk-source");
        let blocks: [&[u8]; 2] = [b"abcdefgh", b"qrstuvwxyz"];
        let cparams = CParams {
            compcode: codec_id,
            compcode_meta: 31,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let compressed = vlcompress(&blocks, &cparams).unwrap();

        CODEC_DECOMPRESS_CHUNK_ARG.store(0, AtomicOrdering::SeqCst);
        assert_eq!(vldecompress_block(&compressed, 1).unwrap(), blocks[1]);
        assert_eq!(
            CODEC_DECOMPRESS_CHUNK_ARG.load(AtomicOrdering::SeqCst),
            compressed.as_ptr() as usize
        );
    }

    #[test]
    fn test_c_abi_encoder_receives_null_vl_chunk_source() {
        let _guard = CALLBACK_ABI_LOCK.lock().unwrap();
        let codec_id = register_c_abi_sequence_codec("vl-compress-null-chunk-source");
        let blocks: [&[u8]; 2] = [b"abcdefgh", b"qrstuvwxyz"];
        let cparams = CParams {
            compcode: codec_id,
            compcode_meta: 37,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };

        CODEC_COMPRESS_CHUNK_ARG.store(usize::MAX, AtomicOrdering::SeqCst);
        let compressed = vlcompress(&blocks, &cparams).unwrap();

        assert_eq!(CODEC_COMPRESS_CHUNK_ARG.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(vldecompress_block(&compressed, 1).unwrap(), blocks[1]);
    }

    #[test]
    fn test_codec_cparams_context_forwards_use_dict() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            use_dict: true,
            ..Default::default()
        };
        assert_eq!(
            codec_cparams_context(&cparams, cparams.blocksize).use_dict,
            1
        );

        let cparams = CParams {
            use_dict: false,
            ..cparams
        };
        assert_eq!(
            codec_cparams_context(&cparams, cparams.blocksize).use_dict,
            0
        );
    }

    #[test]
    fn test_cparams_instr_codec_default_and_filter_context_forwarding() {
        let _lock = BLOSC_ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let default_cparams = CParams::default();
        assert!(!default_cparams.instr_codec);

        let cparams = CParams {
            instr_codec: true,
            ..Default::default()
        };
        assert!(CContext::new(cparams.clone()).cparams().instr_codec);
        assert!(filter_cparams_context(&cparams, 128).instr_codec);
        assert!(codec_cparams_context(&cparams, 128).instr_codec);
    }

    #[test]
    fn test_user_defined_codec_roundtrip_and_metadata() {
        assert_eq!(
            codecs::register_codec(32, sequence_codec_compress, sequence_codec_decompress),
            Err("User-defined codec IDs must be >= 160")
        );
        assert_eq!(
            codecs::register_codec(159, sequence_codec_compress, sequence_codec_decompress),
            Err("User-defined codec IDs must be >= 160")
        );
        let (c_codec_id, c_codec_name) =
            register_blosc2_sequence_codec("compress-sequence-c-", BLOSC_UDCODEC_FORMAT, 1);
        let c_codec = codecs::Blosc2Codec {
            compcode: c_codec_id,
            compname: c_codec_name,
            complib: BLOSC_UDCODEC_FORMAT,
            version: 1,
            encoder: sequence_codec_compress,
            decoder: sequence_codec_decompress,
        };
        assert_eq!(
            codecs::blosc2_register_codec_c(None),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            codecs::blosc2_register_codec_c(Some(&c_codec)),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(blosc2_compname_to_compcode(c_codec_name), Some(c_codec_id));
        assert_eq!(
            blosc2_compcode_to_compname_c(c_codec_id),
            (i32::from(c_codec_id), Some(c_codec_name))
        );
        let complib_info = blosc2_get_complib_info(c_codec_name).unwrap();
        assert_eq!(complib_info.0, BLOSC_UDCODEC_FORMAT);
        assert_eq!(complib_info.2, "unknown");
        let empty_name_codec_id = (161..=169)
            .find(|&candidate| {
                let empty_name_codec = codecs::Blosc2Codec {
                    compcode: candidate,
                    compname: "",
                    complib: first_unused_complib(),
                    version: 1,
                    encoder: sequence_codec_compress,
                    decoder: sequence_codec_decompress,
                };
                codecs::blosc2_register_codec(&empty_name_codec) == BLOSC2_ERROR_SUCCESS
            })
            .expect("test needs an available user codec ID");
        let empty_name_codec = codecs::Blosc2Codec {
            compcode: empty_name_codec_id,
            compname: "",
            complib: first_unused_complib(),
            version: 1,
            encoder: sequence_codec_compress,
            decoder: sequence_codec_decompress,
        };
        assert_eq!(
            codecs::blosc2_register_codec(&empty_name_codec),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            blosc2_compcode_to_compname_c(empty_name_codec_id),
            (i32::from(empty_name_codec_id), Some(""))
        );
        assert_eq!(blosc2_compname_to_compcode(""), Some(empty_name_codec_id));
        let shared_complib = first_unused_complib();
        let (higher_code, higher_name) =
            register_blosc2_sequence_codec("compress-sequence-high-fmt-", shared_complib, 1);
        let higher_first_same_complib = codecs::Blosc2Codec {
            compcode: higher_code,
            compname: higher_name,
            complib: shared_complib,
            version: 1,
            encoder: sequence_codec_compress,
            decoder: sequence_codec_decompress,
        };
        let (lower_code, lower_name) =
            register_blosc2_sequence_codec("compress-sequence-low-fmt-", shared_complib, 1);
        assert_eq!(
            codecs::registered_codec_name_by_complib(shared_complib),
            Some(higher_name)
        );
        assert_eq!(
            blosc2_get_complib_info(lower_name),
            Some((shared_complib, higher_name, "unknown"))
        );
        assert_eq!(higher_first_same_complib.compcode, higher_code);
        assert_eq!(lower_code, blosc2_compname_to_compcode(lower_name).unwrap());
        let same_name_different_callbacks = codecs::Blosc2Codec {
            encoder: failing_codec_compress,
            decoder: failing_codec_decompress,
            ..c_codec
        };
        assert_eq!(
            codecs::blosc2_register_codec(&same_name_different_callbacks),
            BLOSC2_ERROR_SUCCESS
        );
        assert!(compress(
            b"still-uses-first-codec",
            &CParams {
                compcode: c_codec.compcode,
                clevel: 1,
                typesize: 1,
                ..Default::default()
            }
        )
        .is_ok());
        let invalid_c_codec = codecs::Blosc2Codec {
            compcode: 159,
            ..c_codec
        };
        assert_eq!(
            codecs::blosc2_register_codec(&invalid_c_codec),
            BLOSC2_ERROR_CODEC_PARAM
        );
        let duplicate_c_name_id = (161..=169)
            .find(|&candidate| {
                candidate != c_codec_id
                    && codecs::blosc2_register_codec(&codecs::Blosc2Codec {
                        compcode: candidate,
                        ..c_codec
                    }) == BLOSC2_ERROR_SUCCESS
            })
            .expect("test needs an available user codec ID");
        assert_eq!(blosc2_compname_to_compcode(c_codec_name), Some(c_codec_id));
        assert_ne!(duplicate_c_name_id, c_codec_id);
        let (versioned_codec_id, versioned_codec_name) =
            register_blosc2_sequence_codec("compress-sequence-v7-", BLOSC_UDCODEC_FORMAT, 7);
        let versioned_c_codec = codecs::Blosc2Codec {
            compcode: versioned_codec_id,
            compname: versioned_codec_name,
            version: 7,
            ..c_codec
        };
        assert_eq!(
            codecs::blosc2_register_codec(&versioned_c_codec),
            BLOSC2_ERROR_SUCCESS
        );

        let codec_id = register_legacy_sequence_codec();
        assert!(codecs::register_codec(
            codec_id,
            sequence_codec_compress,
            sequence_codec_decompress
        )
        .is_ok());
        assert_eq!(
            codecs::register_codec(codec_id, failing_codec_compress, sequence_codec_decompress),
            Err("User-defined codec ID already registered")
        );
        let (named_codec_id, named_codec_name) =
            register_named_sequence_codec("compress-sequence-named-");
        assert_eq!(
            blosc2_compcode_to_compname(named_codec_id),
            Some(named_codec_name)
        );
        assert_eq!(
            blosc2_compname_to_compcode(named_codec_name),
            Some(named_codec_id)
        );
        let duplicate_named_codec_id = (161..=169)
            .find(|&candidate| {
                candidate != named_codec_id
                    && codecs::register_named_codec(
                        candidate,
                        named_codec_name,
                        sequence_codec_compress,
                        sequence_codec_decompress,
                    )
                    .is_ok()
            })
            .expect("test needs an available user codec ID");
        assert_eq!(
            blosc2_compname_to_compcode(named_codec_name),
            Some(named_codec_id)
        );
        assert_ne!(duplicate_named_codec_id, named_codec_id);

        let data: Vec<u8> = (0..200u8).collect();
        let cparams = CParams {
            compcode: codec_id,
            compcode_meta: 17,
            clevel: 5,
            typesize: 1,
            blocksize: 200,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert_eq!(header.compcode(), codec_id);
        assert_eq!(header.compcode_meta, 17);
        assert!(chunk_compressor_library(&compressed).is_some());
        assert_eq!(decompress(&compressed).unwrap(), data);

        let versioned = compress(
            &data,
            &CParams {
                compcode: versioned_codec_id,
                compcode_meta: 19,
                clevel: 5,
                typesize: 1,
                blocksize: 200,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();
        let versioned_header = ChunkHeader::read(&versioned).unwrap();
        assert_eq!(versioned_header.compcode(), versioned_codec_id);
        assert_eq!(versioned_header.versionlz, 7);
        assert_eq!(decompress(&versioned).unwrap(), data);
    }

    #[test]
    fn test_global_plugin_codec_roundtrip_and_metadata() {
        const CODEC_ID: u8 = BLOSC2_GLOBAL_REGISTERED_CODECS_STOP - 3;

        assert_eq!(
            codecs::register_global_codec(
                BLOSC_ZSTD,
                sequence_codec_compress,
                sequence_codec_decompress
            ),
            Err("Global plugin codec IDs must be in 32..=159")
        );
        codecs::register_global_codec(CODEC_ID, sequence_codec_compress, sequence_codec_decompress)
            .unwrap();
        assert_eq!(
            codecs::register_global_codec(
                CODEC_ID,
                sequence_codec_compress,
                sequence_codec_decompress
            ),
            Err("Global plugin codec ID already registered")
        );
        assert_eq!(
            codecs::register_global_codec(
                CODEC_ID,
                sequence_codec_compress,
                failing_codec_decompress
            ),
            Err("Global plugin codec ID already registered")
        );
        assert_eq!(
            codecs::register_global_codec(
                BLOSC2_USER_DEFINED_CODECS_START,
                sequence_codec_compress,
                sequence_codec_decompress
            ),
            Err("Global plugin codec IDs must be in 32..=159")
        );
        codecs::register_named_global_codec(
            CODEC_ID + 1,
            "shared-global-codec-name",
            sequence_codec_compress,
            sequence_codec_decompress,
        )
        .unwrap();
        assert!(codecs::register_named_global_codec(
            CODEC_ID + 1,
            "shared-global-codec-name",
            sequence_codec_compress,
            failing_codec_decompress,
        )
        .is_ok());
        assert_eq!(
            codecs::register_named_global_codec(
                CODEC_ID + 1,
                "other-shared-global-codec-name",
                sequence_codec_compress,
                failing_codec_decompress,
            ),
            Err("Global plugin codec ID already registered")
        );
        codecs::register_named_global_codec(
            CODEC_ID + 2,
            "shared-global-codec-name",
            sequence_codec_compress,
            sequence_codec_decompress,
        )
        .unwrap();
        codecs::register_global_codec_with_metadata(
            CODEC_ID + 3,
            "metadata-global-codec",
            77,
            9,
            sequence_codec_compress,
            sequence_codec_decompress,
        )
        .unwrap();
        assert_eq!(
            blosc2_compname_to_compcode("metadata-global-codec"),
            Some(CODEC_ID + 3)
        );
        assert_eq!(
            blosc2_get_complib_info("metadata-global-codec"),
            Some((77, "metadata-global-codec", "unknown"))
        );

        let data: Vec<u8> = (0..200u8).collect();
        let cparams = CParams {
            compcode: CODEC_ID,
            compcode_meta: 23,
            clevel: 5,
            typesize: 1,
            blocksize: 200,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert_eq!(header.compformat(), BLOSC_UDCODEC_FORMAT);
        assert_eq!(header.compcode(), CODEC_ID);
        assert_eq!(header.compcode_meta, 23);
        assert_eq!(decompress(&compressed).unwrap(), data);

        let metadata_compressed = compress(
            &data,
            &CParams {
                compcode: CODEC_ID + 3,
                compcode_meta: 24,
                clevel: 5,
                typesize: 1,
                blocksize: 200,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();
        let metadata_header = ChunkHeader::read(&metadata_compressed).unwrap();
        assert_eq!(metadata_header.compcode(), CODEC_ID + 3);
        assert_eq!(metadata_header.versionlz, 9);
        assert_eq!(decompress(&metadata_compressed).unwrap(), data);
    }

    #[test]
    fn test_user_defined_codec_negative_compress_returns_error() {
        let codec_id = 201;
        codecs::register_codec(codec_id, failing_codec_compress, failing_codec_decompress).unwrap();
        let cparams = CParams {
            compcode: codec_id,
            clevel: 5,
            typesize: 1,
            blocksize: 128,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let data: Vec<u8> = (0..128u8).collect();

        assert_eq!(compress(&data, &cparams), Err("Codec compression failed"));
    }

    #[test]
    fn test_user_codec_short_success_accepts_unwritten_compress_output_like_c() {
        let _guard = CALLBACK_ABI_LOCK.lock().unwrap();
        const CODEC_ID: u8 = 254;
        codecs::register_codec(
            CODEC_ID,
            unwritten_short_codec_compress,
            failing_codec_decompress,
        )
        .unwrap();
        let data: Vec<u8> = (0..128u8).map(|idx| idx.wrapping_mul(3)).collect();
        let compressed = compress(
            &data,
            &CParams {
                compcode: CODEC_ID,
                clevel: 5,
                typesize: 1,
                blocksize: data.len() as i32,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        let block_start = i32::from_le_bytes(
            compressed[header.header_len()..header.header_len() + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        assert_eq!(
            i32::from_le_bytes(compressed[block_start..block_start + 4].try_into().unwrap()),
            3
        );
    }

    #[test]
    fn test_user_codec_full_success_accepts_unwritten_decompress_output_like_c() {
        let _guard = CALLBACK_ABI_LOCK.lock().unwrap();
        const CODEC_ID: u8 = 252;
        codecs::register_codec(
            CODEC_ID,
            sequence_codec_compress,
            unwritten_full_codec_decompress,
        )
        .unwrap();
        let data: Vec<u8> = (0..128u8).collect();
        let compressed = compress(
            &data,
            &CParams {
                compcode: CODEC_ID,
                compcode_meta: 5,
                clevel: 5,
                typesize: 1,
                blocksize: data.len() as i32,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
        )
        .unwrap();

        assert_eq!(decompress(&compressed).unwrap().len(), data.len());
    }

    #[test]
    fn test_dictionary_falls_back_for_small_payload() {
        let data = b"small payload";
        let cparams = CParams {
            compcode: BLOSC_ZSTD,
            clevel: 5,
            typesize: 1,
            use_dict: true,
            ..Default::default()
        };

        let compressed = compress(data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(!header.use_dict());
        assert_eq!(decompress(&compressed).unwrap(), data);
    }

    #[test]
    fn test_zstd_dictionary_falls_back_when_c_sample_size_is_zero() {
        let data: Vec<u8> = (0..6000u32).map(|i| i as u8).collect();
        let cparams = CParams {
            compcode: BLOSC_ZSTD,
            clevel: 5,
            typesize: 1,
            blocksize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            use_dict: true,
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(!header.use_dict());
        assert_eq!(decompress(&compressed).unwrap(), data);
    }

    #[test]
    fn test_zstd_low_diversity_dictionary_content_is_capped() {
        let data = vec![0u8; 200_000];
        let cparams = CParams {
            compcode: BLOSC_ZSTD,
            clevel: 5,
            typesize: 1,
            blocksize: 4096,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            use_dict: true,
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(header.use_dict());
        let dict = embedded_codec_dictionary(&compressed, &header)
            .unwrap()
            .unwrap();
        let ddict = zstd_pure_rs::prelude::ZSTD_createDDict(dict).unwrap();
        let content = zstd_pure_rs::prelude::ZSTD_DDict_dictContent(&ddict);
        assert!(content.len() <= 512);
        assert_eq!(
            &dict[..4],
            &zstd_pure_rs::prelude::ZSTD_MAGIC_DICTIONARY.to_le_bytes()
        );
        assert_eq!(decompress(&compressed).unwrap(), data);
    }

    #[test]
    fn test_zstd_high_diversity_dictionary_content_is_not_capped() {
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| {
                i.wrapping_mul(1_103_515_245)
                    .rotate_left(i % 17)
                    .to_le_bytes()
            })
            .collect();
        let cparams = CParams {
            compcode: BLOSC_ZSTD,
            clevel: 5,
            typesize: 1,
            blocksize: 4096,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            use_dict: true,
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(header.use_dict());
        let dict = embedded_codec_dictionary(&compressed, &header)
            .unwrap()
            .unwrap();
        assert!(dict.len() > 512);
        assert!(dict.len() <= BLOSC2_MAXDICTSIZE);
        assert_eq!(
            &dict[..4],
            &zstd_pure_rs::prelude::ZSTD_MAGIC_DICTIONARY.to_le_bytes()
        );
        assert_eq!(decompress(&compressed).unwrap(), data);
    }

    #[test]
    fn test_zstd_dictionary_training_honors_declared_sample_sizes() {
        let sample_sizes = [512usize; 8];
        let mut samples = Vec::new();
        for idx in 0..sample_sizes.len() {
            samples.extend(std::iter::repeat_n(0x11 + idx as u8, sample_sizes[idx]));
        }
        let trailer = vec![0xfe; 1024];
        samples.extend_from_slice(&trailer);

        let dict = train_zstd_dictionary(&samples, 200_000, &sample_sizes).unwrap();
        assert_eq!(
            &dict[..4],
            &zstd_pure_rs::prelude::ZSTD_MAGIC_DICTIONARY.to_le_bytes()
        );
        let ddict = zstd_pure_rs::prelude::ZSTD_createDDict(&dict).unwrap();
        let content = zstd_pure_rs::prelude::ZSTD_DDict_dictContent(&ddict);
        assert!(!content.contains(&0xfe));
    }

    #[test]
    fn test_vlblocks_roundtrip() {
        let blocks: [&[u8]; 3] = [b"red\0", b"green-green\0", b"blue-blue-blue-blue\0"];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            nthreads: 4,
            ..Default::default()
        };

        let compressed = vlcompress(&blocks, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(header.vl_blocks());
        assert_eq!(header.version, BLOSC2_VERSION_FORMAT_VL_BLOCKS);
        assert_eq!(vlchunk_get_nblocks(&compressed).unwrap(), 3);
        assert_eq!(
            blosc2_vlchunk_get_nblocks_c(
                &compressed[..BLOSC_EXTENDED_HEADER_LENGTH],
                BLOSC_EXTENDED_HEADER_LENGTH as i32,
            ),
            (BLOSC2_ERROR_SUCCESS, 3)
        );

        let split = vldecompress(&compressed).unwrap();
        assert_eq!(
            split,
            blocks
                .iter()
                .map(|block| block.to_vec())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            vldecompress_block(&compressed, 1).unwrap(),
            b"green-green\0"
        );
        assert_eq!(
            decompress(&compressed).unwrap(),
            b"red\0green-green\0blue-blue-blue-blue\0"
        );
        assert!(getitem(&compressed, 2, 16).is_err());
        let mut delta_cparams = cparams.clone();
        delta_cparams.filters[BLOSC2_MAX_FILTERS - 2] = BLOSC_DELTA;
        let delta_compressed = vlcompress(&blocks, &delta_cparams).unwrap();
        assert_eq!(
            vldecompress(&delta_compressed).unwrap(),
            blocks
                .iter()
                .map(|block| block.to_vec())
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_vlblocks_typesize4_shuffle_and_bitshuffle_roundtrip() {
        let blocks: Vec<Vec<u8>> = [
            (0..64u32).collect::<Vec<_>>(),
            (1000..1137u32).collect::<Vec<_>>(),
            (9000..9131u32).map(|value| value ^ 0x55aa_3300).collect(),
        ]
        .into_iter()
        .map(|values| values.into_iter().flat_map(u32::to_le_bytes).collect())
        .collect();
        let block_refs: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
        let expected_concat: Vec<u8> = blocks
            .iter()
            .flat_map(|block| block.iter())
            .copied()
            .collect();

        for filter in [BLOSC_SHUFFLE, BLOSC_BITSHUFFLE] {
            let cparams = CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 4,
                nthreads: 4,
                filters: [0, 0, 0, 0, 0, filter],
                ..Default::default()
            };

            let compressed = vlcompress(&block_refs, &cparams).unwrap();
            let header = ChunkHeader::read(&compressed).unwrap();
            assert!(header.vl_blocks());
            assert_eq!(header.typesize, 4);
            assert_eq!(vldecompress(&compressed).unwrap(), blocks);
            assert_eq!(decompress(&compressed).unwrap(), expected_concat);
            assert!(getitem(&compressed, 60, 24).is_err());
        }
    }

    #[test]
    fn test_vlblocks_allow_non_typesize_multiple_block_sizes() {
        let blocks: [&[u8]; 3] = [b"abcde", b"123456789", b"tail-bytes-not-aligned"];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };

        let compressed = vlcompress(&blocks, &cparams).unwrap();
        let expected_concat: Vec<u8> = blocks
            .iter()
            .flat_map(|block| block.iter())
            .copied()
            .collect();
        assert_eq!(vldecompress(&compressed).unwrap(), blocks);
        assert_eq!(decompress(&compressed).unwrap(), expected_concat);
    }

    #[test]
    fn test_vlblocks_user_filter_receives_zero_block_offset() {
        const FILTER_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 40;
        let _ = crate::filters::register_filter(
            FILTER_ID,
            xor_user_filter_with_offset,
            xor_user_filter_with_offset,
        );
        let blocks: [&[u8]; 3] = [b"alpha", b"bravo-bravo", b"charlie-charlie-charlie"];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            filters: [0, 0, 0, 0, 0, FILTER_ID],
            filters_meta: [0, 0, 0, 0, 0, 0x5a],
            ..Default::default()
        };

        let compressed = vlcompress(&blocks, &cparams).unwrap();
        assert_eq!(vldecompress(&compressed).unwrap(), blocks);
        assert_eq!(vldecompress_block(&compressed, 1).unwrap(), b"bravo-bravo");
    }

    #[test]
    fn test_vlblock_postfilter_offsets_use_max_block_stride() {
        VL_POSTFILTER_OFFSET_SUM.store(0, AtomicOrdering::SeqCst);
        let blocks: [&[u8]; 3] = [b"abc", b"1234567", b"tail!"];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let dparams = DParams {
            postfilter: Some(record_vl_postfilter_offset),
            typesize: 1,
            ..Default::default()
        };

        let compressed = vlcompress(&blocks, &cparams).unwrap();
        assert_eq!(
            decompress_vl_blocks_with_dparams(&compressed, &dparams).unwrap(),
            blocks
        );
        assert_eq!(VL_POSTFILTER_OFFSET_SUM.load(AtomicOrdering::SeqCst), 21);
    }

    #[test]
    fn test_vl_decompression_paths_share_filter_postfilter_framing() {
        const FILTER_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 42;
        let _ = crate::filters::register_filter(
            FILTER_ID,
            xor_user_filter_with_offset,
            xor_user_filter_with_offset,
        );
        let blocks: Vec<Vec<u8>> = vec![
            b"alpha-variable-block".to_vec(),
            b"b".repeat(71),
            (0..97u8).map(|value| value.wrapping_mul(13)).collect(),
        ];
        let block_refs: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            filters: [0, 0, 0, 0, BLOSC_SHUFFLE, FILTER_ID],
            filters_meta: [0, 0, 0, 0, 0, 0x33],
            ..Default::default()
        };
        let dparams = DParams {
            postfilter: Some(xor_postfilter),
            typesize: 1,
            ..Default::default()
        };
        let compressed = vlcompress(&block_refs, &cparams).unwrap();

        let expected_blocks: Vec<Vec<u8>> = blocks
            .iter()
            .map(|block| block.iter().map(|byte| byte ^ 0x5a).collect())
            .collect();
        let expected_concat: Vec<u8> = expected_blocks.iter().flatten().copied().collect();

        assert_eq!(
            decompress_vl_blocks_with_dparams(&compressed, &dparams).unwrap(),
            expected_blocks
        );
        for (idx, expected) in expected_blocks.iter().enumerate() {
            assert_eq!(
                decompress_vl_block_with_dparams(&compressed, idx, &dparams).unwrap(),
                *expected
            );
        }
        assert_eq!(
            decompress_with_dparams(&compressed, &dparams).unwrap(),
            expected_concat
        );
        let mut dest = vec![0xa5; expected_concat.len()];
        assert_eq!(
            decompress_into_with_dparams(&compressed, &mut dest, &dparams).unwrap(),
            expected_concat.len()
        );
        assert_eq!(dest, expected_concat);

        let masked_dparams = DParams {
            postfilter: Some(xor_postfilter),
            block_maskout: Some(vec![false, true, false]),
            typesize: 1,
            ..Default::default()
        };
        let mut masked_blocks = expected_blocks.clone();
        masked_blocks[1] = vec![0; blocks[1].len()];
        assert_eq!(
            decompress_vl_blocks_with_dparams(&compressed, &masked_dparams).unwrap(),
            masked_blocks
        );
        let expected_masked_concat: Vec<u8> = masked_blocks.iter().flatten().copied().collect();
        assert_eq!(
            decompress_with_dparams(&compressed, &masked_dparams).unwrap(),
            expected_masked_concat
        );
    }

    #[test]
    fn test_vl_prefilter_failure_returns_error() {
        let blocks: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            filters: [0; BLOSC2_MAX_FILTERS],
            prefilter: Some(failing_prefilter),
            ..Default::default()
        };

        assert_eq!(
            vlcompress(&blocks, &cparams),
            Err("Execution of prefilter function failed")
        );
    }

    #[test]
    fn test_parallel_special_postfilter_receives_worker_tid() {
        POSTFILTER_TID_MASK.store(0, AtomicOrdering::SeqCst);
        let data = vec![0u8; 128 * 1024];
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 1024,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let dparams = DParams {
            nthreads: 4,
            typesize: 1,
            postfilter: Some(record_postfilter_tid),
            ..Default::default()
        };

        let compressed = compress(&data, &cparams).unwrap();
        assert_eq!(
            decompress_with_dparams(&compressed, &dparams).unwrap(),
            data
        );
        assert!(
            POSTFILTER_TID_MASK
                .load(AtomicOrdering::SeqCst)
                .count_ones()
                > 1
        );
    }

    #[test]
    fn test_parallel_vl_prefilter_receives_worker_tid() {
        let _lock = PREFILTER_TID_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        PREFILTER_TID_MASK.store(0, AtomicOrdering::SeqCst);
        let blocks: Vec<Vec<u8>> = (0..64)
            .map(|idx| format!("payload-block-{idx:03}-with-padding").into_bytes())
            .collect();
        let block_refs: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            nthreads: 4,
            filters: [0; BLOSC2_MAX_FILTERS],
            prefilter: Some(record_prefilter_tid),
            ..Default::default()
        };

        let compressed = vlcompress(&block_refs, &cparams).unwrap();
        assert_eq!(vldecompress(&compressed).unwrap(), blocks);
        assert!(PREFILTER_TID_MASK.load(AtomicOrdering::SeqCst).count_ones() > 1);
    }

    #[test]
    fn test_zstd_dictionary_vlblocks_roundtrip() {
        let blocks: Vec<Vec<u8>> = (0..64)
            .map(|i| {
                format!(
                    "{{\"id\":\"ingredient-{i:03}\",\"vegan\":\"{}\",\"percent\":{},\"text\":\"INGREDIENT NUMBER {i:03}\"}}",
                    if i % 3 == 0 { "maybe" } else { "yes" },
                    i % 17
                )
                .into_bytes()
            })
            .collect();
        let block_refs: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
        let cparams = CParams {
            compcode: BLOSC_ZSTD,
            clevel: 5,
            typesize: 1,
            nthreads: 4,
            use_dict: true,
            ..Default::default()
        };

        let compressed = vlcompress(&block_refs, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(header.vl_blocks());
        assert!(header.use_dict());
        assert!(embedded_codec_dictionary(&compressed, &header)
            .unwrap()
            .is_some());

        assert_eq!(vldecompress(&compressed).unwrap(), blocks);
        assert_eq!(vldecompress_block(&compressed, 17).unwrap(), blocks[17]);
        let expected_concat: Vec<u8> = blocks.iter().flatten().copied().collect();
        assert_eq!(decompress(&compressed).unwrap(), expected_concat);
        assert!(getitem(&compressed, 10, 128).is_err());
    }

    #[test]
    fn test_lz4_dictionary_vlblocks_roundtrip() {
        let blocks: Vec<Vec<u8>> = (0..64)
            .map(|i| {
                format!(
                    "{{\"id\":\"ingredient-{i:03}\",\"vegan\":\"{}\",\"percent\":{},\"text\":\"INGREDIENT NUMBER {i:03}\"}}",
                    if i % 3 == 0 { "maybe" } else { "yes" },
                    i % 17
                )
                .into_bytes()
            })
            .collect();
        let block_refs: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            nthreads: 4,
            use_dict: true,
            ..Default::default()
        };

        let compressed = vlcompress(&block_refs, &cparams).unwrap();
        let header = ChunkHeader::read(&compressed).unwrap();
        assert!(header.vl_blocks());
        assert!(header.use_dict());
        assert!(embedded_codec_dictionary(&compressed, &header)
            .unwrap()
            .is_some());

        assert_eq!(vldecompress(&compressed).unwrap(), blocks);
        assert_eq!(vldecompress_block(&compressed, 17).unwrap(), blocks[17]);
        let expected_concat: Vec<u8> = blocks.iter().flatten().copied().collect();
        assert_eq!(decompress(&compressed).unwrap(), expected_concat);
        assert!(getitem(&compressed, 10, 128).is_err());
    }

    #[test]
    fn test_multithreaded_matches_singlethreaded() {
        let data: Vec<u8> = (0..50000u32).flat_map(|i| i.to_le_bytes()).collect();

        let cparams_1t = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            // The automatic size depends on the number of threads.
            blocksize: 32 * 1024,
            nthreads: 1,
            ..Default::default()
        };
        let cparams_4t = CParams {
            nthreads: 4,
            ..cparams_1t.clone()
        };

        let c1 = compress(&data, &cparams_1t).unwrap();
        let c4 = compress(&data, &cparams_4t).unwrap();

        // Compressed output should be identical (same algorithm)
        assert_eq!(
            c1, c4,
            "Multi-threaded compress should match single-threaded"
        );

        let d1 = decompress(&c1).unwrap();
        let d4 = decompress_with_threads(&c4, 4).unwrap();
        assert_eq!(d1, d4);
        assert_eq!(data, d1);
    }

    #[test]
    fn test_repeated_compress_decompress_cycles() {
        for iteration in 0..200u32 {
            let data: Vec<u8> = (0..4096u32)
                .flat_map(|i| i.wrapping_mul(31).wrapping_add(iteration).to_le_bytes())
                .collect();
            let cparams = CParams {
                compcode: match iteration % 4 {
                    0 => BLOSC_BLOSCLZ,
                    1 => BLOSC_LZ4,
                    2 => BLOSC_ZLIB,
                    _ => BLOSC_ZSTD,
                },
                clevel: (iteration % 10) as u8,
                typesize: 4,
                splitmode: match iteration % 3 {
                    0 => BLOSC_ALWAYS_SPLIT,
                    1 => BLOSC_NEVER_SPLIT,
                    _ => BLOSC_FORWARD_COMPAT_SPLIT,
                },
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            };

            let compressed = compress(&data, &cparams).unwrap();
            let restored = decompress(&compressed).unwrap();
            assert_eq!(restored, data, "cycle {iteration} failed");
        }
    }

    #[test]
    fn test_parallel_thread_safety_roundtrips() {
        let handles: Vec<_> = (0..8u32)
            .map(|thread_id| {
                std::thread::spawn(move || {
                    for iteration in 0..50u32 {
                        let data: Vec<u8> = (0..2048u32)
                            .flat_map(|i| {
                                i.wrapping_mul(17)
                                    .wrapping_add(thread_id * 1000 + iteration)
                                    .to_le_bytes()
                            })
                            .collect();
                        let cparams = CParams {
                            compcode: if iteration % 2 == 0 {
                                BLOSC_LZ4
                            } else {
                                BLOSC_ZSTD
                            },
                            clevel: 5,
                            typesize: 4,
                            nthreads: 4,
                            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
                            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                            ..Default::default()
                        };

                        let compressed = compress(&data, &cparams).unwrap();
                        let restored = decompress_with_threads(&compressed, 4).unwrap();
                        assert_eq!(restored, data);
                    }
                })
            })
            .collect();

        for handle in handles {
            handle.join().expect("worker thread panicked");
        }
    }
}
