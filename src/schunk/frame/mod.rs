//! Frame format implementation.
//!
//! The frame format uses msgpack encoding for the header and stores
//! compressed chunks contiguously with an offset index.

mod header;
mod lazy;
mod offsets;
mod read;
mod sparse_files;
mod sparse_read;
mod sparse_write;
mod write;

pub(super) use self::header::*;
pub use self::lazy::*;
pub(super) use self::offsets::*;
pub use self::read::*;
pub(super) use self::sparse_files::*;
pub use self::sparse_read::*;
pub use self::sparse_write::*;
pub use self::write::*;
use super::*;

// Msgpack format markers
const MSGPACK_FIXARRAY_14: u8 = 0x9E; // fixarray with 14 elements
const MSGPACK_STR8: u8 = 0xA8; // fixstr of 8 bytes
const MSGPACK_INT32: u8 = 0xD2;
const MSGPACK_UINT64: u8 = 0xCF;
const MSGPACK_INT64: u8 = 0xD3;
const MSGPACK_INT16: u8 = 0xD1;
const MSGPACK_STR4: u8 = 0xA4; // fixstr of 4 bytes
const MSGPACK_STR16: u8 = 0xDA;
const MSGPACK_BIN32: u8 = 0xC6;
const MSGPACK_UINT16: u8 = 0xCD;
const MSGPACK_UINT32: u8 = 0xCE;
const MSGPACK_MAP16: u8 = 0xDE;
const MSGPACK_ARRAY16: u8 = 0xDC;
const MSGPACK_TRUE: u8 = 0xC3;
const MSGPACK_FALSE: u8 = 0xC2;
const MSGPACK_FIXEXT16: u8 = 0xD8;

const FRAME_MAGIC: &[u8] = b"b2frame\0";

pub(super) const FRAME_HEADER_MIN_LEN: usize = 87;

pub(super) fn declared_frame_size_prefix(data: &[u8]) -> Option<usize> {
    if data.len() < 24
        || data[0] != MSGPACK_FIXARRAY_14
        || data[1] != MSGPACK_STR8
        || &data[2..10] != FRAME_MAGIC
        || data[15] != MSGPACK_UINT64
    {
        return None;
    }
    usize::try_from(u64::from_be_bytes(data[16..24].try_into().ok()?)).ok()
}

pub(in crate::schunk) fn declared_frame_size(data: &[u8]) -> Option<usize> {
    let frame_size = declared_frame_size_prefix(data)?;
    (frame_size <= data.len()).then_some(frame_size)
}

/// Cached frame-level parameters needed for special-offset materialization
/// and frame chunk validation.
pub(in crate::schunk) struct FrameChunkSpec {
    pub(in crate::schunk) typesize: i32,
}

pub(super) struct FrameMetadata {
    cparams: CParams,
    dparams: DParams,
    chunksize: usize,
    nbytes: i64,
    cbytes: i64,
    metalayers: Vec<Metalayer>,
    vlmetalayers: Vec<Metalayer>,
    frame_vlblocks: bool,
    variable_chunks: bool,
}
