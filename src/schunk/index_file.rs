//! Telling versions of the index file of a sparse frame apart.
//!
//! The inode, the times and the length of a file do not do that. File systems use an inode
//! again at once, and their clock stands still for some milliseconds. So an index that is
//! written after another one often has all of them in common.

use super::frame_file::{new_stamp, read_file_at};
use super::*;
use zstd_pure_rs::common::xxhash::XXH64;

/// A random number between offsets chunk and trailer, in every index that this crate writes
/// for a change in place. It starts with [`STAMP_MAGIC`]. C ignores what is there, and leaves
/// it out when it changes chunks. A new directory needs none, as [`frame::SparseFrame`] keeps
/// the old one open.
const STAMP_LEN: usize = 24;
const STAMP_MAGIC: &[u8; 8] = b"b2sindex";

/// Put a new stamp into an index with chunks. `tail` is what follows the header, and starts
/// with the offsets chunk.
pub(super) fn add_stamp(header: &mut [u8], tail: &mut Vec<u8>, offsets_len: usize) {
    let stamp = [&STAMP_MAGIC[..], &new_stamp()].concat();
    tail.splice(offsets_len..offsets_len, stamp);
    let frame_len = (header.len() + tail.len()) as u64;
    header[16..24].copy_from_slice(&frame_len.to_be_bytes());
}

/// Length of the stamp at the start of `rest`, which is what follows the offsets chunk.
pub(super) fn stamp_len(rest: &[u8]) -> usize {
    match rest.len() > STAMP_LEN && rest.starts_with(STAMP_MAGIC) {
        true => STAMP_LEN,
        false => 0,
    }
}

/// The index file of a sparse frame at some time.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct IndexFile {
    pub(super) file: FileIdentity,
    /// Where the frame starts, and the lengths of it and its header.
    start: u64,
    header_len: u64,
    len: u64,
    /// Where the stamp is, or the rest if there is none.
    rest: u64,
    /// Of the header, and of all from the stamp on. The offsets chunk need not be read then.
    hash: u64,
    has_stamp: bool,
}

impl IndexFile {
    /// `header` and `tail` are what it has at `start`. `trailer` is where the trailer starts in
    /// `tail`.
    pub(super) fn new(
        file: FileIdentity,
        start: u64,
        header: &[u8],
        tail: &[u8],
        trailer: usize,
    ) -> Self {
        let stamp = trailer.checked_sub(STAMP_LEN);
        let stamp = stamp.filter(|&at| stamp_len(&tail[at..]) > 0);
        let rest = stamp.unwrap_or(0);
        Self {
            file,
            start,
            header_len: header.len() as u64,
            len: (header.len() + tail.len()) as u64,
            rest: (header.len() + rest) as u64,
            hash: Self::hash(header, &tail[rest..]),
            has_stamp: stamp.is_some(),
        }
    }

    /// Where the frame starts in the file.
    pub(super) fn start(&self) -> u64 {
        self.start
    }

    fn hash(header: &[u8], rest: &[u8]) -> u64 {
        XXH64(rest, XXH64(header, 0))
    }

    /// Whether the file at `path` has this content.
    pub(super) fn has_content(&self, path: &Path) -> bool {
        let read = || -> std::io::Result<bool> {
            let file = open_frame_file(path)?;
            if file.metadata()?.len() < self.start + self.len {
                return Ok(false);
            }
            let mut header = vec![0; self.header_len as usize];
            read_file_at(&file, &mut header, self.start)?;
            let mut rest = vec![0; (self.len - self.rest) as usize];
            read_file_at(&file, &mut rest, self.start + self.rest)?;
            Ok(Self::hash(&header, &rest) == self.hash)
        };
        read().unwrap_or(false)
    }

    /// Whether the file at `path`, whose identity is `now`, is still this version. `modified`
    /// is the time of a chunk file: another index can only look the same if its chunks are as
    /// old as itself, so its content is only looked at then.
    pub(super) fn is_index_of(
        &self,
        path: &Path,
        now: Option<FileIdentity>,
        modified: Option<std::time::SystemTime>,
    ) -> bool {
        match now.is_some_and(|now| now.is_same_file(&self.file)) {
            true => {
                modified.is_some_and(|time| time != self.file.modified()) || self.has_content(path)
            }
            false => self.has_stamp && self.has_content(path),
        }
    }

    /// Whether the file at `path` is still this version. Without a stamp, C could have put
    /// other chunks behind the same content, so it must be the same file then.
    pub(super) fn is_at(&self, path: &Path) -> bool {
        (self.has_stamp || self.file.is_at(path)) && self.has_content(path)
    }
}
