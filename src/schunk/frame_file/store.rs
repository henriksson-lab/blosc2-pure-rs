//! [`FrameFile`] as the [`Store`] of a super-chunk.

use super::{DiskFile, Edit, FrameError, FrameFile, Options, Snapshot, Version};
use crate::header::ChunkHeader;
use crate::schunk::change::{Change, ChunkBytes, Index, Store, StoreError};
use crate::schunk::frame;
use std::borrow::Cow;
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};

impl From<FrameError> for StoreError {
    fn from(err: FrameError) -> Self {
        let invalid = |what| std::io::Error::new(std::io::ErrorKind::InvalidData, what);
        match err {
            // This tells if it is about a lock.
            FrameError::Io(err) => err.into(),
            FrameError::Changed => Self::Changed,
            FrameError::NoRoom => Self::NoRoom,
            FrameError::NotInPlace(what) => Self::NotInPlace(what),
            FrameError::Unknown(err) | FrameError::NotSynced(err) => Self::Io(err),
            err @ (FrameError::Corrupt(_) | FrameError::Invalid(_)) => {
                Self::Io(invalid(err.to_string()))
            }
        }
    }
}

/// A contiguous frame that is changed in place.
#[derive(Debug)]
pub(in crate::schunk) struct FrameStore {
    /// Reading does not take this.
    frame: Mutex<FrameFile<DiskFile>>,
}

fn index_of(snapshot: Snapshot<DiskFile>) -> Index {
    Index {
        offsets: snapshot.offsets()[..snapshot.nchunks()].to_vec(),
        pin: Some(Arc::new(snapshot)),
    }
}

fn borrowed(chunks: &[(usize, ChunkBytes)]) -> Vec<(usize, Cow<'_, [u8]>)> {
    let chunks = chunks.iter();
    chunks
        .map(|(idx, chunk)| (*idx, Cow::Borrowed(&**chunk)))
        .collect()
}

fn snapshot_of(index: &Index) -> Option<&Snapshot<DiskFile>> {
    index.pin.as_ref()?.downcast_ref()
}

impl FrameStore {
    /// Open the frame at byte `offset` of a file for changes.
    pub(in crate::schunk) fn open(
        path: &Path,
        offset: u64,
        options: Options,
    ) -> Result<Self, FrameError> {
        let mut frame = FrameFile::open(path, offset, true)?;
        frame.options = options;
        let frame = Mutex::new(frame);
        Ok(Self { frame })
    }

    pub(in crate::schunk) fn present(&self) -> Arc<Version> {
        super::lock(&self.frame).version.clone()
    }

    #[cfg(test)]
    pub(in crate::schunk) fn index(&self) -> Index {
        index_of(super::lock(&self.frame).snapshot())
    }

    /// Change the version `old`, and return the new one.
    pub(in crate::schunk) fn change(
        &self,
        old: &Weak<Version>,
        change: &Change<'_>,
    ) -> Result<Arc<Version>, FrameError> {
        let mut frame = super::lock(&self.frame);
        if old.as_ptr() != Arc::as_ptr(&frame.version) {
            return Err(FrameError::Changed);
        }
        commit(&mut frame, change)?;
        Ok(frame.version.clone())
    }
}

fn commit(frame: &mut FrameFile<DiskFile>, change: &Change<'_>) -> Result<(), FrameError> {
    let edit = Edit {
        replaced: borrowed(&change.edit.replaced),
        deleted: change.edit.deleted.clone(),
        inserted: borrowed(&change.edit.inserted),
        order: change.edit.order.clone(),
        ..Edit::default()
    };
    let header = frame::build_header(&change.info, 0);
    let trailer = frame::build_trailer(&change.info);
    frame.commit_to(&edit, Some(&(header, trailer)))
}

impl Store for FrameStore {
    fn read(&self, index: &Index, idx: usize) -> Result<ChunkBytes, String> {
        let snapshot = snapshot_of(index).ok_or("The index is not from this file")?;
        let chunk = snapshot.read_chunk(idx).map_err(|err| err.to_string())?;
        Ok(chunk.into())
    }

    fn read_header(&self, index: &Index, idx: usize) -> Result<ChunkHeader, String> {
        let snapshot = snapshot_of(index).ok_or("The index is not from this file")?;
        snapshot.chunk_header(idx).map_err(|err| err.to_string())
    }

    fn commit(&self, old: &Index, change: &Change<'_>) -> Result<Index, StoreError> {
        let mut frame = super::lock(&self.frame);
        let is_present = |old: &Snapshot<_>| Arc::ptr_eq(&old.version, &frame.version);
        if !snapshot_of(old).is_some_and(is_present) {
            return Err(StoreError::Changed);
        }
        match commit(&mut frame, change) {
            Ok(()) => Ok(index_of(frame.snapshot())),
            Err(FrameError::NotSynced(err)) => {
                Err(StoreError::NotSynced(err, index_of(frame.snapshot())))
            }
            Err(err) => Err(err.into()),
        }
    }

    fn data_cbytes(&self) -> u64 {
        super::lock(&self.frame).cbytes()
    }

    fn frame_len(&self) -> u64 {
        super::lock(&self.frame).frame_len()
    }
}
