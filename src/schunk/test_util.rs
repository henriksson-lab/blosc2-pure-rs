//! Helpers of the unit tests in several modules.

use super::*;
use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};

pub(super) static CONTEXT_FILTER_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
/// For tests that use `LAST_PREFILTER_NCHUNK` or `LAST_POSTFILTER_NCHUNK`.
pub(super) static LAST_NCHUNK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
pub(super) static LAST_PREFILTER_NCHUNK: AtomicI64 = AtomicI64::new(-99);
pub(super) static LAST_POSTFILTER_NCHUNK: AtomicI64 = AtomicI64::new(-99);

pub(super) fn record_prefilter_nchunk(params: &mut compress::PrefilterParams<'_>) -> i32 {
    LAST_PREFILTER_NCHUNK.store(params.nchunk, AtomicOrdering::SeqCst);
    params.output.copy_from_slice(params.input);
    0
}

pub(super) fn record_postfilter_nchunk(params: &mut compress::PostfilterParams<'_>) -> i32 {
    LAST_POSTFILTER_NCHUNK.store(params.nchunk, AtomicOrdering::SeqCst);
    params.output.copy_from_slice(params.input);
    0
}

impl Schunk {
    pub(crate) fn stored_chunks(&self) -> Vec<ChunkBytes> {
        self.last_contents().chunk_list()
    }

    /// Change bytes of a stored chunk behind the back of everything else.
    pub(crate) fn damage_chunk(&mut self, idx: usize, change: impl FnOnce(&mut Vec<u8>)) {
        let mut state = lock_recovering(&self.backing.state);
        Arc::make_mut(&mut state.contents).damage(idx, change);
    }

    /// Where the chunks were read from in a frame, or are in the attached one.
    pub(super) fn known_offsets(&self) -> Option<Vec<u64>> {
        let read = self.read_from.as_ref().filter(|_| self.is_current());
        let stored = self.stored_frame();
        let stored = stored.map(|stored| stored.offsets().to_vec());
        stored.or_else(|| read.map(|read| read.offsets.clone()))
    }

    pub(super) fn attach(&mut self, path: PathBuf, storage: FrameStorage) {
        self.storage = storage;
        self.attached_frame = Some(AttachedFrame::new(&path, storage, 0, None));
    }
}

/// Build a frame whose offsets chunk repeats `offset` for `nchunks` chunks.
pub(super) fn frame_with_repeated_offset(
    stored: &[u8],
    offset: u64,
    nchunks: usize,
    chunksize: i32,
    nbytes: i64,
) -> Vec<u8> {
    let mut schunk = Schunk::new(
        CParams {
            typesize: 1,
            ..Default::default()
        },
        DParams::default(),
    );
    schunk.append_buffer(b"x").unwrap();
    let info = FrameInfo {
        nbytes,
        chunksize,
        ..schunk.frame_info()
    };
    let mut frame = frame::build_header(&info, stored.len() as i64);
    frame.extend_from_slice(stored);
    let offsets = compress::special_chunk_with_cparams_no_env(
        BLOSC2_SPECIAL_VALUE,
        nchunks * 8,
        &CParams {
            typesize: 8,
            ..Default::default()
        },
        Some(&offset.to_le_bytes()),
    )
    .unwrap();
    frame.extend_from_slice(&offsets);
    frame.extend_from_slice(&frame::build_trailer(&info));
    let frame_len = frame.len() as u64;
    frame[16..24].copy_from_slice(&frame_len.to_be_bytes());
    frame
}

pub(super) fn frame_offsets_from_bytes(frame: &[u8], data_cbytes: usize) -> Vec<u64> {
    let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
    let data_end = header_size + data_cbytes;
    let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
    let offsets_end = data_end + offsets_header.cbytes as usize;
    compress::decompress_chunk(&frame[data_end..offsets_end])
        .unwrap()
        .chunks_exact(8)
        .map(|bytes| u64::from_le_bytes(bytes.try_into().unwrap()))
        .collect()
}

pub(super) fn frame_mutation_seed() -> Schunk {
    let mut schunk = Schunk::new(CParams::default(), DParams::default());
    schunk.append_buffer(b"alpha").unwrap();
    schunk.append_buffer(b"bravo").unwrap();
    schunk.append_buffer(b"charlie").unwrap();
    schunk.add_metalayer("fixed", b"oldmeta").unwrap();
    schunk.add_vlmetalayer("vl", b"old-vl").unwrap();
    schunk
}

pub(super) fn mutate_opened_frame_schunk(schunk: &mut Schunk) {
    schunk.append_buffer(b"delta").unwrap();
    schunk.insert_buffer(1, b"insert").unwrap();
    schunk.update_chunk(2, b"BRAVO").unwrap();
    schunk.delete_chunk(0).unwrap();
    schunk.reorder_chunks(&[2, 0, 1, 3]).unwrap();
    schunk.update_metalayer("fixed", b"newmeta").unwrap();
    schunk.update_vlmetalayer("vl", b"new-vl").unwrap();
}

pub(super) fn assert_opened_frame_mutations_persisted(restored: Schunk) {
    assert_eq!(
        restored.decompress_all().unwrap(),
        b"charlieinsertBRAVOdelta"
    );
    assert_eq!(restored.nchunks(), 4);
    assert_eq!(restored.metalayer("fixed"), Some(&b"newmeta"[..]));
    assert_eq!(restored.vlmetalayer("vl"), Some(&b"new-vl"[..]));
}

pub(super) fn mixed_data(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

pub(super) fn schunk_with_typesize(typesize: i32) -> Schunk {
    Schunk::new(
        CParams {
            typesize,
            ..Default::default()
        },
        DParams::default(),
    )
}

pub(super) fn chunks_on_disk(path: &Path) -> Vec<Vec<u8>> {
    let schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    let chunks: Vec<_> = (0..schunk.nchunks())
        .map(|idx| schunk.decompress_chunk(idx).unwrap())
        .collect();
    let lazy = if path.is_dir() {
        Schunk::open_lazy_sparse_frame(path).unwrap()
    } else {
        Schunk::open_lazy_frame(path).unwrap()
    };
    assert_eq!(lazy.decompress_all().unwrap(), chunks.concat());
    chunks
}

/// `schunk` as a contiguous frame with other offsets, and more data after its chunks.
pub(super) fn frame_with_offsets(schunk: &Schunk, more_data: &[u8], offsets: &[u64]) -> Vec<u8> {
    let frame = schunk.to_contiguous_frame().unwrap();
    let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
    let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
    let data_end = header_size + cbytes;
    let offsets_len = frame::offsets_chunk_len(&frame, data_end, frame.len()).unwrap();
    let mut changed = [&frame[..data_end], more_data].concat();
    changed.extend(frame::build_offsets_chunk(&frame::offsets_bytes(offsets)));
    changed.extend_from_slice(&frame[data_end + offsets_len..]);
    let len = changed.len() as u64;
    changed[16..24].copy_from_slice(&len.to_be_bytes());
    let cbytes = (cbytes + more_data.len()) as i64;
    changed[39..47].copy_from_slice(&cbytes.to_be_bytes());
    changed
}

pub(super) fn open_lazy_bytes(frame: &[u8]) -> Result<(tempfile::TempDir, LazySchunk), String> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    std::fs::write(&path, frame).unwrap();
    Schunk::open_lazy_frame(&path).map(|lazy| (dir, lazy))
}

/// A sparse frame of `len` chunks that are filled with `value`.
pub(super) fn write_filled_sframe(path: &Path, value: u8, len: usize) {
    let mut schunk = Schunk::new(CParams::default(), DParams::default());
    for idx in 0..len {
        let mut data = vec![value; 400];
        data[0] = idx as u8;
        schunk.append_buffer(&data).unwrap();
    }
    schunk.write_sparse_frame_dir(path).unwrap();
}

/// Run `test` while `hook` is called before every chunk file that it opens, with
/// the number of earlier calls. Returns the number of calls too.
#[cfg(unix)]
pub(super) fn with_chunk_hook<T>(
    mut hook: impl FnMut(usize) + 'static,
    test: impl FnOnce() -> T,
) -> (T, usize) {
    let calls = std::rc::Rc::new(std::cell::Cell::new(0));
    let counter = std::rc::Rc::clone(&calls);
    BEFORE_SFRAME_CHUNK.set(Some(Box::new(move || {
        hook(counter.replace(counter.get() + 1));
    })));
    let result = test();
    BEFORE_SFRAME_CHUNK.set(None);
    (result, calls.get())
}

#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum HowToRead {
    /// All chunks at once.
    InMemory,
    /// Chunks stay in their files.
    Open,
    Lazy,
}

/// What all chunks of a sparse frame are filled with.
#[cfg(unix)]
pub(super) fn sframe_filling(path: &Path, how: HowToRead) -> Result<(usize, Vec<u8>), String> {
    let (nchunks, data) = match how {
        HowToRead::InMemory => {
            let schunk = frame::read_sframe_dir(path)?;
            (schunk.nchunks(), schunk.decompress_all()?)
        }
        HowToRead::Lazy => {
            let schunk = Schunk::open_lazy_frame(path)?;
            (schunk.nchunks(), schunk.decompress_all()?)
        }
        HowToRead::Open => {
            let schunk = Schunk::open(path.to_str().unwrap())?;
            (schunk.nchunks(), schunk.decompress_all()?)
        }
    };
    let mut values: Vec<u8> = data.chunks(400).flat_map(|c| c[1..].to_vec()).collect();
    values.dedup();
    Ok((nchunks as usize, values))
}

pub(super) fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

/// Calls `action` the first time that this thread gets to `step`.
#[cfg(unix)]
pub(super) fn at_sframe_step(step: &'static str, action: impl FnOnce() + 'static) {
    let mut action = Some(action);
    AFTER_SFRAME_STEP.set(Some(Box::new(move |now| {
        if let Some(action) = action.take_if(|_| now == step) {
            action();
        }
    })));
}
