//! Frames changed in place, read and changed by C in turns. See also `frame_file.rs`.

mod common;
mod frame_file_util;

use blosc2_pure_rs::b2nd::{
    b2nd_from_cbuffer, b2nd_open, b2nd_to_cbuffer_vec, b2nd_to_cframe, B2ndMeta,
};
use blosc2_pure_rs::compress::DParams;
use blosc2_pure_rs::schunk::frame_file::{Edit, FrameFile, MetadataEdit, Storage};
use blosc2_pure_rs::schunk::Metalayer;
use common::{ffi, Blosc2};
use frame_file_util::*;
use std::ffi::CString;
use std::path::Path;

struct CSchunk(*mut ffi::blosc2_schunk);

impl Drop for CSchunk {
    fn drop(&mut self) {
        unsafe { ffi::blosc2_schunk_free(self.0) };
    }
}

impl CSchunk {
    fn open(path: &Path, offset: usize) -> Self {
        let path = CString::new(path.to_str().unwrap()).unwrap();
        let schunk = unsafe { ffi::blosc2_schunk_open_offset(path.as_ptr(), offset as i64) };
        assert!(!schunk.is_null(), "C does not open the frame");
        Self(schunk)
    }

    fn check(&self, model: &Model) {
        unsafe {
            assert_eq!((*self.0).nchunks, model.items.len() as i64);
            let mut data = vec![0u8; 3 * model.chunksize + 8];
            for (idx, item) in model.items.iter().enumerate() {
                let size = ffi::blosc2_schunk_decompress_chunk(
                    self.0,
                    idx as i64,
                    data.as_mut_ptr().cast(),
                    data.len() as i32,
                );
                assert_eq!(size, item.size as i32, "chunk {idx} of {:?}", model.kind);
                assert!(data[..item.size] == item.data(), "chunk {idx}");
            }
            let mut content = std::ptr::null_mut();
            let mut len = 0;
            let has_vlmeta = ffi::blosc2_vlmeta_exists(self.0, c"vm".as_ptr()) >= 0;
            assert_eq!(has_vlmeta, !model.vlmeta.is_empty());
            if has_vlmeta {
                let status = ffi::blosc2_vlmeta_get(self.0, c"vm".as_ptr(), &mut content, &mut len);
                assert!(status >= 0);
                let found = std::slice::from_raw_parts(content, len as usize);
                assert_eq!(found, model.vlmeta.as_bytes());
                libc_free(content.cast());
            }
            // `static inline` functions have no bindings.
            let metalayer = (*self.0).metalayers[0].read();
            let found = std::slice::from_raw_parts(metalayer.content, 10);
            assert_eq!(found, model.meta);
        }
    }

    fn check_copy(&self, model: &Model) {
        unsafe {
            let mut storage: ffi::blosc2_storage = std::mem::zeroed();
            let copy = Self(ffi::blosc2_schunk_copy(self.0, &mut storage));
            assert!(!copy.0.is_null());
            copy.check(model);
        }
    }

    fn edit(&self, model: &mut Model, random: &mut Random, kinds: &[u8]) {
        let kind = kinds[random.below(kinds.len())];
        let len = model.items.len();
        let kind = if len < 2 && kind != b'v' { b'a' } else { kind };
        // C refuses some sizes as long as the frame has a fixed chunk size.
        let has_fixed_size = model.kind != Kind::Regular && unsafe { (*self.0).chunksize } > 0;
        let kind = if has_fixed_size { b'v' } else { kind };
        let idx = random.below(len);
        let mut item = model.new_item(random);
        if model.kind != Kind::Regular && item.data().iter().all(|&byte| byte == 0) {
            // C marks zeros in the index, and then divides by the chunk size, which is 0.
            item = model.new_item(random);
        }
        let mut chunk = item.chunk();
        let chunk = chunk.as_mut_ptr();
        let status = unsafe {
            match kind {
                b'a' => {
                    model.items.push(item);
                    ffi::blosc2_schunk_append_chunk(self.0, chunk, true)
                }
                b'i' => {
                    model.items.insert(idx, item);
                    ffi::blosc2_schunk_insert_chunk(self.0, idx as i64, chunk, true)
                }
                b'u' => {
                    model.items[idx] = item;
                    ffi::blosc2_schunk_update_chunk(self.0, idx as i64, chunk, true)
                }
                b'd' => {
                    model.items.remove(idx);
                    ffi::blosc2_schunk_delete_chunk(self.0, idx as i64)
                }
                b'r' => {
                    let mut order: Vec<i64> = (0..len as i64).collect();
                    order.rotate_left(idx);
                    model.items.rotate_left(idx);
                    i64::from(ffi::blosc2_schunk_reorder_offsets(
                        self.0,
                        order.as_mut_ptr(),
                    ))
                }
                _ => {
                    let is_new = model.vlmeta.is_empty();
                    model.vlmeta = "c".repeat(1 + random.below(300));
                    let content = model.vlmeta.as_ptr().cast_mut();
                    let len = model.vlmeta.len() as i32;
                    let name = c"vm".as_ptr();
                    let cparams = std::ptr::null_mut();
                    i64::from(match is_new {
                        true => ffi::blosc2_vlmeta_add(self.0, name, content, len, cparams),
                        false => ffi::blosc2_vlmeta_update(self.0, name, content, len, cparams),
                    })
                }
            }
        };
        assert!(status >= 0, "C fails to do {:?}: {status}", kind as char);
    }
}

extern "C" {
    #[link_name = "free"]
    fn libc_free(ptr: *mut std::ffi::c_void);
}

fn check_with_c(path: &Path, content: &[u8], base: usize, model: &Model) {
    std::fs::write(path, content).unwrap();
    let schunk = CSchunk::open(path, base);
    schunk.check(model);
    schunk.check_copy(model);
}

fn edit_in_turns(kind: Kind, seed: u64, rounds: usize, kinds_for_c: &[u8]) -> (usize, usize) {
    let _blosc = Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let state = dir.path().join("state.b2frame");
    let mut random = Random(seed);
    let mut model = Model::new(kind, 4096, [1, 3, 40][seed as usize % 3], seed);
    std::fs::write(&path, model.frame()).unwrap();
    let mut held = FrameFile::open(&path, 0, true).unwrap();
    let (mut edits, mut states) = (0, 0);
    for _ in 0..rounds {
        // In memory to see every write.
        let store = Memory::new(std::fs::read(&path).unwrap());
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        for _ in 0..1 + random.below(8) {
            let before = model.clone();
            let old = store.content();
            let with_cuts = random.chance(15);
            store.faults.lock().unwrap().log = with_cuts.then(Vec::new);
            frame.commit(&model.edit(&mut random, 3)).unwrap();
            edits += 1;
            check_with_c(&state, &store.content(), 0, &model);
            let log = store.faults.lock().unwrap().log.take();
            for (content, switches) in log.map_or(vec![], |log| {
                cuts(&old, &log, 0, frame.header().len(), &mut random)
            }) {
                let opened = FrameFile::with_storage(Memory::new(content.clone()), 0).unwrap();
                let is_new = switches > 0 && (!model.items.is_empty() || opened.nchunks() == 0);
                let expected = if is_new { &model } else { &before };
                check_with_c(&state, &content, 0, expected);
                states += 1;
            }
        }
        std::fs::write(&path, store.content()).unwrap();
        model.check(&store.content(), 0);

        if !model.items.is_empty() && random.chance(60) {
            let schunk = CSchunk::open(&path, 0);
            for _ in 0..1 + random.below(6) {
                schunk.edit(&mut model, &mut random, kinds_for_c);
                CSchunk::open(&path, 0).check(&model);
                edits += 1;
            }
            drop(schunk);
            // A handle that was open meanwhile notices.
            let edit = model.clone().edit(&mut random, 1);
            assert!(held.commit(&edit).is_err());
            held.refresh().unwrap();
            model.check_frame(&held);
        } else {
            held.refresh().unwrap();
        }
        // The same handle on disk.
        held.commit(&model.edit(&mut random, 2)).unwrap();
        held.compact(20_000).unwrap();
        CSchunk::open(&path, 0).check(&model);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), held.frame_len());
    }
    (edits, states)
}

#[test]
fn regular_chunks_in_turns_with_c() {
    for seed in 0..8 {
        println!("{:?}", edit_in_turns(Kind::Regular, seed, 25, b"uuidarv"));
    }
}

#[test]
fn variable_chunks_in_turns_with_c() {
    for seed in 0..6 {
        println!("{:?}", edit_in_turns(Kind::Variable, seed, 15, b"uuidarv"));
    }
}

#[test]
fn vlblock_chunks_in_turns_with_c() {
    for seed in 0..6 {
        println!("{:?}", edit_in_turns(Kind::VlBlocks, seed, 15, b"uuidarv"));
    }
}

/// C reads a frame between other data after our edits.
#[test]
fn c_reads_frames_between_other_data() {
    let _blosc = Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let mut random = Random(3);
    let mut model = Model::new(Kind::Regular, 4096, 20, 3);
    let mut content = vec![b'J'; 5000];
    content.extend(model.frame());
    content.extend(b"FOREIGN!".repeat(100));
    let store = Memory::new(content);
    let mut frame = FrameFile::with_storage(store.clone(), 5000).unwrap();
    for limit in [1 << 20, 0] {
        frame.options.rewrite_limit = limit;
        for _ in 0..100 {
            let mut after = model.clone();
            if frame.commit(&after.edit(&mut random, 2)).is_ok() {
                model = after;
            }
            assert!(store.content().ends_with(&b"FOREIGN!".repeat(100)));
            check_with_c(&path, &store.content(), 5000, &model);
        }
    }
    assert!(store.is_current() || store.reopen().is_ok());
}

/// The shape of an array changes in the same step as its chunks.
#[test]
fn arrays_grow_and_shrink() {
    let _blosc = Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let array = |rows: usize| {
        let meta = B2ndMeta::with_default_dtype(vec![rows as i64, 8], vec![2, 8], vec![1, 8], 4);
        let data: Vec<u8> = (0..rows as u32 * 8).flat_map(u32::to_le_bytes).collect();
        let array = b2nd_from_cbuffer(meta.unwrap(), &data, cparams(), DParams::default());
        (array.unwrap(), data)
    };
    let check = |content: &[u8], data: &[u8]| {
        std::fs::write(&path, content).unwrap();
        let opened = b2nd_open(&path).unwrap();
        assert_eq!(b2nd_to_cbuffer_vec(&opened).unwrap(), data);
        let name = CString::new(path.to_str().unwrap()).unwrap();
        let mut found = vec![0u8; data.len()];
        unsafe {
            let mut array = std::ptr::null_mut();
            assert_eq!(ffi::b2nd_open(name.as_ptr(), &mut array), 0);
            let len = found.len() as i64;
            assert_eq!(
                ffi::b2nd_to_cbuffer(array, found.as_mut_ptr().cast(), len),
                0
            );
            assert_eq!(ffi::b2nd_free(array), 0);
        }
        assert_eq!(found, data);
    };

    let (first, mut old_data) = array(4);
    let store = Memory::new(b2nd_to_cframe(&first).unwrap());
    let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
    let mut random = Random(3);
    let mut rows = 4;
    for new_rows in [6, 8, 20, 12, 2, 40] {
        let (array, data) = array(new_rows);
        let metalayer = |layer: &&Metalayer| layer.name == "b2nd";
        let shape = array.schunk.metalayers.iter().find(metalayer).unwrap();
        let chunk = |idx: usize| array.schunk.chunk(idx as i64).unwrap().to_vec();
        let edit = Edit {
            inserted: (rows / 2..new_rows / 2)
                .map(|idx| (idx, chunk(idx).into()))
                .collect(),
            deleted: (new_rows / 2..rows / 2).collect(),
            metadata: MetadataEdit {
                metalayers: vec![shape.clone()],
                trailer: None,
            },
            ..Edit::default()
        };
        let old = store.content();
        store.faults.lock().unwrap().log = Some(Vec::new());
        frame.commit(&edit).unwrap();
        let log = store.faults.lock().unwrap().log.take().unwrap();
        for (content, switches) in cuts(&old, &log, 0, frame.header().len(), &mut random) {
            check(&content, if switches > 0 { &data } else { &old_data });
        }
        check(&store.content(), &data);
        (old_data, rows) = (data, new_rows);
    }
}
