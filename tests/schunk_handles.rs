//! Changes of one schunk through several handles that share its chunks, and direct
//! edits of its public fields. All chunk sizes may differ, unlike in b2nd arrays.

use blosc2_pure_rs::compress::{compress_chunk, CParams, DParams, PrefilterParams};
use blosc2_pure_rs::constants::BLOSC2_SPECIAL_ZERO;
use blosc2_pure_rs::schunk::{blosc2_schunk_to_buffer, Schunk};
use blosc2_pure_rs::{B2ndArray, B2ndMeta};
use std::borrow::Cow;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;

const NCHUNKS: usize = 5;
const CHUNKSIZE: usize = 64;

struct Rng(u64);

impl Rng {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % limit
    }

    /// Zeros, a repeated value or noise.
    fn data(&mut self, len: usize) -> Vec<u8> {
        match self.below(4) {
            0 => vec![0; len],
            1 => (0..len).map(|i| i as u8 % 4).collect(),
            _ => (0..len).map(|_| self.below(256) as u8).collect(),
        }
    }

    /// Mostly the usual chunk size, else a shorter or somewhat longer one.
    fn len(&mut self) -> usize {
        match self.below(3) {
            0 => self.below(CHUNKSIZE / 4 + 6) * 4,
            _ => CHUNKSIZE,
        }
    }
}

fn cparams() -> CParams {
    CParams {
        typesize: 4,
        ..Default::default()
    }
}

fn compressed(data: &[u8]) -> Vec<u8> {
    if !data.is_empty() && data.iter().all(|&byte| byte == 0) {
        let mut schunk = Schunk::new(cparams(), DParams::default());
        let nitems = data.len() / 4;
        schunk
            .fill_special(nitems, BLOSC2_SPECIAL_ZERO, data.len())
            .unwrap();
        return schunk.chunks.remove(0);
    }
    compress_chunk(data, &cparams()).unwrap()
}

fn failing(_: &mut PrefilterParams<'_>) -> i32 {
    -1
}

fn panicking(_: &mut PrefilterParams<'_>) -> i32 {
    panic!("expected in this test")
}

/// An array in memory (0), a contiguous file (1), a sparse directory (2) or
/// between other data in a file (3), with the offset of its frame.
fn open(kind: usize, path: &Path, rng: &mut Rng) -> (B2ndArray, Vec<Vec<u8>>, u64) {
    let nitems = (NCHUNKS * CHUNKSIZE / 4) as i64;
    let meta = B2ndMeta::with_default_dtype(vec![nitems], vec![CHUNKSIZE as i32 / 4], vec![8], 4);
    let model: Vec<_> = (0..NCHUNKS).map(|_| rng.data(CHUNKSIZE)).collect();
    let array = B2ndArray::from_dense_buffer(
        meta.unwrap(),
        &model.concat(),
        cparams(),
        DParams::default(),
    );
    let array = array.unwrap();
    let mut offset = 0;
    match kind {
        0 => return (array, model, 0),
        2 => array.save_sframe(path).unwrap(),
        _ => {
            if kind == 3 {
                std::fs::write(path, b"prefix").unwrap();
            }
            offset = array.save_append(path).unwrap();
            array.save_append(path).unwrap();
        }
    }
    let array = B2ndArray::open_frame_at(path, offset).unwrap();
    (array, model, offset)
}

fn view(array: &B2ndArray) -> B2ndArray {
    let mut added = vec![false; array.meta.shape.len() + 1];
    added[0] = true;
    array.expand_dims_view(&added).unwrap()
}

fn chunks_of(schunk: &Schunk) -> Vec<Vec<u8>> {
    (0..schunk.nchunks())
        .map(|idx| schunk.decompress_chunk(idx).unwrap())
        .collect()
}

fn check_chunks(schunk: &Schunk, model: &[Vec<u8>]) {
    assert_eq!(chunks_of(schunk), model);
    let all = model.concat();
    assert_eq!(schunk.decompress_all().unwrap(), all);
    assert_eq!(schunk.get_slice(0, all.len()).unwrap(), all);
    assert!(schunk.get_slice(all.len(), 1).is_err());
}

/// The public totals describe the chunks once a schunk has been changed itself.
fn check_totals(schunk: &Schunk, model: &[Vec<u8>], in_memory: bool) {
    let nbytes: usize = model.iter().map(Vec::len).sum();
    assert_eq!(schunk.nbytes, nbytes as i64);
    assert_eq!(schunk.chunks.len(), model.len());
    if in_memory {
        let cbytes: usize = schunk.chunks.iter().map(Vec::len).sum();
        assert_eq!(schunk.cbytes, cbytes as i64);
    }
    if let (true, Some((last, rest))) = (schunk.chunksize != 0, model.split_last()) {
        assert!(last.len() <= schunk.chunksize);
        assert!(rest.iter().all(|chunk| chunk.len() == schunk.chunksize));
    }
}

fn run_seed(seed: u64, dir: &Path) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let kind = seed as usize % 4;
    let in_memory = kind == 0;
    let path = dir.join(seed.to_string());
    let (array, mut model, offset) = open(kind, &path, &mut rng);
    let mut layer = Vec::new();
    // The viewed array comes first.
    let mut handles = vec![array];

    for _ in 0..40 {
        let used = rng.below(handles.len());
        let nchunks = model.len();
        let idx = rng.below(nchunks.max(1));
        let has_views = handles.len() > 1;
        let schunk = &mut handles[used].schunk;
        // Handle that must have correct totals after this step.
        let mut changed = Some(used);
        let mut layout_changed = false;
        match rng.below(13) {
            0..=2 if nchunks > 0 => {
                let len = rng.len();
                model[idx] = rng.data(len);
                let data = &model[idx];
                match rng.below(2) {
                    0 => schunk.update_chunk(idx as i64, data).unwrap(),
                    _ => schunk
                        .replace_compressed_chunk(idx as i64, &compressed(data))
                        .unwrap(),
                };
            }
            3 if nchunks > 0 => {
                let mut all = model.concat();
                let start = rng.below(all.len() + 1);
                let len = rng.below(all.len() - start + 1);
                let data = rng.data(len);
                schunk.set_slice(start, &data).unwrap();
                all[start..start + len].copy_from_slice(&data);
                let mut rest = all.as_slice();
                for chunk in &mut model {
                    let (data, after) = rest.split_at(chunk.len());
                    chunk.copy_from_slice(data);
                    rest = after;
                }
                changed = None;
            }
            4 if nchunks > 0 => {
                let callbacks = [failing, panicking];
                schunk.cparams.prefilter = Some(callbacks[rng.below(2)]);
                let (what, data) = (rng.below(3), rng.data(CHUNKSIZE - 4));
                let result = catch_unwind(AssertUnwindSafe(|| match what {
                    0 => schunk.update_chunk(idx as i64, &data),
                    1 => schunk.append_buffer(&data),
                    _ => schunk.insert_buffer(idx as i64, &data),
                }));
                assert!(!matches!(result, Ok(Ok(_))));
                schunk.cparams.prefilter = None;
                changed = None;
            }
            // A direct edit, seen by the others after any use of this handle.
            5 | 6 if nchunks > 0 => {
                schunk.update_chunk(idx as i64, &model[idx]).unwrap();
                // In memory and without views, small changes do not look for it.
                let recount = in_memory && !has_views;
                let len = rng.len();
                let edited = rng.below(nchunks);
                model[edited] = rng.data(len);
                schunk.chunks[edited] = compressed(&model[edited]);
                if rng.below(2) == 0 {
                    schunk.decompress_chunk(edited as i64).unwrap();
                }
                // It reaches the file with the next change.
                if recount {
                    let order: Vec<_> = (0..nchunks as i64).collect();
                    schunk.reorder_chunks(&order).unwrap();
                } else {
                    schunk.update_chunk(idx as i64, &model[idx]).unwrap();
                }
            }
            7 | 8 => {
                changed = None;
                if handles.len() < 5 {
                    let new = view(&handles[used]);
                    handles.push(new);
                } else if used > 0 {
                    handles.remove(used);
                }
            }
            9 => {
                changed = None;
                let content = rng.data(20);
                let result = match schunk.has_vlmetalayer("layer") {
                    true => schunk.update_vlmetalayer("layer", &content),
                    false => schunk.add_vlmetalayer("layer", &content),
                };
                assert_eq!(result.is_err(), used > 0 && !in_memory);
                if used == 0 {
                    layer = content;
                }
            }
            10 | 11 => {
                let mut new = model.clone();
                let len = rng.len();
                let data = rng.data(len);
                let result = match rng.below(4) {
                    0 if nchunks > 0 => {
                        new.remove(idx);
                        schunk.delete_chunk(idx as i64).map(|_| ())
                    }
                    1 if nchunks > 0 => {
                        new.reverse();
                        let order: Vec<_> = (0..nchunks as i64).rev().collect();
                        schunk.reorder_chunks(&order)
                    }
                    2 => {
                        new.insert(idx, data);
                        let chunk = compressed(&new[idx]);
                        schunk.insert_chunk(idx as i64, &chunk).map(|_| ())
                    }
                    _ => {
                        new.push(data);
                        schunk.append_buffer(new.last().unwrap()).map(|_| ())
                    }
                };
                if used > 0 && !in_memory {
                    assert!(result.is_err());
                    changed = None;
                } else if let Err(err) = result {
                    assert_eq!(err, "Cannot append two short chunks to frame");
                    changed = None;
                } else if used > 0 {
                    // A view in memory becomes an array of its own.
                    let left = handles.remove(used);
                    check_chunks(&left.schunk, &new);
                    check_totals(&left.schunk, &new, true);
                    changed = None;
                } else {
                    model = new;
                    layout_changed = true;
                }
            }
            // Directly added or removed chunks of the array itself.
            _ if nchunks > 1 => {
                let schunk = &mut handles[0].schunk;
                schunk.update_chunk(idx as i64, &model[idx]).unwrap();
                if rng.below(2) == 0 {
                    model.push(rng.data(CHUNKSIZE));
                    schunk.chunks.push(compressed(&model[nchunks]));
                } else {
                    model.remove(idx);
                    schunk.chunks.remove(idx);
                }
                if rng.below(2) == 0 {
                    assert_eq!(chunks_of(schunk), model);
                }
                match rng.below(2) {
                    0 if in_memory => {
                        model.push(rng.data(CHUNKSIZE));
                        schunk.append_buffer(model.last().unwrap()).unwrap();
                    }
                    _ => {
                        schunk.update_chunk(0, &model[0]).unwrap();
                    }
                }
                changed = Some(0);
                layout_changed = true;
            }
            _ => changed = None,
        }

        if layout_changed {
            for mut outdated in handles.drain(1..) {
                assert!(outdated.schunk.decompress_chunk(0).is_err());
                assert!(outdated.schunk.update_chunk(0, &[1; CHUNKSIZE]).is_err());
            }
        }
        if let Some(changed) = changed {
            check_totals(&handles[changed].schunk, &model, in_memory);
        }
        for handle in &handles {
            check_chunks(&handle.schunk, &model);
        }
        if !in_memory {
            let stored = Schunk::open_frame_at(&path, offset).unwrap();
            assert_eq!(stored.vlmetalayer("layer").unwrap_or_default(), layer);
            if model.concat().is_empty() {
                // Such a frame does not keep its empty chunks, so views no longer
                // fit the file and get an error when they write.
                assert_eq!(stored.nchunks(), 0);
                return;
            }
            check_chunks(&stored, &model);
        }
    }
}

#[test]
fn handles_and_file_agree_for_chunks_of_any_size() {
    let dir = tempfile::tempdir().unwrap();
    let nseeds = std::env::var("BLOSC2_HANDLES_SEEDS").map_or(120, |n| n.parse().unwrap());
    for seed in 0..nseeds {
        let result = catch_unwind(AssertUnwindSafe(|| run_seed(seed, dir.path())));
        assert!(result.is_ok(), "seed {seed} failed");
    }
}

#[test]
fn threads_with_failing_writes_and_short_lived_views_lose_nothing() {
    let dir = tempfile::tempdir().unwrap();
    for round in 0..12 {
        let path = dir.path().join(round.to_string());
        let kind = round as usize % 3;
        let (array, _, offset) = open(kind, &path, &mut Rng(round + 1));
        let mut handles: Vec<_> = (1..NCHUNKS).map(|_| view(&array)).collect();
        handles.push(array);
        let write = |idx: usize, mut handle: B2ndArray| {
            let mut rng = Rng(round * 100 + idx as u64 + 1);
            let nchunk = idx as i64;
            let mut stored = handle.schunk.decompress_chunk(nchunk).unwrap();
            for _ in 0..12 {
                let data = rng.data(CHUNKSIZE);
                let what = rng.below(5);
                if what < 2 {
                    handle.schunk.cparams.prefilter = Some([failing, panicking][what]);
                    let write = || handle.schunk.update_chunk(nchunk, &data);
                    let result = catch_unwind(AssertUnwindSafe(write));
                    assert!(!matches!(result, Ok(Ok(_))));
                    handle.schunk.cparams.prefilter = None;
                } else {
                    let mut short_lived = (what == 2).then(|| view(&handle));
                    let writer = short_lived.as_mut().unwrap_or(&mut handle);
                    writer.schunk.update_chunk(nchunk, &data).unwrap();
                    stored = data;
                }
                assert_eq!(handle.schunk.decompress_chunk(nchunk).unwrap(), stored);
            }
            // Some views are dropped while others wait for their turn.
            (stored, (idx % 2 == 0).then_some(handle))
        };
        let results: Vec<_> = std::thread::scope(|scope| {
            let threads: Vec<_> = handles
                .into_iter()
                .enumerate()
                .map(|(idx, handle)| scope.spawn(move || write(idx, handle)))
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        let model: Vec<_> = results.iter().map(|(data, _)| data.clone()).collect();
        for handle in results.iter().filter_map(|(_, handle)| handle.as_ref()) {
            check_chunks(&handle.schunk, &model);
        }
        if kind != 0 {
            check_chunks(&Schunk::open_frame_at(&path, offset).unwrap(), &model);
        }
    }
}

fn noise(seed: u64) -> Vec<u8> {
    let mut rng = Rng(seed * 2 + 1);
    (0..CHUNKSIZE).map(|_| rng.below(256) as u8).collect()
}

fn schunk_of(chunks: &[Vec<u8>]) -> Schunk {
    let mut schunk = Schunk::new(cparams(), DParams::default());
    for chunk in chunks {
        schunk.append_buffer(chunk).unwrap();
    }
    schunk
}

#[test]
fn direct_edits_of_vlmetalayers_are_saved() {
    let dir = tempfile::tempdir().unwrap();
    for sparse in [false, true] {
        let path = dir.path().join(sparse.to_string());
        let path = path.to_str().unwrap();
        let mut schunk = schunk_of(&[noise(1)]);
        for (name, content) in [("a", b"AAAA"), ("b", b"BBBB"), ("c", b"CCCC")] {
            schunk
                .add_vlmetalayer_with_cparams(name, content, cparams())
                .unwrap();
        }
        match sparse {
            true => schunk.write_sparse_frame_dir(path).unwrap(),
            false => schunk.to_file(path).unwrap(),
        }
        let mut opened = Schunk::open(path).unwrap();
        opened.vlmetalayers.remove(0);
        opened.vlmetalayers[1].content = b"new".to_vec();
        opened.append_buffer(&noise(2)).unwrap();
        let stored = Schunk::open(path).unwrap();
        assert_eq!(stored.vlmetalayers, opened.vlmetalayers);
        assert_eq!(stored.vlmetalayer("b"), Some(&b"BBBB"[..]));

        // Layers and their compressed form are out of step here.
        let mut added = opened.vlmetalayers[0].clone();
        added.name = "d".to_string();
        opened.vlmetalayers.push(added);
        opened.vlmetalayers.remove(0);
        opened.update_vlmetalayer("d", b"DDDD").unwrap();
        opened.add_vlmetalayer("e", b"EEEE").unwrap();
        opened.try_remove_vlmetalayer("c").unwrap();
        let stored = Schunk::open(path).unwrap();
        assert_eq!(stored.vlmetalayer_names(), ["d", "e"]);
        assert_eq!(stored.vlmetalayer("d"), Some(&b"DDDD"[..]));
        assert_eq!(stored.vlmetalayer("e"), Some(&b"EEEE"[..]));
    }
}

#[test]
fn direct_edits_of_chunks_from_an_owned_frame_are_kept() {
    // Also special chunks, which have no bytes of their own in the frame.
    let model = vec![noise(0), vec![0; CHUNKSIZE], noise(2), noise(3)];
    let frame = schunk_of(&model).to_contiguous_frame();
    let open = || Schunk::from_owned_contiguous_frame(frame.clone()).unwrap();
    let is_same_frame = |schunk: &Schunk| {
        let (len, buffer, needs_free) = blosc2_schunk_to_buffer(schunk);
        let buffer = buffer.unwrap();
        assert_eq!(len, buffer.len() as i64);
        assert_eq!(needs_free, matches!(buffer, Cow::Owned(_)));
        let restored = Schunk::from_contiguous_frame(&buffer).unwrap();
        assert_eq!(chunks_of(&restored), chunks_of(schunk));
        !needs_free
    };
    assert!(is_same_frame(&open()));

    for idx in 0..model.len() {
        let mut expected = model.clone();
        expected[idx] = noise(9);
        let mut schunk = open();
        schunk.chunks[idx] = compressed(&expected[idx]);
        assert_eq!(chunks_of(&schunk), expected);
        assert!(!is_same_frame(&schunk));
        let other = (idx + 1) % model.len();
        expected[other] = noise(8);
        schunk.update_chunk(other as i64, &expected[other]).unwrap();
        assert_eq!(chunks_of(&schunk), expected);

        let mut expected = model.clone();
        expected.remove(idx);
        let mut schunk = open();
        schunk.chunks.remove(idx);
        assert_eq!(chunks_of(&schunk), expected);
        assert!(!is_same_frame(&schunk));
        expected.push(noise(7));
        schunk.append_buffer(&expected[3]).unwrap();
        assert_eq!(chunks_of(&schunk), expected);
        assert!(!is_same_frame(&schunk));
    }

    // Even a single changed byte counts: stored data ends the chunk.
    let mut schunk = open();
    *schunk.chunks[3].last_mut().unwrap() ^= 1;
    assert!(!is_same_frame(&schunk));
}

#[test]
fn slices_and_totals_follow_changed_chunk_sizes() {
    let mut rng = Rng(5);
    for len in [CHUNKSIZE / 2, CHUNKSIZE * 2] {
        // A view changes the size of a chunk.
        let (mut array, mut model, _) = open(0, Path::new(""), &mut rng);
        let mut view = view(&array);
        model[1] = rng.data(len);
        view.schunk.update_chunk(1, &model[1]).unwrap();
        check_chunks(&array.schunk, &model);
        let nbytes = model.concat().len();
        let chunks = array.schunk.chunk_range_for_byte_slice(nbytes - 1, 1);
        assert_eq!(chunks.unwrap(), 4..5);
        array.schunk.set_slice(nbytes - 1, &[1]).unwrap();
        *model[4].last_mut().unwrap() = 1;
        check_totals(&array.schunk, &model, true);

        // So does a direct edit that was already seen by a read.
        model[2] = rng.data(len);
        array.schunk.chunks[2] = compressed(&model[2]);
        array.schunk.decompress_chunk(2).unwrap();
        model.push(rng.data(CHUNKSIZE));
        array.schunk.append_buffer(&model[5]).unwrap();
        check_chunks(&array.schunk, &model);
        check_totals(&array.schunk, &model, true);
    }

    // Chunks pushed directly are counted by the next append.
    let mut model = vec![noise(1), noise(2)];
    let mut schunk = schunk_of(&model);
    model.extend([noise(3), noise(4)]);
    schunk.chunks.push(compressed(&model[2]));
    check_chunks(&schunk, &model[..3]);
    schunk.append_buffer(&model[3]).unwrap();
    check_chunks(&schunk, &model);
    check_totals(&schunk, &model, true);
}

#[test]
fn metalayers_on_an_owned_frame_drop_the_bytes_of_deleted_chunks() {
    for vl in [false, true] {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for seed in 0..5 {
            let data = noise(seed);
            match vl {
                true => schunk.append_vlblocks(&[&data[..9], &data[9..]]).unwrap(),
                false => schunk.append_buffer(&data).unwrap(),
            };
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();
        // This leaves the data of the chunk in the file.
        let mut attached = Schunk::open(path.to_str().unwrap()).unwrap();
        attached.delete_chunk(1).unwrap();
        let frame = std::fs::read(&path).unwrap();
        let open = || Schunk::from_owned_contiguous_frame(frame.clone()).unwrap();
        let stored = |schunk: &Schunk| schunk.chunks.iter().map(|c| c.len() as i64).sum::<i64>();

        let mut schunk = open();
        assert!(schunk.cbytes > stored(&schunk), "vl {vl}");
        schunk.add_vlmetalayer("layer", b"content").unwrap();
        assert_eq!(schunk.cbytes, stored(&schunk), "vl {vl}");
        let data = noise(9);
        match vl {
            true => schunk.update_vlblocks(0, &[&data]).unwrap(),
            false => schunk.update_chunk(0, &data).unwrap(),
        };
        schunk.delete_chunk(2).unwrap();
        assert_eq!(schunk.cbytes, stored(&schunk), "vl {vl}");

        // A damaged chunk does not get in the way of the metalayer.
        let mut schunk = open();
        schunk.chunks[1].truncate(3);
        schunk.add_vlmetalayer("layer", b"content").unwrap();
        assert_eq!(schunk.vlmetalayer("layer"), Some(&b"content"[..]));
    }
}
