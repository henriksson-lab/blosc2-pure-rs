//! Random sequences of super-chunk mutations checked against a plain model.
//!
//! After every step the frame is reopened with this crate and, with the `_ffi`
//! feature, read with C-Blosc2. `SCHUNK_MODEL_SEED` and `SCHUNK_MODEL_RUNS` select other and longer
//! campaigns than the small default one.
#[cfg(feature = "_ffi")]
mod common;

use blosc2_pure_rs::compress::{CParams, DParams, PostfilterParams};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::{blosc2_schunk_to_buffer, Schunk};
#[cfg(feature = "_ffi")]
use common::ffi;
#[cfg(feature = "_ffi")]
use std::ffi::CString;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

type Layers = Vec<(String, Vec<u8>)>;

/// Read all chunks of a frame with C, chunk by chunk.
#[cfg(feature = "_ffi")]
fn c_read(path: &Path, offset: usize) -> Result<Vec<Vec<u8>>, String> {
    let path = CString::new(path.to_str().unwrap()).unwrap();
    unsafe {
        let schunk = ffi::blosc2_schunk_open_offset(path.as_ptr(), offset as i64);
        if schunk.is_null() {
            return Err("C cannot open the frame".into());
        }
        let mut chunks = Vec::new();
        for idx in 0..(*schunk).nchunks {
            let mut chunk = std::ptr::null_mut();
            let mut needs_free = false;
            let rc = ffi::blosc2_schunk_get_chunk(schunk, idx, &mut chunk, &mut needs_free);
            if rc < 0 {
                return Err(format!("C cannot get chunk {idx}: {rc}"));
            }
            let mut nbytes = 0i32;
            ffi::blosc2_cbuffer_sizes(
                chunk.cast(),
                &mut nbytes,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            );
            let mut data = vec![0u8; nbytes as usize + 1];
            let rc =
                ffi::blosc2_schunk_decompress_chunk(schunk, idx, data.as_mut_ptr().cast(), nbytes);
            if rc != nbytes {
                return Err(format!("C cannot decompress chunk {idx}: {rc}"));
            }
            data.truncate(nbytes as usize);
            chunks.push(data);
        }
        ffi::blosc2_schunk_free(schunk);
        Ok(chunks)
    }
}

fn chunks_of(schunk: &Schunk) -> Result<Vec<Vec<u8>>, String> {
    (0..schunk.nchunks())
        .map(|idx| schunk.decompress_chunk(idx).map_err(str::to_string))
        .collect()
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 8) as usize % limit
    }

    /// Zeros, a repeated value, noise, or something compressible.
    fn data(&mut self, len: usize) -> Vec<u8> {
        match self.below(4) {
            0 => vec![0; len],
            1 => vec![self.below(256) as u8; len],
            2 => (0..len).map(|_| self.below(256) as u8).collect(),
            _ => {
                let start = self.below(1000);
                (0..len).map(|i| ((i / 4 + start) % 251) as u8).collect()
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Memory,
    Contiguous,
    Sparse,
    OwnedFrame,
    /// One of several frames in the same file.
    SharedFile,
}

const CHUNKSIZE: usize = 800;

fn compressed(cparams: &CParams, data: &[u8]) -> Vec<u8> {
    let mut schunk = Schunk::new(cparams.clone(), DParams::default());
    schunk.append_buffer(data).unwrap();
    schunk.compressed_chunk_bytes(0).unwrap().to_vec()
}

fn check(
    schunk: &Schunk,
    path: &Path,
    offset: usize,
    chunks: &[Vec<u8>],
    layers: &Layers,
) -> Result<(), String> {
    let layers_of = |schunk: &Schunk| -> Layers {
        schunk
            .vlmetalayers
            .iter()
            .map(|layer| (layer.name.clone(), layer.content.clone()))
            .collect()
    };
    let nbytes: usize = chunks.iter().map(Vec::len).sum();
    if chunks_of(schunk)? != chunks || layers_of(schunk) != *layers {
        return Err("memory differs".into());
    }
    if schunk.nbytes != nbytes as i64 {
        return Err("nbytes differs".into());
    }
    let reopened = Schunk::open_frame_at(path, offset as u64)?;
    if chunks_of(&reopened)? != chunks || layers_of(&reopened) != *layers {
        return Err("reopened frame differs".into());
    }
    let (_, buffer, _) = blosc2_schunk_to_buffer(schunk);
    let buffer = Schunk::from_contiguous_frame(&buffer.ok_or("no buffer")?)?;
    if chunks_of(&buffer)? != chunks || layers_of(&buffer) != *layers {
        return Err("buffer differs".into());
    }
    #[cfg(feature = "_ffi")]
    if c_read(path, offset)? != chunks {
        return Err("C reads something else".into());
    }
    Ok(())
}

fn run(mode: Mode, seed: u64) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let path_str = path.to_str().unwrap();
    let mut cparams = CParams {
        typesize: [1, 2, 4, 8, 3][rng.below(5)],
        compcode: [BLOSC_BLOSCLZ, BLOSC_LZ4, BLOSC_LZ4HC, BLOSC_ZSTD][rng.below(4)],
        blocksize: [0, 0, 256][rng.below(3)],
        ..Default::default()
    };
    if rng.below(3) == 0 {
        cparams.filters[4] = BLOSC_DELTA;
    }
    let mut schunk = Schunk::new(cparams, DParams::default());
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut layers: Layers = Vec::new();
    let mut log = Vec::new();
    if rng.below(4) == 0 {
        // Repeated values share physical chunks.
        let value = vec![7u8; schunk.cparams.typesize as usize];
        let nitems = 3 * 24 * 8 / value.len();
        schunk.fill_repeatval(nitems, &value, 24 * 8).unwrap();
        chunks = vec![vec![7; 24 * 8]; 3];
        log.push("fill_repeatval".to_string());
    } else {
        for _ in 0..3 {
            let data = rng.data(CHUNKSIZE);
            schunk.append_buffer(&data).unwrap();
            chunks.push(data);
        }
    }
    // What surrounds the frame in its file, or is next to it in its directory.
    let mut before = Vec::new();
    let mut after = Vec::new();
    let foreign = path.join("notes.txt");
    match mode {
        Mode::Contiguous => schunk.to_file(path_str).unwrap(),
        Mode::Sparse => {
            schunk.write_sparse_frame_dir(&path).unwrap();
            std::fs::write(&foreign, b"foreign").unwrap();
        }
        Mode::SharedFile => {
            let mut other = Schunk::new(CParams::default(), DParams::default());
            other.append_buffer(&rng.data(CHUNKSIZE)).unwrap();
            after = other.to_contiguous_frame();
            if rng.below(2) == 0 {
                before = after.clone();
            }
            std::fs::write(&path, &before).unwrap();
            let offset = schunk.append_contiguous_frame_file(&path).unwrap();
            assert_eq!(offset, before.len() as u64);
            other.append_contiguous_frame_file(&path).unwrap();
        }
        Mode::Memory | Mode::OwnedFrame => {}
    }
    let mixed_sizes = rng.below(3) != 0;

    for step in 0..12 {
        match mode {
            Mode::OwnedFrame => {
                schunk = Schunk::from_owned_contiguous_frame(schunk.to_contiguous_frame()).unwrap()
            }
            Mode::Contiguous | Mode::Sparse if step == 0 || rng.below(4) == 0 => {
                schunk = Schunk::open(path_str).unwrap()
            }
            Mode::SharedFile if step == 0 || rng.below(4) == 0 => {
                schunk = Schunk::open_frame_at(&path, before.len() as u64).unwrap()
            }
            _ => {}
        }
        let len = if mixed_sizes && rng.below(3) == 0 {
            rng.below(1600) + 1
        } else {
            chunks.first().map_or(CHUNKSIZE, Vec::len)
        };
        let nchunks = chunks.len();
        let result = match rng.below(10) {
            0 => {
                let data = rng.data(len);
                let raw = rng.below(2) == 0;
                log.push(format!("append {len} raw {raw}"));
                let result = if raw {
                    schunk.append_chunk(&compressed(&schunk.cparams, &data))
                } else {
                    schunk.append_buffer(&data)
                };
                let result = result.map(|_| ());
                if result.is_ok() {
                    chunks.push(data);
                }
                // The only valid append that frames refuse, as in C.
                result.or_else(|err| match err {
                    "Cannot append two short chunks to frame" => Ok(()),
                    err => Err(err),
                })
            }
            1 => {
                let (idx, data) = (rng.below(nchunks + 1), rng.data(len));
                let raw = rng.below(2) == 0;
                log.push(format!("insert {idx} {len} raw {raw}"));
                chunks.insert(idx, data.clone());
                let result = if raw {
                    schunk.insert_chunk(idx as i64, &compressed(&schunk.cparams, &data))
                } else {
                    schunk.insert_buffer(idx as i64, &data)
                };
                result.map(|_| ())
            }
            2 | 3 if nchunks > 0 => {
                let (idx, data) = (rng.below(nchunks), rng.data(len));
                let raw = rng.below(2) == 0;
                log.push(format!("update {idx} {len} raw {raw}"));
                chunks[idx] = data.clone();
                let result = if raw {
                    let chunk = compressed(&schunk.cparams, &data);
                    schunk.replace_compressed_chunk(idx as i64, &chunk)
                } else {
                    schunk.update_chunk(idx as i64, &data)
                };
                result.map(|_| ())
            }
            4 | 5 if nchunks > 0 => {
                let idx = rng.below(nchunks);
                log.push(format!("delete {idx}"));
                chunks.remove(idx);
                schunk.delete_chunk(idx as i64).map(|_| ())
            }
            6 => {
                let mut order: Vec<i64> = (0..nchunks as i64).collect();
                for i in (1..nchunks).rev() {
                    order.swap(i, rng.below(i + 1));
                }
                log.push(format!("reorder {order:?}"));
                chunks = order.iter().map(|&i| chunks[i as usize].clone()).collect();
                schunk.reorder_chunks(&order)
            }
            7 | 8 if nchunks > 0 => {
                let mut all = chunks.concat();
                let start = rng.below(all.len());
                let start = if rng.below(3) == 0 { 0 } else { start };
                let data_len = rng.below(all.len() - start) + 1;
                let data = rng.data(data_len);
                log.push(format!("set_slice {start} {data_len}"));
                all[start..start + data_len].copy_from_slice(&data);
                let mut rest = all.as_slice();
                for chunk in &mut chunks {
                    let (head, tail) = rest.split_at(chunk.len());
                    chunk.copy_from_slice(head);
                    rest = tail;
                }
                schunk.set_slice(start, &data)
            }
            _ => {
                let name = format!("layer{}", rng.below(4));
                let data_len = rng.below(300);
                let content = rng.data(data_len);
                log.push(format!("vlmetalayer {name} {data_len}"));
                if let Some(pos) = layers.iter().position(|layer| layer.0 == name) {
                    if rng.below(3) == 0 {
                        layers.remove(pos);
                        schunk.try_remove_vlmetalayer(&name).map(|_| ())
                    } else {
                        layers[pos].1 = content.clone();
                        schunk.update_vlmetalayer(&name, &content)
                    }
                } else {
                    layers.push((name.clone(), content.clone()));
                    schunk.add_vlmetalayer(&name, &content)
                }
            }
        };
        let result = result.map_err(str::to_string).and_then(|()| {
            if matches!(mode, Mode::Memory | Mode::OwnedFrame) {
                schunk.to_file(path_str).unwrap();
                let sparse = dir.path().join("sparse");
                schunk.write_sparse_frame_dir(&sparse).unwrap();
                check(&schunk, &sparse, 0, &chunks, &layers)?;
            }
            if mode == Mode::Sparse && std::fs::read(&foreign).ok().as_deref() != Some(b"foreign") {
                return Err("foreign file changed".into());
            }
            if mode == Mode::SharedFile {
                let file = std::fs::read(&path).unwrap();
                if !file.starts_with(&before) || !file.ends_with(&after) {
                    return Err("neighbouring frame changed".into());
                }
            }
            check(&schunk, &path, before.len(), &chunks, &layers)
        });
        if let Err(err) = result {
            let sizes: Vec<_> = chunks.iter().map(Vec::len).collect();
            panic!("{mode:?} seed {seed} step {step}: {err}; sizes {sizes:?}; {log:?}");
        }
    }
}

fn env_or(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

#[test]
fn random_mutations_match_model_and_c() {
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    let first = env_or("SCHUNK_MODEL_SEED", 1);
    for seed in first..first + env_or("SCHUNK_MODEL_RUNS", 40) {
        for mode in [
            Mode::Memory,
            Mode::Contiguous,
            Mode::Sparse,
            Mode::OwnedFrame,
            Mode::SharedFile,
        ] {
            run(mode, seed);
        }
    }
}

#[cfg(feature = "_ffi")]
#[test]
fn c_reads_frames_without_data_and_rust_reads_those_of_c() {
    let _blosc2 = common::Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    let no_chunks: Vec<Vec<u8>> = Vec::new();
    let data: Vec<u8> = (0..4000).map(|i| (i % 251) as u8).collect();

    for (name, append) in [("empty", &[][..]), ("deleted", &data[..])] {
        for sparse in [false, true] {
            let path = dir.path().join(format!("rust-{name}-{sparse}"));
            let mut schunk = Schunk::new(CParams::default(), DParams::default());
            schunk.append_buffer(append).unwrap();
            schunk.add_vlmetalayer("vl", b"kept").unwrap();
            if sparse {
                schunk.write_sparse_frame_dir(&path).unwrap();
            } else {
                schunk.to_file(path.to_str().unwrap()).unwrap();
            }
            if !append.is_empty() {
                let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
                opened.delete_chunk(0).unwrap();
            }
            assert_eq!(c_read(&path, 0).unwrap(), no_chunks, "{name} {sparse}");

            let path = dir.path().join(format!("c-{name}-{sparse}"));
            let urlpath = CString::new(path.to_str().unwrap()).unwrap();
            unsafe {
                let mut storage = ffi::blosc2_get_blosc2_storage_defaults();
                storage.contiguous = !sparse;
                storage.urlpath = urlpath.as_ptr().cast_mut();
                let schunk = ffi::blosc2_schunk_new(&mut storage);
                assert!(!schunk.is_null());
                let len = append.len() as i32;
                let nchunks = ffi::blosc2_schunk_append_buffer(schunk, append.as_ptr().cast(), len);
                assert_eq!(nchunks, 1);
                if !append.is_empty() {
                    assert_eq!(ffi::blosc2_schunk_delete_chunk(schunk, 0), 0);
                }
                ffi::blosc2_schunk_free(schunk);
            }
            let opened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(chunks_of(&opened).unwrap(), no_chunks, "{name} {sparse}");
        }
    }
}

/// Slices, totals and the frame of a schunk in memory against the model.
fn check_in_memory(
    schunk: &Schunk,
    chunks: &[Vec<u8>],
    rng: &mut Rng,
    totals: bool,
) -> Result<(), String> {
    if chunks_of(schunk)? != chunks {
        return Err("chunks differ".into());
    }
    let all = chunks.concat();
    if totals {
        let cbytes: usize = schunk.chunks.iter().map(Vec::len).sum();
        if (schunk.nbytes, schunk.cbytes) != (all.len() as i64, cbytes as i64) {
            return Err(format!("totals {} {}", schunk.nbytes, schunk.cbytes));
        }
    }
    // All chunks but the last one have the chunk size, if there is one.
    let size = schunk.chunksize;
    let others = chunks.iter().rev().skip(1);
    if totals && size != 0 && others.clone().any(|chunk| chunk.len() != size) {
        return Err(format!("wrong chunk size {size}"));
    }
    let frame = schunk.to_contiguous_frame();
    if chunks_of(&Schunk::from_contiguous_frame(&frame)?)? != chunks {
        return Err("frame differs".into());
    }
    for _ in 0..4 {
        let start = rng.below(all.len() + 1);
        let len = match rng.below(3) {
            0 => rng.below(5).min(all.len() - start),
            _ => rng.below(all.len() - start + 1),
        };
        if schunk.get_slice(start, len)? != all[start..start + len] {
            return Err(format!("slice {start} {len} differs"));
        }
        if len > 0 {
            let mut ends = chunks.iter().scan(0, |end, chunk| {
                *end += chunk.len();
                Some(*end)
            });
            let first = ends.clone().position(|end| end > start).unwrap();
            let last = ends.position(|end| end >= start + len).unwrap();
            if schunk.chunk_range_for_byte_slice(start, len)? != (first..last + 1) {
                return Err(format!("chunk range of {start} {len} differs"));
            }
        }
    }
    match schunk.get_slice(all.len(), 1) {
        Ok(_) => Err("read past the end".into()),
        Err(_) => Ok(()),
    }
}

/// Bytes cut into VL blocks.
fn vl_blocks(data: &[u8]) -> Vec<&[u8]> {
    data.chunks(data.len().div_ceil(3)).collect()
}

fn run_in_memory(vl: bool, edits: bool, seed: u64) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let cparams = CParams {
        typesize: [1, 4][rng.below(2)],
        blocksize: [0, 64][rng.below(2)],
        ..Default::default()
    };
    let new_chunk = |data: &[u8]| -> Vec<u8> {
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        match vl {
            true => schunk.append_vlblocks(&vl_blocks(data)).unwrap(),
            false => schunk.append_buffer(data).unwrap(),
        };
        schunk.chunks.remove(0)
    };
    let mut schunk = Schunk::new(cparams.clone(), DParams::default());
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut log = Vec::new();
    // An edit of the size that is not noticed leaves the totals as they were.
    let mut totals = true;
    // How often chunks have another size: never, sometimes, or often.
    let odd = [0, 8, 2][rng.below(3)];
    const SIZE: usize = 200;

    for step in 0..60 {
        let mut len = SIZE;
        if odd != 0 && rng.below(odd) == 0 {
            len = rng.below(2 * SIZE) + 1;
        }
        let nchunks = chunks.len();
        let data = rng.data(len);
        let op = if step < 6 { 0 } else { rng.below(14) };
        log.push(format!("{op} {len}"));
        let result = match op {
            0 if vl => schunk.append_vlblocks(&vl_blocks(&data)),
            0 => schunk.append_buffer(&data),
            1 => schunk.append_chunk(&new_chunk(&data)),
            2 if !vl => {
                let more = [data.clone(), rng.data(SIZE), rng.data(len)];
                let buffers: Vec<&[u8]> = more.iter().map(Vec::as_slice).collect();
                let range = schunk.append_buffers(&buffers).unwrap();
                assert_eq!(range, nchunks as i64..nchunks as i64 + 3);
                chunks.extend(more);
                Ok(0)
            }
            3 | 4 => {
                let idx = [rng.below(nchunks + 1), nchunks][rng.below(2)];
                log.push(format!("at {idx}"));
                chunks.insert(idx, data.clone());
                match (op, vl) {
                    (3, true) => schunk.insert_vlblocks(idx as i64, &vl_blocks(&data)),
                    (3, false) => schunk.insert_buffer(idx as i64, &data),
                    _ => schunk.insert_chunk(idx as i64, &new_chunk(&data)),
                }
            }
            5 | 6 if nchunks > 0 => {
                let idx = [rng.below(nchunks), nchunks - 1][rng.below(2)];
                log.push(format!("at {idx}"));
                chunks[idx] = data.clone();
                match (op, vl) {
                    (5, true) => schunk.update_vlblocks(idx as i64, &vl_blocks(&data)),
                    (5, false) => schunk.update_chunk(idx as i64, &data),
                    _ => schunk.replace_compressed_chunk(idx as i64, &new_chunk(&data)),
                }
            }
            7 | 8 if nchunks > 0 => {
                let idx = [rng.below(nchunks), nchunks - 1][rng.below(2)];
                log.push(format!("at {idx}"));
                chunks.remove(idx);
                schunk.delete_chunk(idx as i64)
            }
            9 => {
                let by = rng.below(nchunks + 1);
                chunks.rotate_left(by);
                let mut order: Vec<i64> = (0..nchunks as i64).collect();
                order.rotate_left(by);
                schunk.reorder_chunks(&order).map(|()| 0)
            }
            10 if nchunks > 0 && !vl => {
                let mut all = chunks.concat();
                let start = rng.below(all.len());
                let data_len = rng.below((all.len() - start).min(3 * SIZE)) + 1;
                let data = rng.data(data_len);
                all[start..start + data_len].copy_from_slice(&data);
                let mut rest = all.as_slice();
                for chunk in &mut chunks {
                    let (head, tail) = rest.split_at(chunk.len());
                    chunk.copy_from_slice(head);
                    rest = tail;
                }
                schunk.set_slice(start, &data).map(|()| 0)
            }
            11 => {
                if rng.below(2) == 0 {
                    schunk = schunk.clone();
                } else {
                    let frame = schunk.to_contiguous_frame();
                    schunk = Schunk::from_contiguous_frame(&frame).unwrap();
                    // The frame has its own idea of `cbytes`, up to the next change.
                    schunk.cbytes = schunk.chunks.iter().map(|chunk| chunk.len() as i64).sum();
                    totals = true;
                }
                Ok(0)
            }
            // Edits of the public vector: a chunk of the same size, another last
            // one, more or fewer chunks, or two chunks that change places.
            12 if edits && nchunks > 0 => {
                let idx = rng.below(nchunks);
                let kind = rng.below(5);
                log.push(format!("edit {kind} at {idx}"));
                match kind {
                    0 => {
                        chunks[idx] = rng.data(chunks[idx].len());
                        schunk.chunks[idx] = new_chunk(&chunks[idx]);
                    }
                    1 => {
                        chunks[nchunks - 1] = data.clone();
                        schunk.chunks[nchunks - 1] = new_chunk(&data);
                    }
                    2 => {
                        chunks.push(data.clone());
                        schunk.chunks.push(new_chunk(&data));
                    }
                    3 => {
                        chunks.remove(idx);
                        schunk.chunks.remove(idx);
                    }
                    _ => {
                        chunks.swap(idx, nchunks - 1);
                        schunk.chunks.swap(idx, nchunks - 1);
                    }
                }
                totals = false;
                Ok(0)
            }
            _ => Ok(0),
        };
        if matches!(op, 0 | 1) {
            chunks.push(data);
        }
        let result = result
            .map_err(str::to_string)
            .and_then(|_| check_in_memory(&schunk, &chunks, &mut rng, totals));
        if let Err(err) = result {
            let sizes: Vec<_> = chunks.iter().map(Vec::len).collect();
            panic!("vl {vl} edits {edits} seed {seed} step {step}: {err}; {sizes:?}; {log:?}");
        }
    }
}

#[test]
fn random_mutations_in_memory_match_model() {
    let first = env_or("SCHUNK_MODEL_SEED", 1);
    for seed in first..first + env_or("SCHUNK_MODEL_RUNS", 20) {
        for (vl, edits) in [(false, false), (false, true), (true, false), (true, true)] {
            run_in_memory(vl, edits, seed);
        }
    }
}

const MANY: usize = 50;

/// A schunk of [`MANY`] chunks where all but those in `keep` are damaged. What looks at
/// the others fails.
fn damaged_except(vl: bool, keep: &[usize]) -> (Schunk, Vec<*const u8>) {
    let mut schunk = Schunk::new(CParams::default(), DParams::default());
    for idx in 0..MANY {
        let data = vec![idx as u8; CHUNKSIZE];
        match vl {
            true => schunk.append_vlblocks(&vl_blocks(&data)).unwrap(),
            false => schunk.append_buffer(&data).unwrap(),
        };
    }
    for (idx, chunk) in schunk.chunks.iter_mut().enumerate() {
        if !keep.contains(&idx) {
            chunk.truncate(3);
        }
    }
    let places = schunk.chunks.iter().map(|chunk| chunk.as_ptr()).collect();
    (schunk, places)
}

#[test]
fn small_changes_do_not_look_at_or_copy_other_chunks() {
    let last = MANY - 1;
    let data = vec![7u8; CHUNKSIZE];
    let one_less = -(CHUNKSIZE as i64);
    let one_more = CHUNKSIZE as i64;
    for vl in [false, true] {
        let mut other = Schunk::new(CParams::default(), DParams::default());
        match vl {
            true => other.append_vlblocks(&vl_blocks(&data)).unwrap(),
            false => other.append_buffer(&data).unwrap(),
        };
        let chunk = &other.chunks[0];
        let blocks = &vl_blocks(&data)[..];
        let buffers = [&data[..]; 3];
        let change = |schunk: &mut Schunk, name: &str| match name {
            "replace" => schunk.replace_compressed_chunk(20, chunk),
            "insert" => schunk.insert_chunk(20, chunk),
            "delete" => schunk.delete_chunk(20),
            "delete last" => schunk.delete_chunk(last as i64),
            "append" => schunk.append_chunk(chunk),
            "update" if vl => schunk.update_vlblocks(20, blocks),
            "update" => schunk.update_chunk(20, &data),
            "insert buffer" if vl => schunk.insert_vlblocks(20, blocks),
            "insert buffer" => schunk.insert_buffer(20, &data),
            "set_slice" => schunk.set_slice(20 * CHUNKSIZE + 5, &data[..9]).map(|()| 0),
            _ => schunk.append_buffers(&buffers).map(|_| 0),
        };
        // Where the chunks behind the change go, and what it adds to `nbytes`.
        let mut changes = vec![
            ("replace", 0, 0),
            ("insert", 1, one_more),
            ("delete", -1, one_less),
            ("delete last", 0, one_less),
            ("append", 0, one_more),
            ("update", 0, 0),
            ("insert buffer", 1, one_more),
        ];
        if !vl {
            changes.push(("set_slice", 0, 0));
            changes.push(("append_buffers", 0, 3 * one_more));
        }
        for (name, shift, added) in changes {
            let (mut schunk, places) = damaged_except(vl, &[20, last]);
            let nbytes = schunk.nbytes;
            change(&mut schunk, name).unwrap_or_else(|err| panic!("{name}, vl {vl}: {err}"));
            assert_eq!(schunk.nbytes, nbytes + added, "{name}, vl {vl}");
            for (idx, &place) in places.iter().enumerate() {
                if idx == 20 || idx == last {
                    continue;
                }
                let new = if idx > 20 {
                    idx as isize + shift
                } else {
                    idx as isize
                };
                assert_eq!(schunk.chunks[new as usize].as_ptr(), place, "{name} {idx}");
            }
        }
    }
}

#[test]
fn reordering_moves_chunks_without_copying_them() {
    let data: Vec<Vec<u8>> = (0..9u8)
        .map(|idx| vec![idx; if idx == 8 { 100 } else { CHUNKSIZE }])
        .collect();
    let mut schunk = Schunk::new(CParams::default(), DParams::default());
    for chunk in &data {
        schunk.append_buffer(chunk).unwrap();
    }
    let places = |schunk: &Schunk| -> Vec<_> {
        let chunks = schunk.chunks.iter();
        chunks.map(|chunk| (chunk.as_ptr(), chunk.len())).collect()
    };
    let before = places(&schunk);
    for order in [&[0i64, 1][..], &[0; 9], &[0, 1, 2, 3, 4, 5, 6, 7, 9]] {
        assert!(schunk.reorder_chunks(order).is_err());
    }
    let order = [3i64, 1, 0, 2, 4, 8, 7, 6, 5];
    let expected: Vec<_> = order.iter().map(|&idx| before[idx as usize]).collect();
    // One of them is damaged, so all go back.
    let damaged = std::mem::take(&mut schunk.chunks[6]);
    let undone = places(&schunk);
    assert!(schunk.reorder_chunks(&order).is_err());
    assert_eq!(places(&schunk), undone);
    schunk.chunks[6] = damaged;

    schunk.reorder_chunks(&order).unwrap();
    assert_eq!(places(&schunk), expected);
    let reordered: Vec<u8> = order
        .iter()
        .flat_map(|&idx| data[idx as usize].clone())
        .collect();
    // The short chunk is in the middle now.
    assert_eq!(schunk.chunksize, 0);
    assert_eq!(schunk.nbytes as usize, reordered.len());
    let start = 5 * CHUNKSIZE - 3;
    let slice = schunk.get_slice(start, 200).unwrap();
    assert_eq!(slice, reordered[start..start + 200]);
    let frame = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame()).unwrap();
    assert_eq!(frame.decompress_all().unwrap(), reordered);
}

/// C changes the frame, also into layouts that this crate does not write.
#[cfg(feature = "_ffi")]
#[test]
fn lazy_schunks_read_frames_changed_by_c() {
    let _blosc2 = common::Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    let (mut short_inside, mut refused) = (0, 0);
    for seed in 1..=300u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let path = dir.path().join(format!("frame-{seed}"));
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        let count = 2 + rng.below(6);
        for idx in 0..count {
            let is_short = idx + 1 == count && rng.below(2) == 0;
            let mut data = rng.data(if is_short { 360 } else { CHUNKSIZE });
            data[0] = idx as u8;
            schunk.append_buffer(&data).unwrap();
        }
        match seed % 2 {
            0 => schunk.write_sparse_frame_dir(&path).unwrap(),
            _ => schunk.to_file(path.to_str().unwrap()).unwrap(),
        }
        let urlpath = CString::new(path.to_str().unwrap()).unwrap();
        let mut log = Vec::new();
        unsafe {
            let c_schunk = ffi::blosc2_schunk_open(urlpath.as_ptr());
            assert!(!c_schunk.is_null());
            for _ in 0..1 + rng.below(3) {
                let len = (*c_schunk).nchunks as usize;
                let idx = rng.below(len.max(1)) as i64;
                let size = [CHUNKSIZE, CHUNKSIZE, 360][rng.below(3)];
                let data = rng.data(size);
                let mut chunk = compressed(&schunk.cparams, &data);
                let op = rng.below(5);
                let rc = match op {
                    0 | 1 => {
                        let mut order: Vec<i64> = (0..len as i64).collect();
                        for pos in (1..len).rev() {
                            order.swap(pos, rng.below(pos + 1));
                        }
                        ffi::blosc2_schunk_reorder_offsets(c_schunk, order.as_mut_ptr()) as i64
                    }
                    2 if len > 0 => {
                        ffi::blosc2_schunk_update_chunk(c_schunk, idx, chunk.as_mut_ptr(), true)
                    }
                    3 if len > 1 => ffi::blosc2_schunk_delete_chunk(c_schunk, idx),
                    _ => ffi::blosc2_schunk_insert_chunk(c_schunk, idx, chunk.as_mut_ptr(), true),
                };
                log.push((op, idx, size, rc));
            }
            ffi::blosc2_schunk_free(c_schunk);
        }
        let what = format!("seed {seed} {log:?}");
        let expected = c_read(&path, 0);
        let eager = Schunk::open(path.to_str().unwrap()).and_then(|schunk| chunks_of(&schunk));
        let lazy = Schunk::open_lazy_frame(&path);
        let chunks = lazy.as_ref().map_err(String::clone).and_then(|lazy| {
            let chunks = (0..lazy.nchunks()).map(|idx| lazy.decompress_chunk(idx));
            chunks.collect::<Result<Vec<_>, _>>()
        });
        assert_eq!(
            chunks.is_ok(),
            eager.is_ok(),
            "{what}: {eager:?} {chunks:?}"
        );
        let (Ok(eager), Ok(chunks), Ok(lazy)) = (eager, chunks, lazy) else {
            // Such as a chunk of zeros among chunks of different sizes.
            refused += 1;
            continue;
        };
        assert!(chunks == eager, "{what}: eager differs");
        assert!(Ok(&chunks) == expected.as_ref(), "{what}: C differs");
        let all = chunks.concat();
        assert_eq!(lazy.nbytes as usize, all.len(), "{what}");
        let short = chunks.iter().position(|chunk| chunk.len() < CHUNKSIZE);
        let is_inside = short.is_some_and(|idx| idx + 1 < chunks.len());
        short_inside += usize::from(is_inside && lazy.chunksize > 0);
        for _ in 0..5 {
            let start = rng.below(all.len());
            let len = rng.below(all.len() - start) + 1;
            assert_eq!(
                lazy.get_slice(start, len).unwrap(),
                all[start..][..len],
                "{what}"
            );
        }
    }
    assert!(
        short_inside > 20 && refused < 60,
        "{short_inside} {refused}"
    );
}

#[test]
fn slices_do_not_look_at_other_chunks() {
    let (schunk, _) = damaged_except(false, &[20, 21, MANY - 1]);
    let start = 21 * CHUNKSIZE - 5;
    let expected = [[20u8; 5], [21; 5]].concat();
    assert_eq!(schunk.get_slice(start, 10).unwrap(), expected);
    assert_eq!(schunk.chunk_range_for_byte_slice(start, 10), Ok(20..22));
    // Looking at them all does fail.
    assert!(schunk.get_slice(0, 1).is_err());
}

#[test]
fn append_buffers_adds_all_chunks_or_none() {
    let data = vec![1u8; CHUNKSIZE];
    let make = || {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffers(&[&data, &data]).unwrap();
        schunk
    };
    let state = |schunk: &Schunk| (schunk.chunks.clone(), schunk.nbytes, schunk.cbytes);

    let mut schunk = make();
    schunk.nbytes = i64::MAX - CHUNKSIZE as i64 - 1;
    let before = state(&schunk);
    assert!(schunk.append_buffers(&[&data, &data]).is_err());
    assert_eq!(state(&schunk), before);

    let mut schunk = make();
    schunk.chunks[1].truncate(3);
    let before = state(&schunk);
    assert!(schunk.append_buffers(&[&data, &data]).is_err());
    assert_eq!(state(&schunk), before);
}

static BLOCKS: AtomicUsize = AtomicUsize::new(0);

/// Counts the decoded blocks and changes every byte.
fn count_blocks(params: &mut PostfilterParams<'_>) -> i32 {
    BLOCKS.fetch_add(1, Ordering::Relaxed);
    for (out, byte) in params.output.iter_mut().zip(params.input) {
        *out = byte ^ 0x55;
    }
    0
}

#[test]
fn small_slices_decode_only_their_blocks() {
    let len = 8000;
    let noise = Rng(99)
        .data(len)
        .iter()
        .map(|&b| b ^ 3)
        .collect::<Vec<u8>>();
    let ramp: Vec<u8> = (0..len).map(|i| (i / 40) as u8).collect();
    let zeros = vec![0u8; len];
    for delta in [false, true] {
        let mut cparams = CParams {
            typesize: 4,
            blocksize: 1000,
            ..Default::default()
        };
        if delta {
            cparams.filters[4] = BLOSC_DELTA;
        }
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        let data = [&ramp[..], &zeros, &noise, &ramp[..2500]].concat();
        for chunk in data.chunks(len) {
            schunk.append_buffer(chunk).unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let mut lazy = Schunk::open_lazy_frame(&path).unwrap();
        for postfilter in [false, true] {
            let mut expected = data.clone();
            if postfilter {
                schunk.dparams.postfilter = Some(count_blocks);
                lazy.dparams.postfilter = Some(count_blocks);
                expected.iter_mut().for_each(|byte| *byte ^= 0x55);
            }
            let starts = (0..data.len()).step_by(333).chain([data.len() - 1]);
            for start in starts {
                for slice_len in [1, 1000, 9000] {
                    let end = (start + slice_len).min(data.len());
                    let slice = &expected[start..end];
                    // No chunk border is inside a block.
                    let nblocks = end.div_ceil(1000) - start / 1000;
                    for is_lazy in [false, true] {
                        BLOCKS.store(0, Ordering::Relaxed);
                        let got = match is_lazy {
                            true => lazy.get_slice(start, end - start).unwrap(),
                            false => schunk.get_slice(start, end - start).unwrap(),
                        };
                        assert!(got == slice, "{delta} {is_lazy} {start}..{end}");
                        if postfilter {
                            let decoded = BLOCKS.load(Ordering::Relaxed);
                            assert_eq!(decoded, nblocks, "{is_lazy} {start}..{end}");
                        }
                    }
                }
            }
        }
        // A mask of the user stays in charge.
        let mut maskout = vec![false; 8];
        maskout[2] = true;
        schunk.dparams = DParams {
            block_maskout: Some(maskout.clone()),
            ..Default::default()
        };
        lazy.dparams = schunk.dparams.clone();
        let mut expected = data[..len].to_vec();
        expected[2000..3000].fill(0);
        assert_eq!(schunk.get_slice(1990, 1020).unwrap(), expected[1990..3010]);
        assert_eq!(lazy.get_slice(1990, 1020).unwrap(), expected[1990..3010]);
    }
}
