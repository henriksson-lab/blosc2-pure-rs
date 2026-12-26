//! Random sequences of super-chunk mutations checked against a plain model.
//!
//! After every step the frame is reopened with this crate and, with the `_ffi`
//! feature, read with C-Blosc2. `SCHUNK_MODEL_SEED` and `SCHUNK_MODEL_RUNS` select other and longer
//! campaigns than the small default one.
#[cfg(feature = "_ffi")]
mod common;

use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::{blosc2_schunk_to_buffer, Schunk};
#[cfg(feature = "_ffi")]
use common::ffi;
#[cfg(feature = "_ffi")]
use std::ffi::CString;
use std::path::Path;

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
