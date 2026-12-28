//! Decoding of unusual, damaged and hostile chunks through the public API.

use blosc2_pure_rs::codecs::register_codec;
use blosc2_pure_rs::compress::*;
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::filters::register_filter;
use blosc2_pure_rs::schunk::Schunk;

fn ramp(len: usize) -> Vec<u8> {
    (0..len).map(|i| ((i / 16) * 7 % 251) as u8).collect()
}

fn filters(slots: &[(usize, u8)]) -> [u8; BLOSC2_MAX_FILTERS] {
    let mut filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
    for &(slot, filter) in slots {
        filters[slot] = filter;
    }
    filters
}

/// Leave recognizable garbage in a freed allocation of `len` bytes, which the
/// allocator is likely to hand out again.
fn dirty_heap(len: usize) {
    drop(std::hint::black_box(vec![0xa5u8; len]));
}

/// Extended-header chunk with 1-byte zero-run blocks at the given offsets.
fn zero_run_chunk(nblocks: usize) -> Vec<u8> {
    let cbytes = BLOSC_EXTENDED_HEADER_LENGTH + 8 * nblocks;
    let mut chunk = vec![0u8; cbytes];
    chunk[BLOSC2_CHUNK_VERSION] = BLOSC2_VERSION_FORMAT_STABLE;
    chunk[BLOSC2_CHUNK_VERSIONLZ] = 1;
    chunk[BLOSC2_CHUNK_FLAGS] =
        BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE | BLOSC_DONT_SPLIT | (BLOSC_LZ4_FORMAT << 5);
    chunk[BLOSC2_CHUNK_TYPESIZE] = 1;
    chunk[4..8].copy_from_slice(&(nblocks as i32).to_le_bytes());
    chunk[8..12].copy_from_slice(&1i32.to_le_bytes());
    chunk[12..16].copy_from_slice(&(cbytes as i32).to_le_bytes());
    for idx in 0..nblocks {
        let start = (BLOSC_EXTENDED_HEADER_LENGTH + 4 * (nblocks + idx)) as i32;
        let pos = BLOSC_EXTENDED_HEADER_LENGTH + 4 * idx;
        chunk[pos..pos + 4].copy_from_slice(&start.to_le_bytes());
    }
    chunk
}

#[test]
fn replace_aligned_blocks_decodes_old_tail_with_old_delta_reference() {
    let mut data = ramp(100_000);
    let cparams = CParams {
        compcode: BLOSC_LZ4,
        typesize: 4,
        blocksize: 16384,
        filters: filters(&[(4, BLOSC_DELTA), (5, BLOSC_SHUFFLE)]),
        ..Default::default()
    };
    let chunk = compress(&data, &cparams).unwrap();
    let new: Vec<u8> = (0..99_000).map(|i| (i * 31 % 255) as u8).collect();
    data[..new.len()].copy_from_slice(&new);

    if let Some(updated) = replace_aligned_blocks(&chunk, 0, &new, &cparams).unwrap() {
        assert!(decompress(&updated).unwrap() == data);
    }
}

#[test]
fn replace_aligned_blocks_leaves_other_codec_meta_to_a_full_rewrite() {
    let data = ramp(100_000);
    let cparams = CParams {
        compcode: BLOSC_LZ4,
        typesize: 4,
        blocksize: 16384,
        ..Default::default()
    };
    let chunk = compress(&data, &cparams).unwrap();
    assert!(replace_aligned_blocks(&chunk, 0, &data[..8], &cparams)
        .unwrap()
        .is_some());
    let other_meta = CParams {
        compcode_meta: 3,
        ..cparams
    };
    assert_eq!(
        replace_aligned_blocks(&chunk, 0, &data[..8], &other_meta),
        Ok(None)
    );
}

/// Rebuild a chunk with a 16-byte Blosc1 header from an extended one.
fn to_blosc1_chunk(chunk: &[u8], nblocks: usize) -> Vec<u8> {
    let removed = BLOSC_EXTENDED_HEADER_LENGTH - BLOSC_MIN_HEADER_LENGTH;
    let mut out = chunk[..BLOSC_MIN_HEADER_LENGTH].to_vec();
    out[BLOSC2_CHUNK_VERSION] = 2;
    out[BLOSC2_CHUNK_FLAGS] &= !BLOSC_DOBITSHUFFLE;
    out.extend_from_slice(&chunk[BLOSC_EXTENDED_HEADER_LENGTH..]);
    let cbytes = out.len() as i32;
    out[12..16].copy_from_slice(&cbytes.to_le_bytes());
    for idx in 0..nblocks {
        let pos = BLOSC_MIN_HEADER_LENGTH + 4 * idx;
        let start = i32::from_le_bytes(out[pos..pos + 4].try_into().unwrap());
        out[pos..pos + 4].copy_from_slice(&(start - removed as i32).to_le_bytes());
    }
    out
}

#[test]
fn set_slice_works_on_blosc1_chunks() {
    let mut data = ramp(100_000);
    let cparams = CParams {
        compcode: BLOSC_LZ4,
        typesize: 4,
        blocksize: 16384,
        filters: filters(&[(5, BLOSC_SHUFFLE)]),
        ..Default::default()
    };
    let chunk = to_blosc1_chunk(&compress(&data, &cparams).unwrap(), 7);
    assert!(decompress(&chunk).unwrap() == data);
    assert_eq!(
        replace_aligned_blocks(&chunk, 8, &[1, 2, 3, 4], &cparams),
        Ok(None)
    );

    let mut schunk = Schunk::new(cparams, DParams::default());
    schunk.append_chunk(&chunk).unwrap();
    schunk.set_slice(8, &[1, 2, 3, 4]).unwrap();
    data[8..12].copy_from_slice(&[1, 2, 3, 4]);
    assert!(schunk.decompress_all().unwrap() == data);
}

#[test]
fn postfilter_that_writes_nothing_does_not_expose_heap_memory() {
    fn write_nothing(_: &mut PostfilterParams<'_>) -> i32 {
        0
    }
    let cparams = CParams {
        typesize: 4,
        filters: filters(&[(5, BLOSC_BITSHUFFLE)]),
        ..Default::default()
    };
    let chunk = compress(&ramp(3000), &cparams).unwrap();
    let dparams = DParams {
        postfilter: Some(write_nothing),
        ..Default::default()
    };
    for _ in 0..4 {
        dirty_heap(3000);
        assert_eq!(
            decompress_with_dparams(&chunk, &dparams).unwrap(),
            vec![0; 3000]
        );
    }
}

#[test]
fn registered_codec_that_overstates_its_output_does_not_expose_heap_memory() {
    const CODE: u8 = 239;
    register_codec(CODE, |_, _, _, _| 1, |_, _, dest| dest.len() as i32).unwrap();
    let cparams = CParams {
        compcode: CODE,
        typesize: 1,
        filters: filters(&[]),
        ..Default::default()
    };
    let chunk = compress(&ramp(3000), &cparams).unwrap();
    for _ in 0..4 {
        dirty_heap(3000);
        assert_eq!(decompress(&chunk).unwrap(), vec![0; 3000]);
    }
}

#[cfg(feature = "plugin-zfp")]
#[test]
fn zfp_block_must_match_the_b2nd_blockshape() {
    use blosc2_pure_rs::b2nd::B2ndMeta;
    let meta = |len: i32| {
        B2ndMeta::new(vec![i64::from(len)], vec![len], vec![len], "<f4", 0)
            .unwrap()
            .serialize()
            .unwrap()
    };
    let data: Vec<u8> = (0..750).flat_map(|i| (i as f32).to_le_bytes()).collect();
    let cparams = CParams {
        compcode: BLOSC_CODEC_ZFP_FIXED_PRECISION,
        compcode_meta: 20,
        typesize: 4,
        blocksize: data.len() as i32,
        splitmode: BLOSC_NEVER_SPLIT,
        filters: filters(&[]),
        b2nd_metalayer: Some(meta(750)),
        ..Default::default()
    };
    let chunk = compress(&data, &cparams).unwrap();

    let mut schunk = Schunk::new(
        CParams {
            b2nd_metalayer: None,
            ..cparams
        },
        DParams::default(),
    );
    schunk.add_metalayer("b2nd", &meta(4)).unwrap();
    schunk.append_chunk(&chunk).unwrap();
    let hostile = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
    assert!(hostile.decompress_chunk(0).is_err());

    schunk.update_metalayer("b2nd", &meta(750)).unwrap();
    assert_eq!(schunk.decompress_chunk(0).unwrap().len(), data.len());
}

/// The time per block must not grow with the number of blocks; this took
/// minutes to hours when every block scanned the whole offset table.
#[test]
fn chunks_with_many_blocks_decode_in_linear_time() {
    let chunk = zero_run_chunk(300_000);
    assert!(decompress(&chunk).unwrap() == vec![0; 300_000]);
    assert!(getitem(&chunk, 1, 299_998).unwrap() == vec![0; 299_998]);

    let blocks: Vec<Vec<u8>> = (0..20_000)
        .map(|i| format!("string number {i}").into_bytes())
        .collect();
    let refs: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
    let cparams = CParams {
        typesize: 1,
        ..Default::default()
    };
    let chunk = compress_vl_blocks(&refs, &cparams).unwrap();
    assert!(decompress_vl_blocks(&chunk).unwrap() == blocks);
    assert!(decompress(&chunk).unwrap() == blocks.concat());
    let mut out = vec![Vec::new(); blocks.len()];
    let mut sizes = vec![0; blocks.len()];
    let count = blocks.len() as i32;
    let ctx = DContext::new(DParams::default());
    let cbytes = chunk.len() as i32;
    assert_eq!(
        blosc2_vldecompress_ctx_c(&ctx, &chunk, cbytes, &mut out, &mut sizes, count),
        count
    );
    assert!(out == blocks);
}

/// Multithreaded C compression stores blocks in the order the threads finish.
#[test]
fn blocks_stored_out_of_order_decode() {
    let mut data = ramp(65536);
    let cparams = CParams {
        compcode: BLOSC_LZ4,
        typesize: 4,
        blocksize: 4096,
        ..Default::default()
    };
    let chunk = compress(&data, &cparams).unwrap();
    let nblocks = 16;
    let table = BLOSC_EXTENDED_HEADER_LENGTH;
    let start = |idx: usize| {
        if idx == nblocks {
            return chunk.len();
        }
        i32::from_le_bytes(chunk[table + 4 * idx..][..4].try_into().unwrap()) as usize
    };
    let mut shuffled = chunk[..start(0)].to_vec();
    for i in 0..nblocks {
        let idx = i * 7 % nblocks;
        let pos = shuffled.len() as i32;
        shuffled[table + 4 * idx..][..4].copy_from_slice(&pos.to_le_bytes());
        shuffled.extend_from_slice(&chunk[start(idx)..start(idx + 1)]);
    }
    assert_ne!(shuffled, chunk);
    assert!(decompress(&shuffled).unwrap() == data);
    assert!(decompress_with_threads(&shuffled, 4).unwrap() == data);
    assert!(getitem(&shuffled, 1000, 10_000).unwrap() == data[4000..44_000]);

    data[5000..5004].fill(9);
    let updated = replace_aligned_blocks(&shuffled, 5000, &[9; 4], &cparams)
        .unwrap()
        .unwrap();
    assert!(decompress(&updated).unwrap() == data);
}

fn lazy_roundtrip(schunk: &Schunk) -> (tempfile::TempDir, blosc2_pure_rs::schunk::LazySchunk) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lazy.b2frame");
    schunk.to_file(path.to_str().unwrap()).unwrap();
    let lazy = Schunk::open_lazy_frame(&path).unwrap();
    (dir, lazy)
}

#[test]
fn lazy_chunk_keeps_large_repeated_values_whole() {
    let value: Vec<u8> = (0..300).map(|i| (i % 251) as u8).collect();
    let cparams = CParams {
        typesize: 300,
        ..Default::default()
    };
    let chunk = blosc2_chunk_repeatval_with_cparams(600, &value, &cparams).unwrap();
    let mut schunk = Schunk::new(cparams, DParams::default());
    schunk.append_chunk(&chunk).unwrap();
    let (_dir, lazy) = lazy_roundtrip(&schunk);
    let lazy_chunk = lazy.lazy_chunk(0).unwrap();
    assert_eq!(decompress(&lazy_chunk).unwrap(), value.repeat(2));
}

#[test]
fn lazy_open_checks_the_size_of_stored_chunks_with_a_dictionary_flag() {
    let cparams = CParams {
        compcode: BLOSC_ZSTD,
        typesize: 1,
        blocksize: 1 << 16,
        ..Default::default()
    };
    // Compresses well, so the stored chunk claimed below is much too small.
    let mut schunk = Schunk::new(cparams, DParams::default());
    schunk.append_buffer(&ramp(1 << 20)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    schunk.to_file(path.to_str().unwrap()).unwrap();
    let mut frame = std::fs::read(&path).unwrap();
    let chunk = u32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
    assert_eq!(frame[chunk + 4..chunk + 8], (1i32 << 20).to_le_bytes());
    frame[chunk + BLOSC2_CHUNK_FLAGS] |= BLOSC_MEMCPYED;
    frame[chunk + BLOSC2_CHUNK_BLOSC2_FLAGS] |= BLOSC2_USEDICT;
    // The block table of a lazy chunk would get an entry for every 8 bytes.
    frame[chunk + 8..chunk + 12].copy_from_slice(&8i32.to_le_bytes());
    std::fs::write(&path, &frame).unwrap();
    assert!(Schunk::from_contiguous_frame(&frame).is_err());
    let err = Schunk::open_lazy_frame(&path).err().unwrap();
    assert!(
        err.to_string().contains("invalid memcpyed chunk size"),
        "{err}"
    );
}

#[cfg(feature = "plugin-bytedelta")]
#[test]
fn lazy_schunk_decodes_bytedelta_with_schunk_typesize() {
    for typesize in [4, 300] {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            typesize,
            filters: filters(&[(4, BLOSC_SHUFFLE), (5, BLOSC_FILTER_BYTEDELTA)]),
            ..Default::default()
        };
        let data = ramp(6000);
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(&data).unwrap();
        let (_dir, lazy) = lazy_roundtrip(&schunk);
        assert!(lazy.decompress_chunk(0).unwrap() == data);
    }
}

/// Extended-header chunk of `nbytes` bytes, made of a special value in blocks of `blocksize`.
fn special_chunk(special: u8, typesize: u8, nbytes: i32, blocksize: i32, value: &[u8]) -> Vec<u8> {
    let mut chunk = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH];
    chunk.extend_from_slice(value);
    let cbytes = chunk.len() as i32;
    chunk[BLOSC2_CHUNK_VERSION] = BLOSC2_VERSION_FORMAT_STABLE;
    chunk[BLOSC2_CHUNK_VERSIONLZ] = 1;
    chunk[BLOSC2_CHUNK_FLAGS] = BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE;
    chunk[BLOSC2_CHUNK_TYPESIZE] = typesize;
    chunk[4..8].copy_from_slice(&nbytes.to_le_bytes());
    chunk[8..12].copy_from_slice(&blocksize.to_le_bytes());
    chunk[12..16].copy_from_slice(&cbytes.to_le_bytes());
    chunk[BLOSC2_CHUNK_BLOSC2_FLAGS] = special << 4;
    chunk
}

#[test]
fn special_chunks_with_tiny_blocks_do_not_cost_time_per_block() {
    let elapsed = |special, blocksize| {
        let value: &[u8] = if special == BLOSC2_SPECIAL_VALUE {
            &[7]
        } else {
            &[]
        };
        let chunk = special_chunk(special, 1, 1 << 27, blocksize, value);
        let mut output = vec![1u8; 1 << 27];
        let start = std::time::Instant::now();
        decompress_into(&chunk, &mut output).unwrap();
        start.elapsed()
    };
    for special in [
        BLOSC2_SPECIAL_ZERO,
        BLOSC2_SPECIAL_UNINIT,
        BLOSC2_SPECIAL_VALUE,
    ] {
        let whole = elapsed(special, 1 << 20);
        let tiny = elapsed(special, 1);
        assert!(
            tiny < whole * 5 + std::time::Duration::from_millis(200),
            "special {special}: {tiny:?}, with 1 MiB blocks {whole:?}"
        );
    }
}

#[test]
fn special_chunks_keep_item_phase_and_masked_blocks() {
    let value: Vec<u8> = (1..=12).collect();
    for (special, typesize, item) in [
        (BLOSC2_SPECIAL_VALUE, 12, value),
        (BLOSC2_SPECIAL_NAN, 4, f32::NAN.to_le_bytes().to_vec()),
        (BLOSC2_SPECIAL_NAN, 8, f64::NAN.to_le_bytes().to_vec()),
        (BLOSC2_SPECIAL_ZERO, 4, vec![0; 4]),
    ] {
        let stored: &[u8] = if special == BLOSC2_SPECIAL_VALUE {
            &item
        } else {
            &[]
        };
        let expected = item.repeat(120 / item.len());
        for blocksize in [1usize, 5, 7, 16, 120] {
            let chunk = special_chunk(special, typesize, 120, blocksize as i32, stored);
            assert_eq!(decompress(&chunk).unwrap(), expected);
            for mask in 0..3 {
                let maskout: Vec<bool> = (0..120usize.div_ceil(blocksize))
                    .map(|idx| [idx % 3 == 1, idx / 2 % 2 == 0, true][mask])
                    .collect();
                let mut output = vec![0xa5; 120];
                let dparams = DParams {
                    block_maskout: Some(maskout.clone()),
                    ..Default::default()
                };
                decompress_into_with_dparams(&chunk, &mut output, &dparams).unwrap();
                for (pos, &byte) in output.iter().enumerate() {
                    let masked = maskout[pos / blocksize];
                    assert_eq!(byte, if masked { 0xa5 } else { expected[pos] });
                }
            }
        }
    }
}

#[test]
fn replace_aligned_blocks_drops_bytes_after_the_chunk() {
    let cparams = CParams {
        clevel: 0,
        typesize: 1,
        ..Default::default()
    };
    let mut data = ramp(1000);
    let mut chunk = compress(&data, &cparams).unwrap();
    let cbytes = chunk.len();
    chunk.extend_from_slice(&[9; 10]);
    let same = replace_aligned_blocks(&chunk, 0, &[], &cparams).unwrap();
    assert_eq!(same.unwrap(), &chunk[..cbytes]);
    let updated = replace_aligned_blocks(&chunk, 3, &[1, 2], &cparams).unwrap();
    let updated = updated.unwrap();
    assert_eq!(updated.len(), cbytes);
    data[3..5].copy_from_slice(&[1, 2]);
    assert_eq!(decompress(&updated).unwrap(), data);
}

/// Opening a FIFO waits for a writer, here forever.
#[cfg(unix)]
#[test]
fn fifos_in_place_of_frame_files_are_refused() {
    use blosc2_pure_rs::b2nd::{b2nd_open_offset_c, b2nd_save_append, B2ndArray, B2ndMeta};
    use blosc2_pure_rs::schunk::{blosc2_schunk_append_file, blosc2_schunk_open_c, LazySchunk};
    use std::path::Path;

    /// Fail instead of waiting if `f` does not return.
    #[track_caller]
    fn soon<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || sender.send(f()));
        receiver
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("this should return soon")
    }
    fn replace_by_fifo(path: &Path) {
        if path.exists() {
            std::fs::rename(path, path.with_extension("old")).unwrap();
        }
        let status = std::process::Command::new("mkfifo").arg(path).status();
        assert!(status.unwrap().success());
    }

    let dir = tempfile::tempdir().unwrap();
    let mut schunk = Schunk::new(CParams::default(), DParams::default());
    for start in 0..3 {
        schunk.append_buffer(&ramp(1000 + start)[start..]).unwrap();
    }
    let data = schunk.decompress_all().unwrap();

    let fifo = dir.path().join("fifo");
    replace_by_fifo(&fifo);
    // A chunk file is only looked at when a lazy schunk uses it.
    fn is_refused(lazy: Result<LazySchunk, blosc2_pure_rs::Error>) -> bool {
        lazy.and_then(|lazy| lazy.decompress_chunk(1)).is_err()
    }
    let opens: [fn(&Path) -> bool; 9] = [
        |path| Schunk::open(path.to_str().unwrap()).is_err(),
        |path| Schunk::open_frame_at(path, 8).is_err(),
        |path| is_refused(Schunk::open_lazy_frame(path)),
        |path| is_refused(Schunk::open_lazy_frame_at(path, 8)),
        |path| Schunk::open_sparse_frame(path).is_err(),
        |path| is_refused(Schunk::open_lazy_sparse_frame(path)),
        |path| {
            let (_, lazy) = blosc2_schunk_open_c(path.to_str().unwrap());
            is_refused(lazy.ok_or(Error::NotAllowed("not opened")))
        },
        |path| B2ndArray::open(path).is_err(),
        |path| b2nd_open_offset_c(path, 0).0 < 0,
    ];
    for open in opens {
        let fifo = fifo.clone();
        assert!(soon(move || open(&fifo)));
    }
    let (path, copy) = (fifo.clone(), schunk.clone());
    assert!(soon(move || blosc2_schunk_append_file(&copy, path)) < 0);
    let path = fifo.clone();
    assert!(soon(move || {
        let meta = B2ndMeta::new(vec![4], vec![2], vec![2], "|u1", 0).unwrap();
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let array = B2ndArray::zeros(meta, cparams, DParams::default()).unwrap();
        b2nd_save_append(&array, path) < 0
    }));

    for file in ["chunks.b2frame", "00000001.chunk"] {
        let path = dir.path().join(format!("sparse {file}"));
        schunk.write_sparse_frame_dir(&path).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        let mut attached = Schunk::open(path.to_str().unwrap()).unwrap();
        replace_by_fifo(&path.join(file));
        for open in opens {
            let path = path.clone();
            let refused = soon(move || open(&path));
            // Opening does not need to look at all chunks.
            assert!(refused || file != "chunks.b2frame");
        }
        let is_index = file == "chunks.b2frame";
        if !is_index {
            let opened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert!(soon(move || opened.decompress_chunk(1)).is_err());
        }
        let read = soon(move || lazy.decompress_chunk(1));
        assert_eq!(read.is_ok(), is_index);
        // The other chunks do not matter for a new one.
        let appended = soon(move || attached.append_buffer(&ramp(1000)));
        assert_eq!(appended.is_err(), is_index);
    }

    let path = dir.path().join("frame");
    schunk.to_file(path.to_str().unwrap()).unwrap();
    let mut attached = Schunk::open(path.to_str().unwrap()).unwrap();
    let lazy = Schunk::open_lazy_frame(&path).unwrap();
    replace_by_fifo(&path);
    assert!(soon(move || {
        let is_refused = [
            lazy.open_reusable_frame_file().is_err(),
            lazy.decompress_chunk(1).is_err(),
            lazy.lazy_chunk(1).is_err(),
        ];
        is_refused == [true; 3]
    }));
    let attached = soon(move || {
        assert!(attached.append_buffer(&ramp(1000)).is_err());
        assert!(attached.delete_chunk(0).is_err());
        attached
    });
    assert_eq!(attached.decompress_all().unwrap(), data);
}

/// From test_getitem_overflow.c of C-Blosc2: the size of the items does not fit in i32.
#[test]
fn getitem_of_more_than_2_gb_is_refused() {
    let mut chunk = vec![0u8; BLOSC_MIN_HEADER_LENGTH];
    chunk[..4].copy_from_slice(&[2, 1, BLOSC_MEMCPYED | BLOSC_DOSHUFFLE, 2]);
    for (pos, value) in [(4, i32::MAX), (8, 16), (12, BLOSC_MIN_HEADER_LENGTH as i32)] {
        chunk[pos..pos + 4].copy_from_slice(&value.to_le_bytes());
    }
    let mut dest = [0u8; 16];
    let srcsize = chunk.len() as i32;
    assert!(blosc2_getitem_c(&chunk, srcsize, 0, 1 << 30, &mut dest, 16) < 0);
    assert!(blosc2_getitem_c(&chunk, srcsize, 1 << 30, 1 << 30, &mut dest, 16) < 0);
    assert!(getitem(&chunk, 0, 1 << 30).is_err());
}

/// From test_special_zero_nonmultiple.c of C-Blosc2.
#[test]
fn zero_chunks_may_end_in_the_middle_of_an_item() {
    for (nbytes, typesize) in [
        (707_658i32, 8i32),
        (80_001, 8),
        (80_007, 8),
        (101, 4),
        (103, 4),
        (51, 2),
        (707_656, 8),
        (100, 4),
        (50, 2),
    ] {
        let blocksize = (nbytes.min(1024) / typesize * typesize).max(typesize);
        let mut chunk = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH];
        let flags = BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE | (BLOSC_LZ4_FORMAT << 5);
        let version = BLOSC2_VERSION_FORMAT_STABLE;
        chunk[..4].copy_from_slice(&[version, 1, flags, typesize as u8]);
        let cbytes = BLOSC_EXTENDED_HEADER_LENGTH as i32;
        for (pos, value) in [(4, nbytes), (8, blocksize), (12, cbytes)] {
            chunk[pos..pos + 4].copy_from_slice(&value.to_le_bytes());
        }
        chunk[BLOSC2_CHUNK_BLOSC2_FLAGS] = BLOSC2_SPECIAL_ZERO << 4;
        let sizes = chunk_sizes(&chunk).unwrap();
        assert_eq!(
            sizes,
            (nbytes as usize, cbytes as usize, blocksize as usize)
        );

        let mut dest = vec![0xccu8; nbytes as usize + 1];
        let len = decompress_into(&chunk, &mut dest[..nbytes as usize]).unwrap();
        assert_eq!(len, nbytes as usize);
        assert_eq!(dest.pop(), Some(0xcc));
        assert!(dest.iter().all(|&byte| byte == 0));
        assert!(decompress(&chunk).unwrap() == dest);

        // The chunk that we write for such data.
        let cparams = CParams {
            typesize,
            ..Default::default()
        };
        let chunk = compress(&dest, &cparams).unwrap();
        assert_eq!(chunk.len(), BLOSC_EXTENDED_HEADER_LENGTH);
        assert!(decompress(&chunk).unwrap() == dest);
    }
}

/// From test_vl_block_overflow.c of C-Blosc2: the sizes of the blocks add up to 2^32
/// plus the size of the chunk.
#[test]
fn vl_blocks_larger_than_the_chunk_are_refused() {
    const BLOCK: usize = 1024 * 1024;
    const NBLOCKS: usize = 4097;
    let cparams = CParams {
        typesize: 1,
        clevel: 9,
        ..Default::default()
    };
    let block = vec![0u8; BLOCK];
    let template = compress_vl_blocks(&[&block], &cparams).unwrap();
    let header = BLOSC_EXTENDED_HEADER_LENGTH;
    let start = i32::from_le_bytes(template[header..header + 4].try_into().unwrap()) as usize;
    let span = &template[start..];
    let data_start = header + 4 * NBLOCKS;
    let cbytes = data_start + NBLOCKS * span.len();

    let mut chunk = template[..header].to_vec();
    for (pos, value) in [(4, BLOCK), (8, NBLOCKS), (12, cbytes)] {
        chunk[pos..pos + 4].copy_from_slice(&(value as i32).to_le_bytes());
    }
    for idx in 0..NBLOCKS {
        chunk.extend_from_slice(&((data_start + idx * span.len()) as i32).to_le_bytes());
    }
    for _ in 0..NBLOCKS {
        chunk.extend_from_slice(span);
    }
    assert!(decompress(&template).unwrap() == block);
    assert!(decompress(&chunk).is_err());
    assert!(decompress_vl_blocks(&chunk).is_err());
    assert!(decompress_into(&chunk, &mut vec![0; BLOCK]).is_err());
}

/// From test_urfilter_delta.c of C-Blosc2.
#[test]
fn delta_after_a_filter_of_the_user_round_trips() {
    const ID: u8 = 250;
    fn forward(_: u8, _: usize, _: usize, src: &[u8], dest: &mut [u8]) {
        dest.iter_mut()
            .zip(src)
            .for_each(|(d, s)| *d = s.wrapping_add(17));
    }
    fn backward(_: u8, _: usize, _: usize, src: &[u8], dest: &mut [u8]) {
        dest.iter_mut()
            .zip(src)
            .for_each(|(d, s)| *d = s.wrapping_sub(17));
    }
    register_filter(ID, forward, backward).unwrap();
    let data: Vec<u8> = (0..3 * 1024).map(|i| (i * 31 + 17) as u8).collect();
    for filter in [ID, BLOSC_SHUFFLE, BLOSC_BITSHUFFLE] {
        for blocksize in [data.len() as i32, 512] {
            let cparams = CParams {
                compcode: BLOSC_ZSTD,
                typesize: 4,
                blocksize,
                filters: filters(&[(0, filter), (1, BLOSC_DELTA)]),
                ..Default::default()
            };
            let mut schunk = Schunk::new(cparams, DParams::default());
            schunk.append_buffer(&data).unwrap();
            let schunk =
                Schunk::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
            assert!(schunk.decompress_chunk(0).unwrap() == data);
        }
    }
}

/// The chunk of test_blosc1_bitshuffle_leftover.c of C-Blosc2, made by C-Blosc 1: 129 bytes of
/// one-byte elements, so that one is left after the groups of eight.
#[test]
fn blosc1_bitshuffle_keeps_leftover_bytes() {
    #[rustfmt::skip]
    let chunk = [
        0x02, 0x01, 0x34, 0x02, 0x81, 0x00, 0x00, 0x00, 0x80, 0x00, 0x00, 0x00, 0x6c, 0x00, 0x00, 0x00,
        0x18, 0x00, 0x00, 0x00, 0x67, 0x00, 0x00, 0x00, 0x4b, 0x00, 0x00, 0x00, 0x13, 0x00, 0x01, 0x00,
        0x13, 0xaa, 0x01, 0x00, 0x13, 0xcc, 0x01, 0x00, 0x13, 0xf0, 0x01, 0x00, 0x23, 0x00, 0xff, 0x02,
        0x00, 0x23, 0x00, 0xff, 0x04, 0x00, 0x40, 0x00, 0x00, 0xff, 0xff, 0x0c, 0x00, 0x02, 0x02, 0x00,
        0x00, 0x0c, 0x00, 0x00, 0x02, 0x00, 0x03, 0x3f, 0x00, 0x13, 0xaa, 0x3f, 0x00, 0x13, 0xcc, 0x3f,
        0x00, 0x13, 0xf0, 0x3e, 0x00, 0x03, 0x3c, 0x00, 0x02, 0x38, 0x00, 0x00, 0x30, 0x00, 0x80, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x80,
    ];
    let expected: Vec<u8> = (0..129).collect();
    assert_eq!(decompress(&chunk).unwrap(), expected);
}

/// From test_bytedelta.c of C-Blosc2: bytes after the last whole element are kept.
#[cfg(feature = "plugin-bytedelta")]
#[test]
fn bytedelta_keeps_partial_elements() {
    let data: Vec<u8> = (0..4096u32).map(|i| (i * 7 + 3) as u8).collect();
    for typesize in 2..=9usize {
        for len in (32..data.len())
            .filter(|len| len % typesize != 0)
            .step_by(5)
        {
            for slots in [
                vec![(4, BLOSC_SHUFFLE), (5, BLOSC_FILTER_BYTEDELTA)],
                vec![(5, BLOSC_FILTER_BYTEDELTA)],
            ] {
                let mut cparams = CParams {
                    typesize: typesize as i32,
                    filters: filters(&slots),
                    ..CParams::default()
                };
                cparams.filters_meta[5] = typesize as u8;
                let chunk = compress(&data[..len], &cparams).unwrap();
                let decoded = decompress(&chunk).unwrap();
                assert!(decoded == data[..len], "{typesize} {len} {slots:?}");
            }
        }
    }
}
