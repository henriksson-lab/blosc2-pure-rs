//! Reading chunks and parts of them, after these tests of C-Blosc2: test_dict_memcpyed.c,
//! test_split_blocksize.c, test_getitem_bytes.c, test_getitem_ranges.c,
//! test_special_value_cbytes_srcsize.c, test_dict_lz4_content.c, test_vlblocks.c and test_prefilter_full_write.c.

use blosc2_pure_rs::compress::{
    blosc1_decompress, blosc2_chunk_repeatval_with_cparams, blosc2_ctx_get_cparams,
    blosc2_getitem_bytes_ctx, blosc2_getitem_ctx_c, blosc2_set_prefilter_full_write,
    blosc2_vlblock_get_nbytes_ctx, blosc2_vldecompress_block_into_ctx, compress,
    decompress_with_dparams, decompress_with_threads, get_items, validate_chunk, vl_block_size,
    vlcompress, vldecompress, CContext, CParams, DContext, DParams, PrefilterParams,
};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::Schunk;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};

fn noise(len: usize) -> Vec<u8> {
    let mut state = 2_463_534_242u32;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect()
}

fn dcontext(nthreads: i16) -> DContext {
    DContext::new(DParams {
        nthreads,
        ..Default::default()
    })
}

fn set_i32(chunk: &mut [u8], pos: usize, value: i32) {
    chunk[pos..pos + 4].copy_from_slice(&value.to_le_bytes());
}

/// Data that does not compress is stored without a dictionary. Older versions of C left the
/// flag for it on, which is ignored.
#[test]
fn stored_chunk_with_a_dictionary_flag() {
    let data = noise(200_000);
    for compcode in [BLOSC_LZ4, BLOSC_LZ4HC, BLOSC_ZSTD] {
        for typesize in [1i32, 4] {
            for nthreads in [1, 4] {
                let context = CContext::new(CParams {
                    compcode,
                    typesize,
                    use_dict: true,
                    nthreads,
                    ..Default::default()
                });
                let mut chunk = vec![0; data.len() + BLOSC2_MAX_OVERHEAD];
                let len = context.compress_into(&data, &mut chunk).unwrap();
                assert_eq!(len, data.len() + BLOSC_EXTENDED_HEADER_LENGTH);
                assert_ne!(chunk[BLOSC2_CHUNK_FLAGS] & BLOSC_MEMCPYED, 0);
                assert_eq!(chunk[BLOSC2_CHUNK_BLOSC2_FLAGS] & BLOSC2_USEDICT, 0);
                for flag in [0, BLOSC2_USEDICT] {
                    chunk[BLOSC2_CHUNK_BLOSC2_FLAGS] |= flag;
                    validate_chunk(&chunk).unwrap();
                    for nthreads in [1, 4] {
                        assert!(decompress_with_threads(&chunk, nthreads).unwrap() == data);
                        let items = dcontext(nthreads).get_items(&chunk, 1000, 5000).unwrap();
                        let typesize = typesize as usize;
                        assert!(items == data[1000 * typesize..6000 * typesize]);
                    }
                }
            }
        }
    }
}

/// Blocks split into streams that leave their last bytes out were read with old data there.
#[test]
fn split_streams_have_to_cover_the_block() {
    const TYPESIZE: usize = 4;
    const NELEM: usize = 128;
    for extra in [0, 3] {
        let blocksize = TYPESIZE * NELEM + extra;
        let mut chunk = vec![0u8; BLOSC_MIN_HEADER_LENGTH + 8];
        chunk[0] = BLOSC1_VERSION_FORMAT;
        chunk[1] = BLOSC_BLOSCLZ_VERSION_FORMAT;
        chunk[2] = BLOSC_DOSHUFFLE;
        chunk[3] = TYPESIZE as u8;
        set_i32(&mut chunk, 4, 2 * blocksize as i32);
        set_i32(&mut chunk, 8, blocksize as i32);
        for block in 0..2 {
            let start = chunk.len() as i32;
            set_i32(&mut chunk, BLOSC_MIN_HEADER_LENGTH + 4 * block, start);
            for _ in 0..TYPESIZE {
                chunk.extend_from_slice(&(NELEM as i32).to_le_bytes());
                chunk.extend_from_slice(&[0x11; NELEM]);
            }
        }
        let cbytes = chunk.len() as i32;
        set_i32(&mut chunk, 12, cbytes);
        let mut dest = vec![0; 2 * blocksize];
        let complete = extra == 0;
        assert_eq!(blosc1_decompress(&chunk, &mut dest).is_ok(), complete);
        assert_eq!(decompress_with_threads(&chunk, 4).is_ok(), complete);
        assert_eq!(get_items(&chunk, 0, 2 * NELEM).is_ok(), complete);
        let rc = blosc2_getitem_ctx_c(&dcontext(1), &chunk, cbytes, 0, 9, &mut dest, 36);
        assert_eq!(rc, if complete { 36 } else { BLOSC2_ERROR_DATA });
    }
}

#[test]
fn byte_ranges_do_not_depend_on_the_typesize_limit() {
    const NITEMS: usize = 200;
    let context = dcontext(1);
    for typesize in [4usize, 252, 256, 1024] {
        for clevel in [0, 5] {
            let src: Vec<u8> = (0..NITEMS * typesize).map(|i| (i % 251) as u8).collect();
            let cparams = CParams {
                typesize: typesize as i32,
                clevel,
                ..Default::default()
            };
            let chunk = compress(&src, &cparams).unwrap();
            let stored = if typesize > 255 { 1 } else { typesize };
            let get = |start: i32, nbytes: i32, dest: &mut [u8]| {
                let destsize = dest.len() as i32;
                let len = chunk.len() as i32;
                blosc2_getitem_bytes_ctx(&context, &chunk, len, start, nbytes, dest, destsize)
            };
            for (start, stop) in [(0, 1), (17, 18), (5, 10), (199, NITEMS), (0, NITEMS)] {
                let range = start * typesize..stop * typesize;
                let mut dest = vec![0xAA; range.len()];
                let rc = get(range.start as i32, range.len() as i32, &mut dest);
                assert_eq!(rc, range.len() as i32);
                assert!(dest == src[range.clone()]);
                let bytes = context
                    .get_item_bytes(&chunk, range.start, range.len())
                    .unwrap();
                assert!(bytes == dest);
                let items = get_items(&chunk, range.start / stored, range.len() / stored);
                assert!(items.unwrap() == dest);
            }
            let (one, all) = (typesize as i32, src.len() as i32);
            let mut dest = [0; 8];
            assert_eq!(get(-1, one, &mut dest), BLOSC2_ERROR_INVALID_PARAM);
            assert_eq!(get(0, -1, &mut dest), BLOSC2_ERROR_INVALID_PARAM);
            assert!(get(0, all, &mut dest) < 0);
            assert!(get(all, one, &mut vec![0; typesize]) < 0);
            assert_eq!(get(0, 0, &mut dest), 0);
            let mut dest = vec![0; typesize];
            if stored > 1 {
                assert_eq!(get(1, one, &mut dest), BLOSC2_ERROR_INVALID_PARAM);
                assert_eq!(get(0, one - 1, &mut dest), BLOSC2_ERROR_INVALID_PARAM);
            } else {
                assert_eq!(get(1, 3, &mut dest), 3);
                assert_eq!(dest[..3], src[1..4]);
            }
        }
        // A repeated value keeps its full width.
        let value: Vec<u8> = (0..typesize).map(|i| (i * 7 + 1) as u8).collect();
        let cparams = CParams {
            typesize: typesize as i32,
            ..Default::default()
        };
        let nbytes = NITEMS * typesize;
        let chunk = blosc2_chunk_repeatval_with_cparams(nbytes, &value, &cparams).unwrap();
        for start in [0, 3, 199] {
            let item = context
                .get_item_bytes(&chunk, start * typesize, typesize)
                .unwrap();
            assert_eq!(item, value);
        }
    }
}

/// Also as many items as a block has, but not from the start of a block.
#[test]
fn any_range_of_items() {
    const NITEMS: usize = 250;
    let data: Vec<u8> = (0..NITEMS as i32)
        .flat_map(|i| (i * 3 + 1).to_le_bytes())
        .collect();
    for compcode in [BLOSC_BLOSCLZ, BLOSC_LZ4, BLOSC_ZSTD] {
        for clevel in [0, 5] {
            let cparams = CParams {
                compcode,
                clevel,
                typesize: 4,
                blocksize: 64,
                ..Default::default()
            };
            let chunk = compress(&data, &cparams).unwrap();
            for start in 0..NITEMS {
                for count in [1, 15, 16, 17, 32, 33] {
                    let items = get_items(&chunk, start, count);
                    if start + count > NITEMS {
                        assert!(items.is_err());
                    } else {
                        assert_eq!(items.unwrap(), data[start * 4..(start + count) * 4]);
                    }
                }
            }
        }
    }
}

/// The flag for lazy chunks does not make up for bytes that are missing.
#[test]
fn repeated_value_longer_than_the_chunk() {
    let cparams = CParams {
        typesize: 4,
        ..Default::default()
    };
    let value = 0x1122_3344i32.to_le_bytes();
    let chunk = blosc2_chunk_repeatval_with_cparams(800, &value, &cparams).unwrap();
    for flags in [0, BLOSC2_LAZY_CHUNK] {
        let mut flagged = chunk.clone();
        flagged[BLOSC2_CHUNK_BLOSC2_FLAGS] |= flags;
        assert_eq!(
            decompress_with_threads(&flagged, 1).unwrap(),
            value.repeat(200)
        );
        let mut damaged = flagged;
        set_i32(&mut damaged, BLOSC2_CHUNK_CBYTES, 232);
        assert!(decompress_with_threads(&damaged, 1).is_err());
        assert!(get_items(&damaged, 0, 200).is_err());
    }
}

#[test]
fn single_vl_blocks_into_a_buffer() {
    let blocks: Vec<Vec<u8>> = [5usize, 3000, 64]
        .iter()
        .map(|&len| (0..len).map(|i| (i / 9) as u8).collect())
        .collect();
    let refs: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
    let context = dcontext(1);
    for use_dict in [false, true] {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            use_dict,
            ..Default::default()
        };
        let chunk = vlcompress(&refs, &cparams).unwrap();
        let len = chunk.len() as i32;
        for (idx, block) in blocks.iter().enumerate() {
            let (nblock, size) = (idx as i32, block.len());
            assert_eq!(vl_block_size(&chunk, idx).unwrap(), size);
            let query = blosc2_vlblock_get_nbytes_ctx(&context, &chunk, len, nblock);
            assert_eq!(query, (0, size as i32));
            let mut dest = vec![0xA5; size + 8];
            let mut get = |room: usize| {
                blosc2_vldecompress_block_into_ctx(
                    &context,
                    &chunk,
                    len,
                    nblock,
                    &mut dest,
                    room as i32,
                )
            };
            assert_eq!(get(0), BLOSC2_ERROR_WRITE_BUFFER);
            assert_eq!(get(size - 1), BLOSC2_ERROR_WRITE_BUFFER);
            assert_eq!(get(size), size as i32);
            assert_eq!(get(size + 8), size as i32);
            assert_eq!(dest[..size], block[..]);
            assert_eq!(dest[size..], [0xA5; 8]);
        }
        for nblock in [-1, 3] {
            let query = blosc2_vlblock_get_nbytes_ctx(&context, &chunk, len, nblock);
            assert_eq!(query.0, BLOSC2_ERROR_INVALID_PARAM);
        }
        let query = blosc2_vlblock_get_nbytes_ctx(&context, &chunk, len - 1, 0);
        assert!(query.0 < 0);
        let start = i32::from_le_bytes(chunk[32..36].try_into().unwrap()) as usize;
        let mut damaged = chunk.clone();
        set_i32(&mut damaged, start, i32::MAX);
        assert!(vl_block_size(&damaged, 0).is_err());
        assert!(context
            .decompress_vl_block_into(&damaged, 0, &mut [0; 128])
            .is_err());
        // Damage anywhere gives an error or data, but no panic.
        for pos in 0..chunk.len() {
            for value in [0, 1, 0x7F, 0x80, 0xFF] {
                let mut damaged = chunk.clone();
                damaged[pos] = value;
                for idx in 0..3 {
                    let _ = context.decompress_vl_block_into(&damaged, idx, &mut [0; 3000]);
                }
            }
        }
    }
    let plain = compress(&[1; 1000], &CParams::default()).unwrap();
    let query = blosc2_vlblock_get_nbytes_ctx(&context, &plain, plain.len() as i32, 0);
    assert_eq!(query.0, BLOSC2_ERROR_INVALID_PARAM);
}

static PHASE: AtomicU8 = AtomicU8::new(0);
static DIRTY_BLOCKS: AtomicUsize = AtomicUsize::new(0);

fn full_write_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
    match PHASE.load(Ordering::SeqCst) {
        0 => params.output.fill(0xA5),
        1 => params.output[0] = 0x7F,
        2 => {
            let dirty = params.output.iter().all(|byte| matches!(byte, 0xA5 | 0x3C));
            DIRTY_BLOCKS.fetch_add(usize::from(dirty), Ordering::SeqCst);
            params.output.fill(0x3C);
        }
        _ => return -1,
    }
    0
}

#[test]
fn prefilter_that_writes_its_whole_output() {
    let mut plain = CContext::new(CParams::default());
    let refused = blosc2_set_prefilter_full_write(&mut plain, true);
    assert_eq!(refused, BLOSC2_ERROR_INVALID_PARAM);
    assert_eq!(blosc2_set_prefilter_full_write(&mut plain, false), 0);

    let src = [0; 4096];
    let decode = |chunk: Vec<u8>| decompress_with_dparams(&chunk, &DParams::default()).unwrap();
    let partial: Vec<u8> = (0..4096)
        .map(|i| if i % 1024 == 0 { 0x7F } else { 0 })
        .collect();
    for clevel in [0, 5] {
        for nthreads in [1, 2] {
            let mut context = CContext::new(CParams {
                typesize: 1,
                blocksize: 1024,
                clevel,
                nthreads,
                filters: [0; BLOSC2_MAX_FILTERS],
                prefilter: Some(full_write_prefilter),
                ..Default::default()
            });
            let run = |context: &CContext, phase| {
                PHASE.store(phase, Ordering::SeqCst);
                context.compress(&src)
            };
            run(&context, 0).unwrap();
            assert_eq!(blosc2_set_prefilter_full_write(&mut context, true), 0);
            DIRTY_BLOCKS.store(0, Ordering::SeqCst);
            assert_eq!(decode(run(&context, 2).unwrap()), [0x3C; 4096]);
            if nthreads == 1 && clevel > 0 {
                assert!(DIRTY_BLOCKS.load(Ordering::SeqCst) > 0);
            }

            let copy = CContext::new(blosc2_ctx_get_cparams(&context).1);
            run(&copy, 0).unwrap();
            assert_eq!(decode(run(&copy, 1).unwrap()), partial);

            assert!(run(&context, 3).is_err());
            assert_eq!(blosc2_set_prefilter_full_write(&mut context, false), 0);
            assert_eq!(decode(run(&context, 1).unwrap()), partial);
        }
    }
}

/// From test_getitem_special_value_typesize.c: the size of the value comes from the size of
/// the chunk, not from the typesize in the header.
#[test]
fn special_value_with_another_typesize() {
    let cparams = CParams {
        typesize: 4,
        ..Default::default()
    };
    let value = [1, 2, 3, 4];
    let mut chunk = blosc2_chunk_repeatval_with_cparams(4080, &value, &cparams).unwrap();
    for typesize in [1, 8, 255] {
        chunk[BLOSC2_CHUNK_TYPESIZE] = typesize;
        let size = usize::from(typesize);
        // An item that starts inside the value starts with the rest of it.
        for start in 0..4 {
            if let Ok(items) = get_items(&chunk, start, 2) {
                let all = value.repeat(1020);
                assert!(items == all[start * size..(start + 2) * size] || items == value.repeat(2));
            }
        }
        assert_eq!(
            decompress_with_threads(&chunk, 1).unwrap(),
            value.repeat(1020)
        );
    }
}

/// From test_dict_lz4_content.c. The dictionary was damaged by an overlapping copy in C.
#[test]
fn lz4_dictionary_is_the_start_of_the_data() {
    const BLOCK: usize = 8 * 1024;
    let data: Vec<u8> = (0..8 * BLOCK).map(|i| (i % 251) as u8).collect();
    for compcode in [BLOSC_LZ4, BLOSC_LZ4HC] {
        for vl in [false, true] {
            let cparams = CParams {
                compcode,
                typesize: 1,
                use_dict: true,
                blocksize: BLOCK as i32,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            };
            let blocks: Vec<&[u8]> = data.chunks(BLOCK).collect();
            let chunk = if vl {
                vlcompress(&blocks, &cparams).unwrap()
            } else {
                compress(&data, &cparams).unwrap()
            };
            assert_ne!(chunk[BLOSC2_CHUNK_BLOSC2_FLAGS] & BLOSC2_USEDICT, 0);
            assert_eq!(chunk[BLOSC2_CHUNK_FLAGS] & BLOSC_MEMCPYED, 0);
            let size = data.len() / 20;
            assert_eq!(chunk[64..68], (size as i32).to_le_bytes());
            assert!(chunk[68..68 + size] == data[..size]);
        }
    }
}

/// From test_dict_lz4_content.c: a chunk does not depend on what the context compressed
/// before, also with data that does not compress in between.
#[test]
fn reused_contexts_give_the_same_chunks() {
    let first: Vec<u8> = (0..64 * 1024).map(|i| (i / 5 % 119) as u8).collect();
    let second = noise(first.len());
    let mut dest = vec![0; first.len() + BLOSC2_MAX_OVERHEAD];
    for compcode in [BLOSC_BLOSCLZ, BLOSC_LZ4, BLOSC_LZ4HC, BLOSC_ZSTD] {
        for nthreads in [1, 4] {
            for splitmode in [BLOSC_NEVER_SPLIT, BLOSC_ALWAYS_SPLIT] {
                let context = CContext::new(CParams {
                    compcode,
                    typesize: 4,
                    blocksize: 4096,
                    nthreads,
                    splitmode,
                    ..Default::default()
                });
                let expected = context.compress(&first).unwrap();
                assert!(context.compress_into(&second, &mut dest).is_ok());
                assert!(context.compress_into(&second, &mut [0; 40]).is_err());
                assert!(context.compress(&first).unwrap() == expected);
                assert!(decompress_with_threads(&expected, 1).unwrap() == first);
            }
        }
    }
}

/// From test_schunk_large_typesize.c: such chunks have a typesize of 1 in the header.
#[test]
fn schunk_items_larger_than_a_header_typesize() {
    const NITEMS: usize = 500;
    for typesize in [255usize, 256, 1000] {
        for clevel in [0, 5] {
            let cparams = CParams {
                typesize: typesize as i32,
                clevel,
                ..Default::default()
            };
            let mut schunk = Schunk::new(cparams, DParams::default());
            let mut data: Vec<u8> = (0..2 * NITEMS * typesize)
                .map(|i| (i % 251) as u8)
                .collect();
            for part in data.chunks(NITEMS * typesize) {
                schunk.append_buffer(part).unwrap();
            }
            for (start, stop) in [(0, 1), (17, 18), (498, 503), (0, 2 * NITEMS)] {
                let items = schunk.get_slice_items(start, stop).unwrap();
                assert!(items == data[start * typesize..stop * typesize]);
            }
            let coords = [999, 3, 500, 3];
            let expected: Vec<u8> = coords
                .iter()
                .flat_map(|&i| data[i as usize * typesize..][..typesize].to_vec())
                .collect();
            assert!(schunk.get_sparse_items(&coords).unwrap() == expected);
            let new = vec![7; 5 * typesize];
            schunk.set_slice_items(498, 503, &new).unwrap();
            data[498 * typesize..503 * typesize].copy_from_slice(&new);
            assert!(schunk.get_slice_items(0, 2 * NITEMS).unwrap() == data);
        }
    }
}

/// From test_dict_lz4_content.c of C-Blosc2. Chunks with a wrong dictionary would still be
/// unpacked right, because both sides use the same one.
#[test]
fn lz4_dictionaries_hold_the_start_of_the_data() {
    const NBLOCKS: usize = 8;
    const BLOCKSIZE: usize = 4096;
    let input: Vec<u8> = (0..NBLOCKS * BLOCKSIZE).map(|i| (i % 251) as u8).collect();
    for compcode in [BLOSC_LZ4, BLOSC_LZ4HC] {
        let cparams = CParams {
            compcode,
            typesize: 1,
            clevel: 5,
            use_dict: true,
            blocksize: BLOCKSIZE as i32,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let mut blocks = Vec::new();
        let mut rest = &input[..];
        for i in 0..NBLOCKS {
            let (block, after) = rest.split_at(BLOCKSIZE - 16 * i);
            blocks.push(block);
            rest = after;
        }
        let vl = vlcompress(&blocks, &cparams).unwrap();
        let regular = compress(&input, &cparams).unwrap();
        assert!(decompress_with_threads(&regular, 1).unwrap() == input);
        assert!(vldecompress(&vl).unwrap() == blocks);
        let total = input.len() - rest.len();
        for (chunk, total) in [(regular, input.len()), (vl, total)] {
            assert_ne!(chunk[BLOSC2_CHUNK_BLOSC2_FLAGS] & BLOSC2_USEDICT, 0);
            let size_at = BLOSC_EXTENDED_HEADER_LENGTH + 4 * NBLOCKS;
            let (size, dict) = chunk[size_at..].split_at(4);
            let size = u32::from_le_bytes(size.try_into().unwrap()) as usize;
            assert_eq!(size, total / 20);
            assert!(dict[..size] == input[..size]);
        }
    }
}
