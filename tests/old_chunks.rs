//! Chunks written by older versions can still be read. See old_chunks/make.c.

use blosc2_pure_rs::compress::{
    decompress_with_threads, get_item_bytes, validate_chunk, vl_block_size, DContext, DParams,
};
use blosc2_pure_rs::header::ChunkHeader;

const NBYTES: usize = 6000;

/// The data of every kind of chunk: values, zeros, one value, NaNs.
fn contents() -> [Vec<u8>; 4] {
    let all = |f: &dyn Fn(u32) -> [u8; 4]| (0..NBYTES as u32 / 4).flat_map(f).collect();
    [
        all(&|i| (i / 50 * 3 + u32::from(i % 97 == 0)).to_le_bytes()),
        all(&|_| [0; 4]),
        all(&|_| 0x0102_0304u32.to_le_bytes()),
        all(&|_| f32::NAN.to_le_bytes()),
    ]
}

fn check(mut file: &[u8]) {
    let contents = contents();
    let mut count = 0;
    while let [kind, a, b, c, d, rest @ ..] = file {
        let (chunk, rest) = rest.split_at(u32::from_le_bytes([*a, *b, *c, *d]) as usize);
        file = rest;
        let data = &contents[usize::from(*kind)];
        validate_chunk(chunk).unwrap_or_else(|err| panic!("chunk {count}: {err}"));
        for nthreads in [1, 4] {
            let decoded = decompress_with_threads(chunk, nthreads);
            assert!(decoded.as_ref() == Ok(data), "chunk {count}");
        }
        let header = ChunkHeader::read(chunk).unwrap();
        if header.vl_blocks() {
            let context = DContext::new(DParams::default());
            let mut pos = 0;
            for nblock in 0..header.nblocks() {
                let len = vl_block_size(chunk, nblock).unwrap();
                let mut block = vec![0; len];
                context
                    .decompress_vl_block_into(chunk, nblock, &mut block)
                    .unwrap();
                assert!(
                    block == data[pos..pos + len],
                    "chunk {count}, block {nblock}"
                );
                pos += len;
            }
            assert_eq!(pos, NBYTES);
        } else {
            let item = usize::from(header.typesize);
            let (start, len) = (item * 9, item * 11);
            let items = get_item_bytes(chunk, start, len).unwrap();
            assert!(items == data[start..start + len], "chunk {count}");
        }
        count += 1;
    }
    assert!(file.is_empty());
    assert_eq!(count, 107);
}

#[test]
fn chunks_of_c_blosc2_22e744e0() {
    check(include_bytes!("old_chunks/c-blosc2-22e744e0.bin"));
}

#[test]
fn chunks_of_c_blosc2_3_1_5() {
    check(include_bytes!("old_chunks/c-blosc2-3.1.5.bin"));
}

#[test]
fn chunks_of_this_crate_at_372328d() {
    check(include_bytes!("old_chunks/rust-372328d.bin"));
}
