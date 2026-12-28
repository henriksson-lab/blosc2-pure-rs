//! After test_offsets_typesize of C-Blosc2. Alone in its file because of the environment.

use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::schunk::*;

const NCHUNKS: usize = 40;

/// The typesize for the index of the chunks is always 8.
#[test]
fn the_environment_does_not_change_the_index() {
    let build = |by_insert: bool| {
        let cparams = CParams {
            typesize: 4,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        for n in 0..NCHUNKS as i32 {
            let data: Vec<u8> = (0..10_000).flat_map(|i| (n * i).to_le_bytes()).collect();
            match by_insert {
                true => schunk.insert_buffer(n.into(), &data).unwrap(),
                false => schunk.append_buffer(&data).unwrap(),
            };
        }
        schunk
    };
    let expected = build(false).to_contiguous_frame().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame").to_str().unwrap().to_owned();
    build(false).to_file(&path).unwrap();
    std::env::set_var("BLOSC_TYPESIZE", "4");
    assert!(build(false).to_contiguous_frame().unwrap() == expected);
    assert!(build(true).to_contiguous_frame().unwrap() == expected);

    // In a file, where the changes are made in place.
    let mut schunk = Schunk::open(&path).unwrap();
    let chunk = schunk.chunk(1).unwrap().to_vec();
    schunk.replace_compressed_chunk(1, &chunk).unwrap();
    schunk
        .reorder_chunks(&(0..NCHUNKS as i64).rev().collect::<Vec<_>>())
        .unwrap();
    schunk
        .reorder_chunks(&(0..NCHUNKS as i64).rev().collect::<Vec<_>>())
        .unwrap();
    assert!(Schunk::open(&path).unwrap().to_contiguous_frame().unwrap() == expected);
    let file = std::fs::read(&path).unwrap();
    let header_len = u32::from_be_bytes(file[11..15].try_into().unwrap()) as usize;
    let cbytes = u64::from_be_bytes(file[39..47].try_into().unwrap()) as usize;
    // Typesize in the header of the index.
    assert_eq!(file[header_len + cbytes + 3], 8);
}
