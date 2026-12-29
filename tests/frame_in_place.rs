//! Contiguous frames that are changed through a super-chunk: in place, while others in
//! this process still read older versions, and after somebody else wrote the file.
#[cfg(feature = "_ffi")]
mod common;

use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::schunk::{LazySchunk, Schunk};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

const CHUNK: usize = 2000;

/// Bytes of which about half can be compressed away.
fn data(seed: u64, len: usize) -> Vec<u8> {
    let mut random = Random(seed);
    (0..len)
        .map(|idx| match idx % 1000 < 500 {
            true => 0,
            false => random.next() as u8,
        })
        .collect()
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mixed = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed ^ (mixed >> 27)
    }

    fn below(&mut self, end: usize) -> usize {
        (self.next() % end.max(1) as u64) as usize
    }
}

fn schunk_of(chunks: &[Vec<u8>]) -> Schunk {
    let cparams = CParams {
        typesize: 1,
        ..Default::default()
    };
    let mut schunk = Schunk::new(cparams, DParams::default());
    schunk.add_metalayer("fixed", b"0000").unwrap();
    for chunk in chunks {
        schunk.append_buffer(chunk).unwrap();
    }
    schunk
}

fn open(path: &Path) -> Schunk {
    Schunk::open(path.to_str().unwrap()).unwrap()
}

/// Write over the file without making a new one, as another process may do.
fn overwrite(path: &Path, content: &[u8]) {
    let mut file = std::fs::File::options().write(true).open(path).unwrap();
    file.write_all(content).unwrap();
    file.set_len(content.len() as u64).unwrap();
}

#[cfg(feature = "_ffi")]
fn check_with_c(path: &Path, chunks: &[Vec<u8>]) {
    use common::ffi;
    let path = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
    unsafe {
        let schunk = ffi::blosc2_schunk_open(path.as_ptr());
        assert!(!schunk.is_null());
        assert_eq!((*schunk).nchunks, chunks.len() as i64);
        for (idx, chunk) in chunks.iter().enumerate() {
            let mut found = vec![0u8; chunk.len()];
            let len = ffi::blosc2_schunk_decompress_chunk(
                schunk,
                idx as i64,
                found.as_mut_ptr().cast(),
                chunk.len() as i32,
            );
            assert!(len == chunk.len() as i32 && found == *chunk, "chunk {idx}");
        }
        ffi::blosc2_schunk_free(schunk);
    }
}

fn check(schunk: &Schunk, path: &Path, chunks: &[Vec<u8>]) {
    let reopened = open(path);
    assert!(reopened.decompress_all().unwrap() == chunks.concat());
    assert!(schunk.decompress_all().unwrap() == chunks.concat());
    assert_eq!(reopened.cbytes, schunk.cbytes);
    assert_eq!(reopened.chunksize, schunk.chunksize);
    assert_eq!(reopened.frame_len(), schunk.frame_len());
    assert_eq!(reopened.metalayers, schunk.metalayers);
    assert_eq!(reopened.vlmetalayers, schunk.vlmetalayers);
}

/// A model test: all kinds of changes, with lazy handles that must keep their chunks.
#[test]
#[cfg_attr(not(unix), ignore = "old handles give an error after a change there")]
fn old_handles_keep_their_chunks_while_the_file_changes() {
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    for seed in 0..4 {
        let path = dir.path().join(format!("frame{seed}"));
        let mut random = Random(seed);
        let mut chunks: Vec<_> = (0..12).map(|n| data(n, CHUNK)).collect();
        schunk_of(&chunks).to_file(path.to_str().unwrap()).unwrap();
        let mut schunk = open(&path);
        // This one keeps the inode from being used again.
        let first = std::fs::File::open(&path).unwrap();
        let mut old: Vec<(LazySchunk, Vec<Vec<u8>>)> = Vec::new();
        let mut largest = 0;
        for round in 0..250u64 {
            let len = chunks.len();
            let idx = random.below(len);
            let new = match random.below(6) {
                0 => vec![0; CHUNK],
                _ => data(1000 * seed + round + 100, CHUNK),
            };
            match random.below(8) {
                0 if len > 4 => {
                    schunk.delete_chunk(idx as i64).unwrap();
                    chunks.remove(idx);
                }
                1 if len < 25 => {
                    schunk.insert_buffer(idx as i64, &new).unwrap();
                    chunks.insert(idx, new);
                }
                2 if len < 25 => {
                    schunk.append_buffer(&new).unwrap();
                    chunks.push(new);
                }
                3 => {
                    let order: Vec<i64> = (0..len as i64).rev().collect();
                    schunk.reorder_chunks(&order).unwrap();
                    chunks.reverse();
                }
                4 => {
                    let start = random.below(len * CHUNK);
                    let mut all = chunks.concat();
                    let end = (start + 2 * CHUNK).min(all.len());
                    all[start..end].fill(round as u8);
                    schunk.set_slice(start, &all[start..end]).unwrap();
                    chunks = all.chunks(CHUNK).map(<[u8]>::to_vec).collect();
                }
                5 => {
                    schunk
                        .update_metalayer("fixed", &(round as u32).to_le_bytes())
                        .unwrap();
                    let layer = data(round, 1 + round as usize);
                    match schunk.vlmetalayers.is_empty() {
                        true => schunk.add_vlmetalayer("vl", &layer).unwrap(),
                        false => schunk.update_vlmetalayer("vl", &layer).unwrap(),
                    };
                }
                _ => {
                    schunk.update_buffer(idx as i64, &new).unwrap();
                    chunks[idx] = new;
                }
            }
            check(&schunk, &path, &chunks);
            #[cfg(feature = "_ffi")]
            if round % 10 == 0 {
                check_with_c(&path, &chunks);
            }
            for (lazy, chunks) in &old {
                assert!(lazy.decompress_all().unwrap() == chunks.concat());
                assert!(lazy.lazy_chunk(0).is_ok());
            }
            if random.below(3) == 0 {
                old.push((Schunk::open_lazy_frame(&path).unwrap(), chunks.clone()));
            }
            if old.len() > 5 {
                old.swap_remove(random.below(5));
            }
            largest = largest.max(std::fs::metadata(&path).unwrap().len());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let now = std::fs::metadata(&path).unwrap();
            assert_eq!(first.metadata().unwrap().ino(), now.ino());
        }
        drop(first);
        // 25 chunks at most, and up to 5 old versions that share many of them.
        assert!(largest < 4 * 25 * CHUNK as u64, "{largest}");
    }
}

#[test]
fn changes_by_others_are_noticed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut chunks: Vec<_> = (0..6).map(|n| data(n, CHUNK)).collect();
    let others: Vec<_> = (0..7).map(|n| data(n + 50, CHUNK)).collect();
    schunk_of(&chunks).to_file(path.to_str().unwrap()).unwrap();
    let mut schunk = open(&path);
    for round in 0..3 {
        chunks[1] = data(20 + round, CHUNK);
        schunk.update_buffer(1, &chunks[1]).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert!(lazy.decompress_all().unwrap() == chunks.concat());

        overwrite(&path, &schunk_of(&others).to_contiguous_frame().unwrap());
        assert!(lazy
            .decompress_chunk(1)
            .unwrap_err()
            .to_string()
            .contains("rewritten"));
        assert!(lazy
            .lazy_chunk(1)
            .unwrap_err()
            .to_string()
            .contains("rewritten"));
        // Also once this process knows the new content.
        let mut other = open(&path);
        other.update_buffer(0, &others[0]).unwrap();
        assert!(lazy
            .decompress_chunk(1)
            .unwrap_err()
            .to_string()
            .contains("rewritten"));

        // Changes are made to what the file has now, not to what this handle has read.
        chunks = others.clone();
        chunks[2] = data(30 + round, CHUNK);
        schunk.update_buffer(2, &chunks[2]).unwrap();
        check(&schunk, &path, &chunks);
    }
}

/// Each handle changes what the other one has written.
#[test]
fn two_handles_of_one_file_keep_the_changes_of_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut chunks: Vec<_> = (0..6).map(|n| data(n, CHUNK)).collect();
    schunk_of(&chunks).to_file(path.to_str().unwrap()).unwrap();
    let mut handles = [open(&path), open(&path)];
    for round in 0..24usize {
        let schunk = &mut handles[round / 2 % 2];
        let idx = round % 6;
        let new = data(100 + round as u64, CHUNK);
        match round % 4 {
            0 => {
                schunk.append_buffer(&new).unwrap();
                chunks.push(new);
            }
            1 if round % 8 == 1 => {
                schunk.delete_chunk(idx as i64).unwrap();
                chunks.remove(idx);
            }
            2 => {
                let layer = (round as u32).to_le_bytes();
                schunk.update_metalayer("fixed", &layer).unwrap();
                schunk.try_remove_vlmetalayer("vl").unwrap();
                schunk.add_vlmetalayer("vl", &new[..round]).unwrap();
            }
            _ => {
                schunk.update_buffer(idx as i64, &new).unwrap();
                chunks[idx] = new;
            }
        }
        check(schunk, &path, &chunks);
    }
    // Reading alone does not look for a new version.
    let [first, second] = &mut handles;
    let old = first.decompress_all().unwrap();
    second.update_buffer(0, &data(200, CHUNK)).unwrap();
    assert!(first.decompress_all().unwrap() == old);
    assert!(first.refresh().unwrap());
    assert!(!first.refresh().unwrap());
    assert!(first.decompress_all().unwrap() == second.decompress_all().unwrap());
}

/// A file that is not there any more is not made again out of what one handle knows.
#[test]
fn a_missing_file_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let chunks: Vec<_> = (0..3).map(|n| data(n, CHUNK)).collect();
    schunk_of(&chunks).to_file(path.to_str().unwrap()).unwrap();
    let mut schunk = open(&path);
    std::fs::remove_file(&path).unwrap();
    assert!(schunk.append_buffer(&chunks[0]).is_err());
    assert!(!path.exists());
    assert_eq!(schunk.nchunks(), 3);
}

/// Chunks are read when they are used, so damage of one does not hurt the others.
#[test]
fn a_damaged_chunk_is_an_error_when_it_is_used() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let chunks: Vec<_> = (0..5).map(|n| data(n, CHUNK)).collect();
    schunk_of(&chunks).to_file(path.to_str().unwrap()).unwrap();
    let header = {
        let schunk = open(&path);
        let len = std::fs::read(&path).unwrap()[11..15].try_into().unwrap();
        i32::from_be_bytes(len) as u64 + schunk.chunk_offsets().unwrap()[2]
    };
    let mut file = std::fs::File::options().write(true).open(&path).unwrap();
    file.seek(SeekFrom::Start(header)).unwrap();
    file.write_all(&[0xFF; 32]).unwrap();
    drop(file);
    let mut schunk = open(&path);
    assert!(schunk.decompress_chunk(2).is_err());
    assert!(schunk.decompress_all().is_err());
    assert!(schunk.to_contiguous_frame().is_err());
    assert!(schunk.decompress_chunk(3).unwrap() == chunks[3]);
    // Nobody knows which space is free if a header is damaged.
    let content = std::fs::read(&path).unwrap();
    assert!(schunk.update_buffer(3, &chunks[0]).is_err());
    assert!(std::fs::read(&path).unwrap() == content);
    assert!(schunk.decompress_chunk(3).unwrap() == chunks[3]);
}

/// A large file is not written again because of a frame at its start.
#[test]
fn no_room_before_other_data_is_an_error() {
    const BEHIND: u64 = 70 << 20;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut chunks: Vec<_> = (0..4).map(|n| data(n, CHUNK)).collect();
    let frame = schunk_of(&chunks).to_contiguous_frame().unwrap();
    std::fs::write(&path, &frame).unwrap();
    let mut file = std::fs::File::options()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.seek(SeekFrom::End(0)).unwrap();
    file.write_all(b"something else").unwrap();
    // A hole, so this takes no space.
    file.set_len(frame.len() as u64 + BEHIND).unwrap();

    let mut schunk = open(&path);
    for _ in 0..2 {
        let err = schunk.update_buffer(1, &data(9, CHUNK)).unwrap_err();
        assert!(err.to_string().contains("no room"), "{err}");
        check(&schunk, &path, &chunks);
    }
    let mut found = vec![0; frame.len() + 14];
    file.rewind().unwrap();
    file.read_exact(&mut found).unwrap();
    assert!(found[..frame.len()] == frame && &found[frame.len()..] == b"something else");

    // A smaller file is written again, with everything in it.
    file.set_len(frame.len() as u64 + 1000).unwrap();
    drop(file);
    let mut schunk = open(&path);
    chunks[1] = data(9, CHUNK);
    schunk.update_buffer(1, &chunks[1]).unwrap();
    check(&schunk, &path, &chunks);
    let content = std::fs::read(&path).unwrap();
    let behind = schunk.frame_len().unwrap() as usize;
    assert!(content[behind..].starts_with(b"something else"));
    assert_eq!(content.len() - behind, 1000);
}
