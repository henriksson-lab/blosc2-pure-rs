//! Appending to frames on disk, and other writes that must not depend on what
//! else a super-chunk holds.
#[cfg(feature = "_ffi")]
mod common;

use blosc2_pure_rs::b2nd::{B2ndArray, B2ndMeta};
use blosc2_pure_rs::compress::{self, CParams, DParams};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::Schunk;
use blosc2_pure_rs::Error;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const CHUNK: usize = 4096;

fn cparams() -> CParams {
    CParams {
        typesize: 4,
        ..Default::default()
    }
}

fn noise(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 24) as u8
    })
    .take(len)
    .collect()
}

fn chunks_of(schunk: &Schunk) -> Vec<Vec<u8>> {
    (0..schunk.nchunks())
        .map(|idx| schunk.decompress_chunk(idx).unwrap())
        .collect()
}

#[cfg(feature = "_ffi")]
fn check_with_c(path: &Path, offset: u64, chunks: &[Vec<u8>]) {
    use common::ffi;
    let _blosc2 = common::Blosc2::new();
    let path = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
    unsafe {
        let schunk = ffi::blosc2_schunk_open_offset(path.as_ptr(), offset as i64);
        assert!(!schunk.is_null());
        assert_eq!((*schunk).nchunks, chunks.len() as i64);
        for (idx, chunk) in chunks.iter().enumerate() {
            let mut data = vec![0u8; chunk.len() + 1];
            let len = ffi::blosc2_schunk_decompress_chunk(
                schunk,
                idx as i64,
                data.as_mut_ptr().cast(),
                chunk.len() as i32,
            );
            assert_eq!(len, chunk.len() as i32, "chunk {idx}");
            assert_eq!(data[..chunk.len()], chunk[..], "chunk {idx}");
        }
        ffi::blosc2_schunk_free(schunk);
    }
}

/// Compare a handle and its frame with what they should hold.
fn check(schunk: &Schunk, path: &Path, offset: u64, chunks: &[Vec<u8>]) {
    let nbytes: usize = chunks.iter().map(Vec::len).sum();
    let reopened = Schunk::open_frame_at(path, offset).unwrap();
    for schunk in [schunk, &reopened] {
        assert_eq!(chunks_of(schunk), chunks);
        assert_eq!(schunk.nbytes, nbytes as i64);
    }
    assert_eq!(reopened.cbytes, schunk.cbytes);
    assert_eq!(reopened.chunksize, schunk.chunksize);
    assert_eq!(reopened.metalayers, schunk.metalayers);
    assert_eq!(reopened.vlmetalayers, schunk.vlmetalayers);
    assert_eq!(reopened.frame_len(), schunk.frame_len());
    let lazy = Schunk::open_lazy_frame_at(path, offset).unwrap();
    assert_eq!(lazy.decompress_all().unwrap(), chunks.concat());
    #[cfg(feature = "_ffi")]
    check_with_c(path, offset, chunks);
}

/// Write a frame with two chunks and open it.
fn create(path: &Path, sparse: bool) -> (Schunk, Vec<Vec<u8>>) {
    let chunks = vec![noise(1, CHUNK), vec![0; CHUNK]];
    let mut schunk = Schunk::new(cparams(), DParams::default());
    schunk.add_metalayer("fixed", b"0000").unwrap();
    for chunk in &chunks {
        schunk.append_buffer(chunk).unwrap();
    }
    if sparse {
        schunk.write_sparse_frame_dir(path).unwrap();
    } else {
        schunk.write_contiguous_frame_path(path).unwrap();
    }
    (Schunk::open(path.to_str().unwrap()).unwrap(), chunks)
}

/// Identifies the file or directory, which is a new one after a full rewrite.
#[cfg(unix)]
fn inode(path: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).unwrap().ino()
}

/// Keeps the inode of a file from being used again.
#[cfg(unix)]
fn assert_kept(path: &Path, change: impl FnOnce()) {
    let _old = std::fs::File::open(path).unwrap();
    let before = inode(path);
    change();
    assert_eq!(inode(path), before, "the whole frame was written again");
}

#[cfg(unix)]
#[test]
fn appends_only_write_what_is_new() {
    for sparse in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let (mut schunk, mut chunks) = create(&path, sparse);
        // The first one replaces a contiguous frame, to know exactly what is in it.
        chunks.push(noise(2, CHUNK));
        schunk.append_buffer(chunks.last().unwrap()).unwrap();
        check(&schunk, &path, 0, &chunks);
        for step in 0..40u64 {
            assert_kept(&path, || match step % 8 {
                0 => {
                    chunks.push(vec![0; CHUNK]);
                    schunk.append_buffer(chunks.last().unwrap()).unwrap();
                }
                1 => {
                    chunks.extend([noise(step, CHUNK), vec![0; CHUNK], vec![7; CHUNK]]);
                    let new: Vec<_> = chunks[chunks.len() - 3..]
                        .iter()
                        .map(Vec::as_slice)
                        .collect();
                    schunk.append_buffers(&new).unwrap();
                }
                2 => {
                    chunks.push(noise(step, CHUNK));
                    let chunk =
                        compress::compress_chunk(chunks.last().unwrap(), &cparams()).unwrap();
                    schunk.append_chunk(&chunk).unwrap();
                }
                3 => {
                    let _ = schunk.try_remove_vlmetalayer("vl").unwrap();
                    schunk
                        .add_vlmetalayer("vl", &noise(step, 5000 / (step as usize)))
                        .unwrap();
                }
                4 => schunk
                    .update_metalayer("fixed", &(step as u32).to_le_bytes())
                    .unwrap(),
                _ => {
                    chunks.push(vec![step as u8; CHUNK]);
                    schunk.append_buffer(chunks.last().unwrap()).unwrap();
                }
            });
            check(&schunk, &path, 0, &chunks);
        }
        // Chunks of other sizes: some of these change how all chunks are stored.
        for (step, len) in [100, 8, 8, CHUNK, 2 * CHUNK, 40].into_iter().enumerate() {
            chunks.push(if step % 2 == 0 {
                vec![0; len]
            } else {
                noise(9, len)
            });
            schunk.append_buffer(chunks.last().unwrap()).unwrap();
            check(&schunk, &path, 0, &chunks);
        }
        assert_kept(&path, || {
            chunks.push(vec![0; 60]);
            schunk.append_buffer(chunks.last().unwrap()).unwrap();
        });
        check(&schunk, &path, 0, &chunks);
    }
}

#[cfg(unix)]
#[test]
fn appended_arrays_and_vl_blocks_are_written_in_place() {
    for sparse in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("array");
        let meta = B2ndMeta::new(vec![20, 10], vec![10, 10], vec![5, 5], "<i4", 0).unwrap();
        let mut data = noise(3, 800);
        let array =
            B2ndArray::from_dense_buffer(meta, &data, cparams(), DParams::default()).unwrap();
        if sparse {
            array.save_sframe(&path).unwrap();
        } else {
            array.save(&path).unwrap();
        }
        let mut array = B2ndArray::open(path.to_str().unwrap()).unwrap();
        for step in 0..10 {
            let new = noise(step, 400);
            data.extend_from_slice(&new);
            let mut append = || array.append(0, &[10, 10], &new).unwrap();
            if step == 0 {
                append();
            } else {
                assert_kept(&path, append);
            }
            let reopened = B2ndArray::open(path.to_str().unwrap()).unwrap();
            assert_eq!(reopened.shape(), array.shape());
            assert_eq!(reopened.to_dense_buffer().unwrap(), data);
            assert_eq!(array.to_dense_buffer().unwrap(), data);
        }

        let path = dir.path().join("vl");
        let mut schunk = Schunk::new(cparams(), DParams::default());
        schunk.append_vlblocks(&[b"one", b"two two"]).unwrap();
        if sparse {
            schunk.write_sparse_frame_dir(&path).unwrap();
        } else {
            schunk.write_contiguous_frame_path(&path).unwrap();
        }
        let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
        let mut chunks = vec![b"onetwo two".to_vec()];
        for step in 0..6 {
            chunks.push([b"three".as_slice(), &[step; 90]].concat());
            let mut append = || {
                schunk.append_vlblocks(&[b"three", &[step; 90]]).unwrap();
            };
            if step == 0 {
                append();
            } else {
                assert_kept(&path, append);
            }
            check(&schunk, &path, 0, &chunks);
        }
    }
}

#[test]
fn appends_save_direct_edits_of_metalayers() {
    for sparse in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let (mut schunk, mut chunks) = create(&path, sparse);
        for step in 0..6 {
            if step == 4 {
                schunk.vlmetalayers.push(blosc2_pure_rs::schunk::Metalayer {
                    name: "direct".into(),
                    content: b"edit".to_vec(),
                });
            }
            chunks.push(noise(step, CHUNK));
            schunk.append_buffer(chunks.last().unwrap()).unwrap();
            check(&schunk, &path, 0, &chunks);
        }
    }
}

#[test]
fn frames_around_an_appended_one_are_kept() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frames");
    let (mut first, mut first_chunks) = create(&path, false);
    for step in 0..3 {
        first_chunks.push(noise(step, CHUNK));
        first.append_buffer(first_chunks.last().unwrap()).unwrap();
    }
    let mut second = Schunk::new(cparams(), DParams::default());
    second.append_buffer(&noise(50, CHUNK)).unwrap();
    let mut second_chunks = vec![noise(50, CHUNK)];
    let offset = second.append_contiguous_frame_file(&path).unwrap();
    let mut second = Schunk::open_frame_at(&path, offset).unwrap();
    for step in 0..4 {
        second_chunks.push(noise(60 + step, CHUNK));
        second.append_buffer(second_chunks.last().unwrap()).unwrap();
        check(&first, &path, 0, &first_chunks);
        check(&second, &path, offset, &second_chunks);
    }
    let file_len = || std::fs::metadata(&path).unwrap().len();
    let old_len = file_len();
    first_chunks.push(noise(70, CHUNK));
    first.append_buffer(first_chunks.last().unwrap()).unwrap();
    check(&first, &path, 0, &first_chunks);
    // It stays in its place if the first frame had enough free space.
    let offset = offset + file_len() - old_len;
    let second = Schunk::open_frame_at(&path, offset).unwrap();
    check(&second, &path, offset, &second_chunks);
}

#[test]
fn stale_handles_do_not_damage_the_frame() {
    for sparse in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let (one, chunks) = create(&path, sparse);
        let two = Schunk::open(path.to_str().unwrap()).unwrap();
        let mut handles = [(one, chunks.clone()), (two, chunks)];
        for step in 0..60u64 {
            // Several in a row, so that both get to append in place.
            let (schunk, chunks) = &mut handles[usize::from(step % 7 < 3)];
            if step % 5 == 4 {
                // The compressed size stays the same.
                chunks[0] = noise(step, CHUNK);
                schunk.update_buffer(0, &chunks[0]).unwrap();
            } else {
                chunks.push(noise(step, CHUNK));
                schunk.append_buffer(chunks.last().unwrap()).unwrap();
            }
            check(schunk, &path, 0, chunks);
            let chunks = chunks.clone();
            handles
                .iter_mut()
                .for_each(|handle| handle.1 = chunks.clone());
        }
    }
}

#[test]
fn frames_can_be_opened_while_two_handles_append() {
    for sparse in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        drop(create(&path, sparse));
        let path = path.to_str().unwrap();
        let results: Vec<_> = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..2u64)
                .map(|writer| {
                    scope.spawn(move || {
                        let mut schunk = Schunk::open(path).unwrap();
                        for step in 0..60 {
                            let data = noise(100 * writer + step, CHUNK);
                            schunk.append_buffer(&data).unwrap();
                            // Without this they would hardly ever append in place.
                            if step % 10 == 9 {
                                std::thread::sleep(Duration::from_millis(3));
                            }
                        }
                        // On Windows the handle cannot read a version that the other replaced.
                        match schunk.decompress_all() {
                            Err(Error::Changed(_)) if cfg!(windows) => None,
                            _ => Some(chunks_of(&schunk)),
                        }
                    })
                })
                .collect();
            // A sparse frame is briefly missing while its directory is replaced.
            while !sparse && writers.iter().any(|writer| !writer.is_finished()) {
                Schunk::open(path).unwrap().decompress_all().unwrap();
                let lazy = Schunk::open_lazy_frame(path).unwrap();
                assert!(lazy.nchunks() >= 2);
            }
            writers.into_iter().map(|w| w.join().unwrap()).collect()
        });
        let saved = chunks_of(&Schunk::open(path).unwrap());
        assert!(results.contains(&Some(saved.clone())));
        // Nothing that one of them appended is lost, and each kept its order.
        assert_eq!(saved.len(), 122);
        for writer in 0..2 {
            let added: Vec<_> = (0..60)
                .map(|step| noise(100 * writer + step, CHUNK))
                .collect();
            let mut saved = saved.iter();
            assert!(added.iter().all(|chunk| saved.any(|found| found == chunk)));
        }
    }
}

fn files(path: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files: Vec<_> = match std::fs::read_dir(path) {
        Ok(entries) => entries.map(|entry| entry.unwrap().path()).collect(),
        Err(_) => vec![path.to_path_buf()],
    };
    files.sort();
    files
        .into_iter()
        .map(|path| (path.clone(), std::fs::read(path).unwrap()))
        .collect()
}

const LIMITED_DIR: &str = "BLOSC2_TEST_LIMITED_DIR";

/// Runs in a process that cannot write files of more than 128 KiB.
#[test]
fn child_failing_appends_are_undone() {
    let Some(dir) = std::env::var_os(LIMITED_DIR) else {
        return;
    };
    for sparse in [false, true] {
        let path = Path::new(&dir).join(if sparse { "sparse" } else { "contiguous" });
        let (mut schunk, mut chunks) = create(&path, sparse);
        for step in 0..3 {
            chunks.push(noise(step, CHUNK));
            schunk.append_buffer(chunks.last().unwrap()).unwrap();
        }
        let mut failures = 0;
        for step in 0..12 {
            let before = files(&path);
            let chunk = noise(step, if step % 3 == 2 { 200_000 } else { 30_000 });
            // Chunks of any size, so that they can be written in place too.
            if schunk.append_buffer(&chunk).is_ok() {
                chunks.push(chunk);
            } else {
                failures += 1;
                assert_eq!(files(&path), before, "step {step}");
            }
            check(&schunk, &path, 0, &chunks);
        }
        assert!(failures > 3 && failures < 12, "{failures} failures");
        assert!(schunk.add_vlmetalayer("vl", &noise(5, 200_000)).is_err());
        check(&schunk, &path, 0, &chunks);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn failing_appends_are_undone() {
    let dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new("sh")
        .arg("-c")
        // Blocks of 512 bytes. Without the trap the signal ends the process.
        .arg("trap '' XFSZ; ulimit -f 256; exec \"$0\" child_failing_appends_are_undone")
        .arg(std::env::current_exe().unwrap())
        .env(LIMITED_DIR, dir.path())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(dir.path().join("sparse").exists(), "{stdout}");
}

#[test]
fn masked_blocks_are_not_erased_by_writes() {
    let data: Vec<u8> = (0..16 * 1024u32)
        .flat_map(|i| (i / 3).to_le_bytes())
        .collect();
    let mut mask = vec![false; 16];
    mask[3] = true;
    let mut cparams = CParams {
        blocksize: 4096,
        ..cparams()
    };
    cparams.filters[4] = BLOSC_DELTA;
    let mut schunk = Schunk::new(cparams.clone(), DParams::default());
    schunk.append_buffer(&data).unwrap();
    schunk.dparams.block_maskout = Some(mask);
    cparams.clevel = 1;
    let copy = schunk
        .copy_schunk_with_params(cparams, DParams::default())
        .unwrap();
    assert_eq!(copy.decompress_all().unwrap(), data);
    let mut expected = data.clone();
    expected[1..4].copy_from_slice(&[1, 2, 3]);
    schunk.set_slice(1, &[1, 2, 3]).unwrap();
    assert_eq!(schunk.clone().delete_chunk_data(0).unwrap(), expected);
    schunk.dparams.block_maskout = None;
    assert_eq!(schunk.decompress_all().unwrap(), expected);

    let data = &data[..6400];
    let array = || {
        let meta = B2ndMeta::new(vec![1600], vec![800], vec![100], "<i4", 0).unwrap();
        let mut array =
            B2ndArray::from_dense_buffer(meta, data, self::cparams(), DParams::default()).unwrap();
        let mut mask = vec![false; 8];
        mask[3] = true;
        array.schunk.dparams.block_maskout = Some(mask);
        array
    };
    let item = 70_000u32.to_le_bytes();
    let changes: [fn(&mut B2ndArray, &[u8]); 4] = [
        |array, item| array.set_slice(&[0], &[1], item).unwrap(),
        |array, item| array.set_orthogonal_selection(&[vec![0]], item).unwrap(),
        |array, item| {
            array.resize(vec![1550]).unwrap();
            array.resize(vec![1600]).unwrap();
            array.set_slice(&[0], &[1], item).unwrap();
        },
        |array, item| {
            array.set_slice(&[0], &[1], item).unwrap();
            let both = array.concatenate(array, 0).unwrap();
            *array = both.slice(&[0], &[1600]).unwrap();
        },
    ];
    for (idx, change) in changes.iter().enumerate() {
        let mut array = array();
        change(&mut array, &item);
        array.schunk.dparams.block_maskout = None;
        let mut expected = data.to_vec();
        expected[..4].copy_from_slice(&item);
        if idx == 2 {
            expected[4 * 1550..].fill(0);
        }
        assert_eq!(array.to_dense_buffer().unwrap(), expected, "change {idx}");
    }
}

/// These used to copy all chunks for every call. The time is compared with that of
/// such copies, which does not depend on the kind of build.
#[test]
#[cfg_attr(not(unix), ignore = "the times vary too much on the test machines")]
fn small_changes_in_memory_do_not_copy_all_chunks() {
    let chunk = compress::compress_chunk(&noise(1, 1 << 18), &cparams()).unwrap();
    let mut schunk = Schunk::new(cparams(), DParams::default());
    for _ in 0..400 {
        schunk.append_chunk(&chunk).unwrap();
    }
    let fastest = |run: &mut dyn FnMut()| {
        (0..5)
            .map(|_| {
                let start = Instant::now();
                run();
                start.elapsed()
            })
            .min()
            .unwrap()
    };
    let copy = fastest(&mut || drop(std::hint::black_box(schunk.to_contiguous_frame().unwrap())));
    let other = compress::compress_chunk(&[7; 1 << 18], &cparams()).unwrap();
    let changes: [&mut dyn FnMut(&mut Schunk); 2] = [
        // Whole chunks, so that hardly any time goes into compression.
        &mut |schunk| schunk.set_slice(1 << 18, &[7; 1 << 18]).unwrap(),
        &mut |schunk| {
            schunk.insert_chunk(1, &other).unwrap();
            schunk.delete_chunk(1).unwrap();
        },
    ];
    for (idx, change) in changes.into_iter().enumerate() {
        let time = fastest(&mut || (0..10).for_each(|_| change(&mut schunk)));
        assert!(
            time < copy,
            "change {idx}: {time:?} for 10, {copy:?} for a copy of all chunks"
        );
    }
}

#[test]
fn outdated_view_is_not_read_by_several_threads_either() {
    for nthreads in [1, 4] {
        let meta = B2ndMeta::new(vec![1, 40], vec![1, 10], vec![1, 5], "<i4", 0).unwrap();
        let dparams = DParams {
            nthreads,
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &noise(3, 160), cparams(), dparams).unwrap();
        let view = array.squeeze_view().unwrap();
        assert!(view.schunk.decompress_all().is_ok());
        array.schunk.delete_chunk(0).unwrap();
        let err = view.schunk.decompress_all().unwrap_err();
        assert!(err.to_string().contains("outdated"), "{err}");
    }
}

#[cfg(unix)]
#[test]
fn linked_sparse_frame_can_be_replaced_with_a_trailing_slash() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    let link = dir.path().join("link");
    drop(create(&real, true));
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let mut schunk = Schunk::new(cparams(), DParams::default());
    schunk.append_buffer(&noise(4, CHUNK)).unwrap();
    schunk
        .write_sparse_frame_dir(format!("{}/", link.display()))
        .unwrap();
    assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
    let opened = Schunk::open(real.to_str().unwrap()).unwrap();
    assert_eq!(chunks_of(&opened), [noise(4, CHUNK)]);
}

#[test]
fn filled_frame_keeps_its_chunksize() {
    let dir = tempfile::tempdir().unwrap();
    for sparse in [false, true] {
        let path = dir.path().join(format!("frame{sparse}"));
        let empty = Schunk::new(cparams(), DParams::default());
        if sparse {
            empty.write_sparse_frame_dir(&path).unwrap();
        } else {
            empty.write_contiguous_frame_path(&path).unwrap();
        }
        let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
        schunk.fill_special(5, BLOSC2_SPECIAL_ZERO, 400).unwrap();
        assert_eq!(schunk.chunksize, 400);
        check(&schunk, &path, 0, &[vec![0; 20]]);
    }
}

/// A replaced file can have the inode, time, length and metadata of the one that
/// a handle wrote, but other chunks. Not all file systems use inodes again.
#[cfg(unix)]
#[test]
fn rewritten_frame_is_not_taken_for_the_old_one() {
    for sparse in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let file = match sparse {
            true => path.join("chunks.b2frame"),
            false => path.clone(),
        };
        let modified = || std::fs::metadata(&file).unwrap().modified().unwrap();
        for step in 0..20 {
            let (mut one, mut chunks) = create(&path, sparse);
            chunks.push(noise(50, CHUNK));
            one.append_buffer(chunks.last().unwrap()).unwrap();
            let before = (inode(&file), modified());
            let mut two = Schunk::open(path.to_str().unwrap()).unwrap();
            for update in 0..10 {
                let data = noise(1000 + step * 10 + update, CHUNK);
                two.update_buffer(0, &data).unwrap();
                if inode(&file) == before.0 {
                    break;
                }
            }
            // As if all of this took less than a tick of the clock.
            let opened = std::fs::OpenOptions::new().write(true).open(&file);
            opened.unwrap().set_modified(before.1).unwrap();
            // The change of the other one stays.
            chunks[0] = two.decompress_chunk(0).unwrap();
            chunks.push(noise(60, CHUNK));
            one.append_buffer(chunks.last().unwrap()).unwrap();
            let saved = Schunk::open(path.to_str().unwrap()).unwrap();
            assert!(chunks_of(&saved) == chunks, "sparse {sparse}, step {step}");
        }
    }
}

#[test]
fn frames_added_while_others_are_written_are_kept() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frames");
    let mut schunk = Schunk::new(cparams(), DParams::default());
    for seed in 0..8 {
        schunk.append_buffer(&noise(seed, 1 << 17)).unwrap();
    }
    schunk.write_contiguous_frame_path(&path).unwrap();
    let mut added = Schunk::new(cparams(), DParams::default());
    added.append_buffer(&noise(9, CHUNK)).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    schunk.update_buffer(0, &noise(20, 1 << 17)).unwrap();
                }
            });
        }
        for _ in 0..60 {
            added.append_contiguous_frame_file(&path).unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
    });
    let file = std::fs::read(&path).unwrap();
    let frame = added.to_contiguous_frame().unwrap();
    let first = u64::from_be_bytes(file[16..24].try_into().unwrap()) as usize;
    assert!(file[first..] == frame.repeat(60), "a frame was lost");
}

/// Like in C: the file is changed in place.
#[cfg(unix)]
#[test]
fn other_links_show_all_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let (mut schunk, mut chunks) = create(&path, false);
    let link = dir.path().join("link");
    std::fs::hard_link(&path, &link).unwrap();
    for seed in 0..4 {
        chunks.push(noise(seed, CHUNK));
        schunk.append_buffer(chunks.last().unwrap()).unwrap();
        chunks[1] = noise(seed + 10, CHUNK);
        schunk.update_buffer(1, &chunks[1]).unwrap();
        chunks.remove(0);
        schunk.delete_chunk(0).unwrap();
        match seed {
            0 => schunk.add_vlmetalayer("vl", &noise(seed, 500)).unwrap(),
            _ => schunk.update_vlmetalayer("vl", &noise(seed, 500)).unwrap(),
        }
        check(&schunk, &path, 0, &chunks);
        check(&schunk, &link, 0, &chunks);
    }

    // This needs a new file, which only one of the names could have.
    let path = dir.path().join("empty");
    let new = Schunk::new(cparams(), DParams::default());
    new.write_contiguous_frame_path(&path).unwrap();
    let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    let link = dir.path().join("link to empty");
    std::fs::hard_link(&path, &link).unwrap();
    let old = std::fs::read(&path).unwrap();
    assert!(schunk.add_metalayer("new", b"layer").is_err());
    assert!(!schunk.has_metalayer("new"));
    assert!(std::fs::read(&path).unwrap() == old);
    std::fs::remove_file(&link).unwrap();
    schunk.add_metalayer("new", b"layer").unwrap();
    check(&schunk, &path, 0, &[]);
}

/// Also if it would be possible to put a new file in its place.
#[cfg(unix)]
#[test]
fn files_without_permission_to_write_are_not_changed() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    create(&path, false);
    let set_mode = |mode| {
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    set_mode(0o444);
    if std::fs::OpenOptions::new().write(true).open(&path).is_ok() {
        // Permissions do not matter for root.
        return;
    }
    let old = std::fs::read(&path).unwrap();
    let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    let chunks = chunks_of(&schunk);
    const REFUSED: blosc2_pure_rs::Error =
        blosc2_pure_rs::Error::CannotWrite("No permission to change the frame");
    assert_eq!(schunk.append_buffer(&noise(1, CHUNK)), Err(REFUSED));
    assert_eq!(schunk.update_buffer(0, &noise(1, CHUNK)), Err(REFUSED));
    assert_eq!(schunk.add_vlmetalayer("vl", b"1"), Err(REFUSED));
    assert!(std::fs::read(&path).unwrap() == old);
    assert!(chunks_of(&schunk) == chunks);
    set_mode(0o644);
    schunk.append_buffer(&noise(1, CHUNK)).unwrap();
    assert_eq!(schunk.nchunks() as usize, chunks.len() + 1);
}

#[test]
fn frame_length_follows_changes_in_memory() {
    let frame = {
        let mut schunk = Schunk::new(cparams(), DParams::default());
        for seed in 0..3 {
            schunk.append_buffer(&noise(seed, CHUNK)).unwrap();
        }
        schunk.to_contiguous_frame().unwrap()
    };
    let changes: [fn(&mut Schunk); 4] = [
        |schunk| schunk.add_vlmetalayer("vl", &noise(1, 900)).unwrap(),
        |schunk| assert!(schunk.delete_chunk(0).unwrap() > 0),
        |schunk| assert!(schunk.append_buffer(&noise(7, CHUNK)).unwrap() > 0),
        |schunk| assert!(schunk.update_buffer(0, &[0; CHUNK]).unwrap() > 0),
    ];
    for change in changes {
        let mut schunk = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(schunk.frame_len().unwrap(), frame.len() as i64);
        change(&mut schunk);
        schunk.append_buffer(&noise(8, CHUNK)).unwrap();
        // The estimate for super-chunks without a frame.
        let estimate = schunk.cbytes + 8 * schunk.nchunks();
        assert_eq!(schunk.frame_len().unwrap(), estimate);
    }
}

/// Runs of `CHUNK / 4` equal numbers, so that chunks of any version can be told apart.
fn versioned(version: u32, chunks: u32) -> Vec<u8> {
    (0..chunks)
        .flat_map(|idx| (version * chunks + idx).to_le_bytes().repeat(CHUNK / 4))
        .collect()
}

fn sparse_with_versions(path: &Path) -> Schunk {
    let mut schunk = Schunk::new(cparams(), DParams::default());
    for chunk in versioned(1, 20).chunks(CHUNK) {
        schunk.append_buffer(chunk).unwrap();
    }
    schunk.write_sparse_frame_dir(path).unwrap();
    Schunk::open(path.to_str().unwrap()).unwrap()
}

/// Replacing a sparse frame takes two renames, and readers open many files.
#[test]
fn sparse_frames_can_be_opened_while_they_are_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    #[cfg(unix)]
    let paths = {
        let link = dir.path().join("link");
        std::os::unix::fs::symlink("frame", &link).unwrap();
        [path.clone(), link]
    };
    #[cfg(not(unix))]
    let paths = [path.clone(), path.clone()];
    let mut writer = sparse_with_versions(&path);
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        for path in &paths {
            let stop = &stop;
            scope.spawn(move || {
                let mut opened = 0;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) || opened == 0 {
                    let schunk = Schunk::open(path.to_str().unwrap()).unwrap();
                    let data = schunk.decompress_all().unwrap();
                    let version = u32::from_le_bytes(data[..4].try_into().unwrap()) / 20;
                    assert!(data == versioned(version, 20), "a mix of versions");
                    let lazy = Schunk::open_lazy_frame(path).unwrap();
                    match lazy.decompress_all() {
                        Ok(data) => {
                            let version = u32::from_le_bytes(data[..4].try_into().unwrap()) / 20;
                            assert!(data == versioned(version, 20), "a mix of versions");
                        }
                        Err(err) => assert!(err.to_string().contains("rewritten"), "{err}"),
                    }
                    opened += 1;
                }
            });
        }
        let start = Instant::now();
        let mut version = 1;
        while start.elapsed() < Duration::from_millis(700) {
            version += 1;
            writer.set_slice(0, &versioned(version, 20)).unwrap();
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
    });
}

static CHANGED_BY_CODEC: std::sync::Mutex<Option<Schunk>> = std::sync::Mutex::new(None);

/// A codec that changes the frame which is just being opened, once.
#[test]
fn user_codecs_can_use_the_frame_that_is_being_opened() {
    use blosc2_pure_rs::codecs::register_codec;
    const CODEC: u8 = 231;
    register_codec(
        CODEC,
        |_, _, input, output| {
            output[..8].copy_from_slice(&input[..8]);
            8
        },
        |_, input, output| {
            let schunk = CHANGED_BY_CODEC.lock().unwrap().take();
            if let Some(mut schunk) = schunk {
                schunk.set_slice(0, &versioned(2, 20)).unwrap();
            }
            for chunk in output.chunks_mut(8) {
                chunk.copy_from_slice(&input[..chunk.len()]);
            }
            output.len() as i32
        },
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    for lazy in [false, true] {
        let path = dir.path().join(format!("frame{lazy}"));
        let mut schunk = sparse_with_versions(&path);
        let codec = CParams {
            compcode: CODEC,
            filters: [0; 6],
            ..cparams()
        };
        let content = b"contents".repeat(1000);
        schunk
            .add_vlmetalayer_with_cparams("vl", &content, codec)
            .unwrap();
        *CHANGED_BY_CODEC.lock().unwrap() = Some(schunk);
        let (data, found) = if lazy {
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            let found = lazy.vlmetalayers[0].content.clone();
            (lazy.decompress_all().unwrap(), found)
        } else {
            let schunk = Schunk::open(path.to_str().unwrap()).unwrap();
            let found = schunk.vlmetalayer("vl").unwrap().to_vec();
            (schunk.decompress_all().unwrap(), found)
        };
        assert!(CHANGED_BY_CODEC.lock().unwrap().is_none());
        assert!(found == content);
        let version = u32::from_le_bytes(data[..4].try_into().unwrap()) / 20;
        assert!(data == versioned(version, 20) && (!lazy || version == 2));
    }
}

#[cfg(unix)]
#[test]
fn lazy_frames_notice_that_they_were_rewritten() {
    let changes: [fn(&mut Schunk); 4] = [
        |schunk| assert!(schunk.insert_buffer(0, &noise(9, CHUNK)).unwrap() > 0),
        |schunk| schunk.reorder_chunks(&[2, 1, 0]).unwrap(),
        |schunk| assert!(schunk.update_buffer(0, &noise(8, 2 * CHUNK)).unwrap() > 0),
        |schunk| schunk.add_vlmetalayer("vl", b"content").unwrap(),
    ];
    let dir = tempfile::tempdir().unwrap();
    for sparse in [false, true] {
        for (idx, change) in changes.iter().enumerate() {
            let path = dir.path().join(format!("frame{sparse}{idx}"));
            let (mut schunk, mut chunks) = create(&path, sparse);
            chunks.push(noise(3, CHUNK));
            schunk.append_buffer(&chunks[2]).unwrap();
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            let mut file = lazy.open_reusable_frame_file().unwrap();
            let mut bytes = Vec::new();
            for seed in 0..3 {
                schunk.append_buffer(&noise(seed, CHUNK)).unwrap();
                schunk.update_metalayer("fixed", &[seed as u8; 4]).unwrap();
                assert!(lazy.decompress_all().unwrap() == chunks.concat());
                assert!(lazy.lazy_chunk(0).is_ok());
                lazy.compressed_chunk_bytes_into_with_file(0, &mut bytes, file.as_mut())
                    .unwrap();
            }

            let mut schunk = Schunk::new(cparams(), DParams::default());
            schunk.add_metalayer("fixed", b"0000").unwrap();
            for chunk in &chunks {
                schunk.append_buffer(chunk).unwrap();
            }
            let save = |schunk: &Schunk| match sparse {
                true => schunk.write_sparse_frame_dir(&path).unwrap(),
                false => schunk.to_file(path.to_str().unwrap()).unwrap(),
            };
            save(&schunk);
            assert!(lazy
                .decompress_chunk(0)
                .unwrap_err()
                .to_string()
                .contains("rewritten"));

            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            let mut handle = Schunk::open(path.to_str().unwrap()).unwrap();
            change(&mut handle);
            // Changed in place. A lazy handle keeps the old chunks in a contiguous file, but
            // the file of a chunk that was updated is gone.
            if !sparse {
                assert!(lazy.decompress_all().unwrap() == chunks.concat());
                assert!(lazy.clone().lazy_chunk(0).is_ok());
                save(&handle);
            } else {
                match lazy.decompress_chunk(0) {
                    Ok(data) => assert!(idx != 2 && data == chunks[0]),
                    Err(err) => assert!(idx == 2 && err.to_string().contains("rewritten"), "{err}"),
                }
                assert_eq!(lazy.decompress_chunk(2).unwrap(), chunks[2]);
                save(&handle);
            }
            // The inodes of replaced files and directories may be used again.
            for _ in 0..20 {
                for err in [
                    lazy.decompress_chunk(0).unwrap_err(),
                    lazy.clone().decompress_all().unwrap_err(),
                    lazy.lazy_chunk(0).unwrap_err(),
                ] {
                    assert!(err.to_string().contains("rewritten"), "{err}");
                }
                // Special chunks are not read from the file.
                assert_eq!(lazy.decompress_chunk(1).unwrap(), chunks[1]);
                save(&handle);
            }
            if let Some(mut file) = file {
                // A file that is still open keeps the old frame.
                let old = Schunk::open_lazy_frame(&path).unwrap();
                let result =
                    old.compressed_chunk_bytes_into_with_file(0, &mut bytes, Some(&mut file));
                assert!(result.unwrap_err().to_string().contains("rewritten"));
            }
        }
    }
}

#[test]
fn bytes_after_a_chunk_are_not_saved() {
    let dir = tempfile::tempdir().unwrap();
    for sparse in [false, true] {
        // A stored chunk, one that only has an offset, and a repeated value.
        for idx in 0..3 {
            let path = dir.path().join(format!("frame{sparse}{idx}"));
            let (mut schunk, mut chunks) = create(&path, sparse);
            for chunk in [7u32.to_le_bytes().repeat(CHUNK / 4), noise(5, CHUNK)] {
                schunk.append_buffer(&chunk).unwrap();
                chunks.push(chunk);
            }
            let longer = |schunk: &Schunk| {
                let chunk = schunk.chunk(idx).unwrap();
                [&chunk[..], &[9; 13]].concat()
            };
            let chunk = longer(&schunk);
            schunk.update_chunk(idx, &chunk).unwrap();
            for seed in 6..8 {
                chunks.push(noise(seed, CHUNK));
                schunk.append_buffer(chunks.last().unwrap()).unwrap();
                check(&schunk, &path, 0, &chunks);
            }
            let chunk = longer(&schunk);
            schunk.update_compressed_chunk_owned(idx, chunk).unwrap();
            assert!(schunk.delete_chunk(3).unwrap() > 0);
            chunks.remove(3);
            check(&schunk, &path, 0, &chunks);
        }
    }
}

/// Two frames in one index file, changed at the same time.
#[test]
fn sparse_frames_in_one_index_keep_changes_of_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    drop(create(&path, true));
    let index = path.join("chunks.b2frame");
    let one = std::fs::read(&index).unwrap();
    std::fs::write(&index, one.repeat(2)).unwrap();
    let offsets = [0, one.len() as u64];
    for step in 0..60u32 {
        std::thread::scope(|scope| {
            for offset in offsets {
                let path = &path;
                // The length of the frame stays the same.
                let mut schunk = Schunk::open_frame_at(path, offset).unwrap();
                scope.spawn(move || {
                    let content = (step + offset as u32).to_le_bytes();
                    schunk.update_metalayer("fixed", &content).unwrap();
                });
            }
        });
        for offset in offsets {
            let schunk = Schunk::open_frame_at(&path, offset).unwrap();
            let content = (step + offset as u32).to_le_bytes();
            assert_eq!(schunk.metalayer("fixed").unwrap(), content, "step {step}");
        }
    }
}

#[cfg(unix)]
#[test]
fn replaced_frames_keep_their_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    let plain = dir.path().join("plain");
    std::fs::write(&plain, b"").unwrap();
    let plain_dir = dir.path().join("dir");
    std::fs::create_dir(&plain_dir).unwrap();
    for sparse in [false, true] {
        let path = dir.path().join(format!("frame{sparse}"));
        let (mut schunk, _) = create(&path, sparse);
        let expected = if sparse { &plain_dir } else { &plain };
        assert_eq!(mode(&path), mode(expected));
        for wanted in [0o700, 0o755, 0o777] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(wanted)).unwrap();
            schunk.update_buffer(0, &noise(2, CHUNK)).unwrap();
            assert_eq!(mode(&path), wanted);
        }
    }
}

static DURING_OPEN: std::sync::Mutex<Option<Box<dyn FnMut() + Send>>> = std::sync::Mutex::new(None);

/// Appending keeps the chunk files, so whoever is opening the frame can go on. Only
/// chunks that are gone make it start again.
#[test]
fn sparse_frames_can_be_opened_during_endless_appends() {
    use blosc2_pure_rs::codecs::register_codec;
    use std::sync::{atomic::AtomicUsize, atomic::Ordering::SeqCst, Arc};
    const CODEC: u8 = 233;
    register_codec(
        CODEC,
        |_, _, input, output| {
            output[..8].copy_from_slice(&input[..8]);
            8
        },
        |_, input, output| {
            // The change itself can read the metadata again.
            if let Ok(mut during) = DURING_OPEN.try_lock() {
                if let Some(change) = during.as_mut() {
                    change();
                }
            }
            for chunk in output.chunks_mut(8) {
                chunk.copy_from_slice(&input[..chunk.len()]);
            }
            output.len() as i32
        },
    )
    .unwrap();
    let changes: [(bool, fn(&mut Schunk, usize)); 4] = [
        (true, |schunk, step| {
            schunk.append_buffer(&noise(step as u64, CHUNK)).unwrap();
        }),
        (true, |schunk, step| {
            let content = (step as u32).to_le_bytes();
            schunk.update_metalayer("fixed", &content).unwrap();
        }),
        (false, |schunk, step| {
            for seed in [50, 51] {
                let data = noise(seed + 2 * step as u64, CHUNK);
                schunk.update_buffer(0, &data).unwrap();
            }
        }),
        (false, |schunk, _| {
            assert!(schunk.delete_chunk(0).unwrap() > 0);
        }),
    ];
    let dir = tempfile::tempdir().unwrap();
    for (idx, (in_place, change)) in changes.into_iter().enumerate() {
        let path = dir.path().join(format!("frame{idx}"));
        let (mut schunk, _) = create(&path, true);
        let codec = CParams {
            compcode: CODEC,
            filters: [0; 6],
            ..cparams()
        };
        schunk
            .add_vlmetalayer_with_cparams("vl", &b"contents".repeat(1000), codec)
            .unwrap();
        schunk.append_buffer(&noise(3, CHUNK)).unwrap();
        let before = schunk.decompress_all().unwrap();
        let (calls, handle) = (Arc::new(AtomicUsize::new(0)), schunk.copy_schunk().unwrap());
        let after = Arc::new(std::sync::Mutex::new(handle));
        let (counter, copy) = (Arc::clone(&calls), Arc::clone(&after));
        *DURING_OPEN.lock().unwrap() = Some(Box::new(move || {
            let step = counter.fetch_add(1, SeqCst);
            // Stop some time, or a reader that starts again needs very long.
            if step < if in_place { 20 } else { 2 } {
                change(&mut schunk, step);
                *copy.lock().unwrap() = schunk.copy_schunk().unwrap();
            }
        }));
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        *DURING_OPEN.lock().unwrap() = None;
        let after = after.lock().unwrap().decompress_all().unwrap();
        let data = lazy.decompress_all().unwrap();
        if in_place && cfg!(unix) {
            assert!(data == before, "change {idx}");
        } else {
            assert!(data == after, "change {idx}");
        }
        if cfg!(unix) {
            // Once for every start.
            assert_eq!(calls.load(SeqCst), if in_place { 1 } else { 3 });
        }
    }
}

/// Another frame in the index file only changes with a new directory.
#[test]
fn sparse_frame_at_an_offset_can_be_opened_while_another_one_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    drop(create(&path, true));
    let index = path.join("chunks.b2frame");
    let one = std::fs::read(&index).unwrap();
    std::fs::write(&index, one.repeat(2)).unwrap();
    let offset = one.len() as u64;
    let expected = [noise(1, CHUNK), vec![0; CHUNK]].concat();
    let mut first = Schunk::open_frame_at(&path, 0).unwrap();
    std::thread::scope(|scope| {
        let writer = scope.spawn(move || {
            for step in 0..60u32 {
                first
                    .update_metalayer("fixed", &step.to_le_bytes())
                    .unwrap();
            }
        });
        while !writer.is_finished() {
            let eager = Schunk::open_frame_at(&path, offset).unwrap();
            assert!(eager.decompress_all().unwrap() == expected);
            let lazy = Schunk::open_lazy_frame_at(&path, offset).unwrap();
            assert_eq!(lazy.metalayers[0].content, b"0000");
        }
    });
}

#[cfg(unix)]
#[test]
fn files_of_sparse_frames_keep_their_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let set_mode = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let (mut schunk, _) = create(&path, true);
    for wanted in [0o600, 0o640, 0o644] {
        for (file, _) in files(&path) {
            set_mode(&file, wanted);
        }
        schunk.update_buffer(0, &noise(2, CHUNK)).unwrap();
        // The second one is written in place.
        for seed in 3..5 {
            schunk.append_buffer(&noise(seed, CHUNK)).unwrap();
        }
        for (file, _) in files(&path) {
            let mode = std::fs::metadata(&file).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, wanted, "{file:?}");
        }
    }
}

/// C refuses special chunks of zeros that are not a multiple of the typesize.
#[cfg(feature = "_ffi")]
#[test]
fn c_reads_vlmetalayers_of_zeros() {
    use common::ffi;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut schunk = Schunk::new(cparams(), DParams::default());
    let lens = [1usize, 7, 8, 31, 3569, 4000];
    for len in lens {
        schunk
            .add_vlmetalayer(&format!("default{len}"), &vec![0; len])
            .unwrap();
        schunk
            .add_vlmetalayer_with_cparams(&format!("own{len}"), &vec![0; len], cparams())
            .unwrap();
    }
    schunk.to_file(path.to_str().unwrap()).unwrap();
    let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
    assert_eq!(reopened.vlmetalayers, schunk.vlmetalayers);

    let _blosc2 = common::Blosc2::new();
    let path = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
    unsafe {
        let c_schunk = ffi::blosc2_schunk_open(path.as_ptr());
        assert!(!c_schunk.is_null());
        for layer in &schunk.vlmetalayers {
            let name = std::ffi::CString::new(layer.name.as_str()).unwrap();
            let (mut content, mut len) = (std::ptr::null_mut(), 0);
            let rc = ffi::blosc2_vlmeta_get(c_schunk, name.as_ptr(), &mut content, &mut len);
            assert!(rc >= 0, "{}: {rc}", layer.name);
            assert_eq!(
                std::slice::from_raw_parts(content, len as usize),
                layer.content
            );
        }
        ffi::blosc2_schunk_free(c_schunk);
    }
}

/// Like C's `test_resize_frame_growth.c`: an array that grows in many small steps does not
/// get a larger file with each of them. C allows 4096 bytes more than for an array that is
/// written at once. Here it is the room of a few chunks, however long the array is, because
/// chunks in use are never overwritten.
#[test]
fn many_small_resizes_do_not_bloat_the_file() {
    const ITEMS: i64 = 300_000;
    const STEP: i64 = 1000;
    let bytes =
        |items: std::ops::Range<i64>| -> Vec<u8> { items.flat_map(i64::to_le_bytes).collect() };
    let new_array = |data: &[u8]| {
        let shape = vec![data.len() as i64 / 8];
        let meta = B2ndMeta::new(shape, vec![16384], vec![256], "<i8", 0).unwrap();
        let cparams = CParams {
            typesize: 8,
            ..Default::default()
        };
        B2ndArray::from_dense_buffer(meta, data, cparams, DParams::default()).unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let [grown, whole] = ["grown", "whole"].map(|name| dir.path().join(name));
    let all = bytes(0..ITEMS);
    let save = |path: &std::path::Path, data: &[u8]| {
        let array = new_array(data);
        array.schunk.write_contiguous_frame_path(path).unwrap();
    };
    save(&whole, &all);
    save(&grown, &[]);
    let mut array = B2ndArray::open(&grown).unwrap();
    for start in (0..ITEMS).step_by(STEP as usize) {
        let stop = start + STEP;
        array.resize(vec![stop]).unwrap();
        array
            .set_slice(&[start], &[stop], &bytes(start..stop))
            .unwrap();
    }
    let [grown_len, whole_len] =
        [&grown, &whole].map(|path| std::fs::metadata(path).unwrap().len());
    assert!(B2ndArray::open(&grown).unwrap().to_dense_buffer().unwrap() == all);
    let chunk_len = whole_len / (ITEMS as u64 / 16384);
    assert!(
        grown_len <= whole_len + 6 * chunk_len,
        "{grown_len} {whole_len}"
    );
}
