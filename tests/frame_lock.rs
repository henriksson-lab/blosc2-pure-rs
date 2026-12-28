//! Locks for frames that several processes use, and readers without locks. After
//! `tests/test_frame_lock.c`, `test_get_slice_buffer_lock.c` and `test_growth_swmr.c` of C.
//! `frame_lock_c.rs` does the same together with C.

#![cfg(unix)]

mod frame_lock_util;

use blosc2_pure_rs::schunk::frame_file::{Edit, FrameError, FrameFile};
use blosc2_pure_rs::schunk::{FrameLock, LazySchunk, Schunk, StdioParams};
use blosc2_pure_rs::{
    blosc2_remove_urlpath, blosc2_schunk_lock, blosc2_schunk_open, blosc2_schunk_refresh,
    blosc2_schunk_unlock, constants::BLOSC2_ERROR_LOCK, Error,
};
use frame_lock_util::*;
use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::time::Duration;

const OFF: StdioParams = StdioParams { locking: false };

/// Run by [`spawn`] in other processes.
#[test]
fn child() {
    let Some((role, path, number)) = role() else {
        return;
    };
    match role.as_str() {
        "environment" => check_environment(&path, number == 1),
        "counter" => count_up(&path, number),
        "crosswise saver" => save_crosswise(&path, number),
        "unlocked writer" => write_unlocked(&path, number),
        role => run(role, &path, number),
    }
}

fn new_frame(is_sparse: bool) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    create(&path, is_sparse);
    (dir, path)
}

fn sidecar(path: &Path) -> PathBuf {
    match path.is_dir() {
        true => path.join(".b2lock"),
        false => path.with_file_name("frame.b2frame.b2lock"),
    }
}

/// `test_locking_off`, `test_two_handles`, `test_stale_append_resync`
#[test]
fn handles_follow_each_other_with_locks() {
    for is_sparse in [false, true] {
        let (_dir, path) = new_frame(is_sparse);
        let mut frame = None;
        if !is_sparse {
            let mut off = FrameFile::open_with(&path, 0, true, OFF).unwrap();
            assert_eq!(off.nchunks(), NCHUNKS);
            off.commit(&Edit::default()).unwrap();
            frame = Some(FrameFile::open_with(&path, 0, true, LOCKING).unwrap());
        }
        let schunk = LazySchunk::open_with(&path, 0, OFF).unwrap();
        schunk.decompress_all().unwrap();
        if is_sparse {
            assert!(!sidecar(&path).exists());
        }
        let mut lazy = LazySchunk::open_with(&path, 0, LOCKING).unwrap();
        assert!(sidecar(&path).exists());
        assert_eq!(version_of(&lazy.decompress_all().unwrap()), 1);

        rewrite(&path, &mut frame, 2);
        let nbytes = NCHUNKS * ITEMS * 4;
        assert_eq!(version_of(&lazy.get_slice(0, nbytes).unwrap()), 2);
        assert_eq!(tag_of(&lazy.decompress_chunk(3).unwrap()), (2, 3));
        append(&path, &mut frame, 7, false);
        // Counters stay until they are asked for, as in C.
        assert_eq!(lazy.nchunks(), NCHUNKS as i64);
        assert_eq!(tag_of(&lazy.decompress_chunk(NCHUNKS as i64).unwrap()).0, 7);
        assert!(lazy.get_slice(nbytes, 4).is_ok());
        assert_eq!(blosc2_schunk_refresh(&mut lazy), 1);
        assert_eq!(lazy.nchunks(), NCHUNKS as i64 + 1);
        assert_eq!(blosc2_schunk_refresh(&mut lazy), 0);
        append(&path, &mut frame, 8, true);
        assert_eq!(tag_of(&lazy.decompress_chunk(0).unwrap()).0, 8);
        // `test_sidecar_cleanup`
        assert_eq!(blosc2_remove_urlpath(&path), 0);
        assert!(!path.exists() && !sidecar(&path).exists());
        assert!(!path.with_file_name("frame.b2frame.b2lock").exists());
    }
}

/// Two handles that both change the frame: the second one works on what the first one left.
#[test]
fn writers_take_turns() {
    let (_dir, path) = new_frame(false);
    let mut handles = [(); 2].map(|()| FrameFile::open_with(&path, 0, true, LOCKING).unwrap());
    let edit = |tag, at| Edit {
        inserted: vec![(at, Cow::Owned(chunk(tag, 0)))],
        ..Edit::default()
    };
    handles[0].commit(&edit(5, 0)).unwrap();
    let err = handles[1].commit(&edit(6, 0)).unwrap_err();
    assert!(matches!(err, FrameError::Changed), "{err}");
    for step in 0..20 {
        let frame = &mut handles[step % 2];
        let _guard = frame.lock(true).unwrap();
        frame.refresh().unwrap();
        let end = frame.nchunks();
        frame.commit(&edit(10 + step as u32, end)).unwrap();
    }
    let tags = tags(&path);
    assert_eq!(tags.len(), NCHUNKS + 21);
    assert_eq!(tags[NCHUNKS + 1..], (10..30).collect::<Vec<_>>());
}

/// The stamp tells that nobody has changed the frame, although the number in the lock file is
/// another one. C leaves no stamp, and could have overwritten chunks without a trace in the
/// index. Then only the time of the file tells. Opening waits a moment if it is too new.
#[test]
fn a_lock_without_a_change_does_not_matter() {
    let (_dir, path) = new_frame(false);
    let edit = Edit {
        inserted: vec![(0, Cow::Owned(chunk(5, 0)))],
        ..Edit::default()
    };
    let other = FrameLock::new(&path, false).unwrap();
    {
        // Without a stamp yet.
        let frame = FrameFile::open_with(&path, 0, true, LOCKING).unwrap();
        drop(other.exclusive().unwrap());
        frame.read_chunk(1).unwrap();
    }
    let file = std::fs::File::options().write(true).open(&path).unwrap();
    let before = std::time::SystemTime::now() - Duration::from_secs(60);
    file.set_modified(before).unwrap();
    let mut frame = FrameFile::open_with(&path, 0, true, LOCKING).unwrap();
    let first = frame.snapshot();
    drop(other.exclusive().unwrap());
    first.read_chunk(1).unwrap();
    frame.commit(&edit).unwrap();
    let old = frame.snapshot();
    for _ in 0..3 {
        drop(other.exclusive().unwrap());
        assert!(!frame.refresh().unwrap());
        drop(other.exclusive().unwrap());
        frame.commit(&edit).unwrap();
        for old in [&first, &old] {
            old.read_chunk(1).unwrap();
        }
    }
    assert_eq!(frame.nchunks(), NCHUNKS + 4);
}

/// Most file systems use the inode of a removed file again at once, and their clock stands
/// still for some milliseconds. So two versions of the index of a sparse frame can look the
/// same from outside. On a tmpfs that never happens, hence the other directory.
#[test]
fn no_change_is_lost_if_index_files_look_the_same() {
    const CHANGES: u32 = 400;
    let on_disk = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    for (dir, is_sparse) in [(&on_disk, true), (&on_disk, false), (&elsewhere, true)] {
        let path = dir.path().join(format!("frame{is_sparse}"));
        create(&path, is_sparse);
        let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
        schunk.update_buffer(0, &data(0, 0)).unwrap();
        let counters = [(); 3].map(|()| ("counter", spawn("counter", &path, CHANGES, true)));
        finish(counters.into());
        let schunk = Schunk::open(path.to_str().unwrap()).unwrap();
        let (count, _) = tag_of(&schunk.decompress_chunk(0).unwrap());
        assert_eq!(count, 3 * CHANGES, "sparse {is_sparse}");
    }
}

fn count_up(path: &Path, changes: u32) {
    let mut schunk = Schunk::open_with(path, 0, LOCKING).unwrap();
    for _ in 0..changes {
        let _guard = schunk.lock().unwrap();
        schunk.refresh().unwrap();
        let (count, _) = tag_of(&schunk.decompress_chunk(0).unwrap());
        schunk.update_buffer(0, &data(count + 1, 0)).unwrap();
    }
}

/// Each of two processes saves its frame in the place of the other one.
#[test]
fn saving_crosswise_does_not_wait_forever() {
    for is_sparse in [false, true] {
        let (_dir, path) = new_frame(is_sparse);
        create(&other_path(&path), is_sparse);
        let mut children = [0, 1].map(|number| spawn("crosswise saver", &path, number, true));
        let start = std::time::Instant::now();
        while children.iter_mut().any(|c| c.try_wait().unwrap().is_none()) {
            if start.elapsed() > Duration::from_secs(60) {
                children.iter_mut().for_each(|child| child.kill().unwrap());
                panic!("they wait for each other");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        finish(children.map(|child| ("crosswise saver", child)).into());
        for path in [&path, &other_path(&path)] {
            assert_eq!(tags(path).len(), NCHUNKS);
        }
    }
}

fn other_path(path: &Path) -> PathBuf {
    path.with_file_name("other.b2frame")
}

fn save_crosswise(path: &Path, number: u32) {
    let (own, other) = match number {
        0 => (path.to_path_buf(), other_path(path)),
        _ => (other_path(path), path.to_path_buf()),
    };
    let schunk = Schunk::open_with(&own, 0, LOCKING).unwrap();
    for _ in 0..200 {
        schunk.save(&other).unwrap();
    }
}

/// `test_env_locking`
#[test]
fn environment_turns_locking_on() {
    for (value, is_on) in [("1", true), ("0", false), ("", false), ("yes", true)] {
        let (_dir, path) = new_frame(false);
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child"])
            .env("LOCK_TEST_ROLE", "environment")
            .env("LOCK_TEST_PATH", &path)
            .env("LOCK_TEST_NUMBER", if is_on { "1" } else { "0" })
            .env("BLOSC_LOCKING", value)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        assert!(child.wait().unwrap().success(), "{value:?}");
    }
}

fn check_environment(path: &Path, is_on: bool) {
    assert_eq!(OFF.is_locking(), is_on);
    let lazy = blosc2_schunk_open(path.to_str().unwrap()).unwrap();
    assert_eq!(sidecar(path).exists(), is_on);
    lazy.decompress_all().unwrap();
    let mut frame = Some(FrameFile::open(path, 0, true).unwrap());
    rewrite(path, &mut frame, 3);
    assert_eq!(sidecar(path).exists(), is_on);
}

/// `test_lock_bracket`
#[test]
fn locks_can_be_nested_and_do_nothing_when_off() {
    let (_dir, path) = new_frame(false);
    let off = LazySchunk::open_with(&path, 0, OFF).unwrap();
    assert_eq!(blosc2_schunk_lock(&off), 0);
    assert_eq!(blosc2_schunk_unlock(&off), 0);
    assert_eq!(blosc2_schunk_unlock(&off), 0);
    assert!(!sidecar(&path).exists());
    let lazy = LazySchunk::open_with(&path, 0, LOCKING).unwrap();
    for _ in 0..2 {
        assert_eq!(blosc2_schunk_lock(&lazy), 0);
    }
    assert_eq!(version_of(&lazy.decompress_all().unwrap()), 1);
    let other = LazySchunk::open_with(&path, 0, LOCKING);
    assert!(other
        .unwrap_err()
        .to_string()
        .starts_with("Cannot lock the frame"));
    assert_eq!(blosc2_schunk_unlock(&lazy), 0);
    let threads = std::thread::scope(|scope| {
        let reading = scope.spawn(|| LazySchunk::open_with(&path, 0, LOCKING).unwrap());
        std::thread::sleep(Duration::from_millis(50));
        let is_waiting = !reading.is_finished();
        assert_eq!(blosc2_schunk_unlock(&lazy), 0);
        reading.join().unwrap();
        is_waiting
    });
    assert!(threads);
}

/// What C gives for a lock file that cannot be made.
#[test]
fn a_lock_that_fails_is_an_error() {
    let (_dir, path) = new_frame(false);
    std::fs::create_dir(sidecar(&path)).unwrap();
    let err = LazySchunk::open_with(&path, 0, LOCKING).unwrap_err();
    assert!(
        err.to_string().starts_with("Cannot lock the frame"),
        "{err}"
    );
    assert!(LazySchunk::open_with(&path, 0, OFF).is_ok());
    let off = LazySchunk::open_with(&path, 0, OFF).unwrap();
    assert_eq!(blosc2_schunk_lock(&off), 0);
    assert!(FrameFile::open_with(&path, 0, true, LOCKING).is_err());
    std::fs::remove_dir(sidecar(&path)).unwrap();
    let lazy = LazySchunk::open_with(&path, 0, LOCKING).unwrap();
    std::fs::remove_file(sidecar(&path)).unwrap();
    std::fs::create_dir(sidecar(&path)).unwrap();
    assert_eq!(blosc2_schunk_lock(&lazy), BLOSC2_ERROR_LOCK);
    // No lock file appears next to something else.
    let other = path.with_file_name("other");
    std::fs::write(&other, b"no frame, but long enough").unwrap();
    assert!(LazySchunk::open_with(&other, 0, LOCKING).is_err());
    assert!(!path.with_file_name("other.b2lock").exists());
}

/// `test_fork_hammer`, `test_bracket_atomic`, `test_get_slice_buffer_lock`
#[test]
fn readers_see_whole_changes_of_another_process() {
    for is_sparse in [false, true] {
        for _ in 0..3 {
            let (_dir, path) = new_frame(is_sparse);
            let mut readers = vec!["rust reader", "rust opener"];
            if !is_sparse {
                readers.push("rust frame reader");
            }
            let children = readers
                .into_iter()
                .map(|role| (role, spawn(role, &path, 0, true)));
            let children = children.collect();
            let writer = spawn("rust writer", &path, 150, true);
            finish(vec![("rust writer", writer)]);
            std::fs::write(stop_file(&path), b"").unwrap();
            finish(children);
            assert_eq!(tags(&path), [149; NCHUNKS]);
        }
    }
}

/// `test_fork_two_appenders`, `test_fork_multiwriter_insert_chunk`, `test_fork_open_race`
#[test]
fn no_chunk_of_several_writers_is_lost() {
    for (is_sparse, role) in [
        (false, "rust appender"),
        (true, "rust appender"),
        (false, "rust inserter"),
        (true, "rust inserter"),
    ] {
        let (_dir, path) = new_frame(is_sparse);
        let opener = spawn("rust opener", &path, 0, true);
        let writers = [1, 2, 3];
        let children = writers.map(|number| (role, spawn(role, &path, number, true)));
        finish(children.into());
        std::fs::write(stop_file(&path), b"").unwrap();
        finish(vec![("rust opener", opener)]);
        check_added(&path, &writers, role == "rust inserter");
    }
}

#[test]
fn a_killed_process_leaves_no_lock_and_a_whole_frame() {
    for round in 0..40u64 {
        let is_sparse = round % 2 == 1;
        let (_dir, path) = new_frame(is_sparse);
        let mut child = spawn("rust holder", &path, 0, true);
        wait_for_changes(&path, 3);
        std::thread::sleep(Duration::from_micros(round * 1237 % 20_000));
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(can_be_locked(&path));
        let tags = tags(&path);
        assert_eq!(tags.len(), NCHUNKS);
        // It may have been in the middle of its two or eight steps.
        assert!(tags.is_sorted_by(|a, b| a >= b) && tags[0] - tags[NCHUNKS - 1] <= 1);
        let mut frame = None;
        rewrite_with_lock(&path, &mut frame, 9999);
        let lazy = LazySchunk::open_with(&path, 0, LOCKING).unwrap();
        assert_eq!(version_of(&lazy.decompress_all().unwrap()), 9999);
    }
}

fn rewrite_with_lock(path: &Path, frame: &mut Option<FrameFile>, tag: u32) {
    if !path.is_dir() {
        *frame = Some(FrameFile::open_with(path, 0, true, LOCKING).unwrap());
    }
    rewrite(path, frame, tag);
}

/// All chunks get a new version in one edit, then some of them in small ones, which use the
/// same places again and again.
fn write_unlocked(path: &Path, count: u32) {
    let mut frame = FrameFile::open(path, 0, true).unwrap();
    for tag in 2..count {
        let all = (0..NCHUNKS).map(|idx| (idx, Cow::Owned(chunk(tag, idx as u32))));
        let edit = Edit {
            replaced: all.collect(),
            ..Edit::default()
        };
        frame.commit(&edit).unwrap();
    }
}

/// Without locks a reader in another process gets the right data or an error.
#[test]
fn readers_without_locks_never_get_wrong_chunks() {
    let (_dir, path) = new_frame(false);
    let mut writer = spawn("unlocked writer", &path, 3000, false);
    let mut frame = FrameFile::open_with(&path, 0, false, OFF).unwrap();
    let mut lazy = LazySchunk::open_with(&path, 0, OFF).unwrap();
    let mut version = version_of(&lazy.decompress_all().unwrap());
    let (mut good, mut lost, mut last) = (0, 0, 0);
    while writer.try_wait().unwrap().is_none() {
        // A snapshot is always one version.
        let chunks: Result<Vec<_>, _> = (0..NCHUNKS).map(|idx| frame.read_chunk(idx)).collect();
        match chunks {
            Ok(chunks) => {
                let chunks = chunks.iter();
                let data: Vec<u8> = chunks
                    .flat_map(|c| blosc2_pure_rs::compress::decompress_chunk(c).unwrap())
                    .collect();
                let found = version_of(&data);
                assert!(found >= last);
                last = found;
                good += 1;
            }
            Err(FrameError::Changed) => lost += 1,
            Err(err) => panic!("{err}"),
        }
        // On a busy machine the writer can be ahead each time.
        let refreshed = frame.refresh();
        assert!(
            matches!(refreshed, Ok(_) | Err(FrameError::Changed)),
            "{refreshed:?}"
        );
        // A lazy handle can also get a later version of the chunk that was asked for.
        for idx in 0..NCHUNKS as i64 {
            match lazy.decompress_chunk(idx) {
                Ok(data) => {
                    let (tag, found) = tag_of(&data);
                    assert!(i64::from(found) == idx && tag >= version);
                    good += 1;
                }
                Err(err) => {
                    assert!(
                        err.to_string().contains("rewritten") || err.to_string().contains("keeps"),
                        "{err}"
                    );
                    lost += 1;
                }
            }
        }
        if lazy.refresh().unwrap() {
            version = tag_of(&lazy.decompress_chunk(0).unwrap_or(data(version, 0))).0;
        }
    }
    let status = writer.wait().unwrap();
    assert!(status.success() && good > 0 && lost > 0, "{good} {lost}");
    println!("{good} reads, {lost} times the frame had changed");
    lazy.refresh().unwrap();
    assert_eq!(version_of(&lazy.decompress_all().unwrap()), 2999);
}

/// A reader polls a frame that another process adds chunks to, without locks.
#[test]
fn readers_without_locks_follow_a_growing_frame() {
    for is_sparse in [false, true] {
        let (_dir, path) = new_frame(is_sparse);
        let mut lazy = LazySchunk::open_with(&path, 0, OFF).unwrap();
        let mut child = spawn("rust appender", &path, 1, false);
        let mut seen = lazy.nchunks();
        loop {
            let is_done = child.try_wait().unwrap().is_some();
            lazy.refresh().unwrap();
            assert!(lazy.nchunks() >= seen);
            for idx in std::iter::once(2).chain(seen..lazy.nchunks()) {
                let data = match lazy.decompress_chunk(idx) {
                    // There are more chunks since then. A sparse frame has a file for each one.
                    Err(Error::Changed(_)) if !is_sparse && !is_done => break,
                    data => data.unwrap(),
                };
                if idx == 2 {
                    assert_eq!(tag_of(&data), (1, 2));
                } else {
                    let step = idx as u32 - NCHUNKS as u32;
                    assert_eq!(tag_of(&data).0, 1000 + step);
                    seen = idx + 1;
                }
            }
            if is_done {
                break;
            }
        }
        assert_eq!(seen, NCHUNKS as i64 + 100);
        assert!(!lazy.refresh().unwrap());
    }
}

/// `test_schunk_explicit_refresh`
#[test]
fn refresh_tells_whether_something_changed() {
    for is_sparse in [false, true] {
        for params in [OFF, LOCKING] {
            let (_dir, path) = new_frame(is_sparse);
            let mut reader = LazySchunk::open_with(&path, 0, params).unwrap();
            assert_eq!(blosc2_schunk_refresh(&mut reader), 0);
            let lock = FrameLock::new(&path, is_sparse).unwrap();
            let guard = params.locking.then(|| lock.exclusive().unwrap());
            let mut writer = Schunk::open(path.to_str().unwrap()).unwrap();
            writer.append_buffer(&data(4, 0)).unwrap();
            writer.add_vlmetalayer("test", b"new").unwrap();
            drop(guard);
            assert_eq!(reader.nchunks(), NCHUNKS as i64);
            assert_eq!(blosc2_schunk_refresh(&mut reader), 1);
            assert_eq!(reader.nchunks(), NCHUNKS as i64 + 1);
            assert_eq!(reader.vlmetalayers[0].content, b"new");
            assert_eq!(blosc2_schunk_refresh(&mut reader), 0);
        }
    }
}

/// Somebody who only has the lock for a moment does not take the chunks of others away. The
/// frame was written just now, and has no stamp.
#[test]
fn clones_stay_if_others_only_take_the_lock() {
    for is_sparse in [false, true] {
        let (_dir, path) = new_frame(is_sparse);
        let schunk = Schunk::open_with(&path, 0, LOCKING).unwrap();
        let old = schunk.clone();
        let other = Schunk::open_with(&path, 0, LOCKING).unwrap();
        drop(other.lock().unwrap());
        assert_eq!(tag_of(&old.decompress_chunk(0).unwrap()), (1, 0));
        rewrite(&path, &mut None, 2);
        drop(other.lock().unwrap());
        // Both know the present version.
        assert_eq!(tag_of(&schunk.decompress_chunk(0).unwrap()), (2, 0));
    }
}

/// During updates, other handles of the same thread cannot get the lock.
#[test]
fn errors_during_updates_name_the_lock() {
    for is_sparse in [false, true] {
        let (_dir, path) = new_frame(is_sparse);
        let mut schunk = Schunk::open_with(&path, 0, LOCKING).unwrap();
        let mut other = Schunk::open_with(&path, 0, LOCKING).unwrap();
        schunk.begin_updates().unwrap();
        let errors = [
            other.decompress_chunk(0).unwrap_err(),
            other.update_buffer(0, &data(2, 0)).unwrap_err(),
            Schunk::open_with(&path, 0, LOCKING).err().unwrap(),
        ];
        for err in errors {
            assert!(matches!(err, Error::Lock(_)), "{err:?}");
            assert!(err.to_string().contains(".b2lock"), "{err}");
        }
        if !is_sparse {
            let err = other.clone().decompress_chunk(0).unwrap_err();
            assert!(matches!(err, Error::Lock(_)), "{err:?}");
        }
        schunk.end_updates().unwrap();
        other.decompress_chunk(0).unwrap();
    }
}

/// The chunks that are read may be gone, but opening tries again.
#[test]
fn frames_can_be_opened_next_to_a_writer_without_locks() {
    let (_dir, path) = new_frame(false);
    let mut writer = spawn("unlocked writer", &path, 3000, false);
    let mut count = 0;
    while writer.try_wait().unwrap().is_none() {
        Schunk::open_with(&path, 0, OFF).unwrap();
        count += 1;
    }
    assert!(writer.wait().unwrap().success() && count > 0);
    println!("opened {count} times");
}

/// A chunk with the same size at the same place can be another one.
#[test]
fn lazy_handles_do_not_read_other_chunks_in_the_same_place() {
    let (_dir, path) = new_frame(false);
    let read = || {
        let bytes = std::fs::read(&path).unwrap();
        let place = Schunk::open(&path).unwrap().chunk_range(0).unwrap();
        (bytes, place)
    };
    let chunk = |tag: u32| tag.to_ne_bytes().repeat(ITEMS);
    let versions: Vec<_> = (10..20)
        .map(|tag| {
            let mut schunk = Schunk::open_with(&path, 0, OFF).unwrap();
            schunk.update_buffer(0, &chunk(tag)).unwrap();
            drop(schunk);
            (tag, read())
        })
        .collect();
    let mut count = 0;
    for (tag, (bytes, place)) in &versions {
        for (other, (new_bytes, new_place)) in &versions {
            if tag == other || place != new_place {
                continue;
            }
            std::fs::write(&path, bytes).unwrap();
            let mut lazy = LazySchunk::open_with(&path, 0, OFF).unwrap();
            assert!(lazy.decompress_chunk(0).unwrap() == chunk(*tag));
            // As another process does it, without a new file.
            std::fs::write(&path, new_bytes).unwrap();
            let err = lazy.decompress_chunk(0).unwrap_err();
            assert!(matches!(err, Error::Changed(_)), "{err:?}");
            assert!(lazy.refresh().unwrap());
            assert!(lazy.decompress_chunk(0).unwrap() == chunk(*other));
            count += 1;
        }
    }
    assert!(count > 0);
}
