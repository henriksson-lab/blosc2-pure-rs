//! A forked child has none of the threads of its parent.
#![cfg(unix)]

use blosc2_pure_rs::compress::{compress, decompress_chunk_with_threads, CParams, DParams};
use blosc2_pure_rs::schunk::Schunk;

extern "C" {
    fn fork() -> i32;
    fn waitpid(pid: i32, status: *mut i32, options: i32) -> i32;
    fn alarm(seconds: u32) -> u32;
    fn _exit(status: i32) -> !;
}

/// Run `child` in a forked process, which has to return true before it is killed.
fn assert_child(child: impl FnOnce() -> bool) {
    // SAFETY: the child leaves with `_exit`, also after a panic, so it runs nothing that
    // belongs to the other threads of the test program.
    unsafe {
        let pid = fork();
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            alarm(30);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(child));
            _exit(i32::from(!result.unwrap_or(false)));
        }
        let mut status = 0;
        assert_eq!(waitpid(pid, &mut status, 0), pid);
        assert_eq!(status, 0, "the child failed or hung");
    }
}

#[test]
fn child_can_use_threads_after_its_parent_did() {
    let data: Vec<u8> = (0..4_000_000u32).map(|i| (i / 9) as u8).collect();
    let cparams = CParams {
        typesize: 4,
        nthreads: 4,
        blocksize: 65536,
        ..Default::default()
    };
    let chunk = compress(&data, &cparams).unwrap();
    let works = || {
        compress(&data, &cparams).as_ref() == Ok(&chunk)
            && decompress_chunk_with_threads(&chunk, 4).as_ref() == Ok(&data)
    };
    assert_child(|| {
        assert_child(works);
        works()
    });
    // The parent still has its threads.
    assert!(works());
}

/// Both have the handles that keep chunk files, but only the parent may remove them.
#[test]
fn child_does_not_remove_chunk_files_of_its_parent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let data = |version: u8| -> Vec<u8> { (0..400).map(|i| (i % 7) as u8 * version).collect() };
    let mut schunk = Schunk::new(CParams::default(), DParams::default());
    for version in 1..4 {
        schunk.append_buffer(&data(version)).unwrap();
    }
    schunk.write_sparse_frame_dir(&path).unwrap();
    // Files as old as the index could be newer ones, after a change by another process.
    let earlier = std::time::SystemTime::now() - std::time::Duration::from_secs(9);
    for id in 0..3 {
        let file = path.join(format!("{id:08X}.chunk"));
        let file = std::fs::File::options().write(true).open(file).unwrap();
        file.set_modified(earlier).unwrap();
    }
    let open = || Schunk::open(path.to_str().unwrap()).unwrap();
    let mut old = Some(open());
    let mut writer = open();
    writer.update_buffer(1, &data(9)).unwrap();
    let files = || std::fs::read_dir(&path).unwrap().count();
    assert_eq!(files(), 5);
    assert_child(|| {
        drop(old.take());
        // This one can change the frame, too.
        writer.update_buffer(0, &data(8)).unwrap();
        writer.decompress_chunk(0) == Ok(data(8)) && writer.decompress_chunk(1) == Ok(data(9))
    });
    assert_eq!(old.as_ref().unwrap().decompress_chunk(1).unwrap(), data(2));
    drop(old);
    assert!(!path.join("00000001.chunk").exists());
    assert!(writer.refresh().unwrap());
    assert_eq!(writer.decompress_chunk(0).unwrap(), data(8));
}
