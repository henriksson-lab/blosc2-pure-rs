//! A forked child has none of the threads of its parent.
#![cfg(unix)]

use blosc2_pure_rs::compress::{compress, decompress_chunk_with_threads, CParams};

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
