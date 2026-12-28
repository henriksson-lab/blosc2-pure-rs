//! Alone in its file, as other threads could hold locks of this process during the fork.
#![cfg(unix)]

use blosc2_pure_rs::schunk::FrameLock;
use std::fs::{File, TryLockError};

extern "C" {
    fn fork() -> i32;
    fn waitpid(process: i32, status: *mut i32, options: i32) -> i32;
    fn _exit(status: i32) -> !;
}

#[test]
fn a_forked_process_leaves_the_locks_of_its_parent() {
    let dir = tempfile::tempdir().unwrap();
    for exclusive in [false, true] {
        let path = dir.path().join(format!("{exclusive}.b2frame"));
        std::fs::write(&path, b"frame").unwrap();
        let lock = FrameLock::new(&path, false).unwrap();
        let guard = match exclusive {
            true => lock.exclusive().unwrap(),
            false => lock.shared().unwrap(),
        };
        // SAFETY: no other thread uses anything, and the child ends without any cleaning up.
        let child = unsafe { fork() };
        assert!(child >= 0);
        if child == 0 {
            if !exclusive {
                // A lock of its own, through the same handle.
                drop(lock.shared().unwrap());
            }
            drop(guard);
            unsafe { _exit(0) }
        }
        let mut status = -1;
        assert_eq!(unsafe { waitpid(child, &mut status, 0) }, child);
        assert_eq!(status, 0);
        let other = File::open(lock.path()).unwrap();
        assert!(matches!(other.try_lock(), Err(TryLockError::WouldBlock)));
        drop(guard);
        other.try_lock().unwrap();
    }
}
