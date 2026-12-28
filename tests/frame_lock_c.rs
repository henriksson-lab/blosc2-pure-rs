//! Locks for frames that processes with this crate and with C use at the same time. Needs a C
//! library that has locks, from 3.2.0 on.

#![cfg(unix)]

mod common;
mod frame_lock_util;

use blosc2_pure_rs::schunk::{FrameLock, LazySchunk};
use common::{ffi, Blosc2};
use frame_lock_util::*;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::path::{Path, PathBuf};
use std::time::Duration;

type LockFn = unsafe extern "C" fn(*mut ffi::blosc2_schunk) -> c_int;

extern "C" {
    fn dlsym(handle: *mut c_void, name: *const c_char) -> *mut c_void;
}

/// Functions that older versions of C do not have, so not in the bindings.
fn c_function(name: &CStr) -> Option<LockFn> {
    // RTLD_DEFAULT is null on Linux and -2 on macOS.
    let default = if cfg!(target_os = "macos") { -2 } else { 0 };
    // SAFETY: all functions asked for have this type.
    unsafe {
        let found = dlsym(default as *mut c_void, name.as_ptr());
        (!found.is_null()).then(|| std::mem::transmute::<*mut c_void, LockFn>(found))
    }
}

/// `None` if this C library has no locks.
fn c_with_locks() -> Option<Blosc2> {
    let c = Blosc2::new();
    let is_there = c_function(c"blosc2_schunk_lock").is_some();
    if !is_there {
        eprintln!("skipped, this C library has no locks");
    }
    is_there.then_some(c)
}

/// A super-chunk opened by C. Locking is on by the environment.
struct C(*mut ffi::blosc2_schunk);

impl C {
    fn open(path: &Path) -> Self {
        let path = CString::new(path.to_str().unwrap()).unwrap();
        let schunk = unsafe { ffi::blosc2_schunk_open(path.as_ptr()) };
        assert!(!schunk.is_null(), "C cannot open the frame");
        Self(schunk)
    }

    fn call(&self, name: &CStr) -> c_int {
        let status = unsafe { c_function(name).unwrap()(self.0) };
        assert!(status >= 0, "{name:?}: {status}");
        status
    }

    fn locked<T>(&self, action: impl FnOnce() -> T) -> T {
        self.call(c"blosc2_schunk_lock");
        let result = action();
        self.call(c"blosc2_schunk_unlock");
        result
    }

    fn nchunks(&self) -> i64 {
        unsafe { (*self.0).nchunks }
    }

    fn read(&self, idx: usize) -> Vec<u8> {
        let mut found = vec![0u8; 4 * ITEMS];
        let size = found.len() as i32;
        let status = unsafe {
            ffi::blosc2_schunk_decompress_chunk(self.0, idx as i64, found.as_mut_ptr().cast(), size)
        };
        assert_eq!(status, size, "chunk {idx}");
        found
    }

    fn update(&self, idx: usize, tag: u32) {
        let mut chunk = chunk(tag, idx as u32);
        let count = unsafe {
            ffi::blosc2_schunk_update_chunk(self.0, idx as i64, chunk.as_mut_ptr(), true)
        };
        assert!(count > 0, "update of {idx}: {count}");
    }

    fn append(&self, tag: u32) {
        let data = data(tag, 0);
        let count = unsafe {
            ffi::blosc2_schunk_append_buffer(self.0, data.as_ptr().cast(), data.len() as i32)
        };
        assert!(count > 0, "append: {count}");
    }

    fn insert(&self, tag: u32) {
        let mut chunk = chunk(tag, 0);
        let count = unsafe { ffi::blosc2_schunk_insert_chunk(self.0, 0, chunk.as_mut_ptr(), true) };
        assert!(count > 0, "insert: {count}");
    }

    fn rewrite(&self, tag: u32) {
        self.locked(|| (0..NCHUNKS).for_each(|idx| self.update(idx, tag)));
    }
}

impl Drop for C {
    fn drop(&mut self) {
        unsafe { ffi::blosc2_schunk_free(self.0) };
    }
}

/// Run by [`spawn`] in other processes, also for the roles with C.
#[test]
fn child() {
    let Some((role, path, number)) = role() else {
        return;
    };
    if !role.starts_with("C ") {
        return run(&role, &path, number);
    }
    let _c = c_with_locks().unwrap();
    if role == "C opener" {
        return until_stopped(&path, |_| {
            assert!(C::open(&path).nchunks() >= NCHUNKS as i64)
        });
    }
    let schunk = C::open(&path);
    match role.as_str() {
        "C writer" => (2..number).for_each(|tag| schunk.rewrite(tag)),
        "C holder" => {
            let mut tag = 1;
            loop {
                tag += 1;
                schunk.rewrite(tag);
            }
        }
        "C appender" => (0..100).for_each(|step| schunk.append(number * 1000 + step)),
        "C inserter" => (0..100).for_each(|step| schunk.insert(number * 1000 + step)),
        "C reader" => {
            let mut last = 0;
            until_stopped(&path, |round| {
                // One read is one lock.
                let idx = round as usize % NCHUNKS;
                let (tag, found) = tag_of(&schunk.read(idx));
                assert!(found as usize == idx && tag >= last);
                last = tag;
                let read_all = || (0..NCHUNKS).flat_map(|idx| schunk.read(idx)).collect();
                let all: Vec<u8> = schunk.locked(read_all);
                let version = version_of(&all);
                assert!(version >= last);
                last = version;
            });
        }
        role => panic!("no role {role}"),
    }
}

fn new_frame(is_sparse: bool) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    create(&path, is_sparse);
    (dir, path)
}

#[test]
fn readers_see_whole_changes_of_the_other_library() {
    let Some(_c) = c_with_locks() else {
        return;
    };
    for is_sparse in [false, true] {
        for writer in ["C writer", "rust writer"] {
            for _ in 0..2 {
                let (_dir, path) = new_frame(is_sparse);
                let mut readers = vec!["C reader", "rust reader", "C opener", "rust opener"];
                if !is_sparse {
                    readers.push("rust frame reader");
                }
                let children = readers.into_iter();
                let children = children.map(|role| (role, spawn(role, &path, 0, true)));
                let children = children.collect();
                finish(vec![(writer, spawn(writer, &path, 100, true))]);
                std::fs::write(stop_file(&path), b"").unwrap();
                finish(children);
                assert_eq!(tags(&path), [99; NCHUNKS]);
                let c = C::open(&path);
                (0..NCHUNKS).for_each(|idx| assert_eq!(tag_of(&c.read(idx)).0, 99));
            }
        }
    }
}

#[test]
fn no_chunk_of_both_libraries_is_lost() {
    let Some(_c) = c_with_locks() else {
        return;
    };
    for is_sparse in [false, true] {
        for roles in [
            ["C appender", "rust appender"],
            ["C inserter", "rust inserter"],
        ] {
            let (_dir, path) = new_frame(is_sparse);
            let openers = ["C opener", "rust opener"];
            let openers = openers.map(|role| (role, spawn(role, &path, 0, true)));
            let writers = [1, 2, 3, 4];
            let children = writers.map(|number| {
                let role = roles[number as usize % 2];
                (role, spawn(role, &path, number, true))
            });
            finish(children.into());
            std::fs::write(stop_file(&path), b"").unwrap();
            finish(openers.into());
            check_added(&path, &writers, roles[0] == "C inserter");
            let c = C::open(&path);
            assert_eq!(c.nchunks() as usize, NCHUNKS + 400);
            for idx in 0..NCHUNKS + 400 {
                tag_of(&c.read(idx));
            }
        }
    }
}

/// The lock goes away with a process that is killed, in both directions.
#[test]
fn killed_processes_leave_no_lock_to_the_other_library() {
    let Some(_c) = c_with_locks() else {
        return;
    };
    for round in 0..40u64 {
        let is_sparse = round % 2 == 1;
        let (_dir, path) = new_frame(is_sparse);
        let by_c = round % 4 < 2;
        let role = if by_c { "C holder" } else { "rust holder" };
        let mut child = spawn(role, &path, 0, true);
        wait_for_changes(&path, 3);
        std::thread::sleep(Duration::from_micros(round * 1237 % 20_000));
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(can_be_locked(&path));
        // C may leave a broken frame, as it has no order of writes for that.
        if by_c {
            continue;
        }
        finish(vec![("C writer", spawn("C writer", &path, 3, true))]);
        assert_eq!(tags(&path), [2; NCHUNKS]);
    }
}

/// While one library has the lock, the other waits for it.
#[test]
fn locks_exclude_the_other_library() {
    let Some(_c) = c_with_locks() else {
        return;
    };
    for is_sparse in [false, true] {
        let (_dir, path) = new_frame(is_sparse);
        let lock = FrameLock::new(&path, is_sparse).unwrap();
        for role in ["C writer", "rust writer"] {
            for is_exclusive in [true, false] {
                let guard = match is_exclusive {
                    true => lock.exclusive().unwrap(),
                    false => lock.shared().unwrap(),
                };
                let before = tags(&path);
                let mut child = spawn(role, &path, 3, true);
                std::thread::sleep(Duration::from_millis(300));
                assert!(child.try_wait().unwrap().is_none(), "{role} does not wait");
                assert_eq!(tags(&path), before);
                drop(guard);
                finish(vec![(role, child)]);
                assert_eq!(tags(&path), [2; NCHUNKS]);
                std::fs::remove_dir_all(&path)
                    .or_else(|_| std::fs::remove_file(&path))
                    .unwrap();
                create(&path, is_sparse);
            }
        }
        // Readers do not wait for each other.
        let guard = lock.shared().unwrap();
        std::fs::write(stop_file(&path), b"").unwrap();
        let readers = ["C opener", "rust reader"];
        finish(
            readers
                .map(|role| (role, spawn(role, &path, 0, true)))
                .into(),
        );
        drop(guard);
    }
}

/// `blosc2_schunk_refresh` of C notices changes of this crate, with and without locks, and
/// that of this crate those of C.
#[test]
fn growing_frames_are_followed_across_libraries() {
    let Some(_c) = c_with_locks() else {
        return;
    };
    for is_sparse in [false, true] {
        let (_dir, path) = new_frame(is_sparse);
        let c = C::open(&path);
        let mut lazy = LazySchunk::open_with(&path, 0, Default::default()).unwrap();
        let mut count = NCHUNKS as i64;
        for (role, number) in [
            ("rust appender", 1),
            ("C appender", 2),
            ("rust appender", 3),
        ] {
            finish(vec![(role, spawn(role, &path, number, false))]);
            count += 100;
            assert_eq!(c.call(c"blosc2_schunk_refresh"), 1);
            assert_eq!(c.nchunks(), count);
            assert_eq!(tag_of(&c.read(count as usize - 1)).0, number * 1000 + 99);
            assert!(lazy.refresh().unwrap());
            assert_eq!(lazy.nchunks(), count);
            let last = lazy.decompress_chunk(count - 1).unwrap();
            assert_eq!(tag_of(&last).0, number * 1000 + 99);
            assert!(!lazy.refresh().unwrap());
        }
    }
}
