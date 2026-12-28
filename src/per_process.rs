//! Locks and caches that a forked process must not inherit.

use std::sync::atomic::{AtomicPtr, Ordering};

/// A static value of which each process has its own.
///
/// A forked child has only the thread that forked. A thread pool of its parent would never
/// do anything there, and a lock that another thread held at the fork would stay locked.
/// So the child starts with a new value.
///
/// The one of the parent is never freed, because dropping a pool signals its threads.
///
/// This leaves rare cases in which a child can still hang: if another thread of the parent
/// was just starting or ending threads, or registering a codec or filter, at the fork; and if
/// the child has the process ID of its parent, as in a new PID namespace.
pub(crate) struct PerProcess<T: 'static> {
    current: AtomicPtr<Owned<T>>,
    init: fn() -> T,
}

struct Owned<T> {
    process: u32,
    value: T,
}

impl<T> PerProcess<T> {
    pub(crate) const fn new(init: fn() -> T) -> Self {
        Self {
            current: AtomicPtr::new(std::ptr::null_mut()),
            init,
        }
    }
}

impl<T: Send + Sync> PerProcess<T> {
    /// The value of this process. This makes one system call.
    pub(crate) fn get(&'static self) -> &'static T {
        // Only Unix can fork, and some other targets have no process ID.
        let process = if cfg!(unix) { std::process::id() } else { 0 };
        let current = self.current.load(Ordering::Acquire);
        // SAFETY: the pointer is null or comes from `Box::into_raw` below. What got into
        // `self.current` is never freed.
        if let Some(owned) = unsafe { current.as_ref() }.filter(|owned| owned.process == process) {
            return &owned.value;
        }
        let new = Box::into_raw(Box::new(Owned {
            process,
            value: (self.init)(),
        }));
        let swapped =
            self.current
                .compare_exchange(current, new, Ordering::AcqRel, Ordering::Acquire);
        let owned = match swapped {
            Ok(_) => new,
            // Another thread of this process was faster.
            Err(other) => {
                // SAFETY: nobody else knows `new`.
                drop(unsafe { Box::from_raw(new) });
                other
            }
        };
        // SAFETY: as above; neither of the two is null.
        unsafe { &(*owned).value }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::sync::Mutex;

    extern "C" {
        fn fork() -> i32;
        fn waitpid(pid: i32, status: *mut i32, options: i32) -> i32;
        fn alarm(seconds: u32) -> u32;
        fn _exit(status: i32) -> !;
    }

    #[test]
    fn child_gets_a_lock_that_was_held_at_the_fork() {
        static LOCK: PerProcess<Mutex<i32>> = PerProcess::new(|| Mutex::new(5));
        let mut guard = LOCK.get().lock().unwrap();
        *guard = 6;
        assert!(LOCK.get().try_lock().is_err());
        // SAFETY: the child only takes the lock and leaves with `_exit`.
        unsafe {
            let pid = fork();
            assert!(pid >= 0, "fork failed");
            if pid == 0 {
                alarm(30);
                _exit(LOCK.get().lock().map_or(1, |value| *value));
            }
            let mut status = 0;
            assert_eq!(waitpid(pid, &mut status, 0), pid);
            assert_eq!(status, 5 << 8, "the child failed or hung");
        }
        drop(guard);
        assert_eq!(*LOCK.get().lock().unwrap(), 6);
    }
}
