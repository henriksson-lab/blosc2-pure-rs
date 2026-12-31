//! Reading the next chunks of a slice while the present one is decompressed.
//!
//! C-Blosc2 has threads that read the parts of a file that a slice needs, only to have them
//! in the page cache when the slice gets there. Here the threads read the chunks themselves,
//! as a slice makes its own copy of them anyway. So this works the same on all systems, for
//! sparse frames, for files of other users and on file systems without a page cache, and
//! nothing is read twice.
//!
//! The threads only start when a read takes long, so slices of cached files cost no more than
//! without. They belong to one call, which waits for them before it returns: nobody reads a
//! frame after its lock was given back or its handle was dropped.

use super::*;
use crate::per_process::PerProcess;
use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::AtomicI64;
use std::thread::Scope;

/// Default for `max_ahead` of [`blosc2_set_prefetch`].
pub const BLOSC2_PREFETCH_MAX_AHEAD_DEFAULT: i64 = 64 << 20;
/// Most read-ahead threads that [`blosc2_set_prefetch`] accepts, and that run at once.
pub const BLOSC2_PREFETCH_MAX_NTHREADS: i32 = 256;
/// Default for `piece_size` of [`blosc2_set_prefetch`].
pub const BLOSC2_PREFETCH_PIECE_SIZE_DEFAULT: i64 = 1 << 20;
/// Smallest `piece_size` that [`blosc2_set_prefetch`] accepts.
pub const BLOSC2_PREFETCH_MIN_PIECE_SIZE: i64 = 64 << 10;

/// A read that takes longer than this, and than [`FAST_BYTES_PER_MICRO`] allows, did not come
/// from memory. This is much less than one round trip on most networks.
const FAST_READ: Duration = Duration::from_micros(50);
const FAST_BYTES_PER_MICRO: u64 = 1000;

/// What a chunk takes besides its bytes, roughly.
const CHUNK_COST: u64 = 256;

struct Settings {
    /// Negative until the environment was looked at.
    nthreads: AtomicI64,
    max_ahead: AtomicI64,
    piece_size: AtomicI64,
}

static SETTINGS: Settings = Settings {
    nthreads: AtomicI64::new(-1),
    max_ahead: AtomicI64::new(BLOSC2_PREFETCH_MAX_AHEAD_DEFAULT),
    piece_size: AtomicI64::new(BLOSC2_PREFETCH_PIECE_SIZE_DEFAULT),
};

/// Read-ahead threads of all slices.
static THREADS: PerProcess<AtomicUsize> = PerProcess::new(|| AtomicUsize::new(0));

fn nthreads_of_env() -> i64 {
    let value = std::env::var("BLOSC_PREFETCH").ok();
    let nthreads = value.and_then(|value| value.trim().parse().ok());
    nthreads
        .filter(|nthreads| (1..=i64::from(BLOSC2_PREFETCH_MAX_NTHREADS)).contains(nthreads))
        .unwrap_or(0)
}

fn nthreads() -> i64 {
    let known = SETTINGS.nthreads.load(Ordering::Relaxed);
    if known >= 0 {
        return known;
    }
    let found = nthreads_of_env();
    // Somebody may set it just now.
    let set =
        SETTINGS
            .nthreads
            .compare_exchange(known, found, Ordering::Relaxed, Ordering::Relaxed);
    set.map_or_else(|now| now, |_| found)
}

/// Like `blosc2_init` in C, which takes a value from the environment and else changes nothing.
pub(crate) fn read_environment() {
    if let nthreads @ 1.. = nthreads_of_env() {
        blosc2_set_prefetch(nthreads as i32, 0, 0);
    }
}

/// Read ahead when slices of frames on disk are read. This is off by default. It also gets
/// switched on by the environment variable `BLOSC_PREFETCH`, set to a number of threads.
///
/// Without it, a slice reads one chunk after the other. With it, up to `nthreads` threads
/// read the next chunks while one is decompressed. This helps where one thread cannot use all
/// that the storage has to give: on network file systems most, and on SSDs. 4 threads are a
/// good start. A single hard disk only gets slower by it, as it has to move between the
/// chunks. It holds for [`Schunk`] and [`crate::b2nd::B2ndArray`] with contiguous and
/// sparse frames, for slices, orthogonal selections, single items and all data at once.
///
/// - `nthreads`: threads for each slice that is being read, 0 to switch it off. Slices that
///   several threads read at once have their own ones, up to
///   [`BLOSC2_PREFETCH_MAX_NTHREADS`] all together. They start when a read turns out to take
///   long, and end with the slice.
/// - `max_ahead`: most compressed bytes that a slice reads ahead, 0 for
///   [`BLOSC2_PREFETCH_MAX_AHEAD_DEFAULT`]. They are kept in memory. The chunks that are
///   being read come on top.
/// - `piece_size`: a larger part of a chunk is read by several threads if there are some
///   without work, 0 for [`BLOSC2_PREFETCH_PIECE_SIZE_DEFAULT`]. At least
///   [`BLOSC2_PREFETCH_MIN_PIECE_SIZE`].
///
/// Returns the number of threads from before, or a negative error code.
///
/// Differences from C-Blosc2: it works on Windows and for sparse frames, too, but not on
/// WebAssembly. `BLOSC_PREFETCH_POPULATE` has no effect, as frames are never mapped into
/// memory.
pub fn blosc2_set_prefetch(nthreads: i32, max_ahead: i64, piece_size: i64) -> i32 {
    let is_valid = (0..=BLOSC2_PREFETCH_MAX_NTHREADS).contains(&nthreads)
        && max_ahead >= 0
        && (piece_size == 0 || piece_size >= BLOSC2_PREFETCH_MIN_PIECE_SIZE);
    if !is_valid {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let or_default = |value, default| if value > 0 { value } else { default };
    let max_ahead = or_default(max_ahead, BLOSC2_PREFETCH_MAX_AHEAD_DEFAULT);
    let piece_size = or_default(piece_size, BLOSC2_PREFETCH_PIECE_SIZE_DEFAULT);
    SETTINGS.max_ahead.store(max_ahead, Ordering::Relaxed);
    SETTINGS.piece_size.store(piece_size, Ordering::Relaxed);
    let before = self::nthreads();
    SETTINGS
        .nthreads
        .store(i64::from(nthreads), Ordering::Relaxed);
    before as i32
}

/// Part of a file, and where its bytes go.
pub(crate) type Piece<'a> = (u64, &'a mut [u8]);
pub(crate) type ReadAt<'a> = dyn Fn(&mut [u8], u64) -> io::Result<()> + Sync + 'a;

/// How to read several parts of a file.
pub(crate) trait Reads {
    fn read(&self, pieces: Vec<Piece<'_>>, read_at: &ReadAt<'_>) -> io::Result<()>;
}

pub(crate) struct OneByOne;

impl Reads for OneByOne {
    fn read(&self, pieces: Vec<Piece<'_>>, read_at: &ReadAt<'_>) -> io::Result<()> {
        let mut pieces = pieces.into_iter();
        pieces.try_for_each(|(pos, buf)| read_at(buf, pos))
    }
}

/// Something that takes memory until it is used.
pub(crate) trait Weight {
    fn weight(&self) -> usize;
}

impl<T: Weight, U> Weight for (T, U) {
    fn weight(&self) -> usize {
        self.0.weight()
    }
}

impl<T: std::ops::Deref<Target = [u8]>> Weight for StoredChunk<T> {
    fn weight(&self) -> usize {
        match self {
            Self::Whole(chunk) => chunk.len(),
            Self::Part(part) => part.head().len(),
        }
    }
}

struct State<T> {
    /// First item that nobody has begun to read.
    next: usize,
    /// Items that are read but not used yet.
    done: BTreeMap<usize, T>,
    /// Bytes in them.
    held: u64,
    in_flight: u64,
    /// Bytes of the largest item so far.
    largest: u64,
    /// The slice is done, or failed.
    is_over: bool,
}

#[derive(Clone, Copy)]
struct Limits {
    nthreads: usize,
    max_ahead: u64,
    piece_size: usize,
    /// See [`FAST_READ`].
    fast_read: Duration,
}

/// One slice.
struct Ahead<T, F> {
    len: usize,
    fetch: F,
    limits: Limits,
    state: Mutex<State<T>>,
    /// An item is done.
    progress: Condvar,
    /// There is room for more items, or the slice is over.
    room: Condvar,
    /// Threads that this slice may still start.
    idle: AtomicUsize,
}

/// Stands for one running thread.
struct Permit<'a> {
    idle: &'a AtomicUsize,
    all: &'static AtomicUsize,
}

impl<'a> Permit<'a> {
    fn new(idle: &'a AtomicUsize) -> Option<Self> {
        let less = |n: usize| n.checked_sub(1);
        let more = |n| (n < BLOSC2_PREFETCH_MAX_NTHREADS as usize).then_some(n + 1);
        let order = Ordering::Relaxed;
        idle.fetch_update(order, order, less).ok()?;
        let all = THREADS.get();
        if all.fetch_update(order, order, more).is_err() {
            idle.fetch_add(1, order);
            return None;
        }
        Some(Self { idle, all })
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.all.fetch_sub(1, Ordering::Relaxed);
        self.idle.fetch_add(1, Ordering::Relaxed);
    }
}

fn wait<'a, T>(condvar: &Condvar, state: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    condvar
        .wait(state)
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl<T, E, F> Ahead<Result<T, E>, F>
where
    T: Weight + Send,
    E: Send,
    F: Fn(usize, &dyn Reads) -> Result<T, E> + Sync,
{
    fn work(&self) {
        /// Nobody may wait for a thread that is gone.
        struct Begun<'a, T, F>(&'a Ahead<T, F>);
        impl<T, F> Drop for Begun<'_, T, F> {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    lock_recovering(&self.0.state).is_over = true;
                    self.0.progress.notify_all();
                    self.0.room.notify_all();
                }
            }
        }
        let _begun = Begun(self);
        let mut state = lock_recovering(&self.state);
        loop {
            if state.is_over || state.next >= self.len {
                return;
            }
            let is_empty = state.in_flight == 0 && state.done.is_empty();
            let expected = (state.in_flight + 1).saturating_mul(state.largest);
            if !is_empty && state.held.saturating_add(expected) > self.limits.max_ahead {
                state = wait(&self.room, state);
                continue;
            }
            let idx = state.next;
            state.next += 1;
            state.in_flight += 1;
            drop(state);
            let item = (self.fetch)(idx, self);
            state = lock_recovering(&self.state);
            state.in_flight -= 1;
            let weight = weight_of(&item);
            state.held += weight;
            state.largest = state.largest.max(weight);
            state.done.insert(idx, item);
            self.progress.notify_one();
        }
    }

    /// Get an item in the thread of the slice, which asks for one after the other.
    fn take(&self, idx: usize, reads: &dyn Reads) -> Result<T, E> {
        let mut state = lock_recovering(&self.state);
        loop {
            if let Some(item) = state.done.remove(&idx) {
                state.held -= weight_of(&item);
                drop(state);
                self.room.notify_one();
                return item;
            }
            if state.next <= idx {
                state.next = idx + 1;
                drop(state);
                return (self.fetch)(idx, reads);
            }
            assert!(!state.is_over, "a read-ahead thread failed");
            state = wait(&self.progress, state);
        }
    }
}

fn weight_of<T: Weight, E>(item: &Result<T, E>) -> u64 {
    CHUNK_COST + item.as_ref().map_or(0, |item| item.weight() as u64)
}

impl<T: Send, F: Sync> Ahead<T, F> {
    /// Read `pieces` with the help of idle threads if reading is slow. `is_slow` is called
    /// as soon as this turns out.
    fn read_pieces(
        &self,
        pieces: Vec<Piece<'_>>,
        read_at: &ReadAt<'_>,
        mut is_known_slow: bool,
        is_slow: &dyn Fn(),
    ) -> io::Result<()> {
        let piece_size = self.limits.piece_size;
        let mut parts = Vec::with_capacity(pieces.len());
        for (pos, buf) in pieces {
            let positions = (pos..).step_by(piece_size);
            parts.extend(positions.zip(buf.chunks_mut(piece_size)));
        }
        let mut parts = parts.into_iter();
        while !is_known_slow || parts.len() < 2 {
            let Some((pos, buf)) = parts.next() else {
                return Ok(());
            };
            let start = Instant::now();
            read_at(buf, pos)?;
            if !is_known_slow {
                let fast = Duration::from_micros(buf.len() as u64 / FAST_BYTES_PER_MICRO);
                let fast = self.limits.fast_read.saturating_add(fast);
                if start.elapsed() > fast {
                    is_known_slow = true;
                    is_slow();
                }
            }
        }
        let count = parts.len();
        let parts = Mutex::new(parts);
        let read = || loop {
            let part = lock_recovering(&parts).next();
            let Some((pos, buf)) = part else {
                return Ok(());
            };
            if let Err(err) = read_at(buf, pos) {
                // The others have no use any more.
                lock_recovering(&parts).by_ref().for_each(drop);
                return Err(err);
            }
        };
        std::thread::scope(|scope| {
            let permits = std::iter::from_fn(|| Permit::new(&self.idle));
            let helpers: Vec<_> = permits
                .take(count - 1)
                .map_while(|permit| {
                    let help = move || {
                        let _permit = permit;
                        read()
                    };
                    spawn(scope, help)
                })
                .collect();
            let mut result = read();
            for helper in helpers {
                let helped = helper.join();
                result = result.and(helped.unwrap_or_else(|panic| {
                    std::panic::resume_unwind(panic);
                }));
            }
            result
        })
    }
}

/// `None` if the system has no more threads.
fn spawn<'scope, T: Send + 'scope>(
    scope: &'scope Scope<'scope, '_>,
    work: impl FnOnce() -> T + Send + 'scope,
) -> Option<std::thread::ScopedJoinHandle<'scope, T>> {
    let builder = std::thread::Builder::new().name("blosc2-read-ahead".into());
    builder.spawn_scoped(scope, work).ok()
}

/// In a thread that reads ahead.
impl<T: Send, F: Sync> Reads for Ahead<T, F> {
    fn read(&self, pieces: Vec<Piece<'_>>, read_at: &ReadAt<'_>) -> io::Result<()> {
        self.read_pieces(pieces, read_at, true, &|| {})
    }
}

/// In the thread of the slice.
struct Starter<'scope, 'env, T, F> {
    ahead: &'scope Ahead<T, F>,
    scope: &'scope Scope<'scope, 'env>,
    has_started: AtomicBool,
}

impl<'scope, T, E, F> Reads for Starter<'scope, '_, Result<T, E>, F>
where
    T: Weight + Send,
    E: Send,
    F: Fn(usize, &dyn Reads) -> Result<T, E> + Sync,
{
    fn read(&self, pieces: Vec<Piece<'_>>, read_at: &ReadAt<'_>) -> io::Result<()> {
        let has_started = self.has_started.load(Ordering::Relaxed);
        self.ahead
            .read_pieces(pieces, read_at, has_started, &|| self.start())
    }
}

impl<'scope, T, E, F> Starter<'scope, '_, Result<T, E>, F>
where
    T: Weight + Send,
    E: Send,
    F: Fn(usize, &dyn Reads) -> Result<T, E> + Sync,
{
    fn start(&self) {
        self.has_started.store(true, Ordering::Relaxed);
        let ahead = self.ahead;
        let left = ahead.len - lock_recovering(&ahead.state).next.min(ahead.len);
        let permits = std::iter::from_fn(|| Permit::new(&ahead.idle));
        for permit in permits.take(left) {
            let work = move || {
                let _permit = permit;
                ahead.work();
            };
            if spawn(self.scope, work).is_none() {
                break;
            }
        }
    }
}

/// Call `fetch` for the items `0..len` and `use_item` with each result, one after the other
/// in this thread. With read-ahead on, other threads may call `fetch` before. It should do
/// all reads from files through its last argument.
pub(crate) fn read_in_order<T, E, F>(
    len: usize,
    fetch: F,
    mut use_item: impl FnMut(usize, T) -> Result<(), E>,
) -> Result<(), E>
where
    T: Weight + Send,
    E: Send,
    F: Fn(usize, &dyn Reads) -> Result<T, E> + Sync,
{
    #[cfg(test)]
    if let Some(limits) = tests::FORCED.get() {
        return read_with_threads(limits, len, fetch, use_item);
    }
    let nthreads = match cfg!(target_family = "wasm") {
        // Neither threads nor a clock.
        true => 0,
        false => nthreads() as usize,
    };
    if nthreads == 0 {
        return (0..len).try_for_each(|idx| use_item(idx, fetch(idx, &OneByOne)?));
    }
    let max_ahead = SETTINGS.max_ahead.load(Ordering::Relaxed) as u64;
    let piece_size = SETTINGS.piece_size.load(Ordering::Relaxed);
    let limits = Limits {
        nthreads,
        max_ahead,
        piece_size: usize::try_from(piece_size).unwrap_or(usize::MAX),
        fast_read: FAST_READ,
    };
    read_with_threads(limits, len, fetch, use_item)
}

fn read_with_threads<T, E, F>(
    limits: Limits,
    len: usize,
    fetch: F,
    mut use_item: impl FnMut(usize, T) -> Result<(), E>,
) -> Result<(), E>
where
    T: Weight + Send,
    E: Send,
    F: Fn(usize, &dyn Reads) -> Result<T, E> + Sync,
{
    let ahead = Ahead {
        len,
        fetch,
        state: Mutex::new(State {
            next: 0,
            done: BTreeMap::new(),
            held: 0,
            in_flight: 0,
            largest: 0,
            is_over: false,
        }),
        progress: Condvar::new(),
        room: Condvar::new(),
        idle: AtomicUsize::new(limits.nthreads),
        limits,
    };
    /// Threads start no other item once this is dropped.
    struct End<'a, T, F>(&'a Ahead<T, F>);
    impl<T, F> Drop for End<'_, T, F> {
        fn drop(&mut self) {
            lock_recovering(&self.0.state).is_over = true;
            self.0.room.notify_all();
        }
    }
    let ahead = &ahead;
    std::thread::scope(|scope| {
        let _end = End(ahead);
        let reads = Starter {
            ahead,
            scope,
            has_started: AtomicBool::new(false),
        };
        (0..len).try_for_each(|idx| use_item(idx, ahead.take(idx, &reads)?))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::b2nd::{B2ndArray, B2ndMeta};
    use std::cell::Cell;

    thread_local! {
        /// Limits for slices of this thread.
        pub(super) static FORCED: Cell<Option<Limits>> = const { Cell::new(None) };
    }

    fn limits(nthreads: usize, max_ahead: u64, piece_size: usize) -> Limits {
        Limits {
            nthreads,
            max_ahead,
            piece_size,
            fast_read: FAST_READ,
        }
    }

    struct Item(usize);

    impl Weight for Item {
        fn weight(&self) -> usize {
            1 << 20
        }
    }

    fn sleep(millis: u64) {
        std::thread::sleep(Duration::from_millis(millis));
    }

    /// Reads that take long, as on a network.
    fn slow(buf: &mut [u8], pos: u64) -> io::Result<()> {
        sleep(3);
        for (byte, pos) in buf.iter_mut().zip(pos..) {
            *byte = pos as u8;
        }
        Ok(())
    }

    fn fetch(idx: usize, reads: &dyn Reads) -> Result<Item, Error> {
        let mut buf = [0; 8];
        reads.read(vec![(idx as u64, &mut buf)], &slow)?;
        Ok(Item(buf[0] as usize))
    }

    #[test]
    fn items_come_in_order_and_faster() {
        let start = Instant::now();
        let mut found = Vec::new();
        read_with_threads(limits(8, 1 << 30, 1 << 20), 100, fetch, |idx, item| {
            assert_eq!(idx, item.0);
            found.push(idx);
            Ok(())
        })
        .unwrap();
        assert!(found.into_iter().eq(0..100));
        // One by one they take 300.
        assert!(start.elapsed() < Duration::from_millis(250));
    }

    #[test]
    fn not_more_than_allowed_is_held() {
        let begun = AtomicUsize::new(0);
        let fetch = |idx: usize, reads: &dyn Reads| {
            begun.fetch_max(idx + 1, Ordering::SeqCst);
            fetch(idx, reads)
        };
        read_with_threads(limits(4, 3 << 20, 1 << 20), 60, fetch, |idx, _| {
            sleep(2);
            let begun = begun.load(Ordering::SeqCst);
            // At first the size is not known, so each thread begins one.
            assert!(begun <= idx + 7, "{idx}: {begun}");
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn an_error_ends_it() {
        for where_ in ["fetch", "use"] {
            let last = AtomicUsize::new(0);
            let fetch = |idx: usize, reads: &dyn Reads| {
                last.fetch_max(idx, Ordering::SeqCst);
                match idx {
                    20 if where_ == "fetch" => Err(Error::Invalid("no")),
                    _ => fetch(idx, reads),
                }
            };
            let result =
                read_with_threads(
                    limits(3, 5 << 20, 1 << 20),
                    10_000,
                    fetch,
                    |idx, _| match idx == 20 && where_ == "use" {
                        true => Err(Error::Invalid("no")),
                        false => Ok(()),
                    },
                );
            assert_eq!(result, Err(Error::Invalid("no")));
            assert!(last.load(Ordering::SeqCst) < 40);
        }
    }

    #[test]
    fn a_panic_does_not_leave_others_waiting() {
        let caller = std::thread::current().id();
        let was_other = AtomicBool::new(false);
        let fetch = |idx: usize, reads: &dyn Reads| {
            if idx > 5 && std::thread::current().id() != caller {
                was_other.store(true, Ordering::SeqCst);
                panic!("expected by the test");
            }
            fetch(idx, reads)
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            read_with_threads(limits(3, 1 << 30, 1 << 20), 50, fetch, |_, _| Ok(()))
        }));
        assert!(result.is_err());
        assert!(was_other.load(Ordering::SeqCst));
    }

    #[test]
    fn large_reads_are_divided() {
        let count = AtomicUsize::new(0);
        let read_at = |buf: &mut [u8], pos: u64| {
            count.fetch_add(1, Ordering::SeqCst);
            assert!(buf.len() <= 1000);
            match pos {
                7_000_000.. => Err(io::ErrorKind::UnexpectedEof.into()),
                _ => slow(buf, pos),
            }
        };
        let fetch = |idx: usize, reads: &dyn Reads| {
            let start = idx as u64 * 1_000_000;
            let (mut first, mut second) = (vec![0; 60_000], vec![0; 10]);
            let pieces = vec![(start, &mut first[..]), (start + 100_000, &mut second)];
            reads.read(pieces, &read_at)?;
            let expected = |pos: u64, bytes: &[u8]| (pos..).zip(bytes).all(|(p, &b)| p as u8 == b);
            assert!(expected(start, &first) && expected(start + 100_000, &second));
            Ok::<_, io::Error>(Item(idx))
        };
        let start = Instant::now();
        read_with_threads(limits(8, 1 << 30, 1000), 2, fetch, |_, _| Ok(())).unwrap();
        let together = start.elapsed();
        assert_eq!(count.load(Ordering::SeqCst), 2 * 61);
        // Some systems sleep much longer than they are asked to.
        let start = Instant::now();
        (0..2 * 61).for_each(|_| slow(&mut [0; 1000], 0).unwrap());
        assert!(together < start.elapsed() * 4 / 5);
        let result = read_with_threads(limits(8, 1 << 30, 1000), 9, fetch, |_, _| Ok(()));
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn fast_reads_start_no_threads() {
        let caller = std::thread::current().id();
        let other = AtomicUsize::new(0);
        let fetch = |idx: usize, reads: &dyn Reads| {
            let read_at = |_: &mut [u8], _| Ok(());
            reads.read(vec![(0, &mut [0; 8])], &read_at).unwrap();
            if std::thread::current().id() != caller {
                other.fetch_add(1, Ordering::SeqCst);
            }
            Ok::<_, Error>(Item(idx))
        };
        // The system can stop this thread at any time.
        let is_alone = |_| {
            read_with_threads(limits(8, 1 << 30, 1 << 20), 20, fetch, |_, _| Ok(())).unwrap();
            other.swap(0, Ordering::SeqCst) == 0
        };
        assert!((0..20).any(is_alone));
    }

    /// Do `read` without read-ahead, and with it as if the disk were slow.
    fn same_with_threads<T: PartialEq>(read: impl Fn() -> T) -> T {
        FORCED.set(None);
        let expected = read();
        for limits in [
            limits(1, 64 << 20, 1 << 20),
            limits(4, 64 << 20, 1 << 20),
            limits(16, 64 << 20, 64 << 10),
            limits(3, 1, 64 << 10),
            limits(8, 1 << 14, 1000),
        ] {
            FORCED.set(Some(Limits {
                fast_read: Duration::ZERO,
                ..limits
            }));
            assert!(expected == read());
        }
        FORCED.set(None);
        expected
    }

    fn noise(len: usize) -> Vec<u8> {
        let mut state = 1u64;
        let numbers = (0..len.div_ceil(4)).flat_map(|_| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            ((state >> 37) as u32).to_le_bytes()
        });
        numbers.take(len).collect()
    }

    fn array(shape: [i64; 3], chunk: [i32; 3], block: [i32; 3], cparams: CParams) -> B2ndArray {
        let meta = B2ndMeta::new(shape.into(), chunk.into(), block.into(), "<i4", 0).unwrap();
        let cparams = CParams {
            typesize: 4,
            ..cparams
        };
        B2ndArray::zeros(meta, cparams, DParams::default()).unwrap()
    }

    /// `array` in a contiguous and in a sparse frame.
    fn stored(array: &B2ndArray, dir: &Path) -> [PathBuf; 2] {
        let paths = [dir.join("array.b2nd"), dir.join("array")];
        array.schunk.to_file(paths[0].to_str().unwrap()).unwrap();
        array.save_sframe(&paths[1]).unwrap();
        paths
    }

    /// Like `test_b2nd_prefetch.c`.
    #[test]
    fn slices_are_the_same() {
        const SLICES: [([i64; 3], [i64; 3]); 5] = [
            ([0, 0, 0], [40, 50, 61]),
            ([11, 21, 17], [19, 39, 31]),
            ([3, 7, 9], [37, 44, 58]),
            ([39, 49, 60], [40, 50, 61]),
            ([0, 30, 0], [40, 50, 30]),
        ];
        let dir = tempfile::tempdir().unwrap();
        for (clevel, nthreads) in [(5, 1), (5, 4), (0, 1)] {
            let cparams = CParams {
                compcode: BLOSC_LZ4,
                clevel,
                nthreads,
                ..Default::default()
            };
            let mut array = array([40, 50, 61], [10, 20, 16], [5, 8, 8], cparams);
            // The chunks behind that are only marks in the index.
            let data = noise(40 * 30 * 61 * 4);
            let stop = [40, 30, 61];
            array.set_slice(&[0, 0, 0], &stop, &data).unwrap();
            let base = dir.path().join(format!("{clevel} {nthreads}"));
            std::fs::create_dir(&base).unwrap();
            for path in stored(&array, &base) {
                let stored = B2ndArray::open(&path).unwrap();
                let lazy = LazySchunk::open_with(&path, 0, StdioParams::default()).unwrap();
                for (start, stop) in SLICES {
                    let slice = same_with_threads(|| stored.get_slice(&start, &stop).unwrap());
                    assert!(slice == array.get_slice(&start, &stop).unwrap());
                    let selection: Vec<Vec<i64>> = (0..3)
                        .map(|dim| (start[dim]..stop[dim]).collect())
                        .collect();
                    let selected =
                        same_with_threads(|| stored.select_orthogonal(&selection).unwrap());
                    assert!(slice == selected);
                }
                let all = array.schunk.decompress_all().unwrap();
                assert!(all == same_with_threads(|| stored.schunk.decompress_all().unwrap()));
                assert!(all == same_with_threads(|| lazy.decompress_all().unwrap()));
                for (start, len) in [(0, 10), (7919 * 4, 80_000), (12_799, 2), (0, all.len())] {
                    let expected = &all[start..start + len];
                    let slice = || stored.schunk.get_slice(start, len).unwrap();
                    assert!(expected == same_with_threads(slice));
                    assert!(expected == same_with_threads(|| lazy.get_slice(start, len).unwrap()));
                }
                let coords: Vec<i64> = (0..300)
                    .map(|i| i * 7919 % (all.len() as i64 / 4))
                    .collect();
                let items = array.schunk.get_sparse_items(&coords).unwrap();
                let read = || stored.schunk.get_sparse_items(&coords).unwrap();
                assert!(items == same_with_threads(read));
                assert!(items == same_with_threads(|| lazy.get_sparse_items(&coords).unwrap()));
            }
        }
    }

    #[test]
    fn parts_of_large_chunks_are_the_same() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            ..Default::default()
        };
        let shape = [20, 256, 192];
        let mut array = array(shape, [16, 128, 128], [8, 32, 32], cparams);
        let data = noise(20 * 256 * 192 * 4);
        array.set_slice(&[0, 0, 0], &shape, &data).unwrap();
        let dir = tempfile::tempdir().unwrap();
        for path in stored(&array, dir.path()) {
            let stored = B2ndArray::open(&path).unwrap();
            for (start, stop) in [
                ([2, 30, 40], [18, 220, 170]),
                ([0, 100, 0], [20, 256, 100]),
                ([3, 0, 0], [4, 256, 192]),
            ] {
                let slice = same_with_threads(|| stored.get_slice(&start, &stop).unwrap());
                assert!(slice == array.get_slice(&start, &stop).unwrap());
            }
        }
    }

    #[test]
    fn several_threads_read_at_once() {
        let mut array = array([40, 50, 61], [10, 20, 16], [5, 8, 8], CParams::default());
        let data = noise(40 * 50 * 61 * 4);
        let shape = [40, 50, 61];
        array.set_slice(&[0, 0, 0], &shape, &data).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = stored(&array, dir.path())[0].clone();
        let shared = B2ndArray::open(&path).unwrap();
        std::thread::scope(|scope| {
            for i in 0..6 {
                let (shared, path, data) = (&shared, &path, &data);
                scope.spawn(move || {
                    let own = B2ndArray::open(path).unwrap();
                    let array = if i % 2 == 0 { shared } else { &own };
                    let slice = || array.get_slice(&[0, 0, 0], &shape).unwrap();
                    assert!(*data == same_with_threads(slice));
                });
            }
        });
    }

    #[test]
    fn empty_arrays_can_be_read() {
        let array = array([5, 0, 3], [5, 0, 3], [5, 0, 3], CParams::default());
        let dir = tempfile::tempdir().unwrap();
        for path in stored(&array, dir.path()) {
            let stored = B2ndArray::open(&path).unwrap();
            let selection = [vec![0, 4], vec![], vec![1]];
            let read = || stored.select_orthogonal(&selection).unwrap();
            assert!(same_with_threads(read).is_empty());
            let read = || stored.get_slice(&[0, 0, 0], &[5, 0, 3]).unwrap();
            assert!(same_with_threads(read).is_empty());
        }
    }

    #[test]
    fn damaged_chunks_are_errors() {
        let mut array = array([100, 10, 10], [10, 10, 10], [5, 5, 5], CParams::default());
        let shape = [100, 10, 10];
        array.set_slice(&[0, 0, 0], &shape, &noise(40_000)).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = &stored(&array, dir.path())[0];
        let mut bytes = std::fs::read(path).unwrap();
        // The header of a chunk in the middle.
        let start = bytes.len() / 2 - 2000;
        bytes[start..start + 4100].fill(0xff);
        std::fs::write(path, bytes).unwrap();
        let stored = B2ndArray::open(path).unwrap();
        assert!(same_with_threads(|| stored.get_slice(&[0, 0, 0], &shape)).is_err());
        assert!(same_with_threads(|| stored.get_slice(&[0, 0, 0], &[10, 10, 10])).is_ok());
    }

    #[test]
    fn settings_are_checked() {
        assert_eq!(blosc2_set_prefetch(-1, 0, 0), BLOSC2_ERROR_INVALID_PARAM);
        assert_eq!(blosc2_set_prefetch(257, 0, 0), BLOSC2_ERROR_INVALID_PARAM);
        assert_eq!(blosc2_set_prefetch(1, -1, 0), BLOSC2_ERROR_INVALID_PARAM);
        assert_eq!(blosc2_set_prefetch(1, 0, 4096), BLOSC2_ERROR_INVALID_PARAM);
        let before = blosc2_set_prefetch(3, 1 << 20, 1 << 16);
        assert!(before >= 0);
        assert_eq!(blosc2_set_prefetch(before, 0, 0), 3);
    }
}
