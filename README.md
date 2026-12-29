# blosc2-pure-rs

A pure Rust implementation of the [Blosc2](https://www.blosc.org/) high-performance compression library, providing both a CLI tool and a library API.

Blosc2 is a block-oriented compressor optimized for binary data such as numerical arrays, tensors, and structured formats. It applies a filter pipeline (shuffle, bitshuffle, delta) before compression to exploit data patterns, then compresses with one of several codecs.

**Beware that translation is immature technology. Check that this crate works on your data to avoid data loss**

* 2026-12-28: Now follows C-Blosc2 commit `9f8723d1`, two commits after 3.10.1. New: the Blizz codec, files that are changed in place, file locking, read-ahead. See [What is new](#what-is-new)
* 2026-08-01: CI added
* 2026-06-21: Tested on new zstd
* 2026-06-14: More audit. Possibly converged. Some differences in speed stem from dependencies that need to be fixed
* 2026-06-02: Further audit
* 2026-05-20: New audit approach - many smaller(?) issues fixed, but further auditing needed 
* 2026-05-19: Another audit pass with fixes
* 2026-04-27: Synthetic in-memory benchmarks were broadly comparable to, or faster than, C-Blosc2 on the default benchmark workload. Later real-data CLI checks show similar RSS but load-sensitive wall-clock timings; benchmark your own workload.
* 2026-04-22: Ready for testing, passing current battery of tests. But be vigilant that errors may still remain; report if possible

## This is an LLM-mediated faithful translation, not the original code

* You can [see how we approach translations here](https://github.com/henriksson-lab/rustification)
* In short, we mostly agree with [this manifesto](https://rewrites.bio/)
* **Check the original GitHub pages for information about the package**. This README is kept sparse on purpose. It is not meant to be the primary source of information.
* Translations are not endorsed by the original authors unless otherwise noted. **Do not send bug
  reports to the original developers**. Use the Rust translation GitHub issues page instead.
* If this is scientific code and you use it for your research:
  * Please cite the original authors
  * Behavior is not guaranteed to be the same as the original version. Be sure to specify the git commit hash of the Rust translation
  * If you like our translations, feel free to also cite [our preprint](https://doi.org/10.48550/arXiv.2608.13029)

## Which C-Blosc2 this follows

C-Blosc2 commit [`9f8723d1`](https://github.com/Blosc/c-blosc2/commit/9f8723d1) of 2026-12-21, two commits after release 3.10.1. Before that it was
`22e744e0`, seven commits after 3.0.0.rc1. [`docs/upstream-migration/commits.tsv`](docs/upstream-migration/commits.tsv) says for each of the 551
commits in between whether it was ported. Files can be exchanged with C-Blosc2 in both directions, but **do not use the Delta
filter if C-Blosc2 before 3.4.1 has to read your files**: it can return wrong data without an error. See
[`COMPATIBILITY.md`](docs/upstream-migration/COMPATIBILITY.md).

## What is new

- **Blizz**, a codec for numbers that chooses its own filters
- **Files of any size can be edited**: chunks stay on disk, and a change writes only what is new
- **File locking** like C-Blosc2, for several programs that use a file at the same time
- **Less reading**: slices read only the blocks they need, and threads can read ahead
- **One error type**, `Error`, with variants and the error code of C
- New functions: `Schunk::create`, `begin_updates` and `end_updates`, `compact`, `lock`, `insert_buffer`, `flush`, `refresh`, `chunk_range`, `get_sparse_items`, `B2ndArray::select_sparse` and `read_slice_into`, single blocks of
  variable-length chunks, and chunks that C-Blosc 1.x can read
- BloscLZ 2.7.2, and automatic block sizes like in current C-Blosc2

Code for earlier versions needs small changes, see [Changes of the API](docs/upstream-migration/COMPATIBILITY.md#changes-of-the-api).

## Features

- **6 high-level codecs**: BloscLZ and Blizz (ported from C), LZ4, LZ4HC, Zlib, Zstd — all pure Rust
- **4 high-level filters**: Shuffle, Bitshuffle, Delta, Truncated Precision
- **Plugin codec/filter IDs**: Lower-level constants and registration APIs support NDLZ, ZFP, BYTEDELTA, INT_TRUNC, NDCELL, and NDMEAN paths.
- **Frame format**: Compatible with C-Blosc2 `.b2frame` files and sparse directories (read and write)
- **Large files**: `Schunk`, `B2ndArray` and `LazySchunk` load compressed chunks on demand, and files are changed in place
- **File locking**: Optional, with the same lock files as C-Blosc2
- **Partial reads**: Slices read only the blocks they need from large chunks
- **Read-ahead**: `blosc2_set_prefetch` or the environment variable `BLOSC_PREFETCH=<threads>` let threads read the next chunks of a slice, for network file systems and SSDs. Off by default, as in C-Blosc2
- **VL-block chunks**: Pure-Rust variable-length block chunks with split/block decompression
- **Multi-threaded**: Bounded per-call Rayon scheduling for block-level and super-chunk chunk-level work
- **Zstd dictionaries**: Per-chunk dictionary training with C/Rust-compatible dictionary chunks
- **CLI**: Compress and decompress files (optional `cli` feature)
- **Library API**: In-memory compression with `Schunk` container

## Current Limitations

- B2ND arrays have up to 16 dimensions, as in C-Blosc2. Array operations are tested against a simple dense model rather than by a port of every C-Blosc2 B2ND test.
- NDMEAN cannot restore blocks that are smaller than its cell in the first dimension and larger in a later one. C-Blosc2 writes such arrays but cannot read them; here writing them is an error, unless no chunk needs the filter for reading.
- As in C-Blosc2, writing gives an error for NDCELL with elements over 255 bytes, and for NDMEAN with elements that are not 4 or 8 bytes.
- Views with added dimensions change the block shape that plugins see. Such views of ZFP arrays, and of some NDCELL and NDMEAN arrays, give errors when read; those of NDLZ arrays can be read but usually not written. C-Blosc2 gives wrong data for some ZFP views.
- C-Blosc2 can write a wrong blocksize into a chunk if it is given a blocksize of at least the data size, and that size is not a multiple of the typesize. Such chunks are usually errors here with "Invalid block stream length". C-Blosc2 reads them correctly if all bytes are the same, and otherwise often wrongly.
- As in C-Blosc2, NDLZ needs two-dimensional arrays with elements of one byte, unless each block is split into one stream per byte of the element (`BLOSC_ALWAYS_SPLIT`). Otherwise writing fails with "Codec compression failed".
- NDLZ with blocks of a few bytes can fail with "Codec compression failed" for a chunk that C-Blosc2 stores uncompressed.
- `blosc2 decompress` needs a regular file as input, since it reads frames at several positions. Pipes are refused, also as `/dev/stdin`; `blosc2 compress` accepts them.
- Zlib at compression level 9 can be several times slower than C-Blosc2; 3 to 17 times were seen for 4-byte elements. The time is spent in the zlib-rs crate. Levels up to 8 are not affected.
- Dynamic plugin loading is not a current goal. In-process Rust codec/filter registration is supported, and the built-in global plugin paths for NDLZ, ZFP, BYTEDELTA, INT_TRUNC, NDCELL, and NDMEAN are implemented via lower-level APIs/constants rather than the high-level `Codec`/`Filter` CLI enum. Other C global plugins are not implemented.

Default Cargo features statically enable the ported C global plugin algorithms:
`plugin-ndlz`, `plugin-bytedelta`, `plugin-int-trunc`, `plugin-ndcell`,
`plugin-ndmean`, and `plugin-zfp`. Disabling default features keeps the IDs/API constants visible
but leaves those built-in algorithms unavailable. There is no dynamic plugin
loader.
- The `*_c` helpers are Rust-shaped C-name compatibility adapters, not `extern "C"` ABI exports. Full C ABI compatibility would require a separate pointer-ownership and struct-layout layer.
- These parts of the C API have no counterpart:
  - Own functions for files (`blosc2_register_io_cb`), tuners (`blosc2_register_tuner`) and own thread pools (`blosc2_set_threads_callback`).
  - Files mapped into memory (`BLOSC2_IO_FILESYSTEM_MMAP`, `blosc2_stdio_mmap`, `BLOSC_PREFETCH_POPULATE`). If another process cuts a mapped file, the kernel
    kills the reader, and memory that others can change is no valid `&[u8]`. C-Blosc2 has mapping off by default too; there it made slices of cached files 1.0 to
    1.5 times faster than its default. For slow storage there is `blosc2_set_prefetch`.
  - `blosc2_decompress_ctx`, `blosc2_getitem_ctx` and `blosc2_vlblock_get_nbytes_ctx` for a lazy chunk. Use the functions of `Schunk` or `LazySchunk`.
  - The environment variables `BLOSC_TRACE`, `BLOSC_INFO`, `BTUNE_TRADEOFF` and `BLOSC_MAX_CACHED_READERS`.
- B2ND does not currently model C's internal `chunk_cache_s`; this is treated as a performance gap rather than a correctness requirement until profiling shows otherwise.
- Rust-generated frames target format compatibility with C-Blosc2, not byte-for-byte identical output for every offsets chunk or special-value encoding strategy.

## Large files, and several programs

A `Schunk` or `B2ndArray` that is opened from a file or a sparse directory reads only the index and the metadata. Chunks are read when they are used.
Changes are written at once and in place: only the new chunks, the index and the metadata, however large the file is.

```rust
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::schunk::{Schunk, StdioParams, Storage};

let dir = tempfile::tempdir().unwrap();
let path = dir.path().join("data.b2frame");
let params = StdioParams { locking: true };
let storage = Storage { contiguous: true, params };
let mut writer = Schunk::create(&path, CParams::default(), DParams::default(), storage).unwrap();
writer.append_buffer(&[1; 1000]).unwrap();
writer.append_buffer(&[2; 1000]).unwrap();

// Another handle of the file, as if it was in another program
let mut reader = Schunk::open_with(&path, 0, params).unwrap();

writer.set_slice(500, &[3; 1000]).unwrap();
writer.append_buffer(&[4; 1000]).unwrap();
writer.flush().unwrap(); // on the disk now, also after a power failure

assert_eq!(reader.get_slice(499, 2).unwrap(), [1, 3]);
assert_eq!(reader.nchunks(), 2); // totals and metalayers need refresh()
assert!(reader.refresh().unwrap());
assert_eq!(reader.nchunks(), 3);

// Many small changes are written together
writer.begin_updates().unwrap();
for nchunk in 0..3 {
    writer.update_buffer(nchunk, &[nchunk as u8; 1000]).unwrap();
}
writer.end_updates().unwrap();
```

**Many small changes.** Each change writes the index of all chunks, which has megabytes for a million chunks. Between `begin_updates()` and `end_updates()`,
changes are collected and the index is written once. The changes stay in memory until then, or until there are about 48 MB of new chunks. If writing fails, those
that were not written yet are undone. The error is `Error::UpdatesLost`, with the reason inside. With locking, others wait until the end. A schunk cannot be
saved over its own file in between.

**If the program is killed** during a change, the file has the old or the new version; changes with more than 48 MB of new compressed chunks are done in parts,
each of which is complete. There is no such promise after a power failure, unless `flush()` was called after the last change.

**Several programs.** **If one program writes all the time, set `BLOSC_LOCKING=1` in all of them.** Without locking, opening the file and reading much of it
at once often give errors then, as the file changes in between. In general, turn on locking if one program changes a file that others have open, in all of them: with `StdioParams { locking: true }`, or for all
files with the environment variable `BLOSC_LOCKING=1`. C-Blosc2 since 3.2.0 uses the same lock files, called `data.b2frame.b2lock`, or `.b2lock` in a sparse directory.

- Locking is off by default, as in C-Blosc2, and only protects from programs that use it too.
- Without it, a `Schunk` or `B2ndArray` shows the version that it knows until `refresh()` or its next change. If a chunk was overwritten, reading it is an error.
- Without it, a `LazySchunk` of a contiguous file gives `Error::Changed` for every chunk after any change by another program with this crate, also after an append.
  `refresh()` goes on with the present version, see the example below.
- Without it, changes by C-Blosc2 can go unnoticed, and reading can give wrong data without an error.
- `lock()` gives a guard that keeps others out, to do several things as one.
- There is no time limit for waiting. If a program needs the locks of several files, it should always take them in the same order.
- Use the same path everywhere: programs that open a file through different links do not lock each other out.
- C-Blosc2 does not support locking on NFS. On Linux it may work there; it was not tested.
- WebAssembly has no locks.

A reader that follows a growing file, with or without locking, refreshes and tries again:

```rust
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::schunk::Schunk;
use blosc2_pure_rs::Error;

let dir = tempfile::tempdir().unwrap();
let path = dir.path().join("growing.b2frame");
let mut writer = Schunk::new(CParams::default(), DParams::default());
writer.append_buffer(&[1; 1000]).unwrap();
writer.to_file(&path).unwrap();
let mut reader = Schunk::open_lazy_frame(&path).unwrap();

// In another program
let mut writer = Schunk::open(&path).unwrap();
writer.append_buffer(&[2; 1000]).unwrap();

let mut next = 0;
while next < 2 {
    reader.refresh().unwrap();
    while next < reader.nchunks() {
        match reader.decompress_chunk(next) {
            Ok(data) => {
                assert_eq!(data, vec![next as u8 + 1; 1000]);
                next += 1;
            }
            // The file has changed since `refresh()`
            Err(Error::Changed(_)) => break,
            Err(err) => panic!("{err}"),
        }
    }
    // Wait a little here if there was nothing new
}
```

**After `fork()`**, a child process can go on using this crate. It gets new threads, and has none of the locks of its parent.

**Free space.** Space of replaced and deleted chunks is used again by later changes. With long random editing, 2 to 10% of the file stayed unused, and
more if it has few chunks (17 to 19% with 300 chunks). `cbytes` and `frame_len` include this space. `compact(max_bytes)` closes the gaps
and makes the file shorter, in as many steps as you like, which helps after deleting a lot. C-Blosc2 reads
and changes such files, but does not use the space again. If it replaces a chunk by one of another size, it moves everything behind it.

**When a file cannot be changed in place.** Some changes need a new file for the whole frame, for example if metalayers are added, or if other data
follow the frame and leave no room. This is an error if the frame has more than 64 MB, or if the file has other hard links.

**Sparse directories.** On Unix, only new chunks and the index are written. On other systems this holds for appended chunks and above 64 MB; other changes write
the whole directory again. A replaced chunk gets a new file, and the old one is removed when nothing in this process uses it any more. In another process,
reading a removed chunk is an error until `refresh()`. Programs with this crate also lock the index file while they change a directory (Unix only), and get an error
if that lock is not free after about 10 seconds. C-Blosc2 does not know that lock, so use `BLOSC_LOCKING=1` together with it.

**Windows.** After somebody else changed a frame, an older handle can give a "frame was changed" error where it still reads the old chunks on Unix. Open the frame
again, or use `refresh()`. Use locking if several processes change the same frame.

**Slow storage.** `blosc2_set_prefetch` or the environment variable `BLOSC_PREFETCH=4` lets four threads read the next chunks of a slice. This helps on network
file systems and SSDs, and makes a single hard disk slower. It is off by default.

[`LARGE-FILES.md`](docs/upstream-migration/LARGE-FILES.md) has the design and measurements with a file of 1 TB.

## Installation

Package name on crates.io: `blosc2-pure-rs`

Library crate name in Rust code: `blosc2_pure_rs`

CLI binary name: `blosc2` (enable the `cli` feature)

```bash
# Library dependency
cargo add blosc2-pure-rs

# CLI tool
cargo install blosc2-pure-rs --features cli
```

## CLI Usage

The CLI is intentionally a raw file-to-frame tool: `compress` reads an input
file as bytes and writes a Blosc2 frame, while `decompress` reads a Blosc2 frame
and writes raw bytes. B2ND arrays, sparse frames, metadata editing, dictionary
management, VL-block editing, and plugin registration are library API workflows
rather than CLI subcommands.

The CLI's `--codec` and `--filter` flags use the high-level `Codec` and
`Filter` parser enums, so they accept only the built-in names listed below.
NDLZ and plugin filter IDs require lower-level library APIs such as explicit
`CParams` constants or registration.

Compression and decompression accept ordinary platform paths for input and
output, including non-UTF-8 paths on Unix. Use separate input and output files.
Compression reads and compresses the first input chunk before replacing the destination.
Both commands write directly to the destination, so a later failure can leave partial output.

### Compress

```bash
blosc2 compress input.bin output.b2frame
blosc2 compress input.bin output.b2frame --codec zstd --clevel 9
blosc2 compress input.bin output.b2frame -c lz4 -l 5 -t 4 -f shuffle
blosc2 compress floats.bin floats.b2frame -c zstd -l 7 -t 4 -b 262144 --chunksize 4194304 --splitmode forward
blosc2 compress floats.bin floats-trunc.b2frame -f truncprec --filter-meta 16 -t 4
blosc2 compress input.bin dict.b2frame -c zstd --use-dict
```

Options:
- `-c, --codec`: Compression codec (`blosclz`, `lz4`, `lz4hc`, `zlib`, `zstd`, `blizz`). Default: `blosclz`
- `-l, --clevel`: Compression level (0-9). Default: `9`
- `-t, --typesize`: Element type size in bytes. Default: `1`
- `-b, --blocksize`: Explicit block size in bytes (`0` = automatic). Default: `0`
- `--chunksize`: Input bytes per frame chunk. Default: `1000000`.
- `-s, --splitmode`: Split mode (`always`, `never`, `auto`, `forward`). Default: `forward`
- `-n, --nthreads`: Number of threads. Default: `4`
- `-f, --filter`: Filter (`nofilter`, `shuffle`, `bitshuffle`, `delta`, `truncprec`). Default: `shuffle`
- `--filter-meta`: Filter metadata byte. For `truncprec`, this is the retained precision in bits. Default: `0`
- `--use-dict`: Enable codec dictionary training for supported codecs (`lz4`, `lz4hc`, `zstd`). Default: disabled.

`blizz` runs without a filter unless one is given, because it chooses filters itself; other filters than `nofilter` are an error.

Chunk-size guidance: keep the default for general file compression unless you have workload-specific measurements showing a better setting.

## Real-data Rust vs C-Blosc2 benchmarks

**These results are older than the update to C-Blosc2 `9f8723d1`.** Since then BloscLZ, the shuffle filters, the automatic
block sizes and the LZ4 levels have changed, in both libraries.

Original benchmark baseline: the C-Blosc2 source was commit
`22e744e03c9e` (`git describe`: `v3.0.0.rc1-7-g22e744e0`).

Latest rerun for the rustification benchmark roll-up: 2026-07-14 at Rust repo
commit `ac69a07b19679b3eefcc1e7ab8a3da5a47a8a18a`, using the quick
C-Blosc2 matrix over staged publish-local manifest inputs. All 384 trial rows
completed with status `ok`; the aggregate excludes pairs where one wall time
rounded to zero and reports mean C/Rust speedup 0.90x and mean Rust/C RSS ratio
1.31 across 94 comparable nonzero paired rows. The raw rows are tracked in
`pres_rustification/benchmarks/blosc2-rs.tsv`.

Use `tools/bench_against_c_blosc2.py` to compare this Rust CLI against original
C-Blosc2 on real files. The harness measures process wall time and max RSS with
`/usr/bin/time`, verifies decompressed bytes with SHA-256, and writes
`results.csv` plus `summary.md`.

```bash
tools/bench_against_c_blosc2.py \
  --manifest tools/bench_real_manifest.example.toml \
  --profile quick
```

The script builds `target/release/blosc2` with the `cli` feature and builds a
small C helper from `tools/c_blosc2_file_bench.c`. It uses
`c-blosc2/build-ref/blosc/libblosc2.a` when present, otherwise it attempts a
local CMake build of the C-Blosc2 source in `c-blosc2/`, which is not part of this repository. Pass `--rust-bin` or
`--c-helper` to benchmark prebuilt binaries.

Profiles:
- `quick`: small smoke matrix over `blosclz`, `lz4`, `zstd`, shuffle/no-filter, dictionary-enabled LZ4/Zstd shuffle cases, and 1/4 threads.
- `publish`: broader real-data matrix over all built-in codecs, core filters, levels, split modes, chunk sizes, and dictionary-enabled LZ4/LZ4HC/Zstd cases.
- `full`: larger matrix intended for overnight/local investigation.

Manifest format:

```toml
[[dataset]]
name = "float32_signal"
path = "fixtures/real/float32_signal.bin"
typesizes = [4]

[[dataset]]
name = "fastq"
path = "fixtures/real/sample.fastq"
typesizes = [1]
```

CSV rows include dataset, implementation (`rust` or `c`), mode (`compress` or
`decompress`), frame producer (`rust`, `c`, or `self` for compression), codec,
filter, dictionary mode, type size, thread count, chunk size, compressed size,
ratio, wall time, max RSS, throughput, verification status, process status, and
failure classification with captured stdout/stderr. Decompression rows cover
both self-roundtrips and cross-decompression of Rust-produced frames with C and
C-produced frames with Rust. The harness only attempts Rust-on-C-frame
cross-decompression after C's own self-roundtrip for that frame succeeds, so
C reference frame failures are not double-counted as Rust compatibility
failures.

### Decompress

```bash
blosc2 decompress output.b2frame restored.bin
blosc2 decompress output.b2frame restored.bin --nthreads 2
```

Options:
- `-n, --nthreads`: Override the thread count stored in the frame.

### Verify roundtrip

```bash
blosc2 compress myfile.dat myfile.b2frame -c zstd -l 9
blosc2 decompress myfile.b2frame myfile.restored
diff myfile.dat myfile.restored
```

## Library Usage

### Compress and decompress a buffer

```rust
use blosc2_pure_rs::compress::{compress, decompress, CParams};
use blosc2_pure_rs::constants::*;

let data: Vec<u8> = (0..10000u32)
    .flat_map(|i| i.to_le_bytes())
    .collect();

let cparams = CParams {
    compcode: BLOSC_LZ4,
    clevel: 5,
    typesize: 4,
    filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
    ..Default::default()
};

let chunk = compress(&data, &cparams).unwrap();
let restored = decompress(&chunk).unwrap();
assert_eq!(data, restored);
```

### Reuse an output buffer for fast decompression

For hot decompression paths, especially when chunks are effectively stored rather than compressed,
prefer the destination-buffer API so the caller owns the output allocation:

```rust
use blosc2_pure_rs::compress::{compress, decompress_into, decompress_into_with_threads, CParams};
use blosc2_pure_rs::constants::*;

let data: Vec<u8> = (0..10000u32)
    .flat_map(|i| i.to_le_bytes())
    .collect();

let cparams = CParams {
    compcode: BLOSC_BLOSCLZ,
    clevel: 5,
    typesize: 4,
    filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
    nthreads: 4,
    ..Default::default()
};

let chunk = compress(&data, &cparams).unwrap();
let mut restored = vec![0u8; data.len()];
let written = decompress_into(&chunk, &mut restored).unwrap();
assert_eq!(written, data.len());
assert_eq!(restored, data);

let written = decompress_into_with_threads(&chunk, &mut restored, 4).unwrap();
assert_eq!(written, data.len());
assert_eq!(restored, data);
```

`nthreads` has no effect when the calling thread is a rayon worker, for example inside a
`par_iter` loop or a `ThreadPool::install`: the call then runs serially on that thread. In a
loop this is usually the faster choice too. For a single large buffer, make the call from
outside the rayon pool to get block-level threading.

### Chunk metadata and item slicing

```rust
use blosc2_pure_rs::compress::{chunk_sizes, compress, getitem, CParams};
use blosc2_pure_rs::constants::*;

let data: Vec<u8> = (0..100u32)
    .flat_map(|i| i.to_le_bytes())
    .collect();
let chunk = compress(
    &data,
    &CParams {
        compcode: BLOSC_LZ4,
        clevel: 5,
        typesize: 4,
        filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
        ..Default::default()
    },
)
.unwrap();

let (nbytes, cbytes, blocksize) = chunk_sizes(&chunk).unwrap();
assert_eq!(nbytes, data.len());
assert_eq!(cbytes, chunk.len());
assert!(blocksize > 0);

let items_10_to_19 = getitem(&chunk, 10, 10).unwrap();
assert_eq!(items_10_to_19, data[10 * 4..20 * 4]);
```

### Multi-chunk container (Schunk)

```rust
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::Schunk;

let cparams = CParams {
    compcode: BLOSC_ZSTD,
    clevel: 5,
    typesize: 8,
    nthreads: 4,  // multi-threaded compression
    filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
    ..Default::default()
};

let mut schunk = Schunk::new(
    cparams,
    DParams {
        nthreads: 4,
        ..Default::default()
    },
);

// Append data in chunks
let data: Vec<u8> = (0..100000u64)
    .flat_map(|i| i.to_le_bytes())
    .collect();

for chunk_start in (0..data.len()).step_by(100_000) {
    let chunk_end = (chunk_start + 100_000).min(data.len());
    schunk.append_buffer(&data[chunk_start..chunk_end]).unwrap();
}

// Save to file, here in a temporary directory (`tempfile` crate)
let dir = tempfile::tempdir().unwrap();
let path = dir.path().join("data.b2frame");
schunk.to_file(&path).unwrap();

// Read back
let schunk2 = Schunk::open(&path).unwrap();
let restored = schunk2.decompress_chunk(0).unwrap();

let mut restored_into = vec![0u8; 100_000];
let written = schunk2.decompress_chunk_into(0, &mut restored_into).unwrap();
assert_eq!(written, 100_000);
assert_eq!(restored_into, restored);

// Look at a compressed chunk without copying it
let chunk = schunk2.chunk(0).unwrap();
let (nbytes, cbytes, _blocksize) = chunk.sizes().unwrap();
assert_eq!(nbytes, 100_000);
assert_eq!(cbytes, chunk.len());

// Or keep chunks on disk and read only what is needed
let lazy = Schunk::open_lazy_frame(&path).unwrap();
let part = lazy.get_slice(1024, 256).unwrap();
assert_eq!(part, data[1024..1024 + 256]);
```

### In-memory frames and slices

```rust
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::Schunk;

let mut schunk = Schunk::new(
    CParams {
        compcode: BLOSC_LZ4,
        clevel: 5,
        typesize: 1,
        ..Default::default()
    },
    DParams::default(),
);
schunk.append_buffer(b"example payload").unwrap();

let frame = schunk.to_contiguous_frame().unwrap();
let mut from_memory = Schunk::from_contiguous_frame(&frame).unwrap();

let first_bytes = from_memory.get_slice(0, 7).unwrap();
from_memory.set_slice(0, &first_bytes).unwrap();
let all_data = from_memory.decompress_all().unwrap();
assert_eq!(all_data, b"example payload");
```

### Blosc1-style wrappers

```rust
use blosc2_pure_rs::compress::{blosc1_compress, blosc1_decompress};
use blosc2_pure_rs::constants::*;

let data: Vec<u8> = (0..100u32)
    .flat_map(|i| i.to_le_bytes())
    .collect();
let mut compressed = vec![0u8; data.len() + blosc2_pure_rs::constants::BLOSC2_MAX_OVERHEAD];
let csize = blosc1_compress(5, BLOSC_SHUFFLE, 4, &data, &mut compressed).unwrap();

let mut restored = vec![0u8; data.len()];
let dsize = blosc1_decompress(&compressed[..csize], &mut restored).unwrap();
assert_eq!(dsize, data.len());
assert_eq!(restored, data);
```

## Benchmarks

These are local measurements, not universal truths. They are included to show the
current translation status on one machine and should be rerun for your own data,
compiler flags, CPU, storage, and call pattern.

All tables below are from June 2026 and **older than the update to C-Blosc2 `9f8723d1`**, see
[What is new](#what-is-new). They compare with C-Blosc2 `22e744e0` or the version in the `blosc2-rs` crate.

### Real-data CLI Check

Latest direct CLI checks from June 12, 2026 used a 60.3 MB real-data byte corpus
at `--nthreads 1`, default CLI compression settings, and compared:

```bash
target/release/blosc2 compress .tmp/real_bench/corpus.input out.rust.b2frame --nthreads 1
./c_compress_1t .tmp/real_bench/corpus.input out.c.b2frame
```

Both implementations produced decompressible frames with the same restored
SHA-256 for the original corpus. Rust-generated frame bytes are format-compatible
but not expected to match C frame bytes exactly.

The current practical result is:

| Implementation | Compressed size | Max RSS range | RSS vs C | Wall-clock range |
|----------------|----------------:|--------------:|---------:|-----------------:|
| C reference helper | 39.4 MB | 5.2-5.5 MiB | 1.00x | 2.48-4.33 s |
| Pure Rust CLI | 39.4 MB | 5.1-5.7 MiB | 0.93-1.10x | 2.15-4.74 s |

The machine was under variable load during this run, and C itself varied by more
than 70% between adjacent samples. Treat the table as an RSS/parity smoke check,
not as a stable throughput claim. The RSS ratio is Rust max RSS divided by C max
RSS, using the observed ranges above. Earlier unloaded samples on the same corpus
were much faster for both programs and showed Rust RSS near C while compression
remained the main area for tuning.

### Synthetic In-memory Comparison

These measurements were refreshed on June 12, 2026 from the checked-in comparison
examples and compare against
[`blosc2-rs`](https://crates.io/crates/blosc2-rs), which wraps the original C-Blosc2 library.

```bash
cargo run --release --example compare_blosc2_rs --features compare-blosc2-rs
cargo run --release --example bench_blosclz_gap --features _ffi
```

The workload is the examples' default 10 MiB `float32` signal-with-noise buffer at `clevel=5`
and `typesize=4`. Ratios are pure Rust speed divided by C-Blosc2 wrapper speed.

The Zstd rows below were re-measured on June 20, 2026 (20 iterations per case) after
switching the `zstd-pure-rs` dependency to the `0.1.2` crates.io release; the other rows
are from the June 12, 2026 run.

#### Full Comparison

| Case | Threads | Size pure/C | Compress pure/C (MB/s) | Compress ratio | Decompress pure/C (MB/s) | Decompress ratio |
|------|--------:|------------:|-----------------------:|---------------:|-------------------------:|-----------------:|
| BloscLZ, no filter | 1 | 10486432 / 10486432 | 1810.2 / 997.8 | **1.81x** | 10830.5 / 11200.4 | 0.97x |
| BloscLZ, shuffle | 1 | 8024160 / 8033115 | 907.5 / 665.5 | **1.36x** | 3505.9 / 5008.7 | 0.70x |
| LZ4, shuffle | 1 | 7823630 / 7823630 | 715.0 / 567.2 | **1.26x** | 2704.4 / 2680.0 | **1.01x** |
| Zstd, shuffle | 1 | 7259575 / 7259575 | 78.3 / 92.3 | 0.85x | 1345.3 / 1713.5 | 0.79x |
| BloscLZ, no filter | 4 | 10486432 / 10486432 | 1945.6 / 2066.7 | 0.94x | 15681.1 / 12500.8 | **1.25x** |
| BloscLZ, shuffle | 4 | 8024160 / 8033115 | 2138.8 / 2110.7 | **1.01x** | 7734.5 / 5812.7 | **1.33x** |
| LZ4, shuffle | 4 | 7823630 / 7823630 | 1688.9 / 1901.3 | 0.89x | 5455.1 / 3025.2 | **1.80x** |
| Zstd, shuffle | 4 | 7259575 / 7259575 | 271.6 / 333.5 | 0.81x | 4356.1 / 2134.1 | **2.04x** |

#### Focused BloscLZ Comparison

| Case | Size pure/C | Compress pure/C (MB/s) | Compress ratio | Decompress pure/C (MB/s) | Decompress ratio |
|------|------------:|-----------------------:|---------------:|-------------------------:|-----------------:|
| BloscLZ, no filter | 10486432 / 10485792 | 2019.9 / 2157.2 | 0.94x | 11091.0 / 10649.2 | **1.04x** |
| BloscLZ, shuffle | 8024160 / 8024160 | 828.5 / 848.0 | 0.98x | 3351.0 / 4850.5 | 0.69x |
| Unshuffle4 dispatch/scalar | n/a | n/a | n/a | 11652.8 / 5397.8 | **2.16x** |

Current reading:

- Pure Rust is faster than C-Blosc2 on the single-thread BloscLZ and LZ4 compression rows in this run, but four-thread compression is mixed.
- Four-thread decompression is currently strong for pure Rust in the synthetic comparison, especially LZ4 and Zstd shuffle. Single-thread BloscLZ shuffle decompression remains slower than C.
- Zstd compression remains the main weakness; profiling shows most time inside `zstd-pure-rs`'s core lazy compressor rather than this crate's block orchestration.
- Some rows are format-compatible but not byte-identical to C-Blosc2 because block scheduling and fallback choices can differ while preserving decoded bytes.
- All rows decode to identical bytes.
- For serious tuning, rerun individual cases with `BLOSC2_COMPARE_ITERS=...`, `BLOSC2_COMPARE_CASE=...`, and `BLOSC2_COMPARE_THREADS=...`.

### Blizz

Blizz is for numbers. It looks at each block and chooses between shuffle, bit shuffle and byte differences, so set `typesize` and no filters:

```rust
use blosc2_pure_rs::compress::{compress, decompress, CParams};
use blosc2_pure_rs::constants::*;

let data: Vec<u8> = (0..10000u32).flat_map(|i| i.to_le_bytes()).collect();
let cparams = CParams {
    compcode: BLOSC_BLIZZ,
    typesize: 4,
    filters: [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS],
    ..Default::default()
};
let chunk = compress(&data, &cparams).unwrap();
assert_eq!(decompress(&chunk).unwrap(), data);
```

Filters, prefilters, dictionaries, split blocks and Blosc1 chunks are errors with Blizz. **C-Blosc2 before 3.10 cannot read it.** C-Blosc2 calls its
version 1.0.0beta1, so the format may still change there.

## Codec Comparison

| Codec | Speed | Compression | Best for |
|-------|-------|-------------|----------|
| BloscLZ | Fast | Moderate | General purpose |
| Blizz | Not measured here | Not measured here | Numbers, if all readers have C-Blosc2 3.10 or this crate |
| LZ4 | Fastest | Moderate | Speed-critical |
| LZ4HC | Slow | Good | High-compression LZ4 variant (pure Rust) |
| Zlib | Slow | Good | Compatibility with zlib/deflate users |
| Zstd | Moderate | Best | Storage-critical |

## Building

The default `plugin-zfp` feature requires Rust 1.89 or newer.
Cargo fetches the pinned `lz4-pure-rs` and `zstd-pure-rs` revisions from GitHub on the first build.

```bash
cargo build --release                              # Library only
cargo build --release --features cli               # Library + CLI
cargo build --release --no-default-features --features cli,zlib-miniz
                                                   # Use the miniz_oxide-backed fallback instead
```

For benchmarks, compile with native CPU optimizations:

```bash
RUSTFLAGS="-C target-cpu=native" cargo build --release --features cli
```

To reproduce the direct crates.io comparison against `blosc2-rs`:

```bash
cargo run --release --example compare_blosc2_rs --features compare-blosc2-rs
```

The default zlib backend is `flate2` with the `zlib-rs` backend. That keeps the default build
Rust-first and avoids adding native zlib or zlib-ng requirements. If you need the older
fallback for comparison or troubleshooting, build with
`--no-default-features --features zlib-miniz` instead. When zlib/deflate compatibility is not
required, prefer LZ4 for speed or Zstd for stronger compression.

## Testing

The full test suite cross-checks against C-Blosc2 via FFI and requires cmake,
libclang, and C-Blosc2 sources. The `_ffi` feature uses `BLOSC2_C_SOURCE_DIR`
when set, or the repo-local `c-blosc2/` directory otherwise. Packaged crates do
not vendor that C source tree. The sources should be of the version named [above](#which-c-blosc2-this-follows); with
others, some comparisons are skipped.

```bash
BLOSC2_C_SOURCE_DIR=/path/to/c-blosc2 cargo test --all-features
cargo test --all-features
cargo test --lib --all-features
cargo clippy --all-targets --all-features -- -D warnings
```

## License

BSD 3-Clause

## Citing

If you use our translation, we recommend that you also cite the precise version you use. If you link to [crates.io](http://crates.io), you can cite the version number;
but if you link to our Git repository, for reproducibility, it is better that you provide the URL to the repository and the git hash (Github lists it high up on the page as 7 letters, under the Code button, e.g. '21751cd')

In addition, we appreciate if you cite the paper below describing the translation approach:

> Johan Henriksson. Static analysis-guided agentic AI translation enables Rust as a full stack bioinformatics language. arXiv:2608.13029, 2026. https://doi.org/10.48550/arXiv.2608.13029
