# blosc2-pure-rs

A pure Rust implementation of the [Blosc2](https://www.blosc.org/) high-performance compression library, providing both a CLI tool and a library API.

Blosc2 is a block-oriented compressor optimized for binary data such as numerical arrays, tensors, and structured formats. It applies a filter pipeline (shuffle, bitshuffle, delta) before compression to exploit data patterns, then compresses with one of several codecs.

**Beware that translation is immature technology. Check that this crate works on your data to avoid data loss**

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

## Features

- **6 high-level codecs**: BloscLZ and Blizz (ported from C), LZ4, LZ4HC, Zlib, Zstd — all pure Rust
- **4 high-level filters**: Shuffle, Bitshuffle, Delta, Truncated Precision
- **Plugin codec/filter IDs**: Lower-level constants and registration APIs support NDLZ, ZFP, BYTEDELTA, INT_TRUNC, NDCELL, and NDMEAN paths.
- **Frame format**: Compatible with C-Blosc2 `.b2frame` files (read and write)
- **Lazy frame reads**: File-backed `LazySchunk` loads compressed chunks on demand
- **Partial reads**: Slices read only the blocks they need from large chunks
- **Read-ahead**: `blosc2_set_prefetch` or the environment variable `BLOSC_PREFETCH=<threads>` let threads read the next chunks of a slice, for network file systems and SSDs. Off by default, as in C-Blosc2
- **VL-block chunks**: Pure-Rust variable-length block chunks with split/block decompression
- **Multi-threaded**: Bounded per-call Rayon scheduling for block-level and super-chunk chunk-level work
- **Zstd dictionaries**: Per-chunk dictionary training with C/Rust-compatible dictionary chunks
- **CLI**: Compress and decompress files (optional `cli` feature)
- **Library API**: In-memory compression with `Schunk` container

## Current Limitations

- B2ND arrays have up to 16 dimensions, as in C-Blosc2. Array operations are tested against a simple dense model rather than by a port of every C-Blosc2 B2ND test.
- Changes to a `Schunk` or `B2ndArray` opened from a file or a sparse directory are written back at once. Files are changed in place, so only new chunks, the index and the metadata are written, however large the file is. Other hard links to the file show the change, like with C-Blosc2. A new file for the whole frame is only needed in few cases, such as when other data follow the frame and leave no room; this is an error if the file has more than 64 MB or other hard links. A file or directory without the permission to write to it is not changed. `LazySchunk` is read-only.
- In a sparse directory, only new and changed chunks and the index file are written on Unix. Chunks stay in their files, and opening does not read them. An updated chunk gets a new chunk ID, so a `Schunk` or `B2ndArray` that was opened before in the same process can go on reading its old chunks, whose files are removed after that. In another process, and for a `LazySchunk`, reading a removed chunk is an error; `refresh` goes on with the present ones. On other systems this is only so for appended chunks and for more than 64 MB; every other change writes the whole directory again.
- Processes that change the same sparse directory use a lock on its index file (Unix only). A change gives an error if another process holds it for about 10 seconds. Without support for locks the whole directory is written, unless it has more than 64 MB. Some network file systems only lock out processes on the same machine. C-Blosc2 and older versions of this crate do not know the lock, so they must not change a directory at the same time.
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
- These parts of the C API have no counterpart: user-defined I/O (`blosc2_register_io_cb`), tuners (`blosc2_register_tuner`), and a custom thread pool (`blosc2_set_threads_callback`). Files are read and written with the Rust standard library.
- Frames are never mapped into memory, so `BLOSC2_IO_FILESYSTEM_MMAP`, `blosc2_stdio_mmap` and `BLOSC_PREFETCH_POPULATE` have no counterpart. If another process cuts a mapped file, the kernel kills the reader, and memory that others can change is no valid `&[u8]`. C-Blosc2 has mapping off by default too; there it made slices of cached files 1.0 to 1.5 times faster than its default. For slow storage there is `blosc2_set_prefetch`.
- A `Schunk` or `B2ndArray` opened from a contiguous frame keeps this file open as long as it exists, so `BLOSC_MAX_CACHED_READERS` has no counterpart. `LazySchunk` and sparse frames open files only while they read.
- B2ND does not currently model C's internal `chunk_cache_s`; this is treated as a performance gap rather than a correctness requirement until profiling shows otherwise.
- Rust-generated frames target format compatibility with C-Blosc2, not byte-for-byte identical output for every offsets chunk or special-value encoding strategy.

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

Chunk-size guidance: keep the default for general file compression unless you have workload-specific measurements showing a better setting.

## Real-data Rust vs C-Blosc2 benchmarks

Original benchmark baseline: the vendored `c-blosc2/` source is commit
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
local CMake build of the vendored `c-blosc2/` tree. Pass `--rust-bin` or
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
let path = path.to_str().unwrap();
schunk.to_file(path).unwrap();

// Read back
let schunk2 = Schunk::open(path).unwrap();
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
let lazy = Schunk::open_lazy_frame(path).unwrap();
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

## Codec Comparison

| Codec | Speed | Compression | Best for |
|-------|-------|-------------|----------|
| BloscLZ | Fast | Moderate | General purpose |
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
not vendor that C source tree.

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
