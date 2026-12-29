# Compatibility

What to know when files go between this version, the version before the migration (commit `372328d`, 2026-12-27) and
C-Blosc2, and what changes for programs that use this crate: [bytes](#changed-bytes), [behaviour](#changed-behaviour), [API](#changes-of-the-api). "Current C" is commit `9f8723d1` (2026-12-21). Only known problems are listed.

## In short

- **Files without the DELTA filter** are read correctly by all versions, except for the few cases under "Other differences".
- **Files with DELTA** written here are read correctly by this version, `372328d` and current C. **C 3.1.5 and older can
  return wrong data without an error.** The faults are in C; its history says they are gone from C 3.4.1 on.
- **C 3.1.5 and older also write damaged files** if DELTA is one of three or more filters. No version can repair them.
- **Files with the Blizz codec** need this version or C 3.10.
- Apart from these cases, older versions can read what this version writes, although the bytes are often different.

If C before 3.4.1 has to read your files, do not use DELTA.

## DELTA

Tested with random data: 21 combinations of filters, 5 codecs, item sizes from 1 to 32 bytes. The tables count the 1169
cases in which a chunk has a whole number of items.

### Whole chunks that were read wrong

| Reader | written by `372328d` | written by this version | written by current C |
|---|---|---|---|
| this version, `372328d`, current C | 0 | 0 | 0 |
| C 3.1.5, 1 thread | 0 | 0 | 0 |
| C 3.1.5, 4 threads | 93-102 | 145-170 | 154-161 |
| C before 3.0 (`22e744e0`), 1 thread | 289 | 426 | 426 |

- All wrong reads that we looked at were silent.
- With 4 threads the result of C 3.1.5 changes from run to run: it uses the first block before it is complete.
- `22e744e0` reads whole chunks correctly if DELTA comes before SHUFFLE, the usual order. It is wrong if DELTA comes after
  SHUFFLE, BITSHUFFLE or BYTEDELTA.

### Parts of chunks that were read wrong

| Reader | what | written by `372328d` | written by this version | written by current C |
|---|---|---|---|---|
| C 3.1.5 | some items (`getitem`) | 415 | 549 | 549 |
| C 3.1.5 | some blocks (a mask without the first block) | 376 | 512 | 512 |
| `22e744e0` | some items | 530 | 688 | 688 |

### Why more than before
Files of this version are misread as often as those of current C, and more often than those of `372328d`. That version
stored a chunk without filters if DELTA was the last filter and the data did not compress; now it is stored with
filters, as C does. The message of commit `05483df` says that C reads any order of filters since `df9ea679` and `6f83c66f`.
That is only true for current C: `6f83c66f` is from 2026-10-30 and first in C 3.4.1, and parts of chunks needed `a164a532`
and `5901e68b` as well (C 3.4.0).

### Written by C

| Writer | chunks that no newer reader gets right |
|---|---|
| `22e744e0` | 536 of 1169 |
| C 3.1.5 | 248 of 1169, all with three or more filters |
| current C | 0 |

If a chunk ends with a part of an item, current C also loses data when it writes with DELTA: 153 of all 1500 cases, for every
reader.

## Other differences

- **BYTEDELTA, chunk ends with a part of an item**: written here, C 3.1.5 returns wrong data. Current C is right. Of the 1500
  cases above, 90 were wrong (66 if written by `372328d`).
- **SHUFFLE, chunk ends with a part of an item**: `22e744e0` got 3 of 79 wrong.
- **Sparse frames (directories) that are small and were changed often**: `372328d` could give chunks numbers that C 3.0 and
  later refuses with an error. This version reads them, and writes numbers that C accepts.
- **Command line, input of exactly one or more whole chunks**: `372328d`, like old C, put an empty chunk at the end.
  C 3.0 and later refuses to open such a file. This version does not write that chunk.
- **NDCELL with cells of 128 to 255 items**: `372328d` refuses them with an error.
- **Chunks of variable-length blocks that are marked as stored raw** are refused with an error. We never wrote any.
- **LZ4 below level 9**: the bytes differ from those of `372328d` and have the size that C 3.1.5 gives, at most 1.4% larger
  than before. All versions read them.

## Changed bytes

The same data and parameters can give other compressed bytes than with `372328d`. Do not compare compressed files or their
checksums between versions; compare the data.

| What | Change | Commit |
|---|---|---|
| BloscLZ | encoder of version 2.7.2 instead of 2.5.3 | `f58dee6` |
| LZ4, level 1 to 8 | the level sets the speed again: faster, larger | `0009557` |
| LZ4 and LZ4HC with a dictionary | 4 bytes of the dictionary; it was damaged slightly before, as in C before 3.5.0 | `8aa72de` |
| Automatic block size | smaller blocks for BloscLZ and LZ4 with several threads. **The bytes now depend on `nthreads`**, as in C | `5c9c2c4` |
| Items above 255 bytes | other block sizes, as the header stores such items as single bytes | `5c9c2c4` |
| DELTA as the last filter, data that do not compress | stored with filters | `05483df` |
| Chunks for C-Blosc 1.x (`BLOSC_BLOSC1_COMPAT`) | written new. The old ones had the version of Blosc2, and could have contents that Blosc1 cannot read | `ac0020b` |
| Contiguous frames that were edited | can have unused space between chunks, and a list of it before the trailer. C ignores both | `a41e12a`, `fbad3c9` |
| Sparse frames that were edited | other numbers of chunk files | `625e2a4`, `4f058da` |

To get the same block size for any number of threads, set `blocksize`.

Versions since `680ccb7` use LZ4 1.11.1 instead of 1.10.0. That changes the bytes of LZ4, and of LZ4HC at level 10 and above. The format is the same.

## Changed behaviour

**Files**
- A `Schunk` or `B2ndArray` opened from a file reads chunks when they are used. So a damaged chunk is an error when it is read, not when the file is opened.
- It keeps a contiguous file open, and needs the file as long as it exists.
- A contiguous file is changed in place. Before, most changes put a new file in its place, and hard links and programs that had the old one open kept the old data. Now they see the change.
- Every change starts from what is in the file. Before, the last writer overwrote changes by others.
- If a file was removed, changing it is an error. It is not made again.
- `cbytes` and `frame_len` of a file include its unused space, as in C.
- Changes of more than 48 MB of compressed chunks are done in parts, and are not atomic as a whole.
- A frame of more than 64 MB is never written again as a whole. Changes that need this are errors.
- `Schunk::cbytes` and `nbytes` only tell. Setting them has no effect on the file.

**Environment variables**
- New: `BLOSC_LOCKING`, `BLOSC_PREFETCH`.
- `BLOSC_BLOSC1_COMPAT` also works together with `BLOSC_NOLOCK`.

**Errors**
- Array metadata that contradict the super-chunk are refused when the array is opened.
- More wrong arguments are errors: a number of threads that is not valid (it changes nothing now), a negative number of items, chunks of
  variable-length blocks that say they are stored raw, cells of NDCELL and NDMEAN beyond their limits.
- Many error codes of the C-style functions are now those of C. A chunk number out of range is `BLOSC2_ERROR_INVALID_PARAM` everywhere.
  `b2nd_open_c` for a file that is missing or damaged gives `BLOSC2_ERROR_FAILURE`, a lock that fails `BLOSC2_ERROR_LOCK`, a frame that cannot be opened
  for its metalayers `BLOSC2_ERROR_FILE_OPEN`, and an array whose chunk or block shape changed `BLOSC2_ERROR_DATA`.
  B2ND functions pass on the code for chunks that cannot be compressed, instead of `BLOSC2_ERROR_INVALID_PARAM`.
- The texts of errors changed in places. Look at the variant of `Error` or at `code()`.
- After an error, the destination of a compression can have any content.

**Other**
- After `fork()`, the child gets new thread pools. Before, it could wait forever.
- A prefilter is not used for VL-metalayers any more. It changed their content before.
- Slices without items touch no chunks, and `b2nd_get_slice_nchunks` accepts a stop after the end, as in C.
- `blosc2_schunk_get_slice_nchunks` stops at the last chunk. C counts on.

### Different from C on purpose
- **Without locking, a handle shows changes by others only after `refresh()` or its own next change.** C looks at the file before most reads. This holds for `chunk_range()`
  and VL-metalayers too, and for VL-metalayers also with locking.
- **Without locking, a `LazySchunk` of a contiguous file gives `Error::Changed` after any change by another process of this crate, also an append,** until `refresh()`.
  The place of a chunk can have another chunk of the same size by then. C reads whatever is there.
- Without locking next to a program that writes all the time, opening and reading can often fail. Use `BLOSC_LOCKING=1`.
- A kill during a single change leaves the old or the new version, or whole parts of a large change.
- `end_updates` writes all changes at once; before that they are only known to the handle that makes them. C writes each of them.
  If writing fails, those that were not written are undone, and the error is `Error::UpdatesLost`. Saving over the own frame before `end_updates` gives `Error::NotAllowed`.
- `flush()` also works for sparse frames.
- `b2nd_refresh` follows a new shape. If the chunk or block shape changed, it is an error.
- Read-ahead threads read the data themselves, only when reads turn out to be slow. They also work on Windows and for sparse frames.
- Errors that only closing a file would give are not seen. `flush()` finds them.

### Not ported
Functions of C that are missing are in the [README](../../README.md#current-limitations): own functions for files, tuners and threads, mapped files, and lazy chunks
for functions that decompress a chunk. Of the changes in C since `22e744e0`, these are missing too:

- Writing array slices without a buffer for each chunk, and touching new memory before threads fill it (`1aae9481`). Its reads are ported for several
  threads. For writes there still is a buffer, but the threads fill it together. This is about speed.
- Bitshuffle leaves out bit planes that are constant only as a whole, not up to the place where they change (`ccca6ad4`). This is about speed.
- BloscLZ has portable code instead of that for ARM NEON (`9f72da1d`, `84eca99e`). Its speed on ARM was not measured.
- The state of LZ4 is not used again, and the calling thread does no share of the work (`bd4f49c0`, `fd14eee7`). We measured both, and gains came with losses.
- Trace messages, and plugins in shared libraries.
- Not every test of C was ported. `commits.tsv` tells where a commit had tests that we left out.

## Changes of the API

Compared with `372328d`. There is no compatibility layer.

**`update_chunk` has a new meaning with nearly the same arguments.** Replace all calls by `update_buffer` first, then
`replace_compressed_chunk` by `update_chunk`. A call that was forgotten still compiles, and gives an error when it runs, unless the data look like a chunk.

| Before | Now |
|---|---|
| `Schunk::update_chunk(n, data)` | `update_buffer(n, data)`, as in C |
| `Schunk::replace_compressed_chunk(n, chunk)` | `update_chunk(n, chunk)`, as in C |
| `Schunk::replace_compressed_chunk_owned` | `update_compressed_chunk_owned` |
| `Schunk::update_compressed_chunk_c` | `update_chunk_c` |
| `Schunk::write_contiguous_frame_file_len(path)` | `write_contiguous_frame_path(path)` |
| errors `&'static str`, `String` and `std::io::Error` of `Schunk`, `LazySchunk`, `B2ndArray` and the functions with C names for them | `Error`. It has variants, `code()`, and `source()` for errors of the system, and turns into `std::io::Error` with `?`. Functions for single chunks still have `&'static str` |
| `blosc2_schunk_open`, `_open_c`, `_open_offset`, `_open_offset_c` give a `LazySchunk` | a `Schunk`, as in C. `blosc2_schunk_open_lazy` gives a `LazySchunk` |
| `blosc2_schunk_new(cparams, dparams)` with a status code | the same with `storage: Option<&B2ndStorage>`, and a `Result`. `blosc2_schunk_new_c` has the status code |
| `blosc2_schunk_copy(schunk, cparams, dparams)`, and `_copy_c` | the same with `storage: Option<&B2ndStorage>` |
| `B2ndStorage` | new field `params: StdioParams`. Use `..Default::default()` |
| paths as `&str` in `Schunk::open`, `to_file`, `blosc2_schunk_open`, `blosc2_schunk_to_file` | any `AsRef<Path>` |
| field `Schunk::chunks` | `chunk(n)`, `chunks()`, `chunk_header(n)`. To change chunks, use the methods of `Schunk` |
| `compressed_chunk_bytes(n)`, `compressed_chunk_bytes_owned(n)`, `compressed_chunk_view(n)` of `Schunk` | `chunk(n)`. It gives `ChunkBytes`, which can be used like `&[u8]` and shares the memory |
| `blosc2_schunk_get_chunk_ref` | `blosc2_schunk_get_chunk`, which gives `ChunkBytes` |
| `to_contiguous_frame()`, `chunk_offsets()`, `b2nd_to_cframe`, `blosc2_schunk_to_buffer_vec` | the same, but they return a `Result`, since reading a chunk can fail |
| `blosc2_schunk_get_slice_nchunks`, `blosc2_get_slice_nchunks`, `b2nd_get_slice_nchunks` | the same, with an `i64` as the first value |
| `append_`, `insert_` and `update_compressed_chunk_owned(Vec<u8>)` | also take `ChunkBytes`. A plain `vec.into()` as the argument no longer compiles |
| `CParams` | new field `prefilter_full_write`. Use `..Default::default()` |
| `BLOSC2_MAX_DIM` (8) | `B2ND_MAX_DIM` (16) |
| `BLOSC_LAST_CODEC` was 6 | 7, because Blizz is codec 6 |
| `schunk::frame::read_frame`, `write_frame`, `read_sframe_dir` and the like | gone; use `Schunk::open`, `to_file`, `open_lazy_frame` |

The new functions are listed in the README under "What is new".

## Not tested
- Changing files on network file systems, and running on big-endian machines. The tests without C also run on Windows, except those for changes of small sparse frames in place and for old handles, which work differently there.
- A power failure.
- C versions between 3.1.5 and current C were not run with the files of the DELTA tests. That 3.4.1 has all corrections is from the history of C.
