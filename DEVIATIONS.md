# Deviations from C-Blosc2

- Format: 1
- Upstream: C-Blosc2 3.10.2.dev, commit 9f8723d180f3
- Audited: 2027-01-02, unknown number of rounds
- Not covered: small differences in error codes, which C functions have no counterpart (see "Current Limitations" in the README), and byte equality of compressed data beyond what the tests compare

Collected on 2027-01-02, after the port had been hardened, from `docs/upstream-migration/COMPATIBILITY.md`, the README and the
code. It was compiled by an AI model and has not been checked by a person. Differences that correct a bug of C-Blosc2 are in
`UPSTREAM_BUGS.md` only.

### BLOSC2-D001: Files are changed without risk for the old version
- Reason: safety
- Output: content
- Upstream: overwrites the index and moves chunks in place; if the process is killed or a write fails, the frame can be damaged
- Here: writes new chunks and a new index into free space, then switches with one small write; the old or the new version remains

Files therefore have gaps and a different order of chunks. C can read them. `compact()` removes the gaps. Large changes are done in parts, each of them complete.

### BLOSC2-D002: Updates in a group are written at the end
- Reason: safety
- Output: none
- Upstream: `blosc2_schunk_begin_updates` still writes each change, and the end closes the gaps
- Here: `end_updates` writes all changes at once; if that fails they are undone, with `Error::UpdatesLost`

### BLOSC2-D003: Changes by others are seen later without locking
- Reason: performance
- Output: none
- Upstream: looks at the file before most reads
- Here: a handle shows them after `refresh()` or its own next change

With `BLOSC_LOCKING=1` both follow the changes of others.

### BLOSC2-D004: Changed file is an error for lazy reading
- Reason: safety
- Output: none
- Upstream: reads whatever is at the old place of the chunk
- Here: `LazySchunk` of a contiguous file gives `Error::Changed` until `refresh()`

### BLOSC2-D005: Sparse frames have one more lock
- Reason: safety
- Output: none
- Upstream: no lock on the index file without locking
- Here: a lock on the index file while it is changed, which C does not know

### BLOSC2-D006: Flush works for sparse frames
- Reason: feature
- Output: none
- Upstream: only contiguous frames
- Here: also sparse frames

### BLOSC2-D007: Reading ahead
- Reason: performance
- Output: none
- Upstream: asks for data ahead on Linux, for contiguous frames
- Here: threads read the data themselves, only if reads turn out to be slow; also on Windows and for sparse frames

### BLOSC2-D008: Compression libraries are Rust crates
- Reason: portability
- Output: content
- Upstream: C versions of LZ4, LZ4HC, Zstd, zlib and ZFP
- Here: Rust versions of them; compressed bytes can differ, the data do not

Zlib at level 9 can be 3 to 17 times slower. Each version reads what the other writes.

### BLOSC2-D009: Threads inside a rayon pool
- Reason: performance
- Output: none
- Upstream: uses the number of threads that was asked for
- Here: a call from a rayon worker thread does all work in that thread

### BLOSC2-D010: No C interface
- Reason: unsupported
- Output: none
- Upstream: C library, with user I/O, tuners, thread callbacks, mapped files, plugins in shared libraries and trace messages
- Here: Rust library without these; functions with C names are Rust functions

### BLOSC2-D011: Damaged or unusable chunks are refused on writing
- Reason: safety
- Output: none
- Upstream: writes a chunk of repeated values with 0 bytes, which it cannot read
- Here: an error

### BLOSC2-D012: NDLZ with very small blocks can fail
- Reason: unsupported
- Output: content
- Upstream: stores the chunk without compression
- Here: "Codec compression failed" for blocks of a few bytes

### BLOSC2-D013: Tables as large as the data
- Reason: safety
- Output: content
- Upstream: if the table of blocks has exactly the size of the data, the filters still run and their errors are returned
- Here: stores the chunk without compression, as C does for larger tables
