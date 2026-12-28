# Design S: editing contiguous frames of up to 1 TB in place

Written 2026-12-28, tested with a prototype. The prototype, a C test driver and the simulations are in `prototype/`.

Decided 2026-12-28: large edits switch every 64 MB of chunks; a large frame that has no room because other data follow it
gives an error instead of a rewrite. "Large" is over 64 MB for the new file, which can be set (`Options::rewrite_limit`).

Steps 1 to 9 and `compact()` are done, see "Order of steps". Step 6 is `src/schunk/frame_file/`, which `Schunk` uses for attached contiguous frames. Where it differs from the prototype, the text below describes the
Rust version. Its formats of the list and the marker have new magic numbers, so files of the prototype just count as files without a list.

## Answer
**It works.** All four conditions can be met:

1. An edit reads one or two chunk headers (32 bytes) and writes the chunk, the index and a small list of free space. It
   does not depend on the size of the data. At 1 TB and 1 million chunks: 0.24 MB written in total for one update.
2. If the process is killed, the file holds the old or the new version (tested, see "Crashes"). This does not cover a
   power failure unless `sync` is on.
3. Freed space is used again. Under long random editing 2-10% of the file stays unused, up to about 17% for small files.
4. C 3.1.5, 3.2.3, 3.3.3, 3.4.1, 3.5.0, 3.6.2, 3.9.2 and `9f8723d1` open, read and edit such files.

Three things in the first plan had to change:

- **Gaps cannot be found from the offsets, and reading all headers is too slow on a cold disk** (about 6 hours for a
  million chunks one by one, 1 hour with 32 at once). So we store a list of free space where C ignores it and drops
  it as soon as it edits the chunks.
- **Plain best fit makes the file grow without end.** The space behind the last chunk must only be used when nothing else fits.
- **C keeps its own faults on these files**: one update that changes a chunk's size still moves everything behind it, and a
  kill during that destroys the file. We cannot prevent that, it is the same for files made by C.

## What C requires (from frame.c, both versions)

| what | rule |
|---|---|
| Index (offsets chunk) | starts exactly at `header_len + cbytes` |
| Trailer | is the last thing in the frame: its length is in the last 25 bytes before `frame_len` |
| Between index and trailer | **anything**. C reads up to the trailer and gives it all to the decompressor, which uses the length in the chunk header. Index plus rest must be below 2 GB |
| Each offset | below `cbytes - 32`, and the chunk must end before `cbytes`. Any order, any gaps |
| `frame_len` | not more than the file has. What follows is ignored when reading |
| Number of chunks | from `nbytes / chunksize`; for variable chunks from the size of the index |
| `nbytes == 0` | the trailer is read at `header_len`, whatever else the header says |

So `cbytes` does not mean "compressed bytes" but "where the index is". Gaps count as data. C already makes such files: its
deletes leave gaps. Only `schunk->cbytes` and ratios computed from it look too large.

Not checked by C: overlaps, gaps, order, and `cbytes` against the sum of the chunks.

## Layout

    header | chunks and free space in any order | reserve (free) | index | free list | trailer | (spare)

- **Reserve**: about twice the largest chunk seen, never written, so it is a hole in the file. Appends go there.
  Without it, every append would leave a gap as large as the index.
- **Free list**, directly before the trailer:

      compressed pairs of u64 | "b2free\0\3" | count u32 | length of the pairs u32 | flags u32 (1 incomplete, 2 looked for more, 4 has readers) | 0 u32 | stamp 16 bytes | XXH64

  All numbers are little-endian. A pair is the distance from the end of the gap before, and the length. Flag 1: there can be
  gaps that are not listed. Flag 2: reading headers to find more was of no use. The hash covers
  a hash of `cbytes`, `header_len`, index and pairs, and the fields before it. The stamp is explained in "Knowing a version again". The space from the last chunk to the index
  is not listed, as it follows from the other fields. Gaps below 1/16 of the mean chunk are left out.
- **Spare**: only there after a kill, or if other data follow the frame. See "Data behind the frame".
- **`frame_len` is one more than before, modulo 4096.** Up to 4095 bytes before the index are used for that. Open readers
  in current C reload the index only if `frame_len` changed. In-place edits that keep the length would go unnoticed.

### Worked example
Four chunks of 4096 bytes, made by C (`ex.py`). Positions are relative to the end of the header (124 bytes).

    made by C    cbytes 9392    [0 chunk 0][1696 chunk 1][3496 chunk 2][7624 chunk 3][9392 index][9456 trailer] end 9491

    update chunk 1 with 2184 bytes: no gap is large enough, so it goes behind the present end
                 cbytes 17497   [0 chunk 0][1696 FREE][3496 chunk 2][7624 chunk 3][9392 free][9523 chunk 1][11707 reserve]
                                [17497 index][17561 list][17649 trailer] end 17684
                 writes in file positions: spare marker (9615, 32 bytes), file length 17808, chunk (9647, 2184 bytes),
                                 index+list+trailer (17621, 187 bytes), header (16, 31 bytes)

    update chunk 1 with 1296 bytes: fits where it was at first
                 cbytes 21594   [0 chunk 0][1696 chunk 1][2992 FREE][3496 chunk 2][7624 chunk 3][9392 reserve]
                                [21594 index][21658 list][21746 trailer] end 21781

    delete chunk 0: only an index is written, in unused space below the present one, then the file is cut
                 cbytes 17491   [0 FREE][1696 chunk][2992 FREE][3496 chunk][7624 chunk][9392 reserve]
                                [17491 index][17547 list][17651 trailer] end 17686

The old index is free after each switch and joins the reserve. So the index goes up and down between two or three places
and the file does not grow. In the 1 TB file the length went in a cycle of three over 20 edits.

## One edit

"Free" is what the present version does not use. What an edit frees is only free for the next one.

0. Compare header, end of the list (with the stamp), trailer and file identity with what we know. If they differ, somebody else changed
   the file: an error, and the caller reads the index again. If C wrote the frame last, there is no stamp; then the whole index is
   compared, and lengths and gaps that were known are forgotten. On Unix the file is locked (`flock`) during the edit, against other
   writers of this crate.
1. Read the 32-byte headers of the replaced or deleted chunk and of the chunk stored before it. Everything between the end
   of that neighbour and the start of the next stored chunk is free after the switch. This also finds gaps that were not listed.
2. Choose a place for the new chunk, see "Allocator". Special chunks (zeros, NaN, uninit) need none.
3. Choose a place for the index: the lowest one behind all chunks plus reserve that the present version does not use.
4. If something goes behind the present end: write the spare marker there, then set the file length.
5. Write the chunk.
6. Write index, list and trailer (one write).
7. **The switch: one write of the header bytes that differ.**
8. Cut the file at the new end, if no other data follow.

| edit | steps |
|---|---|
| update, insert, append | all; several chunks in one edit are possible, with one index |
| delete, reorder | without 2 and 5 |
| VL-metalayers | like reorder: the index is written again too, as the trailer must follow it |
| fixed metalayers (b2nd shape) | in the switch, together with new chunks. Same length only, as in C |
| delete the last chunk | the trailer must be at `header_len`. If the chunk lies there, it is moved first (two switches) |
| VL-metalayers of an empty frame | not possible in place, as there is only one place for them. Write a new file and rename; it is tiny |

Adding or removing a fixed metalayer changes `header_len`, on which all offsets depend. C refuses it once there are chunks.
We should do the same for file-backed frames, or it would be a rewrite of 1 TB.

### Knowing a version again
Between two edits we keep the lengths of chunks and the free space in memory. Header, index and list alone do not show that these are
still true: another process can replace a chunk several times until all of them are byte for byte as before, with a longer chunk in the
same place. So every version that we write gets a stamp of 16 bytes from random keys, process ID, time and a counter. It is at the end of the
list, and a list is always written, also an empty one. A frame without chunks has no list; its stamp is in the spare marker, which stays
behind the frame then (the file is 56 bytes longer than the frame). If such a frame is rewritten in front of other data there is no marker,
since another frame may be expected directly at its end; then we trust nothing, as after C.

Claim: if header, stamp and trailer are those that we know, no chunk has moved or grown since then.
- Our edits write a new stamp whenever chunks change, before the switch, and never an old one. So the last switch was the one that
  wrote this stamp. Only the metadata of a frame without chunks change without a new stamp, and they are in the header.
- C writes a new index with the trailer directly behind it whenever it changes, moves or reorders chunks. The end of the list is then not in
  front of the trailer any more, and nothing in C puts it back. Changes of metalayers keep the list and all chunks. They show in header or trailer.
  In a frame without chunks, a new chunk of C or at least its index overwrites the marker, and C cuts the file at the end of the frame.
- C 3.9 and later write chunks before the index in begin/end updates. If C is killed in between, the stamp is still there and the file is
  damaged by C. A chunk can then reach over the place of others that the old index has, but we take none of these places for free.
- An edit of ours that was killed or failed before its switch only wrote to free space.
- A copy of the file that is written back holds the chunks from when it had this stamp.

**Older versions that a process still reads.** Process A holds a snapshot of version 1 and switches to version 2. The chunks that only version 1
has are free for others, in the list, behind the last chunk or in front of the first one. If process B writes there and is killed before its switch, header and
stamp are still those of version 2, and A would take what B wrote for its own old chunk. So A sets a flag in the list ("has readers"). The first edit
of another process then puts a new stamp into the end of the list (48 bytes, in place), before it writes or cuts anything. A looks at the stamp
after each read, and gives an error from then on. For a frame without chunks, a file that goes on behind the marker is the flag, and the marker gets the stamp.
Leaving the gaps out of the list would not be enough: the space behind the last chunk is always free, and without a valid list the gaps are found
by the headers of chunks. It would also lose the space until `compact` when A is killed.

### The header write
- Bytes 16-46: `frame_len` (16-23), flags, `nbytes` (30-37), `cbytes` (39-46): 31 bytes. Up to byte 61 if the chunk size
  changes (fixed to variable). With b2nd, up to the end of the shape.
- Written by one `pwrite`. Linux checks for a kill only between pages, so a write inside one 4096-byte page is done or not
  done. (From knowledge of the kernel, plus the kill test; not proven for every file system.)
- **Not covered:** the range crosses a page. That happens if a frame starts at a file offset with
  `offset % 4096` between 4050 and 4079, or if the b2nd metalayer lies beyond the first page of the file. Then only a rewrite or
  a journal is safe. I propose to accept the risk and document it: the window is one copy of a few bytes.
- If the header is torn anyway (other systems, power failure), the frame is unreadable or shows wrong counts. Both indexes
  are still in the file, so a repair tool could be written. C has the same risk at each edit.
- An error from this write means "unknown": read the header again to find out which version is there.

### Power failure
Without `fsync` the disk may get the header before the index. Also, space freed by a version must not be used
before that version's header is on the disk. For full safety: `fdatasync` before and after step 7. Slow (two flushes per edit), so an option.
C's `flush` (M7) is the natural place for it.
After a failed flush the system does not try again and reports success the next time. So every later edit with `sync` is refused until all
handles of the file in this process are closed.

### Data behind the frame
C cuts the file at the end of the frame on each edit, and so destroys other frames behind it (seen in both versions). We must not.
But after a kill there may be left-overs of ours. The spare marker tells the difference: 56 bytes
`"b2spare\3" | frame_len | size of the file before | end of the spare space | stamp | hash`, at the end of the frame. Both sizes count from the
start of the frame.

- Nothing behind the frame, or a valid marker and the file has one of its two sizes, or the file ends within the marker: ours, may grow.
  The size before allows a new marker where the file cannot be cut (Windows, or chunks there that a handle still reads).
- Otherwise other data follow. The frame may use its own free space, up to the marker's end. If that is not enough: an error or,
  up to 64 MB, a rewrite of the file. **This is the one case where an edit can still cost the whole file.**
- Left-overs are cut off before the next marker is written, else a second kill could make them look foreign (the test found this).

### Crashes: why, and what was tested
Steps 4-6 only touch space that the present version does not use, or that is behind it. Step 7 is one small write. Step 8 only cuts what
no version uses. So before 7 the old version is complete, after it the new one.

- Simulated: file states after every system call and with cut writes, for random edits. 2,292 states with the final prototype
  (about 17,000 more with earlier variants of it), each one opened and fully read by both C versions: always exactly the old or the new version.
- 400 edits, one per opening, with 179 simulated kills in between: correct, and the file did not grow (726 KB for 662 KB of chunks).
- 100 real `kill -9` during 9,829 edits (on tmpfs): old version 98 times, new version 2 times, never anything else.
- Rust version (`tests/frame_file.rs`, `tests/frame_file_c.rs`): the same with regular, variable-size and VL-block chunks, b2nd shapes,
  frames at an offset, and each write failing once or for good. Read by C 3.1.5 and `9f8723d1`, about 3,000 states each.
- `tests/frame_file_random.rs`: random edits by up to three "processes" that do not know each other, with snapshots, faults and kills.
- 1 TB of offsets, 1 million chunks at uneven places, after 9 of our edits: both C versions read every chunk right.

## Free space

### Finding it on opening (1 million chunks, offsets up to 1 TB)

| way | bytes read | warm | cold |
|---|---|---|---|
| Index with stored list, 17 gaps | 67 KB | 5 ms (0.5 s once, on a busy machine) | a few reads |
| Index with stored list, 1 million gaps (worst case) | 9.4 MB | 0.6 s in Python; in Rust mostly decoding and hashing, some 10 ms expected | a few reads |
| All chunk headers | 32 MB in 1 million reads | about 2 s | 22.5 ms each: **6.3 h**; 32 at once 3.3 ms each: **0.9 h** |
| Offsets alone | the index | 35-145 ms for sorting | - |

- Cold means after `posix_fadvise(DONTNEED)` on a sparse file with 3,000 spread pages, on a hard disk that others used too. An SSD would
  be about 100 times faster. The full cold test on 1 million chunks was stopped, as it kept the shared disk busy.
- Offsets alone give only an upper bound per chunk. It proves a gap only where the distance to the next
  chunk is more than chunksize + 32 bytes. For data that compress 3 times or more, almost nothing is found.

### Where to keep the list
**Recommended: between index and trailer.** Tested in both versions:

- An update, insert, append, delete or reorder by C (also inside begin/end updates) writes index and trailer without the list. So
  the list is gone exactly when it may be wrong.
- Changes of VL-metalayers by C keep it, and it is still right.
- The hash catches everything else.
- One more check (not in the prototype): before using a listed gap, read the header of the stored chunk before it and see that it ends
  there. That is one read of 32 bytes, and a damaged or hostile list can then not make us overwrite a chunk.

A VL-metalayer would be worse: users see it, C keeps it when it is outdated, and it uses up a name. A separate file can be lost or
belong to another version.

### Without a list (files from C, or edited by C)
- Do not scan. Start with no known gaps, and learn: each edit finds the gaps next to the chunk it replaces (step 1).
- If nothing fits, read at most 16 headers per edit, starting with the chunks that have the largest distance to the next one.
- Losing the list **once** costs little (simulated, 10,000 chunks): unused space stayed below 6%, for log-normal sizes
  below 13%. Reading headers saved less than one percentage point.
- Never storing one would be bad when files are opened for single edits: after 3 changes per chunk 302% unused, still 36-115% with 16-64 headers
  per edit. That is why the list is needed.

### Allocator
Simulation with chunks of 1 MB on average; each edit also moves the index. "Unused" is relative to the live chunks.

| chunk sizes | plain best fit, 30 changes per chunk | first fit, max | **recommended**, 30 changes per chunk | recommended, max |
|---|---|---|---|---|
| +-5% | 52%, growing | 9% | 3.0% | 3.1% |
| +-20% | 23%, growing | 11% | 3.8% | 4.4% |
| 0.1 to 1.9 MB, even | 59%, growing | 13% | 4.4% | 6.1% |
| log-normal, sigma 1 | 16%, growing | 18% | 9.4% | 14.8% |
| 0.2 or 1.8 MB | 55%, growing | 14% | 4.6% | 6.1% |

**Recommended: best fit (smallest gap that is large enough) among the gaps below the last chunk; the space behind it only if none fits;
neighbours always joined.**

- Plain best fit prefers the small reserve over a large inner gap, so the end of the file creeps up. The rule above cures it.
- No growth later on: 4.3% after 150 changes per chunk (1.5 million edits). With 60% updates, 20% appends and deletes each: 5.6%, max 10.8%.
- Overwriting in order leaves under 1% (log-normal 5%).
- 100,000 chunks: 1.8% (log-normal 3.1%). 300 chunks: 16%, max 33%. The real prototype with 300 chunks and 6,000 updates: 17-19%.
- 3,000 appends with the real prototype: 0.15%.
- About one gap per two chunks. Listing them takes 3 MB per 500,000 gaps. Leaving out gaps below 1/16 of the mean chunk should save most of
  that (0.08 instead of 0.5 per chunk in a run that rounded sizes to 1/16; the effect of leaving them out was not simulated by itself).
- Cost: 2-6 microseconds per edit, with two ordered trees.

### Compacting
`compact()` need not copy the file. Take the last chunk, move it into a gap below, switch, repeat. Each step costs one chunk plus index and is
safe on its own, so it can have a limit and be stopped any time. `FrameFile::compact(max_bytes)` does this, and reads at most 10,000
headers per call to find gaps. It does not move a chunk that fits into no gap further down, so some space can stay unused. One chunk move per index write is slow for many
chunks; move about 64 MB per switch.

`Schunk::compact(max_bytes)` and `B2ndArray::compact(max_bytes)` are for users. Single edits never move other chunks: they use the gaps of
earlier ones, so a frame has space for some chunks more than it needs, however many edits there were. `end_updates` compacts by itself if it wrote
at least 1/8 of the frame, and moves no more bytes than it wrote.

## What C can safely do with such a file
Tested with both versions, random sequences of all operations, alternating with ours, every chunk checked after every operation, also through
`blosc2_schunk_copy` and `blosc2_schunk_from_buffer`.

| operation in C | result | cost at 1 TB |
|---|---|---|
| open, read, copy, VL-metalayers | right | index |
| append, insert | right; written at `cbytes`, that is behind all chunks and gaps | chunk + index |
| delete, reorder | right; space stays | index |
| update, same compressed size | right | chunk + index |
| update of a special chunk | right; like append | chunk + index |
| **update, other size** | right if it finishes: gaps move along with the data | **everything behind the chunk** |
| begin/end updates (new C) | right; updates are cheap, but the end closes the holes | **everything behind the first hole** |

C never takes data for free: it writes over the old index, moves whole ranges, or uses holes it made itself since begin. Old data in gaps do
no harm. Reading the header `cbytes` as "end of data" is always right.

Measured at 1 TB, 1 million chunks:

| | 3.1.5 | `9f8723d1` |
|---|---|---|
| open | 11 ms | 11 ms |
| append / insert / delete | 118 / 20 / 27 ms | 12 / 15 / 16 ms |
| update 1,000 chunks before the end | 1.8 s, 1.05 GB written and **1 GB memory** | 0.42 s, 1.05 GB written, 22 MB memory |
| update of chunk 505 of a million | reads all that follows into memory. With 12 GB allowed: a clean error, file unchanged | stopped after 8 GB in 8 s; at that speed 17 minutes, on the disk itself far longer. **After the kill, chunk 505 was unreadable** |
| begin, update, end of chunk 505 | - | update 1.6 MB, then the end moves the rest. After the kill, chunk 510 was unreadable |

Advice for the README: in C, replace a chunk by delete and insert. That costs only chunk and index, and we use the gap again later.

C's own fault, also with its own files: **3.1.5 damages frames at an offset inside a file** on each edit (it cuts the file at a position
without the offset). Fixed in `9f8723d1`. Both cut off everything behind a frame.

## Readers in other processes without a lock
A reader has a header and index of version N in memory while the writer goes on. What can go wrong:

1. **Space used again.** Version N+1 frees a chunk, N+2 can overwrite it. A reader with index N then gets an error, damaged data, or
   **another complete chunk without an error**, if it starts at the same place. No check can find this last case; my test could not count it.
2. **File cut.** A read behind the new end gives an error. With C's mmap reading it can be a SIGBUS.
3. **Header read during its write**, or header and trailer from different versions: an error when opening. Try again.
4. A reader that never looks at `frame_len` again (3.1.5) keeps the old index for good.

C's in-place updates have all of these, and one more: between moving data and writing the header, the file itself is wrong for all readers.
4 seconds of random reads (100 chunks) while another process updates:

| writer, updates per second | reader `9f8723d1` kept open | `9f8723d1` opened each time | 3.1.5 kept open |
|---|---|---|---|
| C, 1,700 | 26% errors, 30 wrong chunks | 49% errors, 12 wrong | 93% errors |
| **ours, 2,500** | **no errors** | 1.6% errors | 92% errors |
| C, 12-15 | 0.4% errors | 1.5% errors | 85% errors |
| **ours, 20** | **no errors** | 0.02% errors | 4% errors |

- "No errors" was seen, not proven. It rests on `frame_len` changing at every edit.
- To make it rarer still, freed space could rest for a few versions before it is used. Not needed at first.
- **Only the lock (M2) makes it right.** Two writers without a lock destroy the file, as with C. Until M2, take the file lock that
  `372328d` uses for sparse frames also here. C does not know it.
- Readers in our own process can be made fully safe, see "pins" below.

## In memory

### How it was before step 1
- `Schunk.chunks: Vec<Vec<u8>>` is public. Outside of tests, `schunk.rs` uses `.chunks` on 179 lines. `b2nd.rs` does not
  use it at all: it goes through `chunk_snapshot`, `replace_chunks`, `rearrange_chunks` and `chunk_writer`. **The b2nd layer is nearly ready.**
- Tests use it on about 60 lines in `schunk.rs`, 15 in `b2nd.rs`, and in 14 files in `tests/` and `benches/`.
- Because it is public, there is much code that looks for direct edits: `publish_direct_edits`, `chunk_fingerprint`, `counted_chunks`,
  `SharedTable::is_own`, `frame_data_matches_chunks`. **All of it goes away when the field is private.**
- Most changes make a full copy of the state (`detached_with_chunks`), recompute everything from all chunks
  (`recompute_metadata_from_current_chunks`), write, and swap. That cannot stay.
- `LazySchunk` already reads chunks on use (`LazyChunksOnUse`): the reading half of what we need.

### Types

```rust
pub struct Schunk {
    chunks: Chunks,              // private
    totals: Totals,              // nbytes, cbytes, chunksize, regular or variable; changed by differences
    // cparams, dparams, metalayers, vlmetalayers as now; metalayers better private too
}

struct Chunks { backing: Arc<Backing>, table: Arc<Table> }     // views share both

enum Table {
    Memory(Vec<Arc<Vec<u8>>>),   // the present ChunkTable, now for everybody
    Stored(Index),               // offsets as in the file: 8 bytes per chunk
}

struct Index { offsets: Vec<u64>, by_place: OnceLock<BTreeSet<u64>>, version: Arc<Version> }

/// Compressed bytes of a chunk: shared from memory or read from the file.
pub struct ChunkBytes(Arc<Vec<u8>>);     // Deref<Target = [u8]>

/// Everything one change does. Only this reaches the backing.
struct ChunkEdit { replaced: Vec<(usize, Vec<u8>)>, deleted: Vec<usize>, inserted: Vec<(usize, Vec<u8>)>,
                   order: Option<Vec<usize>>, metadata: Option<FrameMetadata> }

trait Store {                    // FrameFile (contiguous) and FrameDir (sparse)
    fn read(&self, index: &Index, idx: usize) -> Result<ChunkBytes, String>;
    fn read_header(&self, index: &Index, idx: usize) -> Result<ChunkHeader, String>;
    fn commit(&self, old: &Index, edit: &ChunkEdit, totals: &Totals) -> Result<Index, Error>;
}

struct FrameFile { file: File, base: u64, header: Vec<u8>, trailer_len: u32, free: FreeSpace, end: FileEnd }
struct FreeSpace { by_place: BTreeMap<u64, u64>, by_size: BTreeSet<(u64, u64)>, data_end: u64,
                   resting: VecDeque<(Weak<Version>, Vec<Range<u64>>)> }
```

- **Pins:** a snapshot, view or lazy handle in our process holds an `Arc<Version>`. Space freed after that version is not used again until the
  `Weak` is dead. This removes problem 1 within the process. The registry `WATCHED_FRAMES` already finds handles of the same file by inode.
- `compressed_chunk_bytes` and `CompressedChunkView` now return `&[u8]`. For stored chunks they must return `ChunkBytes`. API break.
- `cbytes`: I propose C's meaning for file-backed frames (the header field, with free space), plus a new `free_space()`.
- Damaged chunks give an error when used, no longer when opened, as in C and `LazySchunk`. Some tests must change for that.
- Sizes: for equal chunks all totals follow from the old chunk's header (`known_layout` and `sizes_in_layout` do this now). For **variable** chunks a slice
  needs the size of every chunk before it, that is all headers, as in C. We could store the sizes next to the free list later.
- `LazySchunk` becomes a `Schunk` opened for reading.

### Large edits
Space freed within an edit is not free yet. Overwriting a whole 1 TB array in one atomic edit would need 1 TB more. So `set_slice` and
similar calls switch after every 48 MB of chunks (`FrameFile` itself after 64 MB), and each part is atomic but not the whole (C does it chunk by chunk). For
begin/end updates (`updates.rs`, C `57f90db5`): new chunks wait in memory, and chunks and index are written once at the end, or earlier when 48 MB wait. C writes
the index with each change instead, and closes the gaps at the end. If writing fails, the schunk goes back to what the file has.

### Sparse directories
The scheme of `372328d` stays: new files with new IDs, index replaced by rename, old files removed last. Since step 9:

- `SparseFrame` (`frame/sparse_files.rs`) is one version: the index only. A change does not read other chunks, and takes the sizes of replaced ones from their files.
- The directory is not listed. A missing chunk file gives an error when it is read, as in C.
- Each version in this process holds a `Pin`. Files are removed when no older version is left that has them. On Linux this works through the open directory, so never
  in another one that got its name.
- "The largest ID is never used again": when a delete would free it, any remaining chunk gets a new name by a hard link, or a copy, and the old name goes with the switch.
- When this process puts a new directory in place, older versions keep up to 64 MB of chunks in memory. With more, reading them is an error.
- After a change by another process, a chunk file only counts if it is older than our index, because C uses the largest ID again. Else there is an error.
- Identity, size and time of two versions of the index can be the same: ext4 uses an inode again at once, and its clock stands still for some milliseconds.
  So each index of a change in place has a random stamp (24 bytes between offsets and trailer, "b2sindex" and 16 bytes), which C ignores and drops when it changes the frame.
  The content of the index is compared, with or without locking. With locking on, the same number in the lock file saves reading it.
- Over 64 MB the directory is never written again, except when all chunks are new or IDs near 2^32 are used up. Without locks on the file system it is changed in place then.

### Order of steps, each with all tests green
1. **Split `schunk.rs`** (22,079 lines) into modules: chunks, frame format, contiguous file, sparse directory, lazy reading, C-style functions, tests. Only moves.
2. **One way to read:** `chunk(idx)`, `chunk_header(idx)`, `nchunks()`. Replace the reading uses of `.chunks`. The field stays.
3. **Make the field private.** Tests that edit it directly use `update_chunk` or a `cfg(test)` helper. Remove the code that
   looks for direct edits, and the tests of that code.
4. **`Arc` table for all**, also without views. `chunks_from_table` and its copies go away.
5. **`ChunkEdit` and one `apply()`** for all changes, with totals by differences. Files are still written the old way behind it.
   The biggest step; do insert, delete, update, append, reorder, `rearrange_chunks` one after the other.
6. **`FrameFile` and `FreeSpace` on their own**, not used yet, with the tests listed below. Port of `proto.py`.
7. **Use it for writing** contiguous frames, chunks still in memory. `append_in_place`, `append_to_contiguous_frame`,
   `write_attached_contiguous_delete_frame_at` and most of `persist_attached_frame` go away.
8. **`Table::Stored`:** opening no longer reads chunks. Views write through by index instead of `persist_view_chunks`, which opens the frame again and compares all.
   A change first reads the present version of the frame if somebody else changed it, and is refused if a file of over 64 MB would have to be written again.
9. **Sparse directories** the same way.
10. **Merge `LazySchunk`**, pins, `compact()`, and cost tests at 1 MB, 1 GB and 1 TB.

Steps 1 to 9 are done, and `compact()`, pins and cost tests of step 10. `LazySchunk` is still a type of its own.
Without locking, it refuses to read a contiguous frame after any change by another process of this crate, until `refresh()`: the header tells that there is another
version, but not which chunks are the same.

Steps 1-5 change no files on disk. After 7 the writing goal is reached, after 8 the memory goal.

Tests to take along: every cut of the write sequence (record writes as `proto.py` does), `kill -9`, alternating edits with both C versions, other
data before and behind the frame, a 1 TB sparse file (needs about 4 GB of real space; better on tmpfs), bytes read and written per edit. The hidden
pitfalls: hash and list lengths come from the file, so check them before use; listed gaps must not overlap offsets.

## Numbers for our edits
Python prototype, sizes are what counts. The read column includes about 100 bytes of the measuring itself.

| frame | open reads | update reads | update writes | delete writes |
|---|---|---|---|---|
| 1 MB, 16 chunks | 0.5 KB | 0.1 KB | 37 KB (chunk) | 0.3 KB |
| 1 GB, 1,000 chunks | 1.4 KB | 0.1 KB | 174 KB (chunk) | 1.2 KB |
| 1 TB, 1 million chunks | 66 KB | 0.1 KB | 238 KB (chunk 173 KB) | 66 KB |
| 1 TB, 1 million chunks at uneven places, 1 million gaps | 9.4 MB | 0.1 KB | 9.4 MB + chunk | 9.4 MB |

- Index of 1 million chunks with real, uneven sizes: 3.1-3.3 MB (5.2 MB if shuffled). Compressing 7-10 ms on one thread, decompressing 1-2 ms.
- Expected time per edit in Rust with 1 million chunks: 15-30 ms plus the chunk, mostly index and hash. An estimate; measured below. The prototype
  takes 30-60 ms with few gaps and 3-5 s with a million gaps, nearly all of it Python lists.
- With small chunks the index dominates: 1 TB in 64 KB chunks means about 50 MB written per edit. Then only begin/end updates help, as in C.

### The Rust version
Test `an_edit_of_a_file_of_1_tb` (`--release -- --ignored --nocapture`, about 2 GB in `BLOSC2_BIG_DIR`), on tmpfs and a machine that others
used too, so times vary. "Reads" and "writes" are without the new chunk. The first edit after opening also sorts the offsets
and reads up to 32 headers. The last run was with a load of about 20.

| frame | open | an edit reads | writes | first edit | later updates | deletes, appends |
|---|---|---|---|---|---|---|
| 1 million chunks, even places | 9-21 ms, 43 KB | 0.3-0.9 KB | 44 KB | 47-66 ms | 16-25 ms | 17-33 ms |
| 1 million chunks, uneven places | 9-16 ms, 3.1 MB | 0.3-1.3 KB | 3.1 MB | 49-64 ms | 22-33 ms | 25-45 ms |
| the same with 500,000 listed gaps | 7-13 ms, 6.1 MB | 0.7-1.3 KB | 6.1 MB | 110-274 ms | 38-93 ms | not measured |

- The writes are as in the prototype. If C wrote the frame last, the next edit also reads and compares the whole index.
- An append also reads as much as it writes for the chunk, because the test reads it back.
- The aim of 30 ms per edit is met for updates with few gaps, but not always for deletes and appends, the first edit of a handle, or 500,000 gaps.
  Compressing the index takes 9-15 ms of it, the rest is mostly copying tables of 8 MB.

`Schunk` after step 8, in microseconds, chunks of 256 bytes, tmpfs. Before step 8 the open file took as much memory as its chunks.

| chunks | open | update | set_slice | append | insert | delete | get_slice |
|---|---|---|---|---|---|---|---|
| 100 | 200 | 62 | 67 | 71 | 82 | 83 | 4 |
| 10,000 | 100 | 191 | 197 | 228 | 242 | 213 | 4 |
| 1 million | 4,900 | 13,800 | 13,700 | 17,000 | 16,800 | 15,400 | 5 |
| 1 million, sizes may differ | 2,490,000 | 14,000 | 14,200 | 17,500 | 19,300 | 17,900 | 6 |

- If chunks may have different sizes and C, or a plain copy, wrote the frame, step 8 read the header of each chunk when opening (last row). Since step 9 this waits for
  the first use that needs the sizes, such as a slice. Until then `nbytes` is the total in the header, which C can leave too large.
- Sparse directory of 10,000 chunks, step 8 and 9 (median): update 5,700 and 180, insert 6,000 and 310, delete 6,700 and 190, append 150 and 160,
  get_slice 0.3 and 13 (from the file instead of memory).
- 1 TB with 1 million chunks of 1 MB at uneven places (test `a_schunk_of_1_tb_is_edited_with_little_memory`): opening 2.5 ms and 19 MB of memory, updates,
  insertions, appends and deletes 25-60 ms and at most 74 MB, reading a slice 0.03 ms.

## Risks and open points
1. Decided: large edits switch in parts, not as a whole. See above.
2. Decided: if other data are behind the frame and leave no room, there is an error above 64 MB, and a full rewrite below.
3. Another C version could start to refuse bytes between index and trailer. Eight versions from 3.1.5 to `9f8723d1` accept them, and python-blosc2 4.1.2
   (C 2.23.1) reads such a file. If it ever happens, the list can move before the index, into the reserve, with the same hash.
4. The format description says chunks are stored "one after the other". The files are valid for all C versions tried, but not by that sentence. Worth
   asking upstream, maybe with our list as a proposal.
5. Offered to users only as safe against a killed process. Power failure needs `sync`.
6. NFS and FUSE: write order between client and server, and small writes in one piece, were not tested.
7. Windows: a mapped or open file may not be cut. The marker already covers a file that stays longer; an error from step 8 is ignored. The Rust version is tested with
   a file that cannot be cut, and compiles for Windows, but has not run there.
8. Not tested: big-endian, frames with over 1 million chunks, a file with 1 TB of real data.
9. A file grows by one index and the reserve at the first edit after C made it. For a small frame with large chunks this can double `ls -l` size, but not the disk space.

## Files
In `prototype/`: `proto.py` (prototype), `cdrv.c` (C driver: verify, random edits, readers), `t1.py` (random edits, simulated kills, C in turns), `t2.py`, `t3.py`
(which C edits keep the list; offsets), `t4.py` (data around the frame, repeated kills, growth, emptying), `kill.py`, `race.py`, `mkbig.c`,
`mkgap.py`, `big.py`, `big1g.py` (1 TB), `cold2.py`, `idx.c`, `sim.cc`, `sim4.cc`, `sim5.cc` (space), `ex.py` (example).
