# blosc2-rs: migration to current C-Blosc2

Written 2026-12-28, before the work. What became of each commit is in the `status` column of `commits.tsv`, and what changed for users in
`COMPATIBILITY.md`. The text below is the plan as it was; where it says "now" or "ours", it means `372328d`.

**State:** M0 to M8 and S are done, except for what `commits.tsv` marks as `open`:

- `57f90db5`: begin and end of updates, and `compact()` for super-chunks and arrays
- `1aae9481`: slices of arrays without a buffer of one chunk, which is only about speed
- `a2f6f843`: LZ4 1.11.1, which `680ccb7` brings

M9: the public functions were compared. The version constants still say 3.1.5, and changes of the API that follow from the comparison are open.

- From: `22e744e0` (2026-04-10, "3.0.0.dev"). Our `c-blosc2/` matches it exactly.
- To: `9f8723d1` (2026-12-21, after v3.10.1). Fixed target; anything newer is a separate, small step at the end.
- 551 commits. 68 are release bumps, 5 merges, 124 only docs, build or tests. 354 touch the library.
- Every commit has a line in `commits.tsv`: milestone, kind, status. The kinds are a first
  guess from titles, files and release notes. Where the diff showed something else, the status says so.

| kind | meaning | commits |
|---|---|---|
| port | new function or changed behaviour | 75 |
| check | input checks and bug fixes; we may already have them | 130 |
| speed | faster, same result | 40 |
| blosclz | BloscLZ 2.5.3 to 2.7.2, changes compressed bytes | 25 |
| blizz | new optional codec | 13 |
| n/a | C threads, C memory handling, C platforms: confirm and skip | 71 |

## Requirements that upstream does not meet
Files can reach 1 TB. Those who edit files probably have the largest ones, and edit
them often. So "written once, read many times" is NOT the case to design for.

1. Opening, reading a chunk and changing a chunk must not depend on the size of the data. Only the index
   (8 bytes per chunk before compression) may be read or written as a whole.
2. No change may start a rewrite of the whole file.
3. A crash leaves the old or the new version.
4. Files stay readable and writable by C.

Where things stood:

- **Ours: fails 1 and 2.** `Schunk` holds all chunks in memory (`pub chunks: Vec<Vec<u8>>`), and opening reads
  everything. A 1 TB file cannot be opened for editing. This also holds for the sparse frames of `372328d`:
  they write little, but still read and hash everything.
- **C: meets 1, not 2 or 3.** An update that changes the compressed size moves everything after the chunk
  (`frame_update_chunk`, still so in 3.10): up to 1 TB for one early chunk. Deletes leave space that is not used again.
- **The earlier option C** (rewrite when unused space is over half) fails 2: it would rewrite up to 1.5 TB at once
  and need the free disk space for it. Dropped.

## Rules for every milestone
1. Read the diffs of all its commits in order. Mark each line in the list: `ported`, `had it`, `skipped: why`,
   or `combined with <commit>`. No line may stay `open` when the milestone ends.
2. Port the last form when a later commit fixes or reverts an earlier one, also if that is in a later milestone.
   Known chains:
   - Windows threads: `d6d11c53`..`e99aa2dc`; pool wake-ups `fd14eee7`, `3ec1771b`
   - small slice reads: `1757f061`, `cd64c34f`
   - ZFP input size: `7843953e`, `dd070bd4`, `f0d68aeb`, `031e8e88`
   - DELTA: `df9ea679`, `a164a532`, `5901e68b`, `6f83c66f`
   - file handles: `bcbd44ec`..`d30c76e3`, `002db03d`..`8913c908`, `469a3f79`
   - sparse chunk files: `9f3fb46b`..`a182e7f9`, `54e5abc4`
   - all BloscLZ commits; Blosc2LZ to Blizz (`5cd0fd6c`..`87a7d126`)
3. Compare against C built from the milestone's end tag, in its own checkout (`BLOSC2_C_SOURCE_DIR`).
   Where a pulled-forward fix makes that C wrong, check against `9f8723d1` instead.
4. Port the upstream tests too (about 100 new test files).
5. Then: all tests, clippy, other targets, a speed check, one independent review. Fix anything medium or high.
6. One commit per theme on `main`, with the upstream commits in the message. No publishing or tags.

## Milestones
| | C version | library commits | contents |
|---|---|---|---|
| **M0** | - | - | Build C at each tag; run our list of C bugs against `9f8723d1`; settle unclear kinds |
| **M1** | 3.1.5 | 124 | Input checks (metadata, frames, lazy chunks, NDLZ, ZFP, NDMEAN, NDCELL), DELTA order, sparse reads by coordinates |
| **S** | 3.1.5 | ours | **Chunks stay on disk** and the new way of writing, see below |
| **M2** | 3.2.3 | 17 | `.b2lock` locking, lock/unlock, following changes by other processes, refresh |
| **M3** | 3.3.3 | 13 | `getitem_bytes`, elements over 255 bytes, shape overflows, reading at positions, BYTEDELTA tail |
| **M4** | 3.4.1 | 39 | Block size in the header, DELTA, Blosc1 writer, single VL-blocks, kept write handles, moving data in pieces |
| **M5** | 3.5.0 | 35 | One-pass copies, chunk ranges, dictionary flag, reads and writes without extra copies, read-ahead |
| **M6** | 3.6.2 | 45 | begin/end updates, insert/update from raw data, slices into larger buffers, postfilter change, LZ4 1.11.1 |
| **M7** | 3.9.2 | 54 | BloscLZ (ported once, in its 3.10 form), faster shuffles, flush, ZFP and frame checks |
| **M8** | `9f8723d1` | 27 | Blizz, automatic block sizes, big-endian, metadata checks |
| **M9** | `9f8723d1` | - | Compare all public functions, full audit round, update `c-blosc2/`, README, compatibility notes |

Notes:
- **S comes before M2** because locking, handles and disk writes all build on it. Porting them onto the present
  in-memory design would mean doing them twice.
- **M2 replaces the lock of `372328d`**, which locks the index file and which C does not know. C's lock is optional
  and does nothing on NFS. To settle: whether ours stays on by default.
- **M4 to M8, output bytes.** The block size fix (M4), BloscLZ (M7) and automatic block sizes (M8) change what we
  write. Old files stay readable. Byte-for-byte tests between M7 and M8 need care.
- **LZ4:** `lz4-pure-rs` follows 1.10.0, upstream now bundles 1.11.1. Check whether the compressed bytes changed; if
  so, `lz4-pure-rs` needs its own update first. `zstd-pure-rs` is already at 1.6.0.
- **Read-ahead (M5)** is optional and only changes speed. It can move to the end.

## S: large files
**The design test is done and it works: see `LARGE-FILES.md`, which replaces the details below where they differ.**

A `Schunk` opened from disk keeps the index and metadata in memory and reads chunks when they are used, as C does.
`chunks` stops being public. This breaks the API, but there are no users yet. About 280 places in `schunk.rs` and
`b2nd.rs` use it.

**Writing a contiguous file:**
1. Write the new chunk into unused space that fits, or else after the present end.
2. Write the new index and trailer to a place that the present version does not use.
3. Switch by writing the header. Before that the old version is valid, after it the new one.
4. Space freed by a change may only be used by later changes.

- Unused space is reused, so the file stops growing under steady editing. How much stays unused depends on how the
  chunk sizes vary; to be measured.
- Unused space is found from the index when opening. This needs the length of every stored chunk; reading a million
  chunk headers may be too slow, so gaps may have to be worked out from the offsets alone. To be tested first.
- Compacting only happens on request (`compact()`), never by itself.
- The index of a 1 TB file with 1 MB chunks is about 8 MB before compression, and is written at every change, as in C.
  Many changes at once go through begin/end updates (M6), which writes it once.
- To be proven first: that C reads such files, can change them, and that the index can move without leaving a gap
  that C trips over. C requires the index right after the data section, so the gap must count as data.
- Readers in other processes without a lock could see reused space. C has the same problem with its in-place updates.
  M2's lock solves it for those who turn it on.

**Sparse directories** keep the crash-safe scheme of `372328d`, but without reading, hashing or listing all chunks.

**Must be shown before S is done:** at 1 MB, 1 GB and a file with 1 TB of offsets (made with holes, as there are only
240 GB free), the bytes read and written, the memory and the time per open, read, update, insert, delete and append
depend only on the number of chunks. Plus the crash tests used for `372328d`.

## Order and stops
M0, M1, S (design test first), M2 ... M9. Work continues without stopping, except:
- after the design test of S, if C cannot work with such files or the gaps cannot be found cheaply;
- if something needs a choice between following C and keeping files safe that is not covered here.
