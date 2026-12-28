# Files between versions

What to know when files go between this version, the version before the migration (commit `372328d`, 2026-12-27) and
C-Blosc2. "Current C" is commit `9f8723d1` (2026-12-21). Only known problems are listed.

## In short

- **Files without the DELTA filter** are read correctly by all versions, except for the few cases under "Other differences".
- **Files with DELTA** written here are read correctly by this version, `372328d` and current C. **C 3.1.5 and older can
  return wrong data without an error.** The faults are in C; its history says they are gone from C 3.4.1 on.
- **C 3.1.5 and older also write damaged files** if DELTA is one of three or more filters. No version can repair them.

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

## Not tested
C versions between 3.1.5 and current C were not run with these files. That 3.4.1 has all corrections is from the history of C.
