# Bugs in upstream C-Blosc2

- Format: 1
- Upstream: C-Blosc2 3.10.2.dev, commit 9f8723d180f3
- Audited: 2027-01-02, unknown number of rounds
- Not covered: the SIMD versions of the filters; `blosclz.c` and the decoders of Blizz beyond the calls into them; the NDLZ and NDCELL plugins; most of `b2nd.c` (only slices, copies and views were read); the parsing of metalayers and frame trailers; `directories.c`; memory-mapped files, user I/O callbacks, tuners and dynamic plugins, which the port does not have; `bench/` and `examples/`; the sources of LZ4, Zstd, zlib and ZFP; builds for 32-bit, Windows and ARM; data races

Collected on 2027-01-02, after the port had been hardened, from its notes and history and by comparing the C code with the
port. The list gives cause, consequence and place only. It was compiled by an AI model and has not been checked by a person.

Entries with the evidence `reproduced` were run with valid input on C-Blosc2 `9f8723d1`, and again on the newest upstream
commit, `01454ef4`. All of them are still there.

Two of the other entries were fixed in between, which is stated there.

Bugs that upstream had already fixed in `9f8723d1` are not listed. This includes the faults of C-Blosc2 before 3.4.1 in reading
chunks with the DELTA filter, which are the reason for the warning in the README. They are described in
`docs/upstream-migration/COMPATIBILITY.md`.

### BLOSC2-B001: Header totals of a frame are not checked against its chunks
- Type: integer (CWE-190)
- Effect: memory-write
- Trigger: malformed-file
- Input: user
- Severity: high
- Security: possible
- Evidence: read
- Location: blosc/frame.c:1526, get_header_info; frame.c:5637, fill_from_schunk_unlocked
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown; fixed in: 5b5240bac56e
- Port: fixed

`nchunks * chunksize` can overflow, and the compressed size in the header of a sparse frame is not compared with its number of chunks. That size is then used for the capacity when the frame is copied into memory. On 32-bit builds the capacity is cut to `size_t`, and the chunks are copied behind the end of the buffer. On 64-bit builds only an overflow and an unreasonable allocation remain.

Upstream fixed this after the version we follow (`5b5240b`, `29e9735`, `081d396`), and reports the write on 32-bit there. We have only read it. The port checks these sums and reserves memory with errors instead of aborts.

### BLOSC2-B002: Training a dictionary writes behind a destination that is too small
- Type: memory (CWE-787)
- Effect: memory-write
- Trigger: api
- Input: user
- Severity: medium
- Security: possible
- Evidence: read
- Location: blosc/blosc2.c:1749, blosc_c; blosc2.c:3851 and 3931, blosc2_compress_ctx; blosc2.c:4167, 4237 and 4285, blosc2_vlcompress_ctx
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

With `use_dict`, the first pass copies each stream into the destination. The limit `maxout` is computed just before, but the copy ignores it. Independently of that, the dictionary (up to 128 KB, or 5% of the data) is later put into the destination without a check of `destsize`, also if the first pass has already found that there is not enough room.

Only direct calls with a destination smaller than the data plus 32 bytes are affected. `blosc2_compress_ctx` is documented to return 0 then. Super-chunks and b2nd arrays always give enough room. Not run.

The port returns "Destination too small".

### BLOSC2-B003: Writing the start of a chunk can drop the rest of it
- Type: logic
- Effect: wrong-result
- Trigger: rare-valid-input
- Input: user
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/schunk.c:2648, schunk_set_slice_buffer
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

If a slice starts at the start of a chunk and ends where the last, shorter chunk of the super-chunk would end, the code takes it for that last chunk. It does not check which chunk it is. The chunk is replaced by only the new bytes, and the rest of it is lost.

Example: chunks of 1000, 1000 and 500 bytes. Writing bytes 0 to 500 returns success, but the first chunk then has 500 bytes instead of 1000 and the super-chunk 2000 instead of 2500. Writing bytes 0 to 400 is right.

### BLOSC2-B004: DELTA gives wrong data after a prefilter or a lossy filter
- Type: logic
- Effect: wrong-result
- Trigger: option
- Input: user
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/blosc2.c:1452, pipeline_forward
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

The encoder uses the first block of the original data as reference. The decoder uses the first decoded block. They differ if a prefilter, or a filter such as TRUNC_PREC or INT_TRUNC, has changed the data before DELTA. All blocks but the first are then decoded wrongly, without an error.

Example: 100,000 bytes of floats in blocks of 4096 bytes. With a prefilter all 95,904 bytes after the first block were wrong, with TRUNC_PREC (10 bits) before DELTA 46,150 bytes. Both are right without DELTA.

The port uses the data as they will be decoded as reference.

### BLOSC2-B005: DELTA gives wrong data with a postfilter
- Type: logic
- Effect: wrong-result
- Trigger: option
- Input: user
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/blosc2.c:1974, pipeline_backward
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

The decoder takes the first block of the destination as reference, but a postfilter has already changed it there. All blocks but the first are wrong. The chunk itself is right.

The port keeps its own copy of the first block.

### BLOSC2-B006: DELTA gives wrong data when a chunk of variable-length blocks is decompressed as a whole
- Type: logic
- Effect: wrong-result
- Trigger: option
- Input: user
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/blosc2.c:2662, serial_blosc; blosc2.c:5525 and 5725, the same for threads
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

Each variable-length block is encoded with itself as reference. `blosc2_vldecompress_ctx` decodes it that way. `blosc2_decompress_ctx` passes the position of the block in the chunk instead of 0, so that all blocks after the first are decoded with the first one as reference.

Example: three blocks of 4000 bytes, 7871 bytes wrong.

### BLOSC2-B007: DELTA, TRUNC_PREC and INT_TRUNC lose an incomplete item at the end
- Type: uninitialized (CWE-908)
- Effect: wrong-result
- Trigger: option
- Input: user
- Severity: medium
- Security: possible
- Evidence: reproduced
- Location: blosc/delta.c:67, delta_encoder; blosc/trunc-prec.c:76, truncate_precision; plugins/filters/int_trunc/int_trunc.c:89, int_trunc_forward
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

These filters only write whole items of 2, 4 or 8 bytes. If the size of the data is not a multiple of that, the last bytes of the output are never set. What was in the scratch buffer before is compressed instead. The data are lost, and old memory content can get into the file.

Example: 50,003 bytes with a typesize of 4, last 3 bytes wrong with DELTA and with TRUNC_PREC. INT_TRUNC was only read.

The port copies these bytes.

### BLOSC2-B008: Chunk that a registered filter turns into zeros is read back as zeros
- Type: logic
- Effect: wrong-result
- Trigger: option
- Input: user
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/blosc2.c:3642, blosc_compress_context
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

If all streams are runs of zeros after the filters, the chunk is stored as a special chunk of zeros, and no filter runs on reading. This is only right for filters that turn zeros into zeros and nothing else. A filter that a user has registered can do otherwise, and the data are lost.

Example: a filter that inverts all bits, and data with all bits set.

### BLOSC2-B009: Special chunks lose their size in super-chunks with chunks of different sizes
- Type: logic
- Effect: false-success
- Trigger: rare-valid-input
- Input: user
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/frame.c:5211, frame_append_chunk; frame.c:5952, frame_insert_chunk; frame.c:6365, frame_update_chunk
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

A frame stores a chunk of zeros, NaN or uninitialized values only as a mark in its table of offsets, without its size. The size is taken from the chunk size of the frame, but that is 0 if the chunks have different sizes. Appending such a chunk succeeds, and so does saving a super-chunk that has one. Reading, replacing and deleting it then fail.

Example: chunks of 1000, 700, 500 and 900 bytes, the third one all zeros. It is lost.

The port stores such chunks in full. It cannot recover them from files that C wrote.

### BLOSC2-B010: Sparse frame cannot be opened when the numbers of its files exceed its compressed size
- Type: validation
- Effect: rejects-valid
- Trigger: rare-valid-input
- Input: user
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/frame.c:3531, validate_offsets_chunk
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

For a sparse frame the table has the numbers of the chunk files, not positions. Since `e3fd6111` opening compares them with the compressed size all the same. New chunks get the highest number plus one, so the numbers grow with each edit, also if the frame stays small.

Example: a frame with five small chunks, where a chunk is added at the end and the first one is deleted, again and again. After 641 rounds it could not be opened any more.

The port opens these frames, and uses free numbers again so that C can open the frames it writes.

### BLOSC2-B011: Frame cannot be opened after an empty buffer is appended
- Type: validation
- Effect: false-success
- Trigger: rare-valid-input
- Input: user
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/schunk.c:1723, blosc2_schunk_append_buffer; blosc/frame.c:1519, get_header_info
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: partial

Appending 0 bytes to a super-chunk of full chunks adds a chunk and returns success. The number of chunks is later computed from the sizes, which gives one less than the table of offsets has. The frame is refused then, with all its data. C's own `examples/compress_file.c` does this if the size of the input is a multiple of its chunk size.

The port can read such frames, but it also writes them, and C refuses those too.

### BLOSC2-B012: Changing a frame inside a larger file deletes what follows it
- Type: logic
- Effect: false-success
- Trigger: rare-valid-input
- Input: user
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/frame.c:2148, frame_update_trailer
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: partial

`blosc2_schunk_append_file` puts several frames into one file, and `blosc2_schunk_open_offset` opens one of them. After a change of such a frame, the file is cut at its end, or its new data are written over the following ones. The frames behind it are lost, and the change returns success.

Example: two frames in a file, one chunk appended to the first. The second cannot be opened any more.

The port keeps the following data. If the frame needs more room, the file is rewritten and they move, so that the offset of a following frame changes.

### BLOSC2-B013: Reordering chunks gives wrong sizes if the last chunk is shorter
- Type: logic
- Effect: wrong-result
- Trigger: api
- Input: option
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/schunk.c:2742, blosc2_schunk_reorder_offsets; blosc/frame.c:6985, frame_reorder_offsets
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

The shorter last chunk can be moved to another place, but the chunk size of the super-chunk stays as it is. Readers go on with the last chunk as the short one. A chunk of zeros gets the wrong size, and slices across the short chunk fail.

Example: chunks of 1000 (data), 1000 (zeros) and 500 bytes, in the order 0, 2, 1. The zeros have 500 bytes then, and the chunks together 2000 instead of 2500.

### BLOSC2-B014: Repeated value of more than 255 bytes cannot be read if the chunk has several blocks
- Type: logic
- Effect: rejects-valid
- Trigger: option
- Input: option
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/blosc2.c:2935, initialize_context_compression; blosc2.c:2084, set_values
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

For items of more than 255 bytes the block size is computed with a typesize of 1, so it is in general not a multiple of the item. `blosc2_chunk_repeatval` writes such a chunk without an error, but the decoder refuses blocks that are not a multiple of the item.

Example: 300 items of 300 bytes, in blocks of 65,536 bytes.

### BLOSC2-B015: NDMEAN mixes up cells if the first dimension of the block is smaller than the cell
- Type: logic
- Effect: false-success
- Trigger: option
- Input: option
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: plugins/filters/ndmean/ndmean.c:155, ndmean_forward; ndmean.c:388, ndmean_backward
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

The start of each cell is computed with the cell size of the first dimension for the last dimension too. The cell size is limited to the block for each dimension, so these can differ. Writing then takes the means of wrong items, and returns success. Reading fails.

Example: cells of 4, blocks of 1x64, 2x64 and 3x32 items. 4x64 is right.

The port refuses to write such arrays.

### BLOSC2-B016: View with an added dimension returns wrong data for ZFP arrays
- Type: logic
- Effect: wrong-result
- Trigger: option
- Input: user
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/b2nd.c:2393, b2nd_expand_dims; plugins/codecs/zfp/blosc2-zfp.c:304, zfp_acc_decompress
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: partial

A view has the chunks of the original array, but its own shape with one more dimension. ZFP takes the number of dimensions from the shape, so it decodes the blocks as if they had been compressed in another way.

Example: an array of 64x64 floats with a dimension added in front. In the modes with fixed accuracy and fixed precision the values were wrong by more than 1e30, without an error. With a fixed rate reading failed.

The port gives an error when such a view is read. It cannot read it either.

### BLOSC2-B017: Blizz reads in front of its tables at level 0 with variable-length blocks
- Type: memory (CWE-125)
- Effect: memory-read
- Trigger: option
- Input: option
- Severity: medium
- Security: no
- Evidence: read
- Location: blosc/blizz.c:1066, blizz_compress; blosc/blosc2.c:3504
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

At level 0 chunks are stored without compression, but not if they have variable-length blocks. Blizz then computes an inner level of -1 and uses it as an index into the tables of BloscLZ. Small effect: what is read only steers the compression. The chunks that we made this way were right.

The port has a defined result at level 0.

### BLOSC2-B018: Only 16 variable-length metalayers can be stored in a frame
- Type: logic
- Effect: false-success
- Trigger: option
- Input: option
- Severity: medium
- Security: no
- Evidence: reproduced
- Location: blosc/frame.c:1943, frame_update_trailer
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

The trailer is checked against `BLOSC2_MAX_METALAYERS` (16) instead of `BLOSC2_MAX_VLMETALAYERS` (8192), the limit in the public header. With a frame the 17th cannot be added. Without one it can, with success, but then the super-chunk cannot be saved any more.

### BLOSC2-B019: Number of chunks of a slice is not limited
- Type: integer (CWE-190)
- Effect: memory-write
- Trigger: invalid-option
- Input: option
- Severity: low
- Security: no
- Evidence: read
- Location: blosc/schunk.c:2704, schunk_get_slice_nchunks
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown; fixed in: 945664584702
- Port: fixed

The end of the slice is not compared with the size of the data. The list of chunks is as long as the caller asks for, and has chunks that do not exist. Its size in bytes can overflow, and the list is then written behind a buffer that is too small. The allocation is not checked either.

Upstream fixed this after the version we follow (`9456645`, `29e9735`).

### BLOSC2-B020: Name of a variable-length metalayer is cut if it is too long
- Type: validation
- Effect: false-success
- Trigger: invalid-option
- Input: option
- Severity: low
- Security: no
- Evidence: reproduced
- Location: blosc/schunk.c:3039, blosc2_vlmeta_add; blosc/frame.c:1973, frame_update_trailer
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

`blosc2_vlmeta_exists` refuses names of more than 31 characters, but `blosc2_vlmeta_add` takes any negative result for "not found" and goes on. The length is then cut to 8 bits, so that a name of 260 characters is stored as its first 4, and the call returns success.

### BLOSC2-B021: View that leaves out trailing dimensions cannot be read
- Type: validation
- Effect: false-success
- Trigger: invalid-option
- Input: option
- Severity: low
- Security: no
- Evidence: reproduced
- Location: blosc/b2nd.c:2393, b2nd_expand_dims
- Upstream: found in 9f8723d180f3; latest checked: 01454ef4d876 (2027-01-02); reported: unknown
- Port: fixed

If the list of axes has fewer dimensions than the array, the remaining ones are dropped without an error. The view is returned with success, but its chunks do not fit its shape, and reading fails.
