//! Reading sparse frame directories.

use super::*;

/// Parsed index file of a sparse frame.
pub(super) struct SframeIndex<T> {
    /// Header, offsets chunk and trailer.
    pub(super) bytes: Vec<u8>,
    pub(super) header_size: usize,
    pub(super) offsets: Vec<u64>,
    pub(super) trailer_start: usize,
    pub(super) pin: Arc<Pin>,
    /// The file that it was read from.
    pub(super) file: Option<IndexFile>,
    /// What the caller decoded from it.
    pub(super) decoded: T,
}

/// The directory of a sparse frame, as it is while its files are being read.
struct SframeDir {
    version: FrameVersion,
    /// While it is open, no other directory can get its inode, whoever makes it.
    #[cfg(unix)]
    _open: Option<std::fs::File>,
    /// Directories cannot be told apart safely without inodes.
    #[cfg(not(unix))]
    index_file: Option<(u64, std::time::SystemTime)>,
}

impl SframeDir {
    fn open(path: &Path) -> std::io::Result<Self> {
        // Opening something else might wait forever.
        #[cfg(unix)]
        if !std::fs::metadata(path)?.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "not a directory",
            ));
        }
        // It may be allowed to use the directory, but not to list it.
        #[cfg(unix)]
        let open = std::fs::File::open(path).ok();
        #[cfg(unix)]
        let metadata = match &open {
            Some(dir) => dir.metadata()?,
            None => std::fs::metadata(path)?,
        };
        #[cfg(not(unix))]
        let metadata = std::fs::metadata(path)?;
        Ok(Self {
            version: FrameVersion::of(&metadata, path),
            #[cfg(unix)]
            _open: open,
            #[cfg(not(unix))]
            index_file: Self::index_file(path),
        })
    }

    #[cfg(not(unix))]
    fn index_file(path: &Path) -> Option<(u64, std::time::SystemTime)> {
        let metadata = std::fs::metadata(path.join("chunks.b2frame")).ok()?;
        Some((metadata.len(), metadata.modified().ok()?))
    }

    /// Whether the directory at `path` is still this one. Without inodes, appended
    /// chunks make it another one too.
    fn is_at(&self, path: &Path) -> bool {
        let is_same = std::fs::metadata(path).is_ok_and(|dir| self.version.check(&dir).is_ok());
        #[cfg(not(unix))]
        let is_same = is_same && self.index_file == Self::index_file(path);
        is_same
    }
}

/// Keep trying for this long if a sparse frame is replaced while it is read, and at
/// least [`SFRAME_READ_TRIES`] times, since reading a large one may take longer.
const SFRAME_READ_TIME: Duration = Duration::from_secs(1);
const SFRAME_READ_TRIES: usize = 3;

/// Read the index file of a sparse frame, and then with `read_chunks` the chunk
/// files that belong to it.
///
/// Decoding may run user codecs, which can use the frame as well, so there is no
/// lock meanwhile. `read_chunks` runs with a lock and must not call any. Other
/// processes do not know the lock. If the directory was replaced in between, all is
/// read again. A change in place replaces the index file and may remove chunk files,
/// but does not change any, so what could be read is right. Starting again for that
/// might never end; it is only done if a file is missing.
pub(super) fn read_sframe_at<T, U>(
    path: &Path,
    offset: u64,
    decode: impl Fn(&[u8], usize, usize) -> Result<T, Error>,
    read_chunks: impl Fn(SframeIndex<T>, &FrameVersion) -> Result<U, Error>,
) -> Result<U, Error> {
    let slot = sframe_slot(path);
    let mut start = None;
    for tries in 1.. {
        let lock = lock_sframe_for_reading(slot);
        let dir = match SframeDir::open(path) {
            Ok(dir) => dir,
            Err(err) => {
                drop(lock);
                let start = start.get_or_insert_with(Instant::now);
                if start.elapsed() < SFRAME_READ_TIME && wait_for_sframe_dir(path, &err) {
                    continue;
                }
                return Err(Error::io("Failed to read sframe directory")(err));
            }
        };
        let index = read_sframe_index_at(path, offset);
        // From here on this process keeps the chunk files.
        let index = index.and_then(|index| Ok((Pin::of_read(path, index.2)?, index)));
        drop(lock);
        let file = index.as_ref().ok().and_then(|(_, index)| index.2);
        let result = index.and_then(|(pin, (bytes, header_size, file))| {
            let (offsets, trailer_start) = parse_sframe_offsets(&bytes, header_size)?;
            let index = SframeIndex {
                decoded: decode(&bytes, header_size, trailer_start)?,
                bytes,
                header_size,
                offsets,
                trailer_start,
                file,
                pin,
            };
            let _lock = lock_sframe_for_reading(slot);
            if !dir.is_at(path) {
                return Err(FRAME_REWRITTEN);
            }
            read_chunks(index, &dir.version)
        });
        // Errors may come from files of different versions as well.
        let is_same = {
            let _lock = lock_sframe_for_reading(slot);
            let index_path = path.join("chunks.b2frame");
            let is_index_same = || file.is_none_or(|file| file.is_at(&index_path));
            dir.is_at(path) && (result.is_ok() || is_index_same())
        };
        if is_same {
            return result;
        }
        let start = start.get_or_insert_with(Instant::now);
        if tries >= SFRAME_READ_TRIES && start.elapsed() >= SFRAME_READ_TIME {
            break;
        }
    }
    Err(Error::Changed("Sparse frame keeps being replaced"))
}

/// The IDs of the chunk files that the present index has, in order. This takes no lock.
pub(super) fn sframe_ids_at(path: &Path, offset: u64) -> Result<Vec<u64>, Error> {
    let (bytes, header_size, _) = read_sframe_index_at(path, offset)?;
    let (mut ids, _) = parse_sframe_offsets(&bytes, header_size)?;
    ids.sort_unstable();
    Ok(ids)
}

/// Bytes of the index of a sparse frame, the size of its header, and its file.
fn read_sframe_index_at(
    path: &Path,
    offset: u64,
) -> Result<(Vec<u8>, usize, Option<IndexFile>), Error> {
    let index_path = path.join("chunks.b2frame");
    let file = open_frame_file(&index_path).map_err(Error::io("Failed to read sframe index"))?;
    let metadata = file
        .metadata()
        .map_err(Error::io("Failed to read sframe index metadata"))?;
    let identity = FileIdentity::of(&metadata);
    let file_len = metadata.len();
    if offset > file_len {
        return Err(Error::Invalid("Sparse frame offset beyond end of index"));
    }
    let remaining = file_len - offset;
    if remaining < FRAME_HEADER_MIN_LEN as u64 {
        return Err(Error::Frame("sparse index too small"));
    }
    let mut header = vec![0u8; FRAME_HEADER_MIN_LEN];
    read_exact_at(&file, offset, &mut header, "Failed to read sframe index")?;
    let index = header.as_slice();
    if index[0] != MSGPACK_FIXARRAY_14 {
        return Err(Error::Frame("wrong marker"));
    }
    if index[1] != MSGPACK_STR8 || &index[2..10] != FRAME_MAGIC {
        return Err(Error::Frame("magic"));
    }
    if index[10] != MSGPACK_INT32 {
        return Err(Error::Frame("expected int32 for header_size"));
    }
    let header_size_i32 = i32::from_be_bytes(index[11..15].try_into().unwrap());
    if header_size_i32 < FRAME_HEADER_MIN_LEN as i32 {
        return Err(Error::Frame("header size"));
    }
    let header_size = header_size_i32 as usize;
    if header_size as u64 > remaining {
        return Err(Error::Frame("sparse index truncated before offsets"));
    }
    if index[15] != MSGPACK_UINT64 {
        return Err(Error::Frame("expected uint64 for frame_size"));
    }
    let frame_size = u64::from_be_bytes(index[16..24].try_into().unwrap());
    if frame_size < header_size as u64 || frame_size > remaining {
        return Err(Error::Frame("Invalid sparse frame index size"));
    }
    let frame_size =
        usize::try_from(frame_size).map_err(|_| Error::Frame("Invalid sparse frame index size"))?;
    let mut full_index = Vec::new();
    resize_zeroed_fallible(&mut full_index, frame_size)?;
    full_index[..FRAME_HEADER_MIN_LEN].copy_from_slice(index);
    if frame_size > FRAME_HEADER_MIN_LEN {
        read_exact_at(
            &file,
            offset + FRAME_HEADER_MIN_LEN as u64,
            &mut full_index[FRAME_HEADER_MIN_LEN..],
            "Failed to read sframe index",
        )?;
    }
    let index_file = identity.map(|identity| {
        let (header, tail) = full_index.split_at(header_size);
        let trailer = u32::from_be_bytes(full_index[frame_size - 22..][..4].try_into().unwrap());
        let trailer = tail.len().saturating_sub(trailer as usize);
        IndexFile::new(identity, offset, header, tail, trailer)
    });
    Ok((full_index, header_size, index_file))
}

/// Chunk IDs and special offsets in the index of a sparse frame, and the start of the
/// trailer.
fn parse_sframe_offsets(index: &[u8], header_size: usize) -> Result<(Vec<u64>, usize), Error> {
    let frame_size = index.len();
    if index[24] != MSGPACK_STR4 {
        return Err(Error::Frame("expected fixstr(4) for flags"));
    }
    if index[26] != 1 {
        return Err(Error::Frame("expected sparse directory frame type"));
    }

    if index[38] != MSGPACK_INT64 {
        return Err(Error::Frame("expected int64 for cbytes"));
    }
    let cbytes = i64::from_be_bytes(index[39..47].try_into().unwrap());
    if cbytes < 0 {
        return Err(Error::Frame("negative cbytes"));
    }
    let nbytes = i64::from_be_bytes(index[30..38].try_into().unwrap());
    if (cbytes == 0 && nbytes == 0) || is_chunkless_frame(nbytes, index.get(header_size).copied()) {
        return Ok((Vec::new(), header_size));
    }

    let offsets_len = offsets_chunk_len(index, header_size, frame_size)?;
    let offsets_end = header_size
        .checked_add(offsets_len)
        .ok_or(Error::Frame("offsets chunk overflow"))?;
    if offsets_end > frame_size {
        return Err(Error::Frame("sparse offsets extend past index"));
    }
    let offsets_payload = if offsets_len == 0 {
        Vec::new()
    } else {
        decompress_offsets(&index[header_size..offsets_end], 0)?
    };
    if offsets_payload.len() % 8 != 0 {
        return Err(Error::Frame("sparse offsets payload has invalid length"));
    }
    let mut offsets = Vec::with_capacity(offsets_payload.len() / 8);
    for bytes in offsets_payload.chunks_exact(8) {
        let offset = u64::from_le_bytes(bytes.try_into().unwrap());
        if offset & (1u64 << 63) != 0 && special_type_from_offset(offset).is_none() {
            return Err(Error::Frame("invalid special chunk offset"));
        }
        if special_type_from_offset(offset).is_none() && offset > u32::MAX as u64 {
            return Err(Error::Frame("sparse chunk ID exceeds filename space"));
        }
        offsets.push(offset);
    }
    let chunksize = i32::from_be_bytes(index[58..62].try_into().unwrap());
    if chunksize < 0 {
        return Err(Error::Frame("negative chunksize"));
    }
    terminal_empty_offset_index(offsets.len(), nbytes, chunksize as usize)?;

    Ok((offsets, offsets_end + stamp_len(&index[offsets_end..])))
}

fn parse_sframe_index_metadata(
    index: &[u8],
    header_size: usize,
    trailer_start: usize,
) -> Result<FrameMetadata, Error> {
    if index.len() < header_size || trailer_start > index.len() {
        return Err(Error::Frame("sparse index truncated"));
    }
    let metalayers = parse_metalayers(&index[..header_size])?;
    if index[24] != MSGPACK_STR4 {
        return Err(Error::Frame("expected fixstr(4) for flags"));
    }
    let general_flags = index[25];
    let frame_version = general_flags & 0x0F;
    if frame_version > BLOSC2_VERSION_FRAME_FORMAT {
        return Err(Error::Frame("unsupported frame version"));
    }
    let frame_vlblocks = general_flags & FRAME_VL_BLOCKS != 0;
    let variable_chunks = general_flags & FRAME_VARIABLE_CHUNKS != 0;
    if index[26] != 1 {
        return Err(Error::Frame("expected sparse directory frame type"));
    }

    let codec_flags = index[27];
    let frame_compcode = codec_flags & 0x0F;
    validate_frame_codec_format(frame_compcode)?;
    let compcode = if frame_compcode == BLOSC_UDCODEC_FORMAT {
        index[FRAME_UDCODEC]
    } else {
        frame_compcode
    };
    let compcode_meta = index[FRAME_CODEC_META];
    let clevel = (codec_flags >> 4) & 0x0F;
    let splitmode = decode_frame_splitmode(index[28]);

    if index[29] != MSGPACK_INT64 {
        return Err(Error::Frame("expected int64 for nbytes"));
    }
    let nbytes = i64::from_be_bytes(index[30..38].try_into().unwrap());
    if nbytes < 0 {
        return Err(Error::Frame("negative nbytes"));
    }
    if index[38] != MSGPACK_INT64 {
        return Err(Error::Frame("expected int64 for cbytes"));
    }
    let cbytes = i64::from_be_bytes(index[39..47].try_into().unwrap());
    if cbytes < 0 {
        return Err(Error::Frame("negative cbytes"));
    }
    let cbytes = if is_chunkless_frame(nbytes, index.get(header_size).copied()) {
        0
    } else {
        cbytes
    };
    if index[47] != MSGPACK_INT32 {
        return Err(Error::Frame("expected int32 for typesize"));
    }
    let typesize = i32::from_be_bytes(index[48..52].try_into().unwrap());
    if !(1..=BLOSC2_MAXTYPESIZE as i32).contains(&typesize) {
        return Err(Error::Frame("invalid typesize"));
    }
    if index[52] != MSGPACK_INT32 {
        return Err(Error::Frame("expected int32 for blocksize"));
    }
    let blocksize = i32::from_be_bytes(index[53..57].try_into().unwrap());
    if blocksize < 0 {
        return Err(Error::Frame("negative blocksize"));
    }
    if index[57] != MSGPACK_INT32 {
        return Err(Error::Frame("expected int32 for chunksize"));
    }
    let chunksize_i32 = i32::from_be_bytes(index[58..62].try_into().unwrap());
    if chunksize_i32 < -1 || (chunksize_i32 == -1 && (nbytes != 0 || cbytes != 0)) {
        return Err(Error::Frame("negative chunksize"));
    }
    let chunksize = chunksize_i32.max(0) as usize;
    if variable_chunks && chunksize != 0 {
        return Err(Error::Frame("variable chunk flag with nonzero chunksize"));
    }

    if index[62] != MSGPACK_INT16 {
        return Err(Error::Frame("expected int16 for nthreads_comp"));
    }
    if index[65] != MSGPACK_INT16 {
        return Err(Error::Frame("expected int16 for nthreads_decomp"));
    }
    let has_vlmeta = match index[68] {
        MSGPACK_TRUE => true,
        MSGPACK_FALSE => false,
        _ => return Err(Error::Frame("invalid VL-metalayer flag")),
    };
    if index[69] != MSGPACK_FIXEXT16 {
        return Err(Error::Frame("expected fixext16 for filters"));
    }
    if index[70] as usize > BLOSC2_MAX_FILTERS {
        return Err(Error::Frame("too many filters"));
    }
    let nfilters = index[70] as usize;
    let (filters, filters_meta) = read_frame_filters(index, 71, 79, nfilters);
    let use_dict = index[FRAME_OTHER_FLAGS2] & 0x01 != 0;
    let parsed_vlmetalayers = parse_vlmetalayers(&index[trailer_start..], has_vlmeta)?;
    Ok(FrameMetadata {
        cparams: CParams {
            compcode,
            clevel,
            typesize,
            blocksize,
            splitmode,
            filters,
            filters_meta,
            compcode_meta,
            use_dict,
            // C ignores the thread counts in the header.
            nthreads: compress::blosc2_get_nthreads(),
            ..Default::default()
        },
        dparams: DParams {
            nthreads: compress::blosc2_get_nthreads(),
            ..Default::default()
        },
        chunksize,
        nbytes,
        cbytes,
        metalayers,
        vlmetalayers: parsed_vlmetalayers.layers,
        frame_vlblocks,
        variable_chunks,
    })
}

/// Assemble a contiguous frame in memory from the sparse-frame index and
/// the per-chunk files in `path` so the regular contiguous-frame reader
/// can be reused.
fn contiguous_frame_from_sframe_index(
    index: &[u8],
    header_size: usize,
    offsets: &[u64],
    trailer_start: usize,
    path: &Path,
) -> Result<Vec<u8>, Error> {
    let trailer = &index[trailer_start..];
    let mut frame = index[..header_size].to_vec();
    let mut offsets_data = Vec::with_capacity(offsets.len() * 8);
    let mut data_cbytes = 0u64;
    let mut logical_cbytes = 0u64;
    // Chunk ID -> position and size in the assembled data section.
    let mut stored_chunks = std::collections::HashMap::<u64, (u64, u64)>::new();
    for &chunk_id in offsets {
        if special_type_from_offset(chunk_id).is_some() {
            offsets_data.extend_from_slice(&chunk_id.to_le_bytes());
            continue;
        }
        if let Some(&(chunk_offset, chunk_cbytes)) = stored_chunks.get(&chunk_id) {
            offsets_data.extend_from_slice(&chunk_offset.to_le_bytes());
            logical_cbytes = logical_cbytes
                .checked_add(chunk_cbytes)
                .ok_or(Error::Frame("sparse chunk size overflow"))?;
            continue;
        }
        let chunk_path = sframe_chunk_path_for_id(path, chunk_id)?;
        let (file, file_len) = open_sframe_chunk(&chunk_path)
            .map_err(Error::io("Failed to open sparse frame chunk"))?;
        let header = read_chunk_header_at(&file, 0, file_len)?;
        let chunk_cbytes =
            usize::try_from(header.cbytes).map_err(|_| Error::Frame("sparse chunk too large"))?;
        if chunk_cbytes as u64 > file_len {
            return Err(Error::Frame("sparse chunk size mismatch"));
        }
        // Read into the frame directly, so that there is no other copy.
        let chunk_start = frame.len();
        frame
            .try_reserve(chunk_cbytes)
            .map_err(|_| Error::OutOfMemory("Failed to allocate frame buffer"))?;
        frame.resize(chunk_start + chunk_cbytes, 0);
        read_exact_at(
            &file,
            0,
            &mut frame[chunk_start..],
            "Failed to read sparse frame chunk",
        )?;
        if !is_empty_repeat_chunk(&header) {
            compress::validate_chunk(&frame[chunk_start..]).map_err(Error::in_frame)?;
        }
        offsets_data.extend_from_slice(&data_cbytes.to_le_bytes());
        stored_chunks.insert(chunk_id, (data_cbytes, chunk_cbytes as u64));
        data_cbytes = data_cbytes
            .checked_add(chunk_cbytes as u64)
            .ok_or(Error::Frame("sparse chunk size overflow"))?;
        logical_cbytes = logical_cbytes
            .checked_add(chunk_cbytes as u64)
            .ok_or(Error::Frame("sparse chunk size overflow"))?;
    }
    let nbytes = i64::from_be_bytes(index[30..38].try_into().unwrap());
    let declared_cbytes = if is_chunkless_frame(nbytes, index.get(header_size).copied()) {
        0
    } else {
        i64::from_be_bytes(index[39..47].try_into().unwrap())
    };
    let variable_chunks = index[58..62] == [0; 4];
    if declared_cbytes != data_cbytes as i64
        && declared_cbytes != logical_cbytes as i64
        && !(variable_chunks && declared_cbytes > data_cbytes as i64)
    {
        return Err(Error::Frame("chunk cbytes total does not match frame"));
    }

    let offsets_chunk = if offsets_data.is_empty() {
        Vec::new()
    } else {
        build_offsets_chunk(&offsets_data)
    };
    let frame_size = header_size
        .checked_add(data_cbytes as usize)
        .and_then(|len| len.checked_add(offsets_chunk.len()))
        .and_then(|len| len.checked_add(trailer.len()))
        .ok_or(Error::Frame("sparse frame size overflow"))?;

    frame
        .try_reserve_exact(frame_size - frame.len())
        .map_err(|_| Error::OutOfMemory("Failed to allocate frame buffer"))?;
    frame[16..24].copy_from_slice(&(frame_size as u64).to_be_bytes());
    frame[26] = 0;
    frame[39..47].copy_from_slice(&(data_cbytes as i64).to_be_bytes());
    if offsets.is_empty() && variable_chunks {
        frame[30..38].copy_from_slice(&0i64.to_be_bytes());
    }
    frame.extend_from_slice(&offsets_chunk);
    frame.extend_from_slice(trailer);
    Ok(frame)
}

/// Read a sparse frame directory eagerly.
pub fn read_sframe_dir(path: &Path) -> Result<Schunk, Error> {
    read_sframe_dir_at(path, 0)
}

pub fn read_sframe_dir_at(path: &Path, offset: u64) -> Result<Schunk, Error> {
    let read_chunks = |index: SframeIndex<()>, _: &FrameVersion| {
        after_sframe_step("read index");
        let frame = contiguous_frame_from_sframe_index(
            &index.bytes,
            index.header_size,
            &index.offsets,
            index.trailer_start,
            path,
        )?;
        Ok((frame, index))
    };
    let (frame, index) = read_sframe_at(path, offset, |_, _, _| Ok(()), read_chunks)?;
    let mut schunk = read_frame(&frame)?;
    drop(frame);
    schunk.storage = FrameStorage::Sparse;
    let mut offsets = index.offsets;
    // Without the empty chunks at the end that were left out.
    offsets.truncate(schunk.nchunks() as usize);
    schunk.read_from = Some(Arc::new(ReadFrame {
        frame_len: Some(index.bytes.len() as u64),
        offsets,
    }));
    Ok(schunk)
}

/// Read a sparse frame directory lazily.
pub fn read_lazy_sframe_dir(path: &Path) -> Result<LazySchunk, Error> {
    read_lazy_sframe_dir_at(path, 0)
}

pub fn read_lazy_sframe_dir_at(path: &Path, offset: u64) -> Result<LazySchunk, Error> {
    read_sframe_at(
        path,
        offset,
        parse_sframe_index_metadata,
        |index, version| {
            // It would only give errors for the chunks that are gone.
            if !has_sframe_chunks(path, offset, &index) {
                return Err(FRAME_REWRITTEN);
            }
            read_lazy_sframe_chunks(path, index, version.clone())
        },
    )
}

/// Whether the index file is still the one that was read, or a later one that has all
/// of its chunks as well.
pub(super) fn has_sframe_chunks<T>(path: &Path, offset: u64, index: &SframeIndex<T>) -> bool {
    let index_path = path.join("chunks.b2frame");
    if index.file.is_none_or(|file| file.is_at(&index_path)) {
        return true;
    }
    let now = read_sframe_index_at(path, offset)
        .and_then(|(bytes, header_size, _)| parse_sframe_offsets(&bytes, header_size));
    now.is_ok_and(|(offsets, _)| {
        let offsets: std::collections::HashSet<u64> = offsets.into_iter().collect();
        index.offsets.iter().all(|offset| offsets.contains(offset))
    })
}

/// The part of [`read_lazy_sframe_dir_at`] that looks at the chunk files.
fn read_lazy_sframe_chunks(
    path: &Path,
    index: SframeIndex<FrameMetadata>,
    version: FrameVersion,
) -> Result<LazySchunk, Error> {
    let (offsets, meta, sframe_index) = (index.offsets, index.decoded, index.file);
    let chunk_spec = FrameChunkSpec {
        typesize: meta.cparams.typesize,
    };
    if !meta.frame_vlblocks {
        let on_use = chunks_on_use(
            &offsets,
            meta.nbytes,
            meta.chunksize,
            &chunk_spec,
            meta.cparams.blocksize,
            None,
            |id| {
                let path = sframe_chunk_path_for_id(path, id).ok()?;
                open_sframe_chunk(&path).ok().map(|(file, _)| file)
            },
        )?;
        if let Some(chunks) = on_use {
            return Ok(LazySchunk {
                cparams: meta.cparams,
                dparams: meta.dparams,
                chunksize: meta.chunksize,
                nbytes: meta.nbytes,
                cbytes: meta.cbytes,
                metalayers: meta.metalayers,
                vlmetalayers: meta.vlmetalayers,
                path: path.to_path_buf(),
                frame_offset: 0,
                regular_nbytes: meta.chunksize,
                chunks: LazyChunks::OnUse(Arc::new(chunks)),
                sframe: true,
                sframe_slot: sframe_slot(path),
                sframe_index,
                version,
                pin: None,
                watch: None,
            });
        }
    }
    let mut chunks = Vec::new();
    chunks
        .try_reserve_exact(offsets.len())
        .map_err(|_| Error::OutOfMemory("Failed to allocate frame chunks"))?;
    let mut total_nbytes = 0i64;
    let mut total_cbytes = 0i64;
    let mut unique_total_cbytes = 0i64;
    let mut expansion_left = MAX_OPEN_EXPANSION;
    let mut first_uses = std::collections::HashMap::<u64, usize>::new();
    let mut checked_empties = std::collections::HashSet::<u64>::new();
    let mut actual_vlblocks = false;
    let mut actual_regular_chunks = false;
    let terminal_empty_idx =
        terminal_empty_offset_index(offsets.len(), meta.nbytes, meta.chunksize)?;
    for (idx, &chunk_id) in offsets.iter().enumerate() {
        let terminal_empty = terminal_empty_idx.is_some_and(|first| idx >= first);
        if let Some(special) = special_type_from_offset(chunk_id) {
            if terminal_empty {
                continue;
            }
            if meta.chunksize == 0 {
                actual_regular_chunks = true;
                chunks.push(unknown_size_chunk_ref(chunk_id, special));
                continue;
            }
            let nbytes = special_chunk_nbytes(idx, offsets.len(), meta.nbytes, meta.chunksize)?;
            let chunk = synthetic_special_chunk_with_spec(
                special,
                nbytes,
                meta.cparams.blocksize,
                &chunk_spec,
            )?;
            let header = ChunkHeader::read(&chunk)
                .map_err(|_| Error::Frame("invalid special chunk header"))?;
            validate_embedded_chunk_header(&header, &chunk_spec)?;
            actual_regular_chunks = true;
            total_nbytes = total_nbytes
                .checked_add(nbytes as i64)
                .ok_or(Error::Frame("nbytes overflow"))?;
            chunks.push(LazyChunkRef {
                offset: chunk_id,
                cbytes: BLOSC_EXTENDED_HEADER_LENGTH,
                nbytes,
                special: Some(special),
                unknown_size: false,
            });
            continue;
        }
        if let Some(&first) = first_uses.get(&chunk_id).filter(|_| !terminal_empty) {
            let shared: LazyChunkRef = chunks[first].clone();
            charge_shared_lazy_chunk(&mut expansion_left, &shared)?;
            total_nbytes = total_nbytes
                .checked_add(shared.nbytes as i64)
                .ok_or(Error::Frame("nbytes overflow"))?;
            total_cbytes = total_cbytes
                .checked_add(shared.cbytes as i64)
                .ok_or(Error::Frame("cbytes overflow"))?;
            chunks.push(shared);
            continue;
        }
        if !terminal_empty {
            first_uses.insert(chunk_id, chunks.len());
        } else if !checked_empties.insert(chunk_id) {
            // A small index can repeat it millions of times.
            continue;
        }
        let chunk_path = sframe_chunk_path_for_id(path, chunk_id)?;
        let (file, file_len) = open_sframe_chunk(&chunk_path)
            .map_err(Error::io("Failed to open sparse frame chunk"))?;
        let header = read_chunk_header_at(&file, 0, file_len)?;
        validate_embedded_chunk_header(&header, &chunk_spec)?;
        if terminal_empty && header.nbytes != 0 {
            return Err(Error::Frame("terminal empty chunk has nonzero size"));
        }
        if header.vl_blocks() {
            actual_vlblocks = true;
        } else {
            actual_regular_chunks = true;
        }
        if header.cbytes as u64 > file_len {
            return Err(Error::Frame("sparse chunk size mismatch"));
        }
        let cbytes =
            usize::try_from(header.cbytes).map_err(|_| Error::Frame("sparse chunk too large"))?;
        total_nbytes = total_nbytes
            .checked_add(header.nbytes as i64)
            .ok_or(Error::Frame("nbytes overflow"))?;
        total_cbytes = total_cbytes
            .checked_add(header.cbytes as i64)
            .ok_or(Error::Frame("cbytes overflow"))?;
        unique_total_cbytes = unique_total_cbytes
            .checked_add(header.cbytes as i64)
            .ok_or(Error::Frame("cbytes overflow"))?;
        if terminal_empty && terminal_empty_idx != Some(offsets.len() - 1) {
            continue;
        }
        chunks.push(lazy_chunk_ref(chunk_id, cbytes, &header));
    }
    // Chunk files used more than once count once, as in the eager reader.
    if total_cbytes != meta.cbytes
        && unique_total_cbytes != meta.cbytes
        && !(meta.chunksize == 0 && unique_total_cbytes < meta.cbytes)
    {
        return Err(Error::Frame("chunk cbytes total does not match frame"));
    }
    let cbytes = unique_total_cbytes;
    validate_frame_vlblocks_flag(
        meta.frame_vlblocks && !chunks.is_empty(),
        meta.variable_chunks,
        actual_vlblocks,
        actual_regular_chunks,
    )?;
    let nbytes = checked_frame_nbytes(meta.nbytes, total_nbytes, meta.chunksize)?;
    Ok(LazySchunk {
        cparams: meta.cparams,
        dparams: meta.dparams,
        chunksize: meta.chunksize,
        nbytes,
        cbytes,
        metalayers: meta.metalayers,
        vlmetalayers: meta.vlmetalayers,
        path: path.to_path_buf(),
        frame_offset: 0,
        regular_nbytes: regular_lazy_nbytes(&chunks),
        chunks: LazyChunks::Listed(chunks),
        sframe: true,
        sframe_slot: sframe_slot(path),
        sframe_index,
        version,
        pin: None,
        watch: None,
    })
}

/// See [`LazySchunk::regular_nbytes`].
pub(super) fn regular_lazy_nbytes(chunks: &[LazyChunkRef]) -> usize {
    let size = chunks.first().map_or(0, |chunk| chunk.nbytes);
    let is_regular = |(idx, chunk): (usize, &LazyChunkRef)| {
        let is_last = idx + 1 == chunks.len();
        !chunk.unknown_size && (chunk.nbytes == size || is_last && chunk.nbytes < size)
    };
    match chunks.iter().enumerate().all(is_regular) {
        true => size,
        false => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;

    #[test]
    fn test_sparse_chunk_size_is_checked_against_its_file() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"sparse chunk").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("short-chunk");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let chunk_path = path.join("00000000.chunk");
        let chunk = std::fs::read(&chunk_path).unwrap();
        let expected = Error::Frame("sparse chunk size mismatch");
        let mut too_long = chunk.clone();
        too_long[12..16].copy_from_slice(&i32::MAX.to_le_bytes());
        for (chunk, when_used) in [
            (&chunk[..chunk.len() - 1], expected.clone()),
            (&too_long, Error::Frame("damaged chunk")),
        ] {
            std::fs::write(&chunk_path, chunk).unwrap();
            assert_eq!(read_sframe_dir(&path).err().unwrap(), expected);
            // Other chunks could still be used.
            let opened = Schunk::open_sparse_frame(&path).unwrap();
            assert_eq!(opened.decompress_chunk(0).unwrap_err(), when_used);
        }
    }

    #[test]
    #[cfg_attr(not(unix), ignore = "small sparse frames are written again there")]
    fn test_opened_sparse_frame_mutations_persist() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-sparse.b2frame");
        frame_mutation_seed().write_sparse_frame_dir(&path).unwrap();

        let mut opened = Schunk::open_sparse_frame(&path).unwrap();
        mutate_opened_frame_schunk(&mut opened);

        assert_opened_frame_mutations_persisted(Schunk::open_sparse_frame(&path).unwrap());
        assert!(path.join("chunks.b2frame").is_file());
        let index = std::fs::read(path.join("chunks.b2frame")).unwrap();
        assert_eq!(frame_offsets_from_bytes(&index, 0), vec![2, 4, 5, 3]);
        assert!(!path.join("00000000.chunk").exists());
        // An updated chunk gets a new file.
        assert!(!path.join("00000001.chunk").exists());
        assert!(path.join("00000002.chunk").is_file());
        assert!(path.join("00000003.chunk").is_file());
        assert!(path.join("00000004.chunk").is_file());
        assert!(path.join("00000005.chunk").is_file());
    }

    #[test]
    #[cfg_attr(not(unix), ignore = "small sparse frames are written again there")]
    fn test_opened_sparse_frame_mutations_rewrite_duplicate_ids_and_stale_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-duplicate-sparse.b2frame");
        let chunk = b"same-sparse-data".repeat(4);
        let left = b"left-sparse-data".repeat(4);
        let middle = b"mid-sparse-data!".repeat(4);
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(&chunk).unwrap();
        schunk.append_buffer(&chunk).unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();

        let rewrite_sparse_offsets = |offsets: &[u64]| {
            let index_path = path.join("chunks.b2frame");
            let index = std::fs::read(&index_path).unwrap();
            let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
            let frame_size = u64::from_be_bytes(index[16..24].try_into().unwrap()) as usize;
            let offsets_header = ChunkHeader::read(&index[header_size..]).unwrap();
            let old_offsets_end = header_size + offsets_header.cbytes as usize;
            let mut offsets_payload = Vec::with_capacity(offsets.len() * 8);
            for &offset in offsets {
                offsets_payload.extend_from_slice(&offset.to_le_bytes());
            }
            let offsets_chunk = frame::build_offsets_chunk(&offsets_payload);
            let mut rewritten = index[..header_size].to_vec();
            rewritten.extend_from_slice(&offsets_chunk);
            rewritten.extend_from_slice(&index[old_offsets_end..frame_size]);
            let rewritten_len = rewritten.len() as u64;
            rewritten[16..24].copy_from_slice(&rewritten_len.to_be_bytes());
            std::fs::write(index_path, rewritten).unwrap();
        };

        rewrite_sparse_offsets(&[1, 1]);
        std::fs::write(path.join("00000002.chunk"), schunk.chunk(0).unwrap()).unwrap();
        let mut opened = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(
            blosc2_frame_get_offsets(&opened),
            (BLOSC2_ERROR_SUCCESS, Some(vec![1, 1]))
        );
        assert_eq!(
            opened.decompress_all().unwrap(),
            [chunk.as_slice(), chunk.as_slice()].concat()
        );

        opened.update_buffer(0, &left).unwrap();
        opened.insert_buffer(1, &middle).unwrap();
        opened.delete_chunk(2).unwrap();
        opened.reorder_chunks(&[1, 0]).unwrap();

        // Other files are left alone, also those that nobody uses.
        assert!(path.join("00000000.chunk").is_file());
        assert!(path.join("00000002.chunk").is_file());
        // The last chunk that used this one was deleted.
        assert!(!path.join("00000001.chunk").exists());
        let index = std::fs::read(path.join("chunks.b2frame")).unwrap();
        assert_eq!(frame_offsets_from_bytes(&index, 0), vec![4, 3]);
        let expected = [middle.as_slice(), left.as_slice()].concat();
        assert_eq!(
            Schunk::open_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            expected
        );
        assert_eq!(
            Schunk::open_lazy_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            expected
        );
    }

    #[test]
    fn test_sparse_frame_directory_roundtrip() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        schunk.add_metalayer("kind", b"sframe").unwrap();
        schunk.add_vlmetalayer("owner", b"rust").unwrap();
        let chunks: Vec<Vec<u8>> = (0..3)
            .map(|chunk| {
                (0..1024u32)
                    .flat_map(|i| (i + chunk * 1024).to_le_bytes())
                    .collect()
            })
            .collect();
        for chunk in &chunks {
            schunk.append_buffer(chunk).unwrap();
        }
        let zero_chunk = vec![0u8; chunks[0].len()];
        schunk.append_buffer(&zero_chunk).unwrap();
        let special_header = schunk.chunk_header(3).unwrap();
        assert_eq!(special_header.special_type(), BLOSC2_SPECIAL_ZERO);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("array.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        assert!(path.join("chunks.b2frame").is_file());
        assert!(path.join("00000000.chunk").is_file());
        assert!(path.join("00000001.chunk").is_file());
        assert!(path.join("00000002.chunk").is_file());
        assert!(!path.join("00000003.chunk").exists());

        let restored = Schunk::open_sparse_frame(&path).unwrap();
        let restored_cbytes: i64 = (0..3)
            .map(|idx| restored.chunk_header(idx).unwrap().cbytes as i64)
            .sum();
        assert_eq!(restored.cbytes, restored_cbytes);
        assert_eq!(restored.metalayer("kind"), Some(&b"sframe"[..]));
        assert_eq!(restored.vlmetalayer("owner"), Some(&b"rust"[..]));
        for (idx, expected) in chunks.iter().enumerate() {
            assert_eq!(
                restored.decompress_chunk(idx as i64).unwrap(),
                expected.as_slice()
            );
        }
        assert_eq!(restored.decompress_chunk(3).unwrap(), zero_chunk);
        let restored_special = restored.chunk_header(3).unwrap();
        assert_eq!(restored_special.special_type(), BLOSC2_SPECIAL_ZERO);

        let opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(
            opened.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        assert_eq!(lazy.nchunks(), 4);
        assert_eq!(lazy.chunk_refs()[1].offset, 1);
        assert_eq!(
            lazy.chunk_refs()[3].offset,
            frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO)
        );
        assert_eq!(lazy.chunk_refs()[3].special, Some(BLOSC2_SPECIAL_ZERO));
        assert!(lazy.chunk_refs()[3].cbytes > 0);
        assert_eq!(lazy.decompress_chunk(2).unwrap(), chunks[2]);
        assert_eq!(lazy.get_slice(chunks[0].len() - 4, 12).unwrap(), {
            let mut expected = Vec::new();
            expected.extend_from_slice(&chunks[0][chunks[0].len() - 4..]);
            expected.extend_from_slice(&chunks[1][..8]);
            expected
        });

        let mut replacement = Schunk::new(cparams, DParams::default());
        replacement.add_metalayer("kind", b"new").unwrap();
        replacement.append_buffer(b"replacement").unwrap();
        replacement.write_sparse_frame_dir(&path).unwrap();
        assert!(path.join("chunks.b2frame").is_file());
        assert!(path.join("00000000.chunk").is_file());
        assert!(!path.join("00000001.chunk").exists());
        assert!(!path.join("00000002.chunk").exists());

        let overwritten = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(overwritten.nchunks(), 1);
        assert_eq!(overwritten.metalayer("kind"), Some(&b"new"[..]));
        assert_eq!(overwritten.decompress_all().unwrap(), b"replacement");
    }

    #[test]
    fn test_sparse_frame_accepts_duplicate_and_rejects_wrapped_chunk_ids() {
        let mut schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            },
            DParams::default(),
        );
        let chunk = b"same sparse chunk payload".repeat(8);
        schunk.append_buffer(&chunk).unwrap();
        schunk.append_buffer(&chunk).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sparse-id-validation.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();

        let rewrite_sparse_offsets = |offsets: &[u64]| {
            let index_path = path.join("chunks.b2frame");
            let index = std::fs::read(&index_path).unwrap();
            let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
            let frame_size = u64::from_be_bytes(index[16..24].try_into().unwrap()) as usize;
            let offsets_header = ChunkHeader::read(&index[header_size..]).unwrap();
            let old_offsets_end = header_size + offsets_header.cbytes as usize;
            let mut offsets_payload = Vec::with_capacity(offsets.len() * 8);
            for &offset in offsets {
                offsets_payload.extend_from_slice(&offset.to_le_bytes());
            }
            let offsets_chunk = frame::build_offsets_chunk(&offsets_payload);
            let mut rewritten = index[..header_size].to_vec();
            rewritten.extend_from_slice(&offsets_chunk);
            rewritten.extend_from_slice(&index[old_offsets_end..frame_size]);
            let rewritten_len = rewritten.len() as u64;
            rewritten[16..24].copy_from_slice(&rewritten_len.to_be_bytes());
            std::fs::write(index_path, rewritten).unwrap();
        };

        rewrite_sparse_offsets(&[0, 0]);
        let duplicated = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(duplicated.decompress_chunk(0).unwrap(), chunk);
        assert_eq!(duplicated.decompress_chunk(1).unwrap(), chunk);
        assert_eq!(
            blosc2_frame_get_offsets(&duplicated),
            (BLOSC2_ERROR_SUCCESS, Some(vec![0, 0]))
        );
        let mut mutated = duplicated.clone();
        let offsets = blosc2_frame_get_offsets(&mutated);
        assert_eq!(offsets, (BLOSC2_ERROR_SUCCESS, Some(vec![0, 0])));
        mutated.append_buffer(&chunk).unwrap();
        assert_eq!(mutated.nchunks(), 3);
        // No frame has these chunks.
        let offsets = blosc2_frame_get_offsets(&mutated);
        assert_eq!(offsets, (BLOSC2_ERROR_FAILURE, None));

        rewrite_sparse_offsets(&[0x1_0000_0000, 0x1_0000_0000]);
        let eager_err = match Schunk::open_sparse_frame(&path) {
            Ok(_) => panic!("wrapped sparse chunk ID should be rejected"),
            Err(err) => err,
        };
        assert!(
            eager_err
                .to_string()
                .contains("sparse chunk ID exceeds filename space"),
            "{eager_err}"
        );
        let lazy_err = match Schunk::open_lazy_sparse_frame(&path) {
            Ok(_) => panic!("wrapped sparse chunk ID should be rejected"),
            Err(err) => err,
        };
        assert!(
            lazy_err
                .to_string()
                .contains("sparse chunk ID exceeds filename space"),
            "{lazy_err}"
        );
    }

    #[test]
    fn test_sparse_chunk_files_ignore_trailing_bytes() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"first payload").unwrap();
        schunk.append_buffer(b"second payload").unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trailing-sframe.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let chunk_path = path.join("00000001.chunk");
        let mut chunk = std::fs::read(&chunk_path).unwrap();
        chunk.extend_from_slice(b"trailing chunk bytes");
        std::fs::write(&chunk_path, chunk).unwrap();

        let eager = Schunk::open_sparse_frame(&path).unwrap();
        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        assert_eq!(
            eager.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
        assert_eq!(
            lazy.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
    }

    #[test]
    fn test_sparse_frame_rejects_mismatched_declared_cbytes() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"first payload").unwrap();
        schunk.append_buffer(b"second payload").unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad-cbytes-sframe.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let index_path = path.join("chunks.b2frame");
        let mut index = std::fs::read(&index_path).unwrap();
        let cbytes = i64::from_be_bytes(index[39..47].try_into().unwrap());
        index[39..47].copy_from_slice(&(cbytes - 1).to_be_bytes());
        std::fs::write(&index_path, index).unwrap();

        assert_eq!(
            read_sframe_dir(&path).err(),
            Some(Error::Frame("chunk cbytes total does not match frame"))
        );
        // Opening does not look at the chunks, for which the total does not matter.
        let opened = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(
            opened.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
        assert_eq!(
            Schunk::open_lazy_sparse_frame(&path).err(),
            Some(Error::Frame("chunk cbytes total does not match frame"))
        );
    }

    #[test]
    fn test_variable_sparse_frame_accepts_stale_c_totals() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"first payload").unwrap();
        schunk.append_buffer(b"second payload").unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stale.b2sdir");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let index_path = path.join("chunks.b2frame");
        let mut index = std::fs::read(&index_path).unwrap();
        index[30..38].copy_from_slice(&(schunk.nbytes + 100).to_be_bytes());
        index[39..47].copy_from_slice(&(schunk.cbytes + 50).to_be_bytes());
        std::fs::write(&index_path, index).unwrap();

        let eager = Schunk::open_sparse_frame(&path).unwrap();
        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        // Opening does not look at the chunks, so these are the totals in the file, as in C.
        let totals = (schunk.nbytes + 100, schunk.cbytes + 50);
        assert_eq!((eager.nbytes, eager.cbytes), totals);
        assert_eq!((lazy.nbytes, lazy.cbytes), (27, schunk.cbytes));
        assert_eq!(
            eager.decompress_all().unwrap(),
            b"first payloadsecond payload"
        );
        assert_eq!(
            lazy.decompress_all().unwrap(),
            b"first payloadsecond payload"
        );
    }

    #[test]
    fn test_sparse_frame_retains_materialized_terminal_empty_chunk() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                blocksize: 32,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_buffer(&[1u8; 32]).unwrap();
        schunk.append_buffer(&[]).unwrap();
        assert_eq!(schunk.nchunks(), 2);
        assert_eq!(schunk.nbytes, 32);
        assert_eq!(schunk.chunksize, 32);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("terminal-empty.sframe");
        schunk.write_sparse_frame_dir(&path).unwrap();

        let restored = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(restored.nchunks(), 2);
        assert_eq!(restored.nbytes, 32);
        assert_eq!(restored.decompress_chunk(0).unwrap(), vec![1u8; 32]);
        assert_eq!(restored.decompress_chunk(1).unwrap(), Vec::<u8>::new());
        assert_eq!(restored.decompress_all().unwrap(), vec![1u8; 32]);

        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        assert_eq!(lazy.nchunks(), 2);
        assert_eq!(lazy.nbytes, 32);
        assert_eq!(lazy.decompress_chunk(1).unwrap(), Vec::<u8>::new());
        assert_eq!(lazy.decompress_all().unwrap(), vec![1u8; 32]);
    }

    #[test]
    fn test_sparse_special_chunk_is_stored_when_frame_becomes_variable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("special-to-variable");
        let mut schunk = schunk_with_typesize(4);
        schunk.append_buffer(&[0; 4000]).unwrap();
        schunk.append_buffer(&mixed_data(2000)).unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        opened.append_buffer(&mixed_data(4000)).unwrap();
        let mut expected = vec![vec![0; 4000], mixed_data(2000), mixed_data(4000)];
        assert_eq!(chunks_on_disk(&path), expected);

        // And back to a fixed chunksize, where the special offset is used again.
        opened.delete_chunk(1).unwrap();
        opened.set_slice(4000, &[7; 4]).unwrap();
        expected.remove(1);
        expected[1][..4].fill(7);
        assert_eq!(chunks_on_disk(&path), expected);
    }

    #[test]
    fn test_lazy_and_eager_agree_on_sizes_of_shared_sparse_chunks() {
        let data = mixed_data(64);
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&data).unwrap();
        schunk.append_buffer(&data).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let index_path = path.join("chunks.b2frame");
        let index = std::fs::read(&index_path).unwrap();
        let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
        let offsets_len = frame::offsets_chunk_len(&index, header_size, index.len()).unwrap();
        let mut shared = index[..header_size].to_vec();
        shared.extend(frame::build_offsets_chunk(&frame::offsets_bytes(&[0, 0])));
        shared.extend_from_slice(&index[header_size + offsets_len..]);
        let len = shared.len() as u64;
        shared[16..24].copy_from_slice(&len.to_be_bytes());
        std::fs::write(&index_path, shared).unwrap();
        let eager = Schunk::open_sparse_frame(&path).unwrap();
        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        // The header still counts both files.
        assert_eq!(
            (lazy.cbytes, eager.cbytes),
            (schunk.cbytes / 2, schunk.cbytes)
        );
        assert_eq!(eager.decompress_all().unwrap(), data.repeat(2));
        assert_eq!(lazy.decompress_all().unwrap(), data.repeat(2));
    }

    /// Other processes replace a directory with plain renames, as this does.
    #[cfg(unix)]
    #[test]
    fn sparse_frame_replaced_by_another_process_is_never_mixed() {
        let cases = [HowToRead::InMemory, HowToRead::Open, HowToRead::Lazy];
        for (how, new_len) in cases.into_iter().flat_map(|how| [(how, 4), (how, 1)]) {
            let dir = tempfile::tempdir().unwrap();
            let paths = ["frame", "new", ".frame.old.0"].map(|name| dir.path().join(name));
            let [path, new, old] = paths.clone();
            write_filled_sframe(&path, 1, 4);
            write_filled_sframe(&new, 2, new_len);
            // Else opening only looks at one chunk.
            let during_open = usize::from(how == HowToRead::InMemory);
            let swap = move |call| {
                if call == during_open {
                    std::fs::rename(&path, &old).unwrap();
                    std::fs::rename(&new, &path).unwrap();
                }
            };
            let (filling, _) = with_chunk_hook(swap, || sframe_filling(&paths[0], how));
            assert_eq!(filling, Ok((new_len, vec![2])), "{how:?}");
        }

        // Too late for opening it again.
        for (how, expected) in [
            (HowToRead::Open, FRAME_CHANGED),
            (HowToRead::Lazy, FRAME_REWRITTEN),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let paths = ["frame", "new", ".frame.old.0"].map(|name| dir.path().join(name));
            let [path, new, old] = paths.clone();
            write_filled_sframe(&path, 1, 4);
            write_filled_sframe(&new, 2, 4);
            let swap = move |call| {
                if call == 2 {
                    std::fs::rename(&path, &old).unwrap();
                    std::fs::rename(&new, &path).unwrap();
                }
            };
            let (filling, _) = with_chunk_hook(swap, || sframe_filling(&paths[0], how));
            assert_eq!(filling, Err(expected));
        }
    }

    #[cfg(unix)]
    #[test]
    fn sparse_frame_missing_while_it_is_replaced_is_waited_for() {
        let dir = tempfile::tempdir().unwrap();
        let [path, old] = ["frame", ".frame.old.0"].map(|name| dir.path().join(name));
        for how in [HowToRead::InMemory, HowToRead::Open, HowToRead::Lazy] {
            write_filled_sframe(&path, 1, 3);
            std::fs::rename(&path, &old).unwrap();
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    std::thread::sleep(Duration::from_millis(30));
                    std::fs::rename(&old, &path).unwrap();
                });
                assert_eq!(sframe_filling(&path, how), Ok((3, vec![1])));
            });
            // It goes away while its chunks are being read.
            let (from, to) = (path.clone(), old.clone());
            let hide = move |call| {
                if call == usize::from(how == HowToRead::InMemory) {
                    std::fs::rename(&from, &to).unwrap();
                    let (from, to) = (from.clone(), to.clone());
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_millis(30));
                        std::fs::rename(&to, &from).unwrap();
                    });
                }
            };
            let (filling, _) = with_chunk_hook(hide, || sframe_filling(&path, how));
            assert_eq!(filling, Ok((3, vec![1])));
        }

        // Neither a frame that is not there nor a missing chunk is waited for.
        let missing = dir.path().join("missing");
        let not_found = std::io::ErrorKind::NotFound.into();
        assert!(!is_sframe_being_replaced(&missing, &not_found));
        let err = Schunk::open(missing.to_str().unwrap()).err().unwrap();
        assert!(
            err.to_string()
                .starts_with("Failed to read file: No such file"),
            "{err}"
        );
        let err = Schunk::open_sparse_frame(&missing).err().unwrap();
        assert!(
            err.to_string()
                .starts_with("Failed to read sframe directory: No such file"),
            "{err}"
        );
        std::fs::rename(sframe_chunk_path(&path, 1), dir.path().join("chunk")).unwrap();
        let (result, calls) = with_chunk_hook(|_| (), || read_sframe_dir(&path));
        let err = result.err().unwrap();
        assert!(
            err.to_string()
                .starts_with("Failed to open sparse frame chunk: No such file"),
            "{err}"
        );
        assert_eq!(calls, 2);
        // After a crash the old version may stay there without a new one.
        std::fs::rename(&path, &old).unwrap();
        let start = Instant::now();
        assert!(Schunk::open_sparse_frame(&path).is_err());
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    #[cfg(unix)]
    #[test]
    fn reading_a_sparse_frame_that_is_always_replaced_ends() {
        let dir = tempfile::tempdir().unwrap();
        let [path, other] = ["frame", "other"].map(|name| dir.path().join(name));
        let hidden = dir.path().join(".frame.old.0");
        write_filled_sframe(&path, 1, 3);
        write_filled_sframe(&other, 2, 3);
        let target = path.clone();
        let swap = move |_| {
            std::fs::rename(&target, &hidden).unwrap();
            std::fs::rename(&other, &target).unwrap();
            std::fs::rename(&hidden, &other).unwrap();
        };
        let start = Instant::now();
        // Three chunks are an odd number of swaps, so each try ends with the other one.
        let (result, _) = with_chunk_hook(swap, || read_sframe_dir(&path));
        assert_eq!(
            result.err().unwrap(),
            Error::Changed("Sparse frame keeps being replaced")
        );
        assert!(start.elapsed() < Duration::from_secs(20));
    }

    #[cfg(unix)]
    #[test]
    fn directories_without_an_index_file_are_not_waited_for() {
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&[2; 400]).unwrap();
        let start = Instant::now();
        let path = dir.path().join("foreign");
        std::fs::create_dir(&path).unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();
        // Another directory gets there after looking for an index file.
        let foreign = path.clone();
        std::fs::rename(&path, dir.path().join("frame")).unwrap();
        at_sframe_step("looked for index", move || {
            std::fs::create_dir(&foreign).unwrap();
            std::fs::write(foreign.join("notes"), "text").unwrap();
        });
        assert!(schunk.write_sparse_frame_dir(&path).is_err());
        AFTER_SFRAME_STEP.set(None);
        assert!(schunk.write_sparse_frame_dir(&path).is_err());
        assert_eq!(std::fs::read(path.join("notes")).unwrap(), b"text");
        assert_eq!(std::fs::read_dir(&path).unwrap().count(), 1);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
        assert!(start.elapsed() < SFRAME_LOCK_TIMEOUT);
    }

    /// Another process changes the frame after its index was read.
    #[cfg(unix)]
    #[test]
    fn sparse_frame_that_is_changed_in_place_while_it_is_opened_is_read_again() {
        for how in [HowToRead::InMemory, HowToRead::Open, HowToRead::Lazy] {
            let dir = tempfile::tempdir().unwrap();
            let [path, new] = ["frame", "new"].map(|name| dir.path().join(name));
            write_filled_sframe(&path, 1, 3);
            copy_dir(&path, &new);
            let mut schunk = Schunk::open_sparse_frame(&new).unwrap();
            for idx in 0..3 {
                schunk.update_buffer(idx, &[2; 400]).unwrap();
            }
            let target = path.clone();
            let change = move |call| {
                if call > 0 {
                    return;
                }
                let ids = |dir: &Path| -> Vec<_> {
                    let entries = std::fs::read_dir(dir).unwrap();
                    let names = entries.map(|entry| entry.unwrap().file_name());
                    names.filter(|name| name != "chunks.b2frame").collect()
                };
                let old_ids = ids(&target);
                for name in ids(&new) {
                    assert!(!old_ids.contains(&name));
                    std::fs::copy(new.join(&name), target.join(&name)).unwrap();
                }
                std::fs::rename(new.join("chunks.b2frame"), target.join("chunks.b2frame")).unwrap();
                for name in old_ids {
                    std::fs::remove_file(target.join(name)).unwrap();
                }
            };
            let (filling, _) = with_chunk_hook(change, || sframe_filling(&path, how));
            assert_eq!(filling, Ok((3, vec![2])), "{how:?}");
        }
    }

    /// A directory can hold very many frames, so nothing may list it.
    #[cfg(unix)]
    #[test]
    fn missing_frames_take_few_lookups_and_no_listing() {
        use std::os::unix::fs::PermissionsExt;
        let set_mode = |path: &Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        fn lookups<T>(test: impl FnOnce() -> T) -> (T, usize) {
            let before = SFRAME_BACKUP_LOOKUPS.get();
            let result = test();
            (result, SFRAME_BACKUP_LOOKUPS.get() - before)
        }
        let dir = tempfile::tempdir().unwrap();
        let [path, old, file, sparse] =
            ["frame", ".frame.old.0", "file", "sparse"].map(|name| dir.path().join(name));
        // Files can be used and made in it, but listing it fails, unless we are root.
        set_mode(dir.path(), 0o311);

        let limit = SFRAME_BACKUP_LOOKUP_NAMES as usize + 1;
        let name = path.to_str().unwrap();
        assert_eq!(lookups(|| Schunk::open(name).is_err()), (true, limit));
        let open_lazy = || Schunk::open_lazy_frame(&path).is_err();
        assert_eq!(lookups(open_lazy), (true, limit));
        let open_at = || Schunk::open_frame_at(&path, 0).is_err();
        assert_eq!(lookups(open_at), (true, limit));

        // Making, opening, changing and replacing frames does not look for old ones.
        let ((), count) = lookups(|| {
            for (path, is_sparse) in [(&file, false), (&sparse, true)] {
                let mut schunk = Schunk::new(CParams::default(), DParams::default());
                schunk.append_buffer(&[1; 400]).unwrap();
                for _ in 0..2 {
                    match is_sparse {
                        true => schunk.write_sparse_frame_dir(path).unwrap(),
                        false => schunk.to_file(path.to_str().unwrap()).unwrap(),
                    }
                }
                let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
                for value in 2..5 {
                    opened.append_buffer(&[value; 400]).unwrap();
                }
                opened.update_buffer(0, &[9; 400]).unwrap();
                opened.add_vlmetalayer("vl", b"abc").unwrap();
                opened.delete_chunk(1).unwrap();
                let lazy = Schunk::open_lazy_frame(path).unwrap();
                assert_eq!(lazy.decompress_all().unwrap().len(), 1200);
            }
            schunk_append_twice(&file);
        });
        assert_eq!(count, 0);

        // A frame that is being replaced is found without a listing.
        write_filled_sframe(&path, 1, 3);
        std::fs::rename(&path, &old).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(30));
                std::fs::rename(&old, &path).unwrap();
            });
            assert_eq!(sframe_filling(&path, HowToRead::Open), Ok((3, vec![1])));
        });
        set_mode(dir.path(), 0o755);
    }

    #[cfg(unix)]
    fn schunk_append_twice(path: &Path) {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(&[1; 400]).unwrap();
        for _ in 0..2 {
            let offset = schunk.append_contiguous_frame_file(path).unwrap();
            assert!(Schunk::open_frame_at(path, offset).is_ok());
        }
    }
}
