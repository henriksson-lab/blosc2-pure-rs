//! Contiguous frames as bytes, and what both kinds of frames have in common.

use super::*;

/// Whether the chunks are made of variable-length blocks. They are public, so
/// `Schunk::vlblocks` may be out of date.
pub(in crate::schunk) fn has_vlblocks(schunk: &Schunk) -> bool {
    schunk
        .chunks
        .first()
        .and_then(|chunk| ChunkHeader::read(chunk).ok())
        .is_some_and(|header| header.vl_blocks())
}

/// Frames cannot hold regular chunks and chunks with VL-blocks together, nor
/// chunks that are damaged or cut off.
pub(in crate::schunk) fn validate_chunk_kinds(schunk: &Schunk) -> std::io::Result<()> {
    let is_damaged = |chunk: &Vec<u8>| {
        ChunkHeader::read(chunk).is_err()
            || !compress::chunk_sizes(chunk).is_ok_and(|(_, cbytes, _)| cbytes <= chunk.len())
    };
    if schunk.chunks.iter().any(is_damaged) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Cannot write a damaged chunk to a frame",
        ));
    }
    let vlblocks = has_vlblocks(schunk);
    let is_other_kind = |chunk: &Vec<u8>| {
        ChunkHeader::read(chunk).is_ok_and(|header| header.vl_blocks() != vlblocks)
    };
    if schunk.chunks.iter().any(is_other_kind) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Cannot mix regular and VL-block chunks",
        ));
    }
    Ok(())
}

/// Return a chunkless view of a schunk whose chunks hold no data at all.
///
/// C treats every frame with zero `nbytes` as having no chunks and expects
/// the trailer right after the header, so neither empty chunks nor an
/// offsets chunk may be written.
pub(super) fn chunkless_view(schunk: &Schunk) -> Option<Schunk> {
    let has_data = |chunk: &Vec<u8>| ChunkHeader::read(chunk).map_or(true, |h| h.nbytes != 0);
    if schunk.chunks.is_empty() || schunk.chunks.iter().any(has_data) {
        return None;
    }
    let mut view = schunk.detached_with_chunks(Vec::new());
    view.frame_offsets = None;
    view.variable_chunks = false;
    view.vlblocks = false;
    Some(view)
}

/// `schunk` with its chunks as they are now, copied only if views share them.
pub(super) fn with_current_chunks(schunk: &Schunk) -> Cow<'_, Schunk> {
    match schunk.has_shared_chunks() {
        true => Cow::Owned(schunk.clone()),
        false => Cow::Borrowed(schunk),
    }
}

/// Write a frame from a schunk.
pub fn write_frame(schunk: &Schunk) -> Vec<u8> {
    let schunk = with_current_chunks(schunk);
    let view = chunkless_view(&schunk);
    let schunk = view.as_ref().unwrap_or(&schunk);
    let info = schunk.frame_info();
    let special_typesize = info.special_typesize();
    let cbytes: i64 = schunk
        .chunks
        .iter()
        .map(|chunk| stored_frame_chunk_len(chunk, special_typesize) as i64)
        .sum();

    // Build header first to know its size
    let header = build_header(&info, cbytes);
    let header_size = header.len();

    // Build the offset index as a Blosc2 chunk with int64 offsets
    let offsets_data = build_offsets(schunk, header_size, special_typesize);
    let offsets_chunk = if !offsets_data.is_empty() {
        build_offsets_chunk(&offsets_data)
    } else {
        Vec::new()
    };

    // Build trailer
    let trailer = build_trailer(&info);

    // Assemble the frame
    let frame_size = header_size + cbytes as usize + offsets_chunk.len() + trailer.len();
    let mut frame = Vec::with_capacity(frame_size);
    frame.extend_from_slice(&header);

    // Data chunks
    for chunk in &schunk.chunks {
        let stored = stored_frame_chunk(chunk, special_typesize);
        if let Some(stored) = stored.expect("special chunk was checked for its length") {
            frame.extend_from_slice(&stored);
        }
    }

    // Offset index
    frame.extend_from_slice(&offsets_chunk);

    // Trailer
    frame.extend_from_slice(&trailer);

    // Update frame_size in header (bytes 16-23, big-endian uint64)
    let actual_size = frame.len() as u64;
    frame[16..24].copy_from_slice(&actual_size.to_be_bytes());

    frame
}

/// Write a frame directly to a writer without materializing the whole frame.
pub fn write_frame_to_writer<W: Write>(schunk: &Schunk, writer: &mut W) -> std::io::Result<()> {
    write_frame_to_writer_active_chunks(&with_current_chunks(schunk), writer)
}

/// Seekable writer for fixed-size regular contiguous frames.
///
/// This is used by the CLI to avoid retaining every compressed chunk in
/// memory. It reuses the normal frame helpers for headers, trailers,
/// special offsets, and offset-index encoding, but deliberately rejects
/// variable-sized or VL-block sequences so those stay on the general
/// [`Schunk`] path.
pub struct FixedFrameStreamWriter<W: Write + Seek> {
    schunk: Schunk,
    writer: W,
    offsets: Vec<u64>,
    nbytes: i64,
    cbytes: i64,
    data_cbytes: u64,
    chunksize: usize,
    last_nbytes: Option<usize>,
    header_len: usize,
    finished: bool,
}

impl<W: Write + Seek> FixedFrameStreamWriter<W> {
    pub fn new(template: &Schunk, mut writer: W) -> std::io::Result<Self> {
        let mut schunk = template.clone();
        schunk.chunks.clear();
        schunk.nbytes = 0;
        schunk.cbytes = 0;
        schunk.chunksize = 0;
        schunk.variable_chunks = false;
        schunk.vlblocks = false;
        let header = build_header(&schunk.frame_info(), 0);
        writer.write_all(&header)?;
        Ok(Self {
            schunk,
            writer,
            offsets: Vec::new(),
            nbytes: 0,
            cbytes: 0,
            data_cbytes: 0,
            chunksize: 0,
            last_nbytes: None,
            header_len: header.len(),
            finished: false,
        })
    }

    pub fn append_compressed_chunk(&mut self, chunk: &[u8]) -> std::io::Result<()> {
        if self.finished {
            return Err(std::io::Error::other("Frame stream already finished"));
        }
        let header = ChunkHeader::read(chunk)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        if header.vl_blocks() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "streamed frame writer only supports regular chunks",
            ));
        }
        let (chunk_nbytes, chunk_cbytes, _) = compress::chunk_sizes(chunk)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        if chunk.len() < chunk_cbytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "compressed chunk shorter than declared size",
            ));
        }

        if let Some(last_nbytes) = self.last_nbytes {
            if last_nbytes < self.chunksize || chunk_nbytes > self.chunksize {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "streamed frame writer only supports fixed-size chunk sequences",
                ));
            }
        } else {
            if chunk_nbytes == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "streamed frame writer does not support empty first chunks",
                ));
            }
            self.chunksize = chunk_nbytes;
        }

        let special_typesize =
            special_offset_typesize(self.schunk.cparams.typesize, self.chunksize as i32);
        if let Some(special) = special_offset_for_chunk(chunk, special_typesize) {
            self.offsets.push(special);
        } else {
            self.offsets.push(self.data_cbytes);
            if let Some(stored) = stored_frame_chunk(chunk, special_typesize)? {
                self.writer.write_all(&stored)?;
                self.data_cbytes = self
                    .data_cbytes
                    .checked_add(stored.len() as u64)
                    .ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "frame data size overflow",
                        )
                    })?;
            }
        }

        self.nbytes = self
            .nbytes
            .checked_add(chunk_nbytes as i64)
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "nbytes overflow")
            })?;
        self.cbytes = self
            .cbytes
            .checked_add(chunk_cbytes as i64)
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "cbytes overflow")
            })?;
        self.last_nbytes = Some(chunk_nbytes);
        Ok(())
    }

    pub fn nbytes(&self) -> i64 {
        self.nbytes
    }

    pub fn cbytes(&self) -> i64 {
        self.cbytes
    }

    pub fn finish(mut self) -> std::io::Result<W> {
        self.finished = true;
        self.schunk.nbytes = self.nbytes;
        self.schunk.cbytes = self.cbytes;
        self.schunk.chunksize = self.chunksize;
        self.schunk.variable_chunks = false;
        self.schunk.vlblocks = false;

        let info = FrameInfo {
            nchunks: self.offsets.len(),
            nbytes: self.nbytes,
            chunksize: match self.offsets.is_empty() {
                true => -1,
                false => self.chunksize as i32,
            },
            ..self.schunk.frame_info()
        };
        let mut header = build_header(&info, self.data_cbytes as i64);
        if header.len() != self.header_len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "streamed frame header size changed",
            ));
        }
        let offsets_data = offsets_bytes(&self.offsets);
        let offsets_chunk = if offsets_data.is_empty() {
            Vec::new()
        } else {
            build_offsets_chunk(&offsets_data)
        };
        let trailer = build_trailer(&info);
        let frame_size =
            header.len() + self.data_cbytes as usize + offsets_chunk.len() + trailer.len();
        header[16..24].copy_from_slice(&(frame_size as u64).to_be_bytes());

        self.writer.seek(SeekFrom::Start(0))?;
        self.writer.write_all(&header)?;
        self.writer.seek(SeekFrom::End(0))?;
        self.writer.write_all(&offsets_chunk)?;
        self.writer.write_all(&trailer)?;
        self.writer.flush()?;
        Ok(self.writer)
    }
}

fn write_frame_to_writer_active_chunks<W: Write>(
    schunk: &Schunk,
    writer: &mut W,
) -> std::io::Result<()> {
    validate_for_frame(schunk)?;
    let view = chunkless_view(schunk);
    let schunk = view.as_ref().unwrap_or(schunk);
    let info = schunk.frame_info();
    let special_typesize = info.special_typesize();
    let cbytes: i64 = schunk
        .chunks
        .iter()
        .map(|chunk| stored_frame_chunk_len(chunk, special_typesize) as i64)
        .sum();

    let mut header = build_header(&info, cbytes);
    let offsets_data = build_offsets(schunk, header.len(), special_typesize);
    let offsets_chunk = if offsets_data.is_empty() {
        Vec::new()
    } else {
        build_offsets_chunk(&offsets_data)
    };
    let trailer = build_trailer(&info);

    let frame_size = header.len() + cbytes as usize + offsets_chunk.len() + trailer.len();
    header[16..24].copy_from_slice(&(frame_size as u64).to_be_bytes());

    writer.write_all(&header)?;
    for chunk in &schunk.chunks {
        if let Some(stored) = stored_frame_chunk(chunk, special_typesize)? {
            writer.write_all(&stored)?;
        }
    }
    writer.write_all(&offsets_chunk)?;
    writer.write_all(&trailer)?;
    Ok(())
}

/// Build the contiguous-frame offsets array: little-endian `u64` offsets
/// for each chunk relative to the start of the data section (offset 0
/// being the first chunk just after the header).
fn build_offsets(schunk: &Schunk, _header_size: usize, special_typesize: usize) -> Vec<u8> {
    let nchunks = schunk.chunks.len();
    if nchunks == 0 {
        return Vec::new();
    }

    let mut offsets = Vec::with_capacity(nchunks * 8);
    let mut coffset: u64 = 0;

    for chunk in &schunk.chunks {
        if let Some(special) = special_offset_for_chunk(chunk, special_typesize) {
            offsets.extend_from_slice(&special.to_le_bytes());
            continue;
        }
        offsets.extend_from_slice(&coffset.to_le_bytes());
        coffset += stored_frame_chunk_len(chunk, special_typesize) as u64;
    }

    offsets
}

/// Header, and offsets chunk plus trailer, of a frame whose chunks take up
/// `cbytes` at `offsets`. The chunks must hold data.
pub(in crate::schunk) fn header_and_tail(
    info: &FrameInfo<'_>,
    offsets: &[u64],
    cbytes: u64,
    sparse: bool,
) -> (Vec<u8>, Vec<u8>) {
    let mut header = build_header(info, cbytes as i64);
    let mut tail = build_offsets_chunk(&offsets_bytes(offsets));
    tail.extend(build_trailer(info));
    let mut frame_size = (header.len() + tail.len()) as u64;
    if sparse {
        header[26] = 1;
    } else {
        frame_size += cbytes;
    }
    header[16..24].copy_from_slice(&frame_size.to_be_bytes());
    (header, tail)
}

/// The chunk without bytes behind its end, which direct edits can leave there.
pub(in crate::schunk) fn without_extra_bytes(chunk: &[u8]) -> &[u8] {
    compress::chunk_sizes(chunk)
        .ok()
        .and_then(|(_, cbytes, _)| chunk.get(..cbytes))
        .unwrap_or(chunk)
}

pub(in crate::schunk) fn stored_frame_chunk_len(chunk: &[u8], special_typesize: usize) -> usize {
    if special_offset_for_chunk(chunk, special_typesize).is_some() {
        return 0;
    }
    materialized_nbytes(chunk).map_or(without_extra_bytes(chunk).len(), |nbytes| {
        BLOSC_EXTENDED_HEADER_LENGTH + nbytes
    })
}

pub(in crate::schunk) fn frame_data_cbytes(schunk: &Schunk) -> i64 {
    let schunk = with_current_chunks(schunk);
    if chunkless_view(&schunk).is_some() {
        return 0;
    }
    let special_typesize = schunk.frame_info().special_typesize();
    schunk
        .chunks
        .iter()
        .map(|chunk| stored_frame_chunk_len(chunk, special_typesize) as i64)
        .sum()
}

/// What the frame stores for `chunk`, of [`stored_frame_chunk_len`] bytes, or
/// `None` if its offset says it all.
pub(in crate::schunk) fn stored_frame_chunk(
    chunk: &[u8],
    special_typesize: usize,
) -> std::io::Result<Option<Cow<'_, [u8]>>> {
    if special_offset_for_chunk(chunk, special_typesize).is_some() {
        return Ok(None);
    }
    if materialized_nbytes(chunk).is_none() {
        return Ok(Some(Cow::Borrowed(without_extra_bytes(chunk))));
    }
    materialized_special_chunk_for_frame(chunk)
        .map(|chunk| Some(Cow::Owned(chunk)))
        .map_err(std::io::Error::other)
}

impl Schunk {
    /// What a frame of this schunk says about it. The chunks must not be shared.
    pub(in crate::schunk) fn frame_info(&self) -> FrameInfo<'_> {
        FrameInfo {
            cparams: &self.cparams,
            dparams: &self.dparams,
            metalayers: &self.metalayers,
            vlmetalayers: &self.vlmetalayers,
            vlmetalayer_encoded: &self.vlmetalayer_encoded,
            nchunks: self.chunks.len(),
            nbytes: self
                .chunks
                .iter()
                .filter_map(|chunk| ChunkHeader::read(chunk).ok())
                .map(|header| i64::from(header.nbytes))
                .sum(),
            chunksize: derive_frame_chunksize(self),
            vlblocks: has_vlblocks(self),
        }
    }
}

/// Determine the `chunksize` value to record in the frame header.
/// Returns the fixed chunk size when every chunk has the same uncompressed
/// size, or `0` when chunks are variable-sized.
pub(in crate::schunk) fn derive_frame_chunksize(schunk: &Schunk) -> i32 {
    if schunk.chunks.is_empty() {
        return i32::try_from(schunk.chunksize)
            .ok()
            .filter(|&chunksize| chunksize > 0)
            .unwrap_or(-1);
    }
    let vlblocks = has_vlblocks(schunk);
    if schunk.chunksize > 0
        && !vlblocks
        && chunks_compatible_with_fixed_chunksize(&schunk.chunks, schunk.chunksize).unwrap_or(false)
    {
        return i32::try_from(schunk.chunksize).unwrap_or(0);
    }
    if schunk.variable_chunks && !vlblocks {
        return 0;
    }
    fixed_tail_chunksize(&schunk.chunks)
        .ok()
        .and_then(|chunksize| i32::try_from(chunksize).ok())
        .unwrap_or(0)
}

/// Wrap the offsets payload in a Blosc2 chunk using C-Blosc2's default
/// one-shot frame parameters for the offset index.
pub(in crate::schunk) fn build_offsets_chunk(data: &[u8]) -> Vec<u8> {
    let cparams = CParams {
        compcode: BLOSC_BLOSCLZ,
        clevel: 5,
        typesize: 8,
        splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
        filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
        ..Default::default()
    };
    compress::compress_schunk_chunk(data, &cparams, 0)
        .expect("offset index compression uses valid parameters")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;
    use std::sync::atomic::Ordering as AtomicOrdering;

    #[test]
    fn test_variable_chunks_frame_flag_roundtrip() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"alpha\0").unwrap();
        let zeros = vec![0u8; 8];
        schunk.append_buffer(&zeros).unwrap();
        schunk.append_buffer(b"bravo bravo\0").unwrap();
        schunk.append_buffer(b"charlie-charlie-charlie\0").unwrap();

        assert_eq!(schunk.chunksize, 0);
        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT);
        assert_ne!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(frame[25] & FRAME_VL_BLOCKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 0);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, 0);
        let restored_zero_header =
            ChunkHeader::read(restored.compressed_chunk_bytes(1).unwrap()).unwrap();
        assert_eq!(restored_zero_header.special_type(), BLOSC2_NO_SPECIAL);
        assert!(restored_zero_header.memcpyed());
        assert_eq!(restored.decompress_chunk(0).unwrap(), b"alpha\0");
        assert_eq!(restored.decompress_chunk(1).unwrap(), zeros);
        assert_eq!(restored.decompress_chunk(2).unwrap(), b"bravo bravo\0");
        assert_eq!(
            restored.decompress_chunk(3).unwrap(),
            b"charlie-charlie-charlie\0"
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("variable-special.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        assert!(path.join("00000001.chunk").is_file());
        let stored_zero = std::fs::read(path.join("00000001.chunk")).unwrap();
        let stored_zero_header = ChunkHeader::read(&stored_zero).unwrap();
        assert_eq!(stored_zero_header.special_type(), BLOSC2_NO_SPECIAL);
        assert!(stored_zero_header.memcpyed());
        let restored = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(restored.decompress_chunk(1).unwrap(), zeros);
    }

    #[test]
    fn test_final_short_chunk_keeps_fixed_frame_chunksize() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"first chunk").unwrap();
        schunk.append_buffer(b"secondchunk").unwrap();
        schunk.append_buffer(b"short").unwrap();

        assert_eq!(schunk.chunksize, b"first chunk".len());

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(frame[25] & FRAME_VL_BLOCKS, 0);
        assert_eq!(
            i32::from_be_bytes(frame[58..62].try_into().unwrap()),
            b"first chunk".len() as i32
        );

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, b"first chunk".len());
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"first chunksecondchunkshort"
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("final-short.b2frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.chunksize, b"first chunk".len());
        assert_eq!(
            lazy.decompress_all().unwrap(),
            b"first chunksecondchunkshort"
        );
    }

    #[test]
    fn test_empty_frame_uses_c_negative_chunksize() {
        let schunk = Schunk::new(CParams::default(), DParams::default());
        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), -1);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.nchunks(), 0);
        assert_eq!(restored.chunksize, 0);
        assert_eq!(restored.nbytes, 0);
        assert_eq!(restored.cbytes, 0);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.nchunks(), 0);
        assert_eq!(lazy.chunksize, 0);

        let sframe = dir.path().join("empty-sframe.b2frame");
        schunk.write_sparse_frame_dir(&sframe).unwrap();
        let index = std::fs::read(sframe.join("chunks.b2frame")).unwrap();
        assert_eq!(index[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(index[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(index[58..62].try_into().unwrap()), -1);
        let restored = Schunk::open_sparse_frame(&sframe).unwrap();
        assert_eq!(restored.nchunks(), 0);
        let lazy = Schunk::open_lazy_sparse_frame(&sframe).unwrap();
        assert_eq!(lazy.nchunks(), 0);
    }

    #[test]
    fn test_empty_frame_preserves_declared_chunksize() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.chunksize = 16;

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 16);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.nchunks(), 0);
        assert_eq!(restored.chunksize, 16);
        assert_eq!(restored.nbytes, 0);
        assert_eq!(restored.cbytes, 0);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty-declared-chunksize.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.nchunks(), 0);
        assert_eq!(lazy.chunksize, 16);
    }

    #[test]
    fn test_non_tail_short_chunk_uses_variable_frame_flag() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"first chunk").unwrap();
        schunk.append_buffer(b"short").unwrap();
        schunk.append_buffer(b"secondchunk").unwrap();

        assert_eq!(schunk.chunksize, 0);
        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT);
        assert_ne!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 0);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, 0);
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"first chunkshortsecondchunk"
        );
    }

    #[test]
    fn test_fixed_chunks_keep_fixed_frame_flag() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"one\0").unwrap();
        schunk.append_buffer(b"two\0").unwrap();
        schunk.append_buffer(b"six\0").unwrap();

        assert_eq!(schunk.chunksize, 4);

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 4);
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, 4);
        assert_eq!(restored.decompress_all().unwrap(), b"one\0two\0six\0");
    }

    /// Earlier versions stored equal repeat-value chunks only once.
    #[test]
    fn test_frames_with_shared_chunks_are_unshared_when_rewritten() {
        let params = CParams {
            typesize: 1,
            ..Default::default()
        };
        let full = |value: u8| {
            compress::special_chunk_with_cparams_no_env(
                BLOSC2_SPECIAL_VALUE,
                64,
                &params,
                Some(&[value]),
            )
            .unwrap()
        };
        let shared = frame_with_repeated_offset(&full(7), 0, 4, 64, 256);
        let len = full(7).len() as u64;
        let plain = Schunk::new(params.clone(), DParams::default());
        let trailer_len = frame::build_trailer(&plain.frame_info()).len();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.b2frame");
        let sparse_path = dir.path().join("shared-sparse.b2frame");

        type Change = fn(&mut Schunk);
        let changes: [(Change, &[u8]); 7] = [
            (|s| _ = s.delete_chunk(1).unwrap(), &[7, 7, 7]),
            (|s| _ = s.update_chunk(1, &[8; 64]).unwrap(), &[7, 8, 7, 7]),
            (|s| _ = s.append_buffer(&[8; 64]).unwrap(), &[7, 7, 7, 7, 8]),
            (
                |s| _ = s.insert_buffer(0, &[8; 64]).unwrap(),
                &[8, 7, 7, 7, 7],
            ),
            (|s| s.reorder_chunks(&[3, 2, 1, 0]).unwrap(), &[7, 7, 7, 7]),
            (|s| s.set_slice(64, &[8; 64]).unwrap(), &[7, 8, 7, 7]),
            (|s| s.add_vlmetalayer("vl", b"x").unwrap(), &[7, 7, 7, 7]),
        ];
        for (idx, (change, values)) in changes.into_iter().enumerate() {
            let expected: Vec<u8> = values.iter().flat_map(|&value| [value; 64]).collect();

            std::fs::write(&path, &shared).unwrap();
            let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(opened.decompress_all().unwrap(), [7; 256]);
            change(&mut opened);
            let frame = std::fs::read(&path).unwrap();
            let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
            let mut offsets = frame_offsets_from_bytes(&frame, cbytes);
            offsets.sort_unstable();
            assert!(offsets.windows(2).all(|pair| pair[0] + len <= pair[1]));
            assert_eq!(offsets.len(), values.len(), "change {idx}");
            let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(reopened.decompress_all().unwrap(), expected, "change {idx}");

            // A sparse frame whose chunks all use the file 00000001.chunk.
            let mut index = shared.clone();
            let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
            let offsets_start = header_size + len as usize;
            let offsets_end = index.len() - trailer_len;
            let ids = frame::build_offsets_chunk(&frame::offsets_bytes(&[1; 4]));
            index.splice(offsets_start..offsets_end, ids);
            index.drain(header_size..offsets_start);
            index[26] = 1;
            let index_len = index.len() as u64;
            index[16..24].copy_from_slice(&index_len.to_be_bytes());
            let _ = std::fs::remove_dir_all(&sparse_path);
            std::fs::create_dir(&sparse_path).unwrap();
            std::fs::write(sparse_path.join("chunks.b2frame"), index).unwrap();
            std::fs::write(sparse_path.join("00000001.chunk"), full(7)).unwrap();
            let mut opened = Schunk::open_sparse_frame(&sparse_path).unwrap();
            assert_eq!(opened.decompress_all().unwrap(), [7; 256]);
            change(&mut opened);
            let index = std::fs::read(sparse_path.join("chunks.b2frame")).unwrap();
            let ids = frame_offsets_from_bytes(&index, 0);
            assert_eq!(opened.frame_offsets.as_ref(), Some(&ids), "change {idx}");
            let mut files: Vec<String> = ids.iter().map(|id| format!("{id:08x}.chunk")).collect();
            files.push("chunks.b2frame".to_string());
            files.sort_unstable();
            files.dedup();
            assert_eq!(files.len(), values.len() + 1, "change {idx}");
            let mut found: Vec<String> = std::fs::read_dir(&sparse_path)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            found.sort_unstable();
            assert_eq!(found, files, "change {idx}");
            let reopened = Schunk::open_sparse_frame(&sparse_path).unwrap();
            assert_eq!(reopened.decompress_all().unwrap(), expected, "change {idx}");
        }

        // Special chunks without data keep their offsets and take no space.
        for special in [
            BLOSC2_SPECIAL_ZERO,
            BLOSC2_SPECIAL_NAN,
            BLOSC2_SPECIAL_UNINIT,
        ] {
            let mut schunk = Schunk::new(CParams::default(), DParams::default());
            schunk.fill_special(24, special, 64).unwrap();
            let frame = schunk.to_contiguous_frame();
            assert_eq!(frame[39..47], [0; 8]);
            let offset = frame::encoded_special_offset(special);
            assert_eq!(frame_offsets_from_bytes(&frame, 0), [offset; 3]);
        }
    }

    #[test]
    fn test_update_non_last_chunk_away_from_prior_fixed_chunksize_marks_variable() {
        let cparams = CParams {
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut replacement_source = Schunk::new(cparams.clone(), DParams::default());
        replacement_source.append_buffer(b"zz").unwrap();
        let replacement = replacement_source
            .compressed_chunk_bytes(0)
            .unwrap()
            .to_vec();
        let mut oversized_source = Schunk::new(cparams.clone(), DParams::default());
        oversized_source.append_buffer(b"zzzzz").unwrap();
        let oversized = oversized_source.compressed_chunk_bytes(0).unwrap().to_vec();

        let mut middle_update = Schunk::new(cparams.clone(), DParams::default());
        middle_update.append_buffer(b"aaaa").unwrap();
        middle_update.append_buffer(b"bbbb").unwrap();
        middle_update.append_buffer(b"cccc").unwrap();
        assert_eq!(middle_update.chunksize, 4);
        assert_eq!(
            blosc2_schunk_update_chunk(&mut middle_update, 1, &replacement, true),
            3
        );
        assert_eq!(middle_update.chunksize, 0);

        let mut first_update_with_tail = Schunk::new(cparams.clone(), DParams::default());
        first_update_with_tail.append_buffer(b"aaaa").unwrap();
        first_update_with_tail.append_buffer(b"bb").unwrap();
        assert_eq!(first_update_with_tail.chunksize, 4);
        assert_eq!(
            blosc2_schunk_update_chunk_owned(&mut first_update_with_tail, 0, replacement),
            2
        );
        assert_eq!(first_update_with_tail.chunksize, 0);

        let mut rust_update = Schunk::new(CParams::default(), DParams::default());
        rust_update.append_buffer(b"aaaa").unwrap();
        rust_update.append_buffer(b"bb").unwrap();
        assert_eq!(rust_update.chunksize, 4);
        rust_update.update_chunk(0, b"cc").unwrap();
        assert_eq!(rust_update.chunksize, 0);

        let mut last_oversized_update = Schunk::new(cparams, DParams::default());
        last_oversized_update.append_buffer(b"aaaa").unwrap();
        last_oversized_update.append_buffer(b"bbbb").unwrap();
        assert_eq!(last_oversized_update.chunksize, 4);
        assert_eq!(
            blosc2_schunk_update_chunk(&mut last_oversized_update, 1, &oversized, true),
            2
        );
        assert_eq!(last_oversized_update.chunksize, 0);
        assert!(last_oversized_update.variable_chunks);
    }

    #[test]
    fn test_insert_non_tail_short_chunk_marks_variable_like_c() {
        let cparams = CParams {
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut short_source = Schunk::new(cparams.clone(), DParams::default());
        short_source.append_buffer(b"zz").unwrap();
        let short_chunk = short_source.compressed_chunk_bytes(0).unwrap().to_vec();

        let mut middle_insert = Schunk::new(cparams.clone(), DParams::default());
        middle_insert.append_buffer(b"aaaa").unwrap();
        middle_insert.append_buffer(b"bbbb").unwrap();
        assert_eq!(middle_insert.chunksize, 4);
        assert_eq!(
            blosc2_schunk_insert_chunk(&mut middle_insert, 1, &short_chunk, true),
            3
        );
        assert_eq!(middle_insert.chunksize, 0);
        assert!(middle_insert.variable_chunks);
        assert_eq!(middle_insert.decompress_all().unwrap(), b"aaaazzbbbb");

        let mut tail_append = Schunk::new(cparams.clone(), DParams::default());
        tail_append.append_buffer(b"aaaa").unwrap();
        tail_append.append_buffer(b"bbbb").unwrap();
        assert_eq!(
            blosc2_schunk_insert_chunk_owned(&mut tail_append, 2, short_chunk.clone()),
            3
        );
        assert_eq!(tail_append.chunksize, 4);
        assert!(!tail_append.variable_chunks);

        let mut buffer_insert = Schunk::new(cparams, DParams::default());
        buffer_insert.append_buffer(b"aaaa").unwrap();
        buffer_insert.append_buffer(b"bbbb").unwrap();
        buffer_insert.insert_buffer(1, b"zz").unwrap();
        assert_eq!(buffer_insert.chunksize, 0);
        assert!(buffer_insert.variable_chunks);
    }

    #[test]
    fn test_schunk_frame_roundtrip() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let dparams = DParams::default();

        let mut schunk = Schunk::new(cparams, dparams);

        let data: Vec<u8> = (0..5000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();

        // Serialize to frame
        let frame = schunk.to_contiguous_frame();

        // Deserialize from frame
        let schunk2 = Schunk::from_contiguous_frame(&frame).unwrap();

        assert_eq!(schunk2.nchunks(), 1);
        let decompressed = schunk2.decompress_chunk(0).unwrap();
        assert_eq!(data, decompressed);
    }

    #[test]
    fn test_schunk_frame_roundtrip_matrix() {
        let codecs = vec![
            BLOSC_BLOSCLZ,
            BLOSC_LZ4,
            BLOSC_LZ4HC,
            BLOSC_ZLIB,
            BLOSC_ZSTD,
        ];

        for compcode in codecs {
            let cparams = CParams {
                compcode,
                clevel: 5,
                typesize: 4,
                splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            };
            let mut schunk = Schunk::new(cparams, DParams::default());
            let data1: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
            let data2: Vec<u8> = (4096..8192u32).flat_map(|i| i.to_le_bytes()).collect();
            schunk.append_buffer(&data1).unwrap();
            schunk.append_buffer(&data2).unwrap();

            let frame = schunk.to_contiguous_frame();
            let from_memory = Schunk::from_contiguous_frame(&frame).unwrap();
            assert_eq!(from_memory.nchunks(), 2);
            assert_eq!(from_memory.decompress_chunk(0).unwrap(), data1);
            assert_eq!(from_memory.decompress_chunk(1).unwrap(), data2);

            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(format!("codec-{compcode}.b2frame"));
            schunk.to_file(path.to_str().unwrap()).unwrap();
            let from_file = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(from_file.nchunks(), 2);
            assert_eq!(from_file.decompress_chunk(0).unwrap(), data1);
            assert_eq!(from_file.decompress_chunk(1).unwrap(), data2);
        }
    }

    #[test]
    fn test_frame_len_matches_serialized_frame_size() {
        let empty = Schunk::new(CParams::default(), DParams::default());
        assert_eq!(
            empty.serialized_frame_len().unwrap(),
            empty.to_contiguous_frame().len() as i64
        );
        assert_eq!(empty.frame_len().unwrap(), 0);
        assert_eq!(blosc2_schunk_frame_len(&empty), 0);

        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        assert_eq!(
            schunk.serialized_frame_len().unwrap(),
            schunk.to_contiguous_frame().len() as i64
        );
        assert_eq!(
            schunk.frame_len().unwrap(),
            schunk.cbytes + schunk.nchunks() * std::mem::size_of::<i64>() as i64
        );
        assert_eq!(
            blosc2_schunk_frame_len(&schunk),
            schunk.cbytes + schunk.nchunks() * std::mem::size_of::<i64>() as i64
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame-len.b2frame");
        let written = schunk
            .write_contiguous_frame_file_len(path.to_str().unwrap())
            .unwrap();
        assert_eq!(written, schunk.serialized_frame_len().unwrap());
        assert_eq!(written as u64, std::fs::metadata(&path).unwrap().len());
        let opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(opened.frame_len().unwrap(), written);
        assert_eq!(blosc2_schunk_frame_len(&opened), written);
    }

    #[test]
    fn test_vlblocks_schunk_frame_roundtrip() {
        let _lock = lock_recovering(&LAST_NCHUNK_LOCK);
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            nthreads: 4,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        let blocks: [&[u8]; 3] = [b"red\0", b"green-green\0", b"blue-blue-blue-blue\0"];
        schunk.append_vlblocks(&blocks).unwrap();
        let mut vl_c = Schunk::new(cparams, DParams::default());
        assert_eq!(
            blosc2_schunk_append_vlblocks_c(&mut vl_c, &blocks, &[4, 12, 20], 3),
            1
        );
        assert_eq!(
            blosc2_schunk_append_vlblocks_c(&mut vl_c, &blocks, &[4, 12, 99], 3),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        let mut vl_block_dest = vec![0u8; 16];
        assert_eq!(
            blosc2_schunk_decompress_vlblock_c(&vl_c, 0, 1, &mut vl_block_dest, 16),
            b"green-green\0".len() as i32
        );
        assert_eq!(&vl_block_dest[..b"green-green\0".len()], b"green-green\0");
        assert_eq!(
            blosc2_schunk_decompress_vlblock_c(&vl_c, 0, -1, &mut vl_block_dest, 16),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_decompress_vlblock_c(&vl_c, 0, 1, &mut vl_block_dest, 4),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        let (vl_rc, vl_block, vl_size) = blosc2_schunk_get_vlblock(&vl_c, 0, 1);
        assert_eq!(vl_rc, b"green-green\0".len() as i32);
        assert_eq!(vl_size, b"green-green\0".len() as i32);
        assert_eq!(vl_block.unwrap(), b"green-green\0");
        assert_eq!(
            blosc2_schunk_get_vlblock(&vl_c, 0, -1).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(schunk.nchunks(), 1);
        assert_eq!(schunk.chunksize, 0);
        assert!(schunk.append_buffer(b"regular").is_err());
        assert_eq!(
            schunk.decompress_chunk(0).unwrap(),
            b"red\0green-green\0blue-blue-blue-blue\0"
        );
        assert_eq!(
            schunk.set_slice(0, b"RED"),
            Err("Cannot set byte slices on VL-block chunks")
        );
        assert_eq!(schunk.decompress_vlblock(0, 0).unwrap(), b"red\0");
        assert_eq!(schunk.decompress_vlblock(0, 1).unwrap(), b"green-green\0");
        assert_eq!(
            schunk.decompress_vlblock(0, 2).unwrap(),
            b"blue-blue-blue-blue\0"
        );
        assert!(schunk.decompress_vlblock(0, 3).is_err());
        schunk.dparams.postfilter = Some(record_postfilter_nchunk);
        LAST_POSTFILTER_NCHUNK.store(-99, AtomicOrdering::SeqCst);
        assert_eq!(schunk.decompress_vlblock(0, 1).unwrap(), b"green-green\0");
        assert_eq!(LAST_POSTFILTER_NCHUNK.load(AtomicOrdering::SeqCst), 0);
        schunk.dparams.postfilter = None;

        let frame = schunk.to_contiguous_frame();
        assert_ne!(frame[25] & FRAME_VL_BLOCKS, 0);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT);
        assert_eq!(
            i32::from_be_bytes(frame[58..62].try_into().unwrap()) as usize,
            b"red\0green-green\0blue-blue-blue-blue\0".len()
        );

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(
            restored.decompress_chunk(0).unwrap(),
            schunk.decompress_chunk(0).unwrap()
        );
        assert_eq!(restored.decompress_vlblock(0, 1).unwrap(), b"green-green\0");
        assert!(ChunkHeader::read(&restored.chunks[0]).unwrap().vl_blocks());

        let mut regular = Schunk::new(CParams::default(), DParams::default());
        regular.append_buffer(b"regular").unwrap();
        assert_eq!(
            regular.decompress_vlblock(0, 0),
            Err("Schunk does not contain VL-block chunks")
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vlblocks.b2frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(
            lazy.decompress_chunk(0).unwrap(),
            b"red\0green-green\0blue-blue-blue-blue\0"
        );
        assert_eq!(
            lazy.decompress_vlblock(0, 2).unwrap(),
            b"blue-blue-blue-blue\0"
        );
        assert!(lazy.decompress_vlblock(0, 3).is_err());

        let sframe_dir = dir.path().join("vlblocks-sframe.b2frame");
        schunk.write_sparse_frame_dir(&sframe_dir).unwrap();
        let restored = Schunk::open_sparse_frame(&sframe_dir).unwrap();
        assert_eq!(
            restored.decompress_chunk(0).unwrap(),
            b"red\0green-green\0blue-blue-blue-blue\0"
        );
        let lazy = Schunk::open_lazy_sparse_frame(&sframe_dir).unwrap();
        assert_eq!(
            lazy.decompress_chunk(0).unwrap(),
            b"red\0green-green\0blue-blue-blue-blue\0"
        );
        assert_eq!(lazy.decompress_vlblock(0, 0).unwrap(), b"red\0");

        let mut variable = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        variable.append_vlblocks(&[b"one".as_slice()]).unwrap();
        variable
            .append_vlblocks(&[b"longer".as_slice(), b"chunk".as_slice()])
            .unwrap();
        let frame = variable.to_contiguous_frame();
        assert_ne!(frame[25] & FRAME_VL_BLOCKS, 0);
        assert_ne!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 0);
    }

    #[test]
    fn test_frame_writer_derives_totals_from_chunks() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..5000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();

        schunk.nbytes = 1;
        schunk.cbytes = 1;
        schunk.chunksize = 1;

        let frame = schunk.to_contiguous_frame();
        let schunk2 = Schunk::from_contiguous_frame(&frame).unwrap();

        assert_eq!(schunk2.nbytes, data.len() as i64);
        assert_eq!(schunk2.cbytes, schunk.chunks[0].len() as i64);
        assert_eq!(schunk2.chunksize, data.len());
        assert_eq!(schunk2.decompress_chunk(0).unwrap(), data);
    }
}
