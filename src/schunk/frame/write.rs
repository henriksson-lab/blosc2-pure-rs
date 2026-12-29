//! Contiguous frames as bytes, and what both kinds of frames have in common.

use super::*;

/// A frame that is written as a whole.
pub(in crate::schunk) struct FrameParts<'a> {
    pub(in crate::schunk) info: FrameInfo<'a>,
    contents: &'a Contents,
    chunks: Vec<EditedChunk<'a>>,
}

/// Where a chunk goes in a new frame.
enum ChunkPlace {
    /// Only a mark in the index.
    Mark(u64),
    /// With this length.
    Stored(u64),
}

impl<'a> FrameParts<'a> {
    /// A frame of the chunks in `contents`, after `edit` if there is one.
    pub(in crate::schunk) fn new(
        info: FrameInfo<'a>,
        contents: &'a Contents,
        edit: Option<&'a ChunkEdit>,
    ) -> Self {
        // Without data there are no chunks, see `Metadata::frame_info`.
        let chunks = match edit {
            Some(edit) => edit
                .chunks_after(contents.len())
                .take(info.nchunks)
                .collect(),
            None => (0..info.nchunks).map(EditedChunk::Old).collect(),
        };
        Self {
            info,
            contents,
            chunks,
        }
    }

    /// Reads no more than the header of a chunk, except for special ones, which are small.
    fn place(&self, chunk: EditedChunk<'_>) -> Result<ChunkPlace, Error> {
        let special_typesize = self.info.special_typesize();
        if let EditedChunk::Old(idx) = chunk {
            let header = self.contents.chunk_header(idx)?;
            if header.special_type() == BLOSC2_NO_SPECIAL {
                return Ok(ChunkPlace::Stored(header.cbytes as u64));
            }
        }
        let chunk = self.contents.edited_chunk(chunk)?;
        Ok(match special_offset_for_chunk(&chunk, special_typesize) {
            Some(mark) => ChunkPlace::Mark(mark),
            None => ChunkPlace::Stored(stored_frame_chunk_len(&chunk, special_typesize) as u64),
        })
    }

    /// Find places for all chunks, one after another in the data section, or with IDs
    /// counted from zero in a sparse frame.
    pub(in crate::schunk) fn layout(&self, is_sparse: bool) -> std::io::Result<StoredFrame> {
        let mut data_cbytes = 0u64;
        let mut next_id = 0u64;
        let mut offsets = Vec::with_capacity(self.chunks.len());
        for &chunk in &self.chunks {
            let len = match self.place(chunk).map_err(std::io::Error::other)? {
                ChunkPlace::Stored(len) => len,
                ChunkPlace::Mark(mark) => {
                    offsets.push(mark);
                    continue;
                }
            };
            offsets.push(if is_sparse { next_id } else { data_cbytes });
            next_id += 1;
            data_cbytes += len;
        }
        let (header, tail) = header_and_tail(&self.info, &offsets, data_cbytes, is_sparse);
        Ok(StoredFrame {
            file: None,
            index: None,
            header,
            tail,
            offsets,
            data_cbytes,
            is_sparse,
        })
    }

    /// The chunks that are not only an offset in `layout`, as they are stored, with their
    /// index. Each one is read when it is its turn.
    pub(super) fn stored_chunks<'b>(
        &'b self,
        layout: &'b StoredFrame,
    ) -> impl Iterator<Item = (usize, std::io::Result<ChunkBytes>)> + 'b {
        let special_typesize = self.info.special_typesize();
        let chunks = self.chunks.iter().zip(&layout.offsets).enumerate();
        let stored = chunks.filter(|(_, (_, &offset))| offset >> 63 == 0);
        stored.map(move |(idx, (&chunk, _))| {
            let chunk = self.contents.edited_chunk(chunk);
            let stored = chunk.map_err(std::io::Error::other).and_then(|chunk| {
                let stored = match stored_frame_chunk(&chunk, special_typesize)? {
                    None => return Err(std::io::Error::other(FRAME_CHANGED)),
                    Some(Cow::Owned(stored)) => Some(stored),
                    Some(Cow::Borrowed(_)) => None,
                };
                Ok(stored.map_or(chunk, ChunkBytes::from))
            });
            (idx, stored)
        })
    }

    /// Write a contiguous frame, and tell what it is like. If the chunks are in a file,
    /// only one at a time is in memory.
    pub(in crate::schunk) fn write_to(
        &self,
        writer: &mut impl Write,
    ) -> std::io::Result<StoredFrame> {
        let layout = self.layout(false)?;
        writer.write_all(&layout.header)?;
        let mut place = 0;
        for (idx, chunk) in self.stored_chunks(&layout) {
            let chunk = chunk?;
            if layout.offsets[idx] != place {
                return Err(std::io::Error::other(FRAME_CHANGED));
            }
            writer.write_all(&chunk)?;
            place += chunk.len() as u64;
        }
        if layout.data_cbytes != place {
            return Err(std::io::Error::other(FRAME_CHANGED));
        }
        writer.write_all(&layout.tail)?;
        Ok(layout)
    }
}

/// Write a frame from a schunk.
pub fn write_frame(schunk: &Schunk) -> std::io::Result<Vec<u8>> {
    let mut frame = Vec::new();
    write_frame_to_writer(schunk, &mut frame)?;
    Ok(frame)
}

/// Write a frame directly to a writer without materializing the whole frame.
pub fn write_frame_to_writer<W: Write>(schunk: &Schunk, writer: &mut W) -> std::io::Result<()> {
    let present = schunk.present_to_save()?;
    let schunk = present.get(schunk);
    let contents = schunk.last_contents();
    let parts = schunk.frame_parts(&contents);
    validate_info(&parts.info)?;
    parts.write_to(writer).map(|_| ())
}

/// Seekable writer for fixed-size regular contiguous frames.
///
/// This avoids retaining every compressed chunk in memory, in the CLI and for new arrays
/// in files. It reuses the normal frame helpers for headers, trailers,
/// special offsets, and offset-index encoding, but deliberately rejects
/// variable-sized or VL-block sequences so those stay on the general
/// [`Schunk`] path.
pub struct FixedFrameStreamWriter<W: Write + Seek> {
    index: StreamIndex,
    writer: W,
    header_len: usize,
    finished: bool,
}

impl<W: Write + Seek> FixedFrameStreamWriter<W> {
    pub fn new(template: &Schunk, mut writer: W) -> std::io::Result<Self> {
        let index = StreamIndex::new(template, false);
        let header = build_header(&index.info(), 0);
        writer.write_all(&header)?;
        Ok(Self {
            index,
            writer,
            header_len: header.len(),
            finished: false,
        })
    }

    pub fn append_compressed_chunk(&mut self, chunk: &[u8]) -> std::io::Result<()> {
        if self.finished {
            return Err(std::io::Error::other("Frame stream already finished"));
        }
        match self.index.add(chunk)? {
            Some((_, stored)) => self.writer.write_all(&stored),
            None => Ok(()),
        }
    }

    pub fn nbytes(&self) -> i64 {
        self.index.nbytes
    }

    pub fn cbytes(&self) -> i64 {
        self.index.cbytes
    }

    pub fn finish(mut self) -> std::io::Result<W> {
        self.finished = true;
        let (header, tail) = self.index.header_and_tail();
        if header.len() != self.header_len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "streamed frame header size changed",
            ));
        }

        self.writer.seek(SeekFrom::Start(0))?;
        self.writer.write_all(&header)?;
        self.writer.seek(SeekFrom::End(0))?;
        self.writer.write_all(&tail)?;
        self.writer.flush()?;
        Ok(self.writer)
    }
}

/// What a frame needs to know about chunks of one size that are not kept.
pub(super) struct StreamIndex {
    metadata: OwnedMetadata,
    is_sparse: bool,
    offsets: Vec<u64>,
    nbytes: i64,
    cbytes: i64,
    data_cbytes: u64,
    /// Place of the next chunk that is stored.
    next: u64,
    chunksize: usize,
    last_nbytes: Option<usize>,
}

impl StreamIndex {
    /// `template` has the metadata, its chunks do not matter.
    pub(super) fn new(template: &Schunk, is_sparse: bool) -> Self {
        Self {
            metadata: template.metadata().owned(),
            is_sparse,
            offsets: Vec::new(),
            nbytes: 0,
            cbytes: 0,
            data_cbytes: 0,
            next: 0,
            chunksize: 0,
            last_nbytes: None,
        }
    }

    /// Add a chunk, and return its place and what has to be written there, if anything.
    pub(super) fn add<'a>(
        &mut self,
        chunk: &'a [u8],
    ) -> std::io::Result<Option<(u64, Cow<'a, [u8]>)>> {
        let invalid = |err: &'static str| std::io::Error::new(std::io::ErrorKind::InvalidData, err);
        let unsupported =
            |err: &'static str| std::io::Error::new(std::io::ErrorKind::InvalidInput, err);
        let header = ChunkHeader::read(chunk).map_err(invalid)?;
        if header.vl_blocks() {
            return Err(unsupported(
                "streamed frame writer only supports regular chunks",
            ));
        }
        let (chunk_nbytes, chunk_cbytes, _) = compress::chunk_sizes(chunk).map_err(invalid)?;
        if chunk.len() < chunk_cbytes {
            return Err(invalid("compressed chunk shorter than declared size"));
        }

        if let Some(last_nbytes) = self.last_nbytes {
            if last_nbytes < self.chunksize || chunk_nbytes > self.chunksize {
                return Err(unsupported(
                    "streamed frame writer only supports fixed-size chunk sequences",
                ));
            }
        } else {
            if chunk_nbytes == 0 {
                return Err(unsupported(
                    "streamed frame writer does not support empty first chunks",
                ));
            }
            self.chunksize = chunk_nbytes;
        }

        let special_typesize = special_offset_typesize(
            self.metadata.as_metadata().cparams.typesize,
            self.chunksize as i32,
        );
        let mut stored = None;
        if let Some(special) = special_offset_for_chunk(chunk, special_typesize) {
            self.offsets.push(special);
        } else if let Some(chunk) = stored_frame_chunk(chunk, special_typesize)? {
            let len = chunk.len() as u64;
            self.offsets.push(self.next);
            self.data_cbytes = self
                .data_cbytes
                .checked_add(len)
                .ok_or(invalid("frame data size overflow"))?;
            stored = Some((self.next, chunk));
            self.next = match self.is_sparse {
                true => self.next + 1,
                false => self.data_cbytes,
            };
        }

        self.nbytes = self
            .nbytes
            .checked_add(chunk_nbytes as i64)
            .ok_or(invalid("nbytes overflow"))?;
        self.cbytes = self
            .cbytes
            .checked_add(chunk_cbytes as i64)
            .ok_or(invalid("cbytes overflow"))?;
        self.last_nbytes = Some(chunk_nbytes);
        Ok(stored)
    }

    fn info(&self) -> FrameInfo<'_> {
        self.metadata.as_metadata().frame_info(&Totals::default())
    }

    pub(super) fn header_and_tail(&self) -> (Vec<u8>, Vec<u8>) {
        let info = FrameInfo {
            nchunks: self.offsets.len(),
            nbytes: self.nbytes,
            chunksize: match self.offsets.is_empty() {
                true => -1,
                false => self.chunksize as i32,
            },
            ..self.info()
        };
        header_and_tail(&info, &self.offsets, self.data_cbytes, self.is_sparse)
    }
}

/// Header, and offsets chunk plus trailer, of a frame whose chunks take up
/// `cbytes` at `offsets`.
pub(in crate::schunk) fn header_and_tail(
    info: &FrameInfo<'_>,
    offsets: &[u64],
    cbytes: u64,
    sparse: bool,
) -> (Vec<u8>, Vec<u8>) {
    let mut header = build_header(info, cbytes as i64);
    let mut tail = match offsets.is_empty() {
        true => Vec::new(),
        false => build_offsets_chunk(&offsets_bytes(offsets)),
    };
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

pub(in crate::schunk) fn stored_frame_chunk_len(chunk: &[u8], special_typesize: usize) -> usize {
    if special_offset_for_chunk(chunk, special_typesize).is_some() {
        return 0;
    }
    materialized_nbytes(chunk).map_or(chunk.len(), |nbytes| BLOSC_EXTENDED_HEADER_LENGTH + nbytes)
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
        return Ok(Some(Cow::Borrowed(chunk)));
    }
    materialized_special_chunk_for_frame(chunk)
        .map(|chunk| Some(Cow::Owned(chunk)))
        .map_err(std::io::Error::other)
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
        let frame = schunk.to_contiguous_frame().unwrap();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT);
        assert_ne!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(frame[25] & FRAME_VL_BLOCKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 0);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, 0);
        let restored_zero_header = restored.chunk_header(1).unwrap();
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

        let frame = schunk.to_contiguous_frame().unwrap();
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
        let frame = schunk.to_contiguous_frame().unwrap();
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

        let frame = schunk.to_contiguous_frame().unwrap();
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
        let frame = schunk.to_contiguous_frame().unwrap();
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

        let frame = schunk.to_contiguous_frame().unwrap();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 4);
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, 4);
        assert_eq!(restored.decompress_all().unwrap(), b"one\0two\0six\0");
    }

    /// Earlier versions stored equal repeat-value chunks only once.
    #[test]
    #[cfg_attr(not(unix), ignore = "small sparse frames are written again there")]
    fn test_frames_with_shared_chunks_can_be_changed() {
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
            (|s| _ = s.update_buffer(1, &[8; 64]).unwrap(), &[7, 8, 7, 7]),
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
            // Changed in place, so the other chunks go on sharing.
            let is_apart = |pair: &[u64]| pair[0] == pair[1] || pair[0] + len <= pair[1];
            assert!(offsets.windows(2).all(is_apart));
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
            assert_eq!(opened.known_offsets().as_ref(), Some(&ids), "change {idx}");
            let mut files: Vec<String> = ids.iter().map(|id| format!("{id:08x}.chunk")).collect();
            files.push("chunks.b2frame".to_string());
            files.sort_unstable();
            files.dedup();
            // The other chunks go on sharing.
            let new = values.iter().filter(|&&value| value == 8).count();
            assert_eq!(files.len(), 1 + 1 + new, "change {idx}");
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
            let frame = schunk.to_contiguous_frame().unwrap();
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
        let replacement = replacement_source.chunk(0).unwrap().to_vec();
        let mut oversized_source = Schunk::new(cparams.clone(), DParams::default());
        oversized_source.append_buffer(b"zzzzz").unwrap();
        let oversized = oversized_source.chunk(0).unwrap().to_vec();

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
        rust_update.update_buffer(0, b"cc").unwrap();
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
        let short_chunk = short_source.chunk(0).unwrap().to_vec();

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
        let frame = schunk.to_contiguous_frame().unwrap();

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

            let frame = schunk.to_contiguous_frame().unwrap();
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
            empty.to_contiguous_frame().unwrap().len() as i64
        );
        assert_eq!(empty.frame_len().unwrap(), 0);
        assert_eq!(blosc2_schunk_frame_len(&empty), 0);

        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        assert_eq!(
            schunk.serialized_frame_len().unwrap(),
            schunk.to_contiguous_frame().unwrap().len() as i64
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
        let written = schunk.write_contiguous_frame_path(&path).unwrap();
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
            Err(Error::NotAllowed(
                "Cannot set byte slices on VL-block chunks"
            ))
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

        let frame = schunk.to_contiguous_frame().unwrap();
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
        assert!(ChunkHeader::read(&restored.stored_chunks()[0])
            .unwrap()
            .vl_blocks());

        let mut regular = Schunk::new(CParams::default(), DParams::default());
        regular.append_buffer(b"regular").unwrap();
        assert_eq!(
            regular.decompress_vlblock(0, 0),
            Err(Error::NotAllowed("Schunk does not contain VL-block chunks"))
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
        let frame = variable.to_contiguous_frame().unwrap();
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

        let frame = schunk.to_contiguous_frame().unwrap();
        let schunk2 = Schunk::from_contiguous_frame(&frame).unwrap();

        assert_eq!(schunk2.nbytes, data.len() as i64);
        assert_eq!(schunk2.cbytes, schunk.stored_chunks()[0].len() as i64);
        assert_eq!(schunk2.chunksize, data.len());
        assert_eq!(schunk2.decompress_chunk(0).unwrap(), data);
    }
}
