//! The one way in which changes of chunks and metadata get done.

use super::*;

/// What [`Schunk::apply`] does.
#[derive(Default)]
pub(super) struct ChunkChange {
    pub(super) edit: ChunkEdit,
    pub(super) chunksize: ChunksizeRule,
    /// New metalayers, or `None` if they stay.
    pub(super) metadata: Option<FrameMetadata>,
    /// The array gets another shape, which makes views wrong even if the chunks stay:
    /// they would clear the items that they take for padding.
    pub(super) is_new_shape: bool,
}

/// How the public `chunksize` follows a change, unless the chunks have VL-blocks.
#[derive(Clone, Copy, Debug, Default)]
pub(super) enum ChunksizeRule {
    /// The size that all chunks have, or 0 if it varies. It stays without any chunks.
    #[default]
    Derived,
    /// Like `Derived`, but this one without any chunks.
    DerivedOr(usize),
    /// Chunks of different sizes, like C notes them.
    Variable,
    Keep,
    Fixed(usize),
}

impl ChunksizeRule {
    /// The `chunksize`, and whether it counts as variable, given both before.
    pub(super) fn chunksize_after(
        self,
        chunksize: usize,
        is_variable: bool,
        totals: &Totals,
    ) -> (usize, bool) {
        match self {
            _ if totals.vlblocks => (0, true),
            Self::Fixed(chunksize) => (chunksize, false),
            Self::Keep => (chunksize, is_variable && totals.nchunks > 0),
            Self::DerivedOr(chunksize) if totals.nchunks == 0 => (chunksize, false),
            _ if totals.nchunks == 0 => (chunksize, false),
            Self::Variable => (0, true),
            _ => (totals.regular_nbytes, totals.regular_nbytes == 0),
        }
    }
}

/// Everything of a schunk but the chunks that a frame tells.
#[derive(Clone, Copy)]
pub(super) struct Metadata<'a> {
    pub(super) cparams: &'a CParams,
    dparams: &'a DParams,
    metalayers: &'a [Metalayer],
    vlmetalayers: &'a [Metalayer],
    vlmetalayer_encoded: &'a [Option<EncodedVlMetalayer>],
    chunksize: usize,
    variable_chunks: bool,
}

/// [`Metadata`] as it was at some time.
pub(super) struct OwnedMetadata {
    cparams: CParams,
    dparams: DParams,
    pub(super) layers: FrameMetadata,
    chunksize: usize,
    variable_chunks: bool,
}

impl<'a> Metadata<'a> {
    pub(super) fn owned(&self) -> OwnedMetadata {
        OwnedMetadata {
            cparams: self.cparams.clone(),
            dparams: self.dparams.clone(),
            layers: (
                self.metalayers.to_vec(),
                self.vlmetalayers.to_vec(),
                self.vlmetalayer_encoded.to_vec(),
            ),
            chunksize: self.chunksize,
            variable_chunks: self.variable_chunks,
        }
    }

    /// What a frame of chunks with these totals says.
    ///
    /// C treats every frame with zero `nbytes` as having no chunks and expects the
    /// trailer right after the header, so empty chunks are left out.
    pub(super) fn frame_info(&self, totals: &Totals) -> FrameInfo<'a> {
        let has_data = totals.nbytes > 0;
        let chunksize = if !has_data {
            i32::try_from(self.chunksize).ok().filter(|&size| size > 0)
        } else if !totals.vlblocks && totals.fit_chunksize(self.chunksize) {
            i32::try_from(self.chunksize).ok()
        } else if self.variable_chunks && !totals.vlblocks {
            None
        } else {
            i32::try_from(totals.regular_nbytes).ok()
        };
        FrameInfo {
            cparams: self.cparams,
            dparams: self.dparams,
            metalayers: self.metalayers,
            vlmetalayers: self.vlmetalayers,
            vlmetalayer_encoded: self.vlmetalayer_encoded,
            nchunks: if has_data { totals.nchunks } else { 0 },
            nbytes: totals.nbytes,
            chunksize: chunksize.unwrap_or(if has_data { 0 } else { -1 }),
            vlblocks: has_data && totals.vlblocks,
        }
    }
}

impl OwnedMetadata {
    /// The `chunksize`, and whether it counts as variable.
    pub(super) fn chunksizes(&self) -> (usize, bool) {
        (self.chunksize, self.variable_chunks)
    }

    /// Whether this need not be made again for `other`, apart from the parameters.
    pub(super) fn is_same(&self, other: &Metadata<'_>) -> bool {
        self.chunksizes() == (other.chunksize, other.variable_chunks)
            && self.layers.0 == other.metalayers
            && self.layers.1 == other.vlmetalayers
    }

    pub(super) fn with_layers(&self, layers: FrameMetadata) -> Self {
        Self {
            layers,
            ..self.as_metadata().owned()
        }
    }

    pub(super) fn as_metadata(&self) -> Metadata<'_> {
        Metadata {
            cparams: &self.cparams,
            dparams: &self.dparams,
            metalayers: &self.layers.0,
            vlmetalayers: &self.layers.1,
            vlmetalayer_encoded: &self.layers.2,
            chunksize: self.chunksize,
            variable_chunks: self.variable_chunks,
        }
    }
}

impl Schunk {
    /// Make one change: to the frame if there is one, then to the chunks in memory, and
    /// to all that is known about them. This looks only at the chunks that come, go or
    /// are replaced. An error leaves everything as it was.
    ///
    /// The caller must have the claim of [`Self::begin_write`].
    ///
    /// Callers with much new data do several changes, see [`Self::part_bytes`]. If one still
    /// has too much for the file at once, and that fails half way, some chunks are replaced.
    /// The error then is [`Error::PartlyWritten`], and this schunk is as the file.
    pub(super) fn apply(&mut self, change: ChunkChange) -> Result<(), Error> {
        let result = self.apply_at_once(change);
        if result == Err(Error::PartlyWritten) {
            // The next change does it otherwise.
            let _ = self.follow_file();
        }
        result
    }

    fn apply_at_once(&mut self, change: ChunkChange) -> Result<(), Error> {
        let ChunkChange {
            edit,
            chunksize,
            metadata: new_layers,
            is_new_shape,
        } = change;
        if edit.changes_layout() && self.is_view_of_attached_frame() {
            return Err(Error::NotAllowed(
                "Cannot add or remove chunks through a view of a file-backed array",
            ));
        }
        if edit.order.is_some() {
            self.write_updates()?;
        }
        let contents = self.contents()?;
        let after = contents.totals_after(&edit)?;
        let totals = after.totals;
        let (mut chunksize, mut variable_chunks) =
            chunksize.chunksize_after(self.chunksize, self.variable_chunks, &totals);
        let is_in_place = matches!(self.known_frame(), Some(Stored::InPlace(_)));
        let ends_empty = is_in_place && totals.nchunks > 1 && totals.last_nbytes == 0;
        if ends_empty {
            // With a chunksize, their number follows from the total size, without this one.
            (chunksize, variable_chunks) = (0, true);
        }

        let stored = match self.frame_on_disk() {
            None => None,
            Some(frame) => {
                // The array itself makes a new file.
                if self.is_view_of_attached_frame() && !frame.path.exists() {
                    return Err(Error::CannotWrite(
                        "The frame of the viewed array is not there any more",
                    ));
                }
                let viewed = match self.is_view_of_attached_frame() {
                    true => self.viewed_metadata(),
                    false => None,
                };
                let metadata = match (&viewed, &new_layers) {
                    (Some(viewed), _) if ends_empty => Metadata {
                        chunksize,
                        variable_chunks,
                        ..viewed.as_metadata()
                    },
                    (Some(viewed), _) => viewed.as_metadata(),
                    (None, layers) => {
                        let own = Metadata {
                            chunksize,
                            variable_chunks,
                            ..self.metadata()
                        };
                        match layers {
                            Some((metalayers, vlmetalayers, encoded)) => Metadata {
                                metalayers,
                                vlmetalayers,
                                vlmetalayer_encoded: encoded,
                                ..own
                            },
                            None => own,
                        }
                    }
                };
                if self.can_wait(&edit, &contents) {
                    let info = metadata.frame_info(&totals);
                    validate_info(&info)
                        .map_err(|_| Error::Invalid("Failed to write attached frame"))?;
                    self.wait_with(&edit, &contents, metadata);
                    None
                } else {
                    let change = Change {
                        edit: &edit,
                        info: metadata.frame_info(&totals),
                        chunks: &contents,
                    };
                    Some(store_frame(frame, self.known_frame(), &change)?)
                }
            }
        };
        // Else the table would be copied.
        drop(contents);

        self.set_totals(&totals);
        if let Some(stored) = &stored {
            // C also counts free space.
            self.cbytes = stored.data_cbytes() as i64;
        }
        (self.chunksize, self.variable_chunks) = (chunksize, variable_chunks);
        if let Some(layers) = new_layers {
            (self.metalayers, self.vlmetalayers, self.vlmetalayer_encoded) = layers;
        }
        self.read_from = None;
        self.borrowed_frame = None;
        let is_new_layout = edit.changes_layout() || is_new_shape;
        self.publish(&edit, after, is_new_layout, stored);
        if self.has_much_waiting() {
            return self.write_updates();
        }
        if let Some(Stored::InPlace(frame)) = self.stored_frame() {
            // The old chunks were in use until now.
            frame.trim();
        }
        Ok(())
    }

    pub(super) fn set_totals(&mut self, totals: &Totals) {
        self.nbytes = totals.nbytes;
        self.cbytes = totals.cbytes;
    }

    /// The `chunksize`, and whether it counts as variable, also after a sibling has
    /// changed the chunks.
    pub(super) fn current_chunksize(&self) -> (usize, bool) {
        match self.is_current() {
            true => (self.chunksize, self.variable_chunks),
            false => ChunksizeRule::Derived.chunksize_after(
                self.chunksize,
                false,
                self.last_contents().totals(),
            ),
        }
    }

    pub(super) fn metadata(&self) -> Metadata<'_> {
        let (chunksize, variable_chunks) = self.current_chunksize();
        self.metadata_with(chunksize, variable_chunks)
    }

    pub(super) fn metadata_with(&self, chunksize: usize, variable_chunks: bool) -> Metadata<'_> {
        Metadata {
            cparams: &self.cparams,
            dparams: &self.dparams,
            metalayers: &self.metalayers,
            vlmetalayers: &self.vlmetalayers,
            vlmetalayer_encoded: &self.vlmetalayer_encoded,
            chunksize,
            variable_chunks,
        }
    }

    /// What a frame of this schunk says about it.
    pub(super) fn frame_info(&self) -> FrameInfo<'_> {
        self.metadata().frame_info(self.last_contents().totals())
    }

    /// The chunksize after appending chunks one by one like C does, which does not go
    /// back to a fixed size once it varies.
    pub(super) fn chunksize_after_append(
        &self,
        chunks: &[ChunkBytes],
    ) -> Result<ChunksizeRule, Error> {
        let totals = *self.contents()?.totals();
        let mut chunksize = self.chunksize;
        let mut last_nbytes = (totals.nchunks > 0).then_some(totals.last_nbytes);
        for chunk in chunks {
            let nbytes = chunk.sizes()?.0;
            match last_nbytes.replace(nbytes) {
                None => chunksize = nbytes,
                Some(last) if last < chunksize || nbytes > chunksize => chunksize = 0,
                Some(_) => {}
            }
        }
        Ok(match chunksize {
            0 => ChunksizeRule::Variable,
            chunksize => ChunksizeRule::Fixed(chunksize),
        })
    }

    pub(super) fn chunksize_after_insert(
        &self,
        idx: usize,
        chunk: &ChunkBytes,
    ) -> Result<ChunksizeRule, Error> {
        let totals = *self.contents()?.totals();
        let nbytes = chunk.sizes()?.0;
        let is_variable = self.chunksize != 0
            && totals.nchunks > 0
            && (totals.last_nbytes < self.chunksize
                || nbytes > self.chunksize
                || (idx != totals.nchunks && nbytes != self.chunksize));
        Ok(match is_variable {
            true => ChunksizeRule::Variable,
            false => ChunksizeRule::Derived,
        })
    }

    pub(super) fn chunksize_after_updates(
        &self,
        updates: &[(usize, ChunkBytes)],
    ) -> Result<ChunksizeRule, Error> {
        if self.chunksize == 0 {
            return Ok(ChunksizeRule::Derived);
        }
        let len = self.nchunks() as usize;
        for (idx, chunk) in updates {
            let nbytes = chunk.sizes()?.0;
            if nbytes > self.chunksize || (idx + 1 < len && nbytes != self.chunksize) {
                return Ok(ChunksizeRule::Variable);
            }
        }
        Ok(ChunksizeRule::Derived)
    }

    /// To be called before new metalayers are made from the present ones.
    pub(super) fn begin_metadata_change(&mut self) -> Result<Option<WriterClaim>, Error> {
        match self.attached_frame.is_some() {
            true => self.begin_write(),
            // Nobody else sees metalayers in memory, also not siblings.
            false => Ok(None),
        }
    }

    /// The caller must have the claim of [`Self::begin_metadata_change`].
    pub(super) fn commit_metalayer_state(
        &mut self,
        metalayers: Vec<Metalayer>,
        vlmetalayers: Vec<Metalayer>,
        vlmetalayer_encoded: Vec<Option<EncodedVlMetalayer>>,
    ) -> Result<(), Error> {
        if self.is_view_of_attached_frame() {
            return Err(Error::NotAllowed(
                "Cannot change metalayers through a view of a file-backed array",
            ));
        }
        if self.attached_frame.is_some() {
            return self.apply(ChunkChange {
                chunksize: ChunksizeRule::Keep,
                metadata: Some((metalayers, vlmetalayers, vlmetalayer_encoded)),
                ..ChunkChange::default()
            });
        }
        if self.read_from.take().is_some() && self.is_current() {
            // The frame also counted the data of chunks deleted from it.
            self.cbytes = self.last_contents().totals().cbytes;
        }
        self.borrowed_frame = None;
        self.metalayers = metalayers;
        self.vlmetalayers = vlmetalayers;
        self.vlmetalayer_encoded = vlmetalayer_encoded;
        Ok(())
    }
}

/// Index that an item had before the ones at the sorted indexes `deleted` were removed.
pub(super) fn index_before_deletion(deleted: &[usize], idx: usize) -> usize {
    let (mut low, mut high) = (0, deleted.len());
    while low < high {
        let mid = low + (high - low) / 2;
        match deleted[mid] - mid <= idx {
            true => low = mid + 1,
            false => high = mid,
        }
    }
    idx + low
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn test_attached_append_allows_variable_chunksize_like_c() {
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let full = compress::compress_chunk(&[1u8; 16], &cparams).unwrap();
        let oversized = compress::compress_chunk(&[2u8; 17], &cparams).unwrap();
        let tail = compress::compress_chunk(&[3u8; 4], &cparams).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-append-size.b2frame");
        let mut original = Schunk::new(cparams.clone(), DParams::default());
        original.append_chunk(&full).unwrap();
        original.to_file(path.to_str().unwrap()).unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(opened.chunksize, 16);
        assert_eq!(opened.append_chunk(&oversized), Ok(2));
        assert_eq!(opened.chunksize, 0);
        assert_eq!(
            Schunk::open(path.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            [&[1u8; 16][..], &[2u8; 17][..]].concat()
        );
        assert_eq!(blosc2_schunk_append_chunk(&mut opened, &oversized, true), 3);

        let buffer_path = dir.path().join("attached-append-buffer-size.b2frame");
        let mut buffer_original = Schunk::new(cparams.clone(), DParams::default());
        buffer_original.append_chunk(&full).unwrap();
        buffer_original
            .to_file(buffer_path.to_str().unwrap())
            .unwrap();

        let mut opened_buffer = Schunk::open(buffer_path.to_str().unwrap()).unwrap();
        assert_eq!(opened_buffer.chunksize, 16);
        assert_eq!(opened_buffer.append_buffer(&[4u8; 17]), Ok(2));
        assert_eq!(opened_buffer.chunksize, 0);
        assert_eq!(
            Schunk::open(buffer_path.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            [&[1u8; 16][..], &[4u8; 17][..]].concat()
        );

        let tail_path = dir.path().join("attached-append-tail.b2frame");
        let mut with_tail = Schunk::new(cparams.clone(), DParams::default());
        with_tail.append_chunk(&full).unwrap();
        with_tail.append_chunk(&tail).unwrap();
        with_tail.to_file(tail_path.to_str().unwrap()).unwrap();

        let mut opened_tail = Schunk::open(tail_path.to_str().unwrap()).unwrap();
        assert_eq!(opened_tail.chunksize, 16);
        assert_eq!(opened_tail.append_chunk(&tail), Ok(3));
        assert_eq!(opened_tail.chunksize, 0);
        assert_eq!(blosc2_schunk_append_chunk(&mut opened_tail, &tail, true), 4);

        let buffer_tail_path = dir.path().join("attached-append-buffer-tail.b2frame");
        let mut with_buffer_tail = Schunk::new(cparams, DParams::default());
        with_buffer_tail.append_chunk(&full).unwrap();
        with_buffer_tail.append_chunk(&tail).unwrap();
        with_buffer_tail
            .to_file(buffer_tail_path.to_str().unwrap())
            .unwrap();

        let mut opened_buffer_tail = Schunk::open(buffer_tail_path.to_str().unwrap()).unwrap();
        assert_eq!(opened_buffer_tail.chunksize, 16);
        assert_eq!(opened_buffer_tail.append_buffer(&[5u8; 4]), Ok(3));
        assert_eq!(opened_buffer_tail.chunksize, 0);
        assert_eq!(
            Schunk::open(buffer_tail_path.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            [&[1u8; 16][..], &[3u8; 4][..], &[5u8; 4][..]].concat()
        );
    }
}
