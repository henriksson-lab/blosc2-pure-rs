//! New arrays from parts of others, chunk by chunk, so that they can be larger than memory.

use super::*;
pub(super) use crate::schunk::NewFile;
use crate::schunk::{ChunkReader, ChunkSnapshot, ChunkWriter, SchunkBuilder};

/// Items to read at once for new chunks. Chunks of the source are then not unpacked for each
/// of the new chunks that need a part of them, and small arrays are read as a whole.
const BATCH_BYTES: usize = 16 << 20;

/// An array that is a part of a new one, or covers it.
#[derive(Clone, Copy)]
pub(super) struct Part<'a> {
    pub(super) array: &'a B2ndArray,
    /// The first item to take. Everything behind it belongs to the new array, up to its end.
    pub(super) start: &'a [i64],
    /// Where that is in the new array.
    pub(super) at: &'a [i64],
}

impl Part<'_> {
    /// The part of the box `start..stop` that comes from here, or `None` if nothing does.
    fn overlap(&self, start: &[i64], stop: &[i64]) -> Option<(Vec<i64>, Vec<i64>)> {
        let mut overlap = (Vec::new(), Vec::new());
        for axis in 0..start.len() {
            let end = self.at[axis] + (self.array.meta.shape[axis] - self.start[axis]);
            let (from, to) = (start[axis].max(self.at[axis]), stop[axis].min(end));
            if from >= to {
                return None;
            }
            overlap.0.push(from);
            overlap.1.push(to);
        }
        Some(overlap)
    }

    /// Whether all items of a box that is not empty come from here.
    fn covers(&self, start: &[i64], stop: &[i64]) -> bool {
        (0..start.len()).all(|axis| {
            let end = self.at[axis] + (self.array.meta.shape[axis] - self.start[axis]);
            self.at[axis] <= start[axis] && stop[axis] <= end
        })
    }

    /// Place of an item of the new array in this one.
    fn position(&self, item: &[i64]) -> Vec<i64> {
        let axes = item.iter().zip(self.at).zip(self.start);
        axes.map(|((item, at), start)| item - at + start).collect()
    }

    /// Read the items of the box `start..stop` that come from here into a buffer of that box.
    fn read(&self, start: &[i64], stop: &[i64], out: &mut [u8]) -> Result<(), Error> {
        let Some((from, to)) = self.overlap(start, stop) else {
            return Ok(());
        };
        let shape: Vec<i64> = start.iter().zip(stop).map(|(a, b)| b - a).collect();
        let typesize = b2nd_cparams_typesize(&self.array.schunk.cparams)?;
        let strides = byte_strides_i64(&shape, typesize)?;
        let before = from.iter().zip(start).map(|(from, start)| from - start);
        let offset: usize = before
            .zip(&strides)
            .map(|(n, stride)| n as usize * stride)
            .sum();
        let out = out
            .get_mut(offset..)
            .ok_or(Error::TooSmall("B2ND slice buffer too small"))?;
        self.array
            .read_slice_into(&self.position(&from), &self.position(&to), &shape, out)
    }
}

/// Compressed chunks of an array for another one that can store them as they are.
pub(super) struct StoredChunks<'a> {
    array: &'a B2ndArray,
    chunks: &'a ChunkSnapshot<'a>,
    reader: ChunkReader<'a>,
    writer: ChunkWriter,
    layout: B2ndLayout,
    grid: Vec<usize>,
    chunk_nbytes: usize,
    is_lossy: bool,
}

impl<'a> StoredChunks<'a> {
    /// `None` if anything differs between `array` and the new one that decides how items are
    /// stored, or if user functions take part. `chunks` belong to `array`.
    pub(super) fn new(
        array: &'a B2ndArray,
        chunks: &'a ChunkSnapshot<'a>,
        meta: &B2ndMeta,
        cparams: &CParams,
    ) -> Result<Option<Self>, Error> {
        // The number of threads does not change the chunks.
        let mut own_cparams = array.schunk.cparams.clone();
        own_cparams.nthreads = cparams.nthreads;
        let own = &array.meta;
        if meta.chunkshape != own.chunkshape
            || meta.blockshape != own.blockshape
            || meta.dtype != own.dtype
            || meta.dtype_format != own.dtype_format
            || array.schunk.dparams.postfilter.is_some()
            || !cparams_raw_copy_compatible(&own_cparams, cparams)
            || array.preflight_chunk_count()? == 0
        {
            return Ok(None);
        }
        Ok(Some(Self {
            array,
            chunks,
            reader: chunks.stored_reader(),
            writer: array.schunk.stored_chunk_writer(),
            layout: B2ndLayout::new(own, b2nd_cparams_typesize(&own_cparams)?)?,
            grid: chunk_grid(own)?,
            chunk_nbytes: array.checked_chunk_nbytes()?,
            is_lossy: cparams_can_be_lossy(&own_cparams),
        }))
    }

    /// The chunk with these items of the array, or `None` if there is none that a new array
    /// can use.
    ///
    /// Items beyond the shape, left by an earlier resize, are replaced by zeros. Lossy
    /// codecs and filters could change other items then, so with them the chunk is kept, as
    /// in C. A later resize clears the items that come into view in any case.
    pub(super) fn chunk(
        &mut self,
        start: &[i64],
        stop: &[i64],
    ) -> Result<Option<ChunkBytes>, Error> {
        let meta = &self.array.meta;
        let mut index = Vec::with_capacity(start.len());
        let mut is_whole = true;
        for (axis, (&start, &stop)) in start.iter().zip(stop).enumerate() {
            let chunk = i64::from(meta.chunkshape[axis]);
            if start % chunk != 0 || stop != (start + chunk).min(meta.shape[axis]) {
                return Ok(None);
            }
            is_whole &= stop - start == chunk;
            index.push((start / chunk) as usize);
        }
        let idx = ravel_index(&index, &self.grid)?;
        let chunk = self.chunks.chunk(idx)?;
        let (nbytes, cbytes, _) = compress::chunk_sizes(&chunk)?;
        if chunk.len() != cbytes {
            return Err(Error::Chunk("Chunk truncated"));
        }
        let header = ChunkHeader::read(&chunk)?;
        if nbytes != self.chunk_nbytes
            || header.vl_blocks()
            || header.special_type() == BLOSC2_SPECIAL_UNINIT
            || !compress::chunk_uses_only_builtin_codecs_and_filters(&chunk)
        {
            return Ok(None);
        }
        compress::validate_chunk(&chunk)?;
        if !is_whole && !self.is_lossy {
            let data = self.reader.read(idx)?;
            let mut clean = vec![0; self.chunk_nbytes];
            let origin = vec![0; start.len()];
            let extents: Vec<usize> = start
                .iter()
                .zip(stop)
                .map(|(a, b)| (b - a) as usize)
                .collect();
            for_each_chunk_run(
                meta,
                &self.layout,
                &origin,
                &extents,
                &origin,
                &origin,
                |start, _, len| copy_run(&data, start, &mut clean, start, len),
            )?;
            if data != clean {
                return Ok(Some(self.writer.compress(idx, &clean)?.into()));
            }
        }
        Ok(Some(chunk))
    }
}

/// Number of chunks from `chunk_index` on that make up a box, one after another, whose items
/// take at most [`BATCH_BYTES`]. Always at least one.
fn chunks_in_batch(
    meta: &B2ndMeta,
    grid: &[usize],
    chunk_index: &[usize],
    typesize: usize,
) -> usize {
    // Bytes of one chunk along `axis`, over everything along the ones behind it.
    let mut nbytes = typesize as u128;
    for (&shape, &chunk) in meta.shape.iter().zip(&meta.chunkshape) {
        nbytes = nbytes.saturating_mul(shape.min(chunk.into()) as u128);
    }
    let mut count = 1;
    for axis in (0..grid.len()).rev() {
        let left = grid[axis] - chunk_index[axis];
        let fit = (BATCH_BYTES as u128 / nbytes.max(1)).min(left as u128) as usize;
        if fit < grid[axis] {
            return count * fit.max(1);
        }
        count *= grid[axis];
        let (shape, chunk) = (meta.shape[axis], i64::from(meta.chunkshape[axis]));
        nbytes = (nbytes / shape.min(chunk) as u128).saturating_mul(shape as u128);
    }
    count
}

/// A schunk without chunks for an array with the layout of `meta`.
pub(super) fn schunk_for_array(
    meta: &B2ndMeta,
    mut cparams: CParams,
    dparams: DParams,
    metalayers: &[(&str, &[u8])],
) -> Result<Schunk, Error> {
    meta.validate()?;
    let typesize = b2nd_cparams_typesize(&cparams)?;
    b2nd_validate_cparams_for_array(&cparams)?;
    let chunk_nbytes = extchunk_nitems(meta)?
        .checked_mul(typesize)
        .ok_or(Error::TooLarge("B2ND chunk too large"))?;
    if chunk_nbytes > BLOSC2_MAX_BUFFERSIZE as usize {
        return Err(Error::TooLarge("B2ND chunk too large"));
    }
    let block_nbytes = product_i32(&meta.blockshape)?
        .checked_mul(typesize)
        .ok_or(Error::Invalid("B2ND block too large"))?;
    if block_nbytes > BLOSC2_MAXBLOCKSIZE {
        return Err(Error::Invalid("B2ND block too large"));
    }
    cparams.blocksize = block_nbytes as i32;

    let mut schunk = Schunk::new(cparams, dparams);
    schunk.set_storage(FrameStorage::Sparse);
    schunk.chunksize = chunk_nbytes;
    let encoded_meta = meta.serialize()?;
    schunk.cparams.b2nd_metalayer = Some(encoded_meta.clone());
    schunk.dparams.b2nd_metalayer = Some(encoded_meta.clone());
    schunk.add_metalayer(B2ND_METALAYER_NAME, &encoded_meta)?;
    add_fixed_metalayers(&mut schunk, metalayers)?;
    Ok(schunk)
}

/// Put an array with the shape of `meta` together from `parts`, which must cover it.
/// `schunk` has everything but the chunks. Compressed chunks are taken over where they fit.
/// Otherwise only [`BATCH_BYTES`] of items are in memory, or one chunk if that is more.
pub(super) fn build_array(
    meta: B2ndMeta,
    schunk: Schunk,
    parts: &[Part<'_>],
    file: Option<NewFile<'_>>,
) -> Result<B2ndArray, Error> {
    let typesize = b2nd_cparams_typesize(&schunk.cparams)?;
    let chunk_nbytes = schunk.chunksize;
    let layout = B2ndLayout::new(&meta, typesize)?;
    let grid = chunk_grid(&meta)?;
    let chunk_count = checked_new_chunk_count(&grid)?;

    let snapshots = parts.iter().map(|part| part.array.schunk.chunk_snapshot());
    let snapshots = snapshots.collect::<Result<Vec<_>, _>>()?;
    let mut stored = Vec::new();
    for (part, chunks) in parts.iter().zip(&snapshots) {
        let aligned = (0..meta.ndim())
            .all(|axis| (part.at[axis] - part.start[axis]) % i64::from(meta.chunkshape[axis]) == 0);
        // Nobody else sees the chunks before the array is complete.
        if aligned && schunk.dparams.postfilter.is_none() {
            if let Some(chunks) = StoredChunks::new(part.array, chunks, &meta, &schunk.cparams)? {
                stored.push((part, chunks));
            }
        }
    }

    let mut array = SchunkBuilder::new(schunk, file)?;
    let mut writer = array.chunk_writer();
    let mut items = Vec::new();
    let mut chunk = Vec::new();
    let mut idx = 0;
    while idx < chunk_count {
        let first = unravel_index(idx, &grid);
        let (starts, extents) = chunk_logical_region(&meta, &first)?;
        let start: Vec<i64> = starts.iter().map(|&start| start as i64).collect();
        let end_of = |starts: &[usize], extents: &[usize]| -> Vec<i64> {
            let axes = starts.iter().zip(extents);
            axes.map(|(start, extent)| (start + extent) as i64)
                .collect()
        };
        let stop = end_of(&starts, &extents);
        let mut taken = None;
        for (part, chunks) in &mut stored {
            if part.covers(&start, &stop) {
                taken = chunks.chunk(&part.position(&start), &part.position(&stop))?;
                break;
            }
        }
        if let Some(chunk) = taken {
            array.append(chunk)?;
            idx += 1;
            continue;
        }

        // Chunks behind this one may fit as they are.
        if chunk.is_empty() {
            chunk = zeroed_buffer(chunk_nbytes)?;
        }
        let mut batch = chunks_in_batch(&meta, &grid, &first, typesize);
        let last = if stored.is_empty() { idx } else { idx + batch };
        for next in idx..last {
            let index = unravel_index(next, &grid);
            let (starts, extents) = chunk_logical_region(&meta, &index)?;
            let start: Vec<i64> = starts.iter().map(|&start| start as i64).collect();
            let stop = end_of(&starts, &extents);
            if stored.iter().any(|(part, _)| part.covers(&start, &stop)) {
                // Up to there it has to be a box, too, so stay in one row of chunks.
                let row = grid.last().map_or(1, |&row| row - idx % row);
                batch = (next - idx).clamp(1, row);
                break;
            }
        }
        let last = chunk_logical_region(&meta, &unravel_index(idx + batch - 1, &grid))?;
        let stop = end_of(&last.0, &last.1);
        let shape: Vec<i64> = start.iter().zip(&stop).map(|(a, b)| b - a).collect();
        let nbytes = product_i64(&shape)?
            .checked_mul(typesize)
            .ok_or(Error::Invalid("B2ND buffer too large"))?;
        if items.len() < nbytes {
            drop(std::mem::take(&mut items));
            items = zeroed_buffer(nbytes)?;
        }
        for part in parts {
            part.read(&start, &stop, &mut items[..nbytes])?;
        }
        let strides = byte_strides_i64(&shape, typesize)?;
        let origin = vec![0; meta.ndim()];
        for idx in idx..idx + batch {
            let (from, extents) = chunk_logical_region(&meta, &unravel_index(idx, &grid))?;
            let whole = extents.iter().zip(&meta.chunkshape);
            if whole
                .clone()
                .any(|(&extent, &chunk)| extent != chunk as usize)
            {
                chunk.fill(0);
            }
            let from: Vec<usize> = from.iter().zip(&starts).map(|(a, b)| a - b).collect();
            copy_dense_region_to_chunk(
                &meta,
                &layout,
                &items[..nbytes],
                &from,
                &strides,
                &mut chunk,
                &origin,
                &extents,
                writer.nthreads(),
            )?;
            array.append(writer.compress(idx, &chunk)?.into())?;
        }
        idx += batch;
    }
    drop(stored);
    Ok(B2ndArray::from_parts(meta, array.finish()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compress::PrefilterParams;
    use crate::schunk::PART_BYTES_FOR_TEST;

    fn meta(shape: &[i64], chunks: &[i32], blocks: &[i32]) -> B2ndMeta {
        B2ndMeta::new(shape.into(), chunks.into(), blocks.into(), "<i2", 0).unwrap()
    }

    fn cparams(clevel: u8) -> CParams {
        CParams {
            typesize: 2,
            clevel,
            ..Default::default()
        }
    }

    fn numbers(count: i64, from: i64) -> Vec<u8> {
        let numbers = from..from + count;
        numbers
            .flat_map(|i| ((i * i % 7001) as i16).to_le_bytes())
            .collect()
    }

    fn array(meta: B2ndMeta, clevel: u8, from: i64) -> B2ndArray {
        let data = numbers(meta.shape.iter().product(), from);
        B2ndArray::from_dense_buffer(meta, &data, cparams(clevel), DParams::default()).unwrap()
    }

    /// The box `start..stop` of row-major items.
    fn dense_box(data: &[u8], shape: &[i64], start: &[i64], stop: &[i64]) -> Vec<u8> {
        let mut out = Vec::new();
        for x in start[0]..stop[0] {
            for y in start[1]..stop[1] {
                let from = (x * shape[1] + y) as usize * 2;
                out.extend_from_slice(&data[from..from + 2]);
            }
        }
        out
    }

    fn dir_content(path: &Path) -> BTreeMap<std::ffi::OsString, Vec<u8>> {
        let entries = std::fs::read_dir(path).unwrap().map(Result::unwrap);
        let files = entries.map(|entry| (entry.file_name(), std::fs::read(entry.path()).unwrap()));
        files.collect()
    }

    /// `build` with a context for files, which must be the same as those of `expected`.
    fn check_files(
        expected: &B2ndArray,
        cparams: &CParams,
        build: impl Fn(&mut B2ndContext) -> (i32, Option<B2ndArray>),
    ) {
        let dir = tempfile::tempdir().unwrap();
        for contiguous in [true, false] {
            let path = dir.path().join(format!("new{contiguous}.b2nd"));
            let mut ctx = b2nd_create_ctx_with_storage(
                expected.meta.clone(),
                cparams.clone(),
                DParams::default(),
                Vec::new(),
                B2ndStorage {
                    contiguous,
                    urlpath: Some(path.clone()),
                    params: StdioParams::default(),
                },
            )
            .unwrap();
            let (code, built) = build(&mut ctx);
            assert_eq!(code, 0);
            let mut built = built.unwrap();
            assert_eq!(
                built.to_dense_buffer().unwrap(),
                expected.to_dense_buffer().unwrap()
            );
            if contiguous {
                assert!(std::fs::read(&path).unwrap() == expected.to_contiguous_frame().unwrap());
            } else {
                let other = dir.path().join("expected.b2nd");
                expected.schunk.write_sparse_frame_dir(&other).unwrap();
                assert!(dir_content(&path) == dir_content(&other));
            }
            assert_eq!(
                std::fs::read_dir(dir.path()).unwrap().count(),
                1 + usize::from(!contiguous) * 2
            );

            // It belongs to the file, and there is no second one.
            if !built.shape().contains(&0) {
                let zero = vec![0; built.shape().len()];
                let one = vec![1; built.shape().len()];
                built.set_slice(&zero, &one, &[9, 9]).unwrap();
                let opened = B2ndArray::open(&path).unwrap();
                assert_eq!(opened.to_dense_buffer().unwrap()[..2], [9, 9]);
            }
            assert_eq!(build(&mut ctx).0, BLOSC2_ERROR_FILE_WRITE);
        }
    }

    #[test]
    fn built_arrays_have_the_items_and_files_of_dense_ones() {
        let shape = [23, 31];
        let mut source = array(meta(&shape, &[8, 10], &[4, 5]), 5, 0);
        // Hidden items must not come along.
        source.resize(vec![21, 29]).unwrap();
        let shape = [21, 29];
        let data = source.to_dense_buffer().unwrap();
        let other = array(meta(&[11, 29], &[8, 10], &[4, 5]), 5, 3000);
        let layouts = [([8, 10], [4, 5]), ([5, 12], [5, 3]), ([40, 7], [6, 7])];
        for (chunks, blocks) in layouts {
            for clevel in [5, 1] {
                let (cp, dp) = (cparams(clevel), DParams::default());
                let check = |built: &B2ndArray, data: &[u8]| {
                    assert!(built.to_dense_buffer().unwrap() == data);
                    // This also compares the padding.
                    let expected = B2ndArray::from_dense_buffer(
                        built.meta.clone(),
                        data,
                        cp.clone(),
                        dp.clone(),
                    );
                    let expected = expected.unwrap();
                    assert_eq!(built.schunk.nchunks(), expected.schunk.nchunks());
                    for idx in 0..built.schunk.nchunks() {
                        assert!(
                            built.schunk.decompress_chunk(idx).unwrap()
                                == expected.schunk.decompress_chunk(idx).unwrap()
                        );
                    }
                };
                for (start, stop) in [
                    ([0, 0], shape),
                    ([8, 10], shape),
                    ([8, 0], [16, 20]),
                    ([8, 10], [13, 27]),
                    ([3, 0], [20, 11]),
                    ([0, 10], [21, 10]),
                ] {
                    let layout = meta(&[1, 1], &chunks, &blocks);
                    let slice = source
                        .slice_with_meta(&start, &stop, layout, cp.clone(), dp.clone())
                        .unwrap();
                    check(&slice, &dense_box(&data, &shape, &start, &stop));
                    check_files(&slice, &cp, |ctx| {
                        b2nd_get_slice_ctx_c(ctx, &source, &start, &stop)
                    });
                }
                let layout = meta(&shape, &chunks, &blocks);
                let copy = source.copy_with_meta(layout.clone(), cp.clone(), dp.clone());
                let copy = copy.unwrap();
                assert!(copy.to_dense_buffer().unwrap() == data);
                check_files(&copy, &cp, |ctx| b2nd_copy_ctx_c(ctx, &source));
                let both = source
                    .concatenate_with_meta(&other, 0, layout, cp.clone(), dp.clone())
                    .unwrap();
                check(
                    &both,
                    &[data.clone(), other.to_dense_buffer().unwrap()].concat(),
                );
                check_files(&both, &cp, |ctx| {
                    b2nd_concatenate_ctx_c(ctx, &mut source.clone(), &other, 0, true)
                });
            }
        }
        check_files(&other, &cparams(5), |ctx| {
            let data = numbers(11 * 29, 3000);
            b2nd_from_cbuffer_ctx_c(ctx, &data, data.len() as i64)
        });
    }

    #[test]
    fn batches_are_boxes() {
        for (shape, chunks) in [
            (vec![100_000, 70_000], vec![1000, 700]),
            (vec![9000, 9000], vec![1000, 700]),
            (vec![30, 40, 9000], vec![7, 6, 5]),
            (vec![5000], vec![1200]),
            (vec![90_000, 9000], vec![30_000, 9000]),
        ] {
            let meta = B2ndMeta::new(shape, chunks.clone(), chunks, "|u1", 0).unwrap();
            let grid = chunk_grid(&meta).unwrap();
            let count: usize = grid.iter().product();
            let mut idx = 0;
            while idx < count {
                let first = unravel_index(idx, &grid);
                let batch = chunks_in_batch(&meta, &grid, &first, 1);
                assert!(batch > 0 && idx + batch <= count);
                let (start, one) = chunk_logical_region(&meta, &first).unwrap();
                let last = unravel_index(idx + batch - 1, &grid);
                let (end, extents) = chunk_logical_region(&meta, &last).unwrap();
                let items: usize = (0..start.len())
                    .map(|i| end[i] + extents[i] - start[i])
                    .product();
                assert!(batch == 1 || items <= BATCH_BYTES);
                let mut stored = one.iter().product::<usize>();
                for idx in idx + 1..idx + batch {
                    let (_, extents) =
                        chunk_logical_region(&meta, &unravel_index(idx, &grid)).unwrap();
                    stored += extents.iter().product::<usize>();
                }
                assert_eq!(stored, items);
                idx += batch;
            }
        }
    }

    /// Runs `f` with changes that are done in parts of one or a few chunks.
    fn in_parts<T>(nbytes: usize, f: impl FnOnce() -> T) -> T {
        PART_BYTES_FOR_TEST.set(Some(nbytes));
        let result = f();
        PART_BYTES_FOR_TEST.set(None);
        result
    }

    #[test]
    fn changes_in_parts_give_the_same_as_in_one() {
        type Change<'a> = &'a dyn Fn(&mut B2ndArray) -> Result<(), Error>;
        let fresh = numbers(4000, 100);
        let other = array(meta(&[21, 13], &[8, 10], &[4, 5]), 5, 500);
        let changes: [Change<'_>; 9] = [
            &|a| a.set_slice(&[2, 3], &[21, 29], &fresh[..19 * 26 * 2]),
            &|a| {
                let rows = (0..20).collect();
                a.set_orthogonal_selection(&[rows, vec![1, 5, 28]], &fresh[..120])
            },
            &|a| a.concatenate_in_place(&other, 1),
            &|a| a.append(1, &[21, 40], &fresh[..21 * 40 * 2]),
            &|a| a.append(0, &[40, 29], &fresh[..40 * 29 * 2]),
            &|a| a.insert(1, 10, &[21, 20], &fresh[..21 * 20 * 2]),
            &|a| a.resize(vec![50, 60]),
            &|a| a.schunk.set_slice(77, &fresh[..1300]),
            &|a| {
                let view = a.view_with_meta(a.meta.clone())?;
                a.concatenate_in_place(&view, 0)
            },
        ];
        let dir = tempfile::tempdir().unwrap();
        for (nth, change) in changes.iter().enumerate() {
            // With hidden items beyond the shape.
            let mut start = array(meta(&[23, 31], &[8, 10], &[4, 5]), 5, 0);
            start.resize(vec![21, 29]).unwrap();
            let mut expected = start.clone();
            change(&mut expected).unwrap();
            for nbytes in [1, 300] {
                let path = dir.path().join(format!("{nth}-{nbytes}"));
                start.schunk.write_contiguous_frame_path(&path).unwrap();
                let mut changed = B2ndArray::open(&path).unwrap();
                let view = changed.expand_dims_view(&[true, false, false]).unwrap();
                in_parts(nbytes, || change(&mut changed)).unwrap();
                if changed.shape() == start.shape() {
                    // A view of the same shape sees all parts.
                    assert!(
                        view.to_dense_buffer() == expected.to_dense_buffer(),
                        "{nth}"
                    );
                }
                drop(view);
                for array in [changed, B2ndArray::open(&path).unwrap()] {
                    assert_eq!(array.shape(), expected.shape());
                    assert!(
                        array.to_dense_buffer() == expected.to_dense_buffer(),
                        "{nth}"
                    );
                }
            }
        }
    }

    fn fail_from_chunk_4(params: &mut PrefilterParams<'_>) -> i32 {
        params.output.copy_from_slice(params.input);
        i32::from(params.nchunk >= 4)
    }

    #[test]
    fn a_change_that_fails_half_way_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.b2nd");
        // Hidden items in the last column of chunks.
        let mut start = array(meta(&[24, 30], &[8, 10], &[4, 5]), 5, 0);
        start.resize(vec![24, 25]).unwrap();
        let old = start.to_dense_buffer().unwrap();
        let new = vec![0x55; 24 * 25 * 2];
        let open = || {
            start.schunk.write_contiguous_frame_path(&path).unwrap();
            let mut array = B2ndArray::open(&path).unwrap();
            array.schunk.cparams.prefilter = Some(fail_from_chunk_4);
            array
        };

        // In one change nothing happens.
        let mut array = open();
        assert_ne!(
            array.set_slice(&[0, 0], &[24, 25], &new),
            Err(Error::PartlyWritten)
        );
        assert_eq!(array.to_dense_buffer().unwrap(), old);

        let mut array = open();
        let result = in_parts(1, || array.set_slice(&[0, 0], &[24, 25], &new));
        assert_eq!(result, Err(Error::PartlyWritten));
        let mut expected = old.clone();
        for row in 0..16 {
            let len = if row < 8 { 25 } else { 10 };
            expected[row * 50..][..len * 2].fill(0x55);
        }
        assert_eq!(array.to_dense_buffer().unwrap(), expected);
        let saved = B2ndArray::open(&path).unwrap();
        assert_eq!(saved.to_dense_buffer().unwrap(), expected);

        let mut array = open();
        let rows = (0..24).collect();
        let result = in_parts(1, || {
            array.set_orthogonal_selection(&[rows, vec![0]], &new[..48])
        });
        assert_eq!(result, Err(Error::PartlyWritten));
        let mut array = open();
        let result = in_parts(1, || array.schunk.set_slice(0, &new));
        assert_eq!(result, Err(Error::PartlyWritten));

        // The new cells that were not reached are zeros, not hidden items.
        let mut array = open();
        let result = in_parts(1, || array.append(1, &[24, 5], &new[..240]));
        assert_eq!(result, Err(Error::PartlyWritten));
        for array in [array, B2ndArray::open(&path).unwrap()] {
            assert_eq!(array.shape(), [24, 30]);
            let data = array.to_dense_buffer().unwrap();
            for (row, items) in data.chunks(60).enumerate() {
                assert_eq!(items[..50], old[row * 50..][..50]);
                assert_eq!(items[50..], [if row < 8 { 0x55 } else { 0 }; 10]);
            }
        }
    }
}
