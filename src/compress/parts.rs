//! Reading only those blocks of a stored chunk that are needed.

use super::*;

/// Needed blocks with at most this many bytes between them are read in one step. Another
/// read costs about as much as copying these, and far more if they are not in memory yet.
const GAP: usize = 32 * 1024;

/// How much of a chunk is worth reading before its size is known. Most systems read whole
/// pages anyway.
pub(crate) const FIRST_READ: usize = 4096;

/// Tells by the first bytes of a chunk which blocks are not needed.
pub(crate) type MaskOf<'a> = dyn Fn(&[u8]) -> Option<Vec<bool>> + Sync + 'a;

/// A compressed chunk with all blocks (`T`), or only some.
pub(crate) enum StoredChunk<T> {
    Whole(T),
    Part(ChunkPart),
}

impl<T> StoredChunk<T> {
    /// For a chunk that was read without a mask.
    pub(crate) fn whole(self) -> T {
        match self {
            Self::Whole(chunk) => chunk,
            Self::Part(_) => unreachable!("no blocks were left out"),
        }
    }
}

/// Some blocks of a compressed chunk.
#[derive(Debug)]
pub(crate) struct ChunkPart {
    /// Header, table of the blocks and dictionary, and then the needed blocks. The table
    /// has their places in here. Nothing may use it as a chunk.
    bytes: Vec<u8>,
    /// `cbytes` is the length of `bytes`.
    header: ChunkHeader,
    maskout: Vec<bool>,
    /// Where each block is in `bytes`. Only right for those that were read.
    starts: Vec<usize>,
    ends: Vec<usize>,
}

impl ChunkPart {
    /// Uncompressed size of the whole chunk.
    pub(crate) fn nbytes(&self) -> usize {
        self.header.nbytes as usize
    }

    /// The first bytes of the chunk with its header, in which the compressed size is wrong.
    pub(crate) fn head(&self) -> &[u8] {
        &self.bytes
    }

    /// Like [`decompress_unmasked_blocks`] with the mask that this was read with. Not for
    /// chunks with a postfilter.
    pub(crate) fn decompress(&self, dparams: &DParams) -> Result<ChunkBlocks, &'static str> {
        if dparams.nthreads < 1 {
            return Err("Invalid thread count");
        }
        let at = Some(&self.starts[..]);
        decode_blocks(
            &self.bytes,
            &self.header,
            &self.ends,
            at,
            &self.maskout,
            dparams,
        )
    }
}

impl ChunkPart {
    /// Like [`decompress_each_block`] with the mask that this was read with.
    pub(crate) fn decompress_each_block<E: From<&'static str> + Send>(
        &self,
        sizes: (usize, usize),
        dparams: &DParams,
        use_block: impl Fn(usize, &[u8]) -> Result<(), E> + Sync,
    ) -> Result<bool, E> {
        let maskout = Some(&self.maskout[..]);
        let Some(pool) = pool_for_each_block(&self.bytes, &self.header, sizes, maskout, dparams)
        else {
            return Ok(false);
        };
        decode_each_block(
            &self.bytes,
            &self.header,
            &self.ends,
            Some(&self.starts),
            maskout,
            dparams,
            pool,
            use_block,
        )?;
        Ok(true)
    }
}

fn grown(bytes: &[u8], len: usize) -> Result<Vec<u8>, &'static str> {
    let mut data = Vec::new();
    data.try_reserve_exact(len)
        .map_err(|_| "Failed to allocate chunk")?;
    data.extend_from_slice(&bytes[..bytes.len().min(len)]);
    data.resize(len, 0);
    Ok(data)
}

/// Read the rest of a chunk of which `head` has the first bytes, at least its header.
/// `header` was read from it and fits in the file. `read` fills buffers from positions in the
/// chunk.
///
/// The blocks that `mask_of` sets are left out if that saves something, and if they can be
/// decoded without the others. The table of the blocks is checked then, else the caller has
/// to check the whole chunk.
pub(crate) fn read_chunk<E: From<&'static str>>(
    mut head: Vec<u8>,
    header: &ChunkHeader,
    mask_of: Option<&MaskOf<'_>>,
    mut read: impl FnMut(Vec<(usize, &mut [u8])>) -> Result<(), E>,
) -> Result<StoredChunk<Vec<u8>>, E> {
    let cbytes = header.cbytes as usize;
    if head.len() < cbytes {
        if let Some(maskout) = mask_of.and_then(|mask_of| mask_of(&head)) {
            if let Some(part) = read_part(&mut head, maskout, cbytes, &mut read)? {
                return Ok(StoredChunk::Part(part));
            }
        }
    }
    if head.len() >= cbytes {
        head.truncate(cbytes);
        return Ok(StoredChunk::Whole(head));
    }
    let mut chunk = grown(&head, cbytes)?;
    read(vec![(head.len(), &mut chunk[head.len()..])])?;
    Ok(StoredChunk::Whole(chunk))
}

/// `None` if the whole chunk has to be read. `head` may be longer afterwards.
fn read_part<E: From<&'static str>>(
    head: &mut Vec<u8>,
    maskout: Vec<bool>,
    cbytes: usize,
    read: &mut dyn FnMut(Vec<(usize, &mut [u8])>) -> Result<(), E>,
) -> Result<Option<ChunkPart>, E> {
    let mut header = normalize_header_for_regular_decompression(ChunkHeader::read(head)?);
    if !has_single_blocks(head, &header, &maskout)
        || header.special_type() != BLOSC2_NO_SPECIAL
        || maskout.len() != header.nblocks()
    {
        return Ok(None);
    }
    validate_header(&header, cbytes)?;
    let mut need = |head: &mut Vec<u8>, len: usize| -> Result<bool, E> {
        let had = head.len();
        if len > cbytes {
            return Ok(false);
        }
        if len > had {
            *head = grown(head, len)?;
            read(vec![(had, &mut head[had..])])?;
        }
        Ok(true)
    };
    let nblocks = header.nblocks();
    let nbytes = header.nbytes as usize;
    let blocksize = header.blocksize as usize;
    let mut head_len = header.header_len();
    let (mut starts, mut ends): (Vec<usize>, Vec<usize>);
    if header.memcpyed() {
        starts = (0..nblocks).map(|i| head_len + i * blocksize).collect();
        ends = (0..nblocks)
            .map(|i| head_len + nbytes.min((i + 1) * blocksize))
            .collect();
    } else {
        // What does not fit is found when the whole chunk is checked.
        let table = head_len;
        head_len += nblocks * 4;
        if !need(head, head_len)? {
            return Ok(None);
        }
        if header.use_dict() {
            if !need(head, head_len + 4)? {
                return Ok(None);
            }
            let size = i32::from_le_bytes(head[head_len..head_len + 4].try_into().unwrap());
            let size = usize::try_from(size).unwrap_or(0);
            if size > BLOSC2_MAXDICTSIZE || !need(head, head_len + 4 + size)? {
                return Ok(None);
            }
            head_len += 4 + size;
        }
        ends = validate_block_layout(head, &header)?;
        let start = |entry: usize| head[entry..entry + 4].try_into().unwrap();
        starts = (0..nblocks)
            .map(|idx| i32::from_le_bytes(start(table + idx * 4)) as usize)
            .collect();
    }

    let mut needed: Vec<usize> = (0..nblocks).filter(|&idx| !maskout[idx]).collect();
    if needed.first().is_some_and(|&idx| idx > 0) && header.filters.contains(&BLOSC_DELTA) {
        // The others refer to it.
        needed.insert(0, 0);
    }
    needed.sort_unstable_by_key(|&idx| starts[idx]);
    // Place in the chunk, and in `bytes`.
    let mut ranges: Vec<(std::ops::Range<usize>, usize)> = Vec::new();
    let mut len = head_len;
    for &idx in &needed {
        match ranges.last_mut() {
            Some((last, _)) if starts[idx] - last.end <= GAP => {
                len += ends[idx] - last.end;
                last.end = ends[idx];
            }
            _ => {
                ranges.push((starts[idx]..ends[idx], len));
                len += ends[idx] - starts[idx];
            }
        }
    }
    if len > cbytes / 4 * 3 {
        return Ok(None);
    }
    let mut bytes = grown(&head[..head_len], len)?;
    let mut missing = Vec::new();
    let mut rest = &mut bytes[head_len..];
    for (range, _) in &ranges {
        let dest;
        (dest, rest) = rest.split_at_mut(range.len());
        match head.get(range.clone()) {
            Some(known) => dest.copy_from_slice(known),
            None => missing.push((range.start, dest)),
        }
    }
    read(missing)?;
    let mut ranges = ranges.into_iter().peekable();
    let mut moved = (0, 0);
    for idx in needed {
        if let Some((range, at)) = ranges.next_if(|(range, _)| range.start == starts[idx]) {
            moved = (range.start, at);
        }
        let place = |pos: usize| pos - moved.0 + moved.1;
        (starts[idx], ends[idx]) = (place(starts[idx]), place(ends[idx]));
        if !header.memcpyed() {
            let entry = header.header_len() + 4 * idx;
            bytes[entry..entry + 4].copy_from_slice(&(starts[idx] as i32).to_le_bytes());
        }
    }
    header.cbytes = len as i32;
    Ok(Some(ChunkPart {
        bytes,
        header,
        maskout,
        starts,
        ends,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The part of `chunk` that is needed with `maskout`, and how many bytes were read.
    fn read(chunk: &[u8], maskout: &[bool]) -> Result<(StoredChunk<Vec<u8>>, usize), &'static str> {
        let head = chunk[..chunk.len().min(100)].to_vec();
        let header = ChunkHeader::read(&head)?;
        if header.cbytes < 32 || header.cbytes as usize > chunk.len() {
            return Err("Invalid header");
        }
        let mut count = head.len();
        let mask_of = |_: &[u8]| Some(maskout.to_vec());
        let part = read_chunk::<&str>(head, &header, Some(&mask_of), |pieces| {
            for (at, buf) in pieces {
                count += buf.len();
                buf.copy_from_slice(&chunk[at..at + buf.len()]);
            }
            Ok(())
        })?;
        Ok((part, count))
    }

    /// Half of it is noise.
    fn data(len: usize) -> Vec<u8> {
        let mut state = 1u32;
        let values = (0..len as u32 / 4).flat_map(|i| {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            (i << 16 | state >> 16).to_le_bytes()
        });
        values.collect()
    }

    fn chunks(data: &[u8]) -> Vec<(String, Vec<u8>)> {
        let mut chunks = Vec::new();
        for compcode in [
            BLOSC_BLOSCLZ,
            BLOSC_LZ4,
            BLOSC_LZ4HC,
            BLOSC_ZLIB,
            BLOSC_ZSTD,
        ] {
            for (filter, clevel, use_dict) in [
                (BLOSC_NOFILTER, 5, false),
                (BLOSC_SHUFFLE, 5, false),
                (BLOSC_BITSHUFFLE, 0, false),
                (BLOSC_DELTA, 5, false),
                (BLOSC_SHUFFLE, 5, true),
            ] {
                if use_dict && !matches!(compcode, BLOSC_LZ4 | BLOSC_LZ4HC | BLOSC_ZSTD) {
                    continue;
                }
                for nthreads in [1, 4] {
                    let cparams = CParams {
                        compcode,
                        clevel,
                        typesize: 4,
                        blocksize: 16 << 10,
                        filters: [0, 0, 0, 0, 0, filter],
                        use_dict,
                        nthreads,
                        ..Default::default()
                    };
                    let name = format!("{compcode} {filter} {clevel} {use_dict} {nthreads}");
                    chunks.push((name, compress(data, &cparams).unwrap()));
                }
            }
        }
        chunks
    }

    #[test]
    fn parts_have_the_same_blocks_as_the_chunk() {
        const BLOCK: usize = 16 << 10;
        let data = data(BLOCK * 60 + 1000);
        for (name, chunk) in chunks(&data) {
            for needed in [vec![0], vec![60], vec![7], vec![3, 4, 40], vec![59, 60, 1]] {
                let maskout: Vec<bool> = (0..61).map(|idx| !needed.contains(&idx)).collect();
                let (part, count) = read(&chunk, &maskout).unwrap();
                let StoredChunk::Part(part) = part else {
                    panic!("{name}: the whole chunk was read");
                };
                assert!(count < chunk.len() / 2, "{name}");
                assert_eq!(part.nbytes(), data.len());
                for nthreads in [1, 3] {
                    let dparams = DParams {
                        nthreads,
                        ..Default::default()
                    };
                    let blocks = part.decompress(&dparams).unwrap();
                    assert_eq!(blocks.len(), data.len());
                    for &idx in &needed {
                        let range = idx * BLOCK..data.len().min((idx + 1) * BLOCK);
                        let block = blocks.get(range.clone()).unwrap();
                        assert!(block == &data[range], "{name}: block {idx}");
                    }
                }
            }
            // Nothing to save.
            let (all, _) = read(&chunk, &[false; 61]).unwrap();
            assert!(matches!(all, StoredChunk::Whole(all) if all == chunk));
        }
    }

    #[test]
    fn damaged_chunks_give_errors() {
        let data = data(200_000);
        let maskout: Vec<bool> = (0..13).map(|idx| idx != 2 && idx != 9).collect();
        let mut state = 7u64;
        let mut random = |below: usize| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 33) as usize % below
        };
        let mut nerrors = 0;
        for (_, chunk) in chunks(&data) {
            for _ in 0..150 {
                let mut damaged = chunk.clone();
                for _ in 0..=random(3) {
                    let limit = [90, chunk.len()][random(2)];
                    damaged[random(limit)] = [random(256) as u8, 0, 255][random(3)];
                }
                damaged.truncate(chunk.len() - [0, random(1000)][random(2)]);
                let result = read(&damaged, &maskout).and_then(|(part, _)| match part {
                    StoredChunk::Part(part) => part.decompress(&DParams::default()).map(|_| ()),
                    StoredChunk::Whole(_) => Ok(()),
                });
                nerrors += usize::from(result.is_err());
            }
        }
        assert!(nerrors > 100);
    }
}
