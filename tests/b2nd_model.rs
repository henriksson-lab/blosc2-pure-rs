//! Random b2nd operations compared with the same operations on a dense buffer:
//! up to 8 dimensions, C-style entry points, and arrays kept in memory, in a
//! contiguous file, in a sparse directory or at an offset inside a file.

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{CParams, DParams};
use std::path::Path;

struct Rng(u64);

impl Rng {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % limit
    }
}

fn indexes(shape: &[usize]) -> Vec<Vec<usize>> {
    let mut out = vec![vec![]];
    for &dim in shape {
        out = out
            .iter()
            .flat_map(|head: &Vec<usize>| (0..dim).map(move |i| [&head[..], &[i]].concat()))
            .collect();
    }
    out
}

fn ravel(idx: &[usize], shape: &[usize]) -> usize {
    idx.iter().zip(shape).fold(0, |acc, (i, dim)| acc * dim + i)
}

fn to_i64(values: &[usize]) -> Vec<i64> {
    values.iter().map(|&value| value as i64).collect()
}

fn add(a: &[usize], b: &[usize]) -> Vec<usize> {
    a.iter().zip(b).map(|(a, b)| a + b).collect()
}

/// Dense row-major array.
#[derive(Clone, Debug, PartialEq)]
struct Dense {
    shape: Vec<usize>,
    typesize: usize,
    data: Vec<u8>,
}

impl Dense {
    fn random(shape: Vec<usize>, typesize: usize, rng: &mut Rng) -> Self {
        let len = shape.iter().product::<usize>() * typesize;
        let data = (0..len).map(|_| 1 + rng.below(200) as u8).collect();
        Self {
            shape,
            typesize,
            data,
        }
    }

    fn item(&self, idx: &[usize]) -> std::ops::Range<usize> {
        let start = ravel(idx, &self.shape) * self.typesize;
        start..start + self.typesize
    }

    /// Array of another shape whose items come from `source`, or are zero.
    fn map(&self, shape: Vec<usize>, source: impl Fn(&[usize]) -> Option<Vec<usize>>) -> Self {
        let data = indexes(&shape)
            .iter()
            .flat_map(|idx| match source(idx) {
                Some(from) => self.data[self.item(&from)].to_vec(),
                None => vec![0; self.typesize],
            })
            .collect();
        Self {
            shape,
            typesize: self.typesize,
            data,
        }
    }

    /// Store the leading `extents` items of `source` at the places given by `target`.
    fn store(&mut self, source: &Self, extents: &[usize], target: impl Fn(&[usize]) -> Vec<usize>) {
        for idx in indexes(extents) {
            let to = self.item(&target(&idx));
            self.data[to].copy_from_slice(&source.data[source.item(&idx)]);
        }
    }

    /// Insert `other` along `axis` at `start`.
    fn insert(&self, other: &Self, axis: usize, start: usize) -> Self {
        let len = other.shape[axis];
        let mut shape = self.shape.clone();
        shape[axis] += len;
        let mut out = self.map(shape, |idx| {
            let mut from = idx.to_vec();
            if idx[axis] >= start + len {
                from[axis] -= len;
            } else if idx[axis] >= start {
                return None;
            }
            Some(from)
        });
        out.store(other, &other.shape, |idx| {
            let mut to = idx.to_vec();
            to[axis] += start;
            to
        });
        out
    }

    /// Move the items from `start` on by the change of the shape, like `b2nd_resize`.
    fn resize(&self, shape: Vec<usize>, start: &[usize]) -> Self {
        let (new, old) = (shape.clone(), &self.shape);
        self.map(shape, |idx| {
            let mut from = idx.to_vec();
            for dim in 0..idx.len() {
                if idx[dim] < start[dim] {
                    continue;
                }
                if idx[dim] + old[dim] < start[dim] + new[dim] {
                    return None;
                }
                from[dim] = idx[dim] + old[dim] - new[dim];
            }
            Some(from)
        })
    }

    fn random_slice(&self, rng: &mut Rng) -> (Vec<usize>, Vec<usize>) {
        let start: Vec<usize> = self.shape.iter().map(|&dim| rng.below(dim + 1)).collect();
        let extents = self
            .shape
            .iter()
            .zip(&start)
            .map(|(&dim, &start)| rng.below(dim - start + 1))
            .collect();
        (start, extents)
    }
}

fn random_grid(ndim: usize, max: usize, rng: &mut Rng) -> (Vec<i32>, Vec<i32>) {
    let chunk: Vec<i32> = (0..ndim).map(|_| 1 + rng.below(max) as i32).collect();
    let block = chunk
        .iter()
        .map(|&dim| 1 + rng.below(dim as usize) as i32)
        .collect();
    (chunk, block)
}

fn run_seed(seed: u64, dir: &Path) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let ndim = 1 + rng.below(8);
    let max = [30, 10, 6, 5, 3, 3, 2, 2][ndim - 1];
    let typesize = [1, 3, 4, 8, 300][rng.below(5)];
    let shape = (0..ndim)
        .map(|_| match rng.below(25) {
            0 => 0,
            _ => 1 + rng.below(max),
        })
        .collect();
    let mut model = Dense::random(shape, typesize, &mut rng);
    let (chunk, block) = random_grid(ndim, max, &mut rng);
    let cparams = CParams {
        typesize: typesize as i32,
        clevel: [0, 1, 5][rng.below(3)],
        filters: [0, 0, 0, 0, 0, rng.below(3) as u8],
        ..Default::default()
    };
    let new_meta = |shape: &[usize], chunk: &[i32], block: &[i32]| {
        B2ndMeta::with_default_dtype(to_i64(shape), chunk.to_vec(), block.to_vec(), typesize)
            .unwrap()
    };
    let meta = new_meta(&model.shape, &chunk, &block);

    let path = dir.join(format!("array-{seed}"));
    let mut offset = 0;
    let storage = match seed % 4 {
        1 => B2ndStorage::contiguous_urlpath(&path),
        2 => B2ndStorage::sparse_urlpath(&path),
        kind => B2ndStorage::in_memory(kind == 0),
    };
    let ctx = b2nd_create_ctx_with_storage(
        meta.clone(),
        cparams.clone(),
        DParams::default(),
        vec![("user".to_string(), vec![7; 5])],
        storage,
    )
    .unwrap();
    let (code, array) = b2nd_from_cbuffer_ctx_c(&ctx, &model.data, model.data.len() as i64);
    assert_eq!(code, 0);
    let mut array = array.unwrap();
    let original = model.clone();
    if seed % 4 == 3 {
        // The array sits between other bytes and another frame.
        std::fs::write(&path, b"prefix").unwrap();
        offset = b2nd_save_append(&array, &path);
        assert!(b2nd_save_append(&array, &path) > offset);
        array = b2nd_open_offset(&path, offset).unwrap();
    }
    // Seeds divisible by 4 stay in memory.

    for step in 0..6 {
        let op = rng.below(8);
        let what = format!("seed {seed} step {step} op {op}");
        let axis = rng.below(ndim);
        let chunk_len = chunk[axis] as usize;
        match op {
            // Slices from and to a buffer that is larger than the slice.
            0 | 1 => {
                let (start, extents) = model.random_slice(&mut rng);
                let (from, to) = (to_i64(&start), to_i64(&add(&start, &extents)));
                let padded: Vec<usize> = extents.iter().map(|dim| dim + rng.below(2)).collect();
                let mut buffer = Dense::random(padded, typesize, &mut rng);
                let (shape, len) = (to_i64(&buffer.shape), buffer.data.len() as i64);
                if op == 0 {
                    let code =
                        b2nd_set_slice_cbuffer_c(&buffer.data, len, &shape, &from, &to, &mut array);
                    assert_eq!(code, 0, "{what}");
                    model.store(&buffer, &extents, |idx| add(idx, &start));
                } else {
                    let code =
                        b2nd_get_slice_cbuffer_c(&array, &from, &to, &mut buffer.data, &shape, len);
                    assert_eq!(code, 0, "{what}");
                    let expected = model.map(buffer.shape.clone(), |idx| {
                        let inside = idx.iter().zip(&extents).all(|(i, dim)| i < dim);
                        inside.then(|| add(idx, &start))
                    });
                    assert_eq!(buffer, expected, "{what}");

                    let grid: Vec<usize> = model
                        .shape
                        .iter()
                        .zip(&chunk)
                        .map(|(dim, &chunk)| dim.div_ceil(chunk as usize))
                        .collect();
                    let mut chunks: Vec<i64> = indexes(&extents)
                        .iter()
                        .map(|idx| {
                            let mut at = add(idx, &start);
                            at.iter_mut()
                                .zip(&chunk)
                                .for_each(|(i, &c)| *i /= c as usize);
                            ravel(&at, &grid) as i64
                        })
                        .collect();
                    chunks.sort_unstable();
                    chunks.dedup();
                    if !chunks.is_empty() {
                        assert_eq!(array.get_slice_nchunks(&from, &to).unwrap(), chunks);
                    }
                }
            }
            2 => {
                if model.data.is_empty() {
                    continue;
                }
                let selection: Vec<Vec<i64>> = model
                    .shape
                    .iter()
                    .map(|&dim| {
                        (0..1 + rng.below(3))
                            .map(|_| rng.below(dim) as i64)
                            .collect()
                    })
                    .collect();
                let pick = |idx: &[usize]| -> Vec<usize> {
                    idx.iter()
                        .zip(&selection)
                        .map(|(&i, dim)| dim[i] as usize)
                        .collect()
                };
                let extents: Vec<usize> = selection.iter().map(Vec::len).collect();
                let expected = model.map(extents.clone(), |idx| Some(pick(idx)));
                assert_eq!(
                    array.select_orthogonal(&selection).unwrap(),
                    expected.data,
                    "{what}"
                );
                let buffer = Dense::random(extents.clone(), typesize, &mut rng);
                array
                    .set_orthogonal_selection(&selection, &buffer.data)
                    .unwrap();
                model.store(&buffer, &extents, pick);
            }
            // Grow or shrink every dimension at its end or in the middle.
            3 => {
                let mut shape = model.shape.clone();
                let mut start = shape.clone();
                for dim in 0..ndim {
                    let (len, chunk) = (model.shape[dim], chunk[dim] as usize);
                    let whole = len / chunk;
                    match rng.below(5) {
                        0 => shape[dim] = len + rng.below(4),
                        1 => {
                            shape[dim] = rng.below(len + 1);
                            start[dim] = shape[dim];
                        }
                        2 => {
                            shape[dim] = len + chunk;
                            start[dim] = rng.below(whole + 1) * chunk;
                        }
                        3 if whole > 0 => {
                            let first = rng.below(whole);
                            shape[dim] = len - chunk * (1 + rng.below(whole - first));
                            start[dim] = first * chunk;
                        }
                        _ => {}
                    }
                }
                b2nd_resize(&mut array, to_i64(&shape), Some(&to_i64(&start))).unwrap();
                model = model.resize(shape, &start);
            }
            // Slice into other chunks, then views of it and of its parent's data.
            4 => {
                let (start, extents) = model.random_slice(&mut rng);
                let (from, to) = (to_i64(&start), to_i64(&add(&start, &extents)));
                let (mut chunk, mut block) = random_grid(ndim, max, &mut rng);
                for dim in (0..ndim).filter(|&dim| extents[dim] == 1) {
                    (chunk[dim], block[dim]) = (1, 1);
                }
                let mut expected = model.map(extents.clone(), |idx| Some(add(idx, &start)));
                let slice = array
                    .slice_with_meta(
                        &from,
                        &to,
                        new_meta(&extents, &chunk, &block),
                        cparams.clone(),
                        DParams::default(),
                    )
                    .unwrap();
                let file = dir.join(format!("slice-{seed}-{step}"));
                slice.save(&file).unwrap();
                let slice = B2ndArray::open(&file).unwrap();
                let squeezed = slice.squeeze_view().unwrap();
                let mut axes = vec![false; squeezed.shape().len()];
                axes.insert(rng.below(axes.len() + 1), true);
                let mut view = squeezed.expand_dims_view(&axes).unwrap();
                assert_eq!(view.to_dense_buffer().unwrap(), expected.data, "{what}");
                // What is written through the view must be in the file.
                expected.data.iter_mut().for_each(|byte| *byte ^= 0x55);
                let shape = view.shape().to_vec();
                view.set_slice(&vec![0; shape.len()], &shape, &expected.data)
                    .unwrap();
                let slice = B2ndArray::open(&file).unwrap();
                assert_eq!(slice.shape(), to_i64(&extents), "{what}");
                assert_eq!(slice.to_dense_buffer().unwrap(), expected.data, "{what}");
            }
            5 => {
                let mut shape = model.shape.clone();
                shape[axis] = rng.below(4);
                let other = Dense::random(shape, typesize, &mut rng);
                let (chunk, block) = random_grid(ndim, max, &mut rng);
                let other_array = B2ndArray::from_dense_buffer(
                    new_meta(&other.shape, &chunk, &block),
                    &other.data,
                    cparams.clone(),
                    DParams::default(),
                )
                .unwrap();
                let joined = model.insert(&other, axis, model.shape[axis]);
                let copy = array.concatenate(&other_array, axis).unwrap();
                assert_eq!(copy.to_dense_buffer().unwrap(), joined.data, "{what}");
                array.concatenate_in_place(&other_array, axis).unwrap();
                model = joined;
            }
            6 => {
                let mut shape = model.shape.clone();
                shape[axis] = chunk_len;
                let other = Dense::random(shape, typesize, &mut rng);
                if other.data.is_empty() {
                    continue;
                }
                let start = rng.below(model.shape[axis] / chunk_len + 1) * chunk_len;
                b2nd_insert(&mut array, &other.data, axis, start as i64).unwrap();
                model = model.insert(&other, axis, start);
                if rng.below(2) == 0 {
                    array.delete(axis, start as i64, chunk_len as i64).unwrap();
                    let mut shape = model.shape.clone();
                    let mut from = shape.clone();
                    shape[axis] -= chunk_len;
                    from[axis] = start;
                    model = model.resize(shape, &from);
                }
            }
            _ => {
                array = if seed % 4 != 0 {
                    b2nd_open_offset(&path, offset).unwrap()
                } else {
                    B2ndArray::from_contiguous_frame(&array.to_contiguous_frame().unwrap()).unwrap()
                };
                assert_eq!(array.schunk.metalayer("user"), Some(&[7u8; 5][..]));
            }
        }
        assert_eq!(array.shape(), to_i64(&model.shape), "{what}");
        assert_eq!(array.to_dense_buffer().unwrap(), model.data, "{what}");
    }

    if seed % 4 == 3 {
        assert!(std::fs::read(&path).unwrap().starts_with(b"prefix"));
        let array = b2nd_open_offset(&path, offset).unwrap();
        assert_eq!(array.to_dense_buffer().unwrap(), model.data, "seed {seed}");
        let next = offset + array.schunk.frame_len().unwrap();
        let next = b2nd_open_offset(&path, next).unwrap();
        assert_eq!(
            next.to_dense_buffer().unwrap(),
            original.data,
            "seed {seed}"
        );
    }
}

#[test]
fn random_b2nd_operations_match_dense_model() {
    let dir = tempfile::tempdir().unwrap();
    for seed in 1..=120 {
        run_seed(seed, dir.path());
    }
}
