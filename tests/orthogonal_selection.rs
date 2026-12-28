//! Reading and writing the items at all combinations of index lists, after
//! `test_b2nd_orthogonal_selection.c` and `test_b2nd_orthogonal_selection_random.c`.
#[cfg(feature = "_ffi")]
mod common;

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::constants::*;

struct Rng(u64);

impl Rng {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % limit
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.below(256) as u8).collect()
    }
}

fn array_of(shape: &[usize], chunks: &[usize], blocks: &[usize], data: &[u8]) -> B2ndArray {
    let typesize = data.len() / shape.iter().product::<usize>();
    let to_i32 = |sizes: &[usize]| sizes.iter().map(|&size| size as i32).collect();
    let shape = shape.iter().map(|&size| size as i64).collect();
    let meta =
        B2ndMeta::with_default_dtype(shape, to_i32(chunks), to_i32(blocks), typesize).unwrap();
    let cparams = CParams {
        typesize: typesize as i32,
        ..Default::default()
    };
    B2ndArray::from_dense_buffer(meta, data, cparams, DParams::default()).unwrap()
}

/// Positions in the array of the selected items, in row-major order.
fn positions(shape: &[usize], selection: &[Vec<i64>]) -> Vec<usize> {
    let mut out = vec![0];
    for (&dim, axis) in shape.iter().zip(selection) {
        out = out
            .iter()
            .flat_map(|&outer| axis.iter().map(move |&idx| outer * dim + idx as usize))
            .collect();
    }
    out
}

fn check(
    shape: &[usize],
    chunks: &[usize],
    blocks: &[usize],
    selection: &[Vec<i64>],
    rng: &mut Rng,
) {
    let context = format!("{shape:?} {chunks:?} {blocks:?} {selection:?}");
    let typesize = [1, 2, 3, 4, 8, 16][rng.below(6)];
    let data = rng.bytes(shape.iter().product::<usize>() * typesize);
    let mut array = array_of(shape, chunks, blocks, &data);
    let positions = positions(shape, selection);
    let read = array.select_orthogonal(selection).unwrap();
    let new = rng.bytes(read.len());
    let mut expected_array = data.clone();
    let mut expected_read = Vec::new();
    for (&pos, new) in positions.iter().zip(new.chunks(typesize)) {
        let item = pos * typesize..(pos + 1) * typesize;
        expected_read.extend_from_slice(&data[item.clone()]);
        // Of an item that is selected more than once, the last value stays.
        expected_array[item].copy_from_slice(new);
    }
    assert!(read == expected_read, "read {context}");

    // Also with some room behind the items of each axis.
    let mut buffershape: Vec<i64> = selection.iter().map(|axis| axis.len() as i64).collect();
    let sizes: Vec<usize> = buffershape
        .iter()
        .map(|&len| len as usize + rng.below(2))
        .collect();
    let places: Vec<Vec<i64>> = buffershape.iter().map(|&len| (0..len).collect()).collect();
    let places = self::positions(&sizes, &places);
    buffershape = sizes.iter().map(|&len| len as i64).collect();
    let len = places.last().map_or(0, |&last| (last + 1) * typesize);
    let mut padded = vec![0xa5; len];
    let mut padded_new = vec![0xa5; len];
    for (idx, &place) in places.iter().enumerate() {
        let (from, to) = (idx * typesize, place * typesize);
        padded[to..][..typesize].copy_from_slice(&read[from..][..typesize]);
        padded_new[to..][..typesize].copy_from_slice(&new[from..][..typesize]);
    }
    let mut dest = vec![0xa5; len];
    let rc = b2nd_get_orthogonal_selection_cbuffer_c(
        &array,
        selection,
        &mut dest,
        &buffershape,
        len as i64,
    );
    assert_eq!(rc, 0);
    assert!(dest == padded, "padded read {context}");
    if rng.below(2) == 0 {
        array.set_orthogonal_selection(selection, &new).unwrap();
    } else {
        let rc = b2nd_set_orthogonal_selection_cbuffer_c(
            &mut array,
            selection,
            &buffershape,
            &padded_new,
            len as i64,
        );
        assert_eq!(rc, 0);
    }
    assert!(
        array.to_dense_buffer().unwrap() == expected_array,
        "write {context}"
    );

    #[cfg(feature = "_ffi")]
    if !read.is_empty() {
        let mut lists = selection.to_vec();
        let mut lists: Vec<_> = lists.iter_mut().map(|axis| axis.as_mut_ptr()).collect();
        let mut sizes: Vec<i64> = selection.iter().map(|axis| axis.len() as i64).collect();
        let mut shape = sizes.clone();
        let mut frame = array.to_contiguous_frame().unwrap();
        let mut dest = vec![0u8; read.len()];
        unsafe {
            use common::ffi;
            let mut c_array = std::ptr::null_mut();
            let len = frame.len() as i64;
            assert_eq!(
                ffi::b2nd_from_cframe(frame.as_mut_ptr(), len, true, &mut c_array),
                0
            );
            let rc = ffi::b2nd_get_orthogonal_selection(
                c_array,
                lists.as_mut_ptr(),
                sizes.as_mut_ptr(),
                dest.as_mut_ptr().cast(),
                shape.as_mut_ptr(),
                dest.len() as i64,
            );
            assert_eq!(rc, 0);
            ffi::b2nd_free(c_array);
        }
        assert!(
            dest == array.select_orthogonal(selection).unwrap(),
            "C {context}"
        );
    }
}

fn random_axis(extent: usize, chunk: usize, block: usize, rng: &mut Rng) -> Vec<i64> {
    let all = (0..extent as i64).collect::<Vec<_>>();
    match rng.below(10) {
        0..=2 => all,
        3..=4 => {
            // One block, sometimes with a change that forbids one copy of it.
            let start =
                rng.below(extent.div_ceil(chunk)) * chunk + rng.below(chunk / block) * block;
            let Some(block) = all.get(start..start + block) else {
                return all;
            };
            let mut axis = block.to_vec();
            let pos = rng.below(axis.len());
            match rng.below(8) {
                0 => axis.reverse(),
                1 => axis.rotate_left(pos),
                2 => axis.push(axis[pos]),
                3 if axis.len() > 1 => drop(axis.remove(pos)),
                _ => {}
            }
            axis
        }
        5 => all.into_iter().rev().collect(),
        6 => all.into_iter().filter(|_| rng.below(2) == 0).collect(),
        7 => {
            let mut axis = all;
            let pos = rng.below(axis.len());
            axis.insert(pos, axis[pos]);
            axis
        }
        8 => {
            let len = 1 + rng.below(2 * extent);
            (0..len).map(|_| rng.below(extent) as i64).collect()
        }
        _ if rng.below(5) == 0 => vec![],
        _ => vec![rng.below(extent) as i64],
    }
}

#[test]
fn random_selections_match_a_dense_model() {
    #[cfg(feature = "_ffi")]
    let _blosc = common::Blosc2::new();
    let mut rng = Rng(0x9e3779b97f4a7c15);
    for round in 0..1200 {
        let ndim = 1 + round % 4;
        let mut sizes = [vec![], vec![], vec![]];
        let mut selection = Vec::new();
        for _ in 0..ndim {
            let mut size = 1 + rng.below([40, 24, 12, 7][ndim - 1]);
            let extent = size;
            for (level, sizes) in sizes.iter_mut().enumerate() {
                // Often as large as possible, so that axes can be merged.
                if level > 0 && rng.below(2) == 0 {
                    size = 1 + rng.below(size);
                }
                sizes.push(size);
            }
            let (chunk, block) = (*sizes[1].last().unwrap(), size);
            selection.push(random_axis(extent, chunk, block, &mut rng));
        }
        let [shape, chunks, blocks] = &sizes;
        check(shape, chunks, blocks, &selection, &mut rng);
    }
}

#[test]
fn images_with_the_channels_last() {
    #[cfg(feature = "_ffi")]
    let _blosc = common::Blosc2::new();
    let mut rng = Rng(77);
    let all = |len: i64| (0..len).collect::<Vec<_>>();
    for (channels, rows, columns, selected) in [
        (3, 8, 8, 3),
        (3, 16, 24, 3),
        (4, 16, 24, 3),
        (4, 8, 24, 4),
        (1, 8, 8, 1),
    ] {
        check(
            &[3, 16, 24, channels],
            &[1, 16, 24, channels],
            &[1, rows, columns, channels],
            &[vec![2], all(16), all(24), all(selected)],
            &mut rng,
        );
    }
}

fn small_array() -> (B2ndArray, Vec<u8>) {
    let data: Vec<u8> = (0..100i32).flat_map(i32::to_le_bytes).collect();
    (array_of(&[10, 10], &[4, 4], &[2, 2], &data), data)
}

#[test]
fn indexes_out_of_bounds_are_refused() {
    let (mut array, data) = small_array();
    // The array ends within its last chunk, so 10 is an item that is stored.
    for wrong in [-1, -3, 10, 12, i64::MIN, i64::MAX] {
        for axis in 0..2 {
            let mut selection = vec![vec![0, 9]; 2];
            selection[axis][1] = wrong;
            assert!(array.select_orthogonal(&selection).is_err());
            let mut buffer = [7; 16];
            assert_eq!(
                b2nd_get_orthogonal_selection_cbuffer_c(
                    &array,
                    &selection,
                    &mut buffer,
                    &[2, 2],
                    16
                ),
                BLOSC2_ERROR_INVALID_INDEX
            );
            assert_eq!(buffer, [7; 16]);
            assert_eq!(
                b2nd_set_orthogonal_selection_cbuffer_c(
                    &mut array,
                    &selection,
                    &[2, 2],
                    &buffer,
                    16
                ),
                BLOSC2_ERROR_INVALID_INDEX
            );
        }
    }
    let one: &[i64] = &[0];
    for sizes in [[-1, -1], [1, i64::MAX / 16]] {
        let rc =
            b2nd_get_orthogonal_selection_c(&array, &[one; 2], &sizes, &mut [0; 4], &[1, 1], 4);
        assert_eq!(rc, BLOSC2_ERROR_INVALID_PARAM);
    }
    assert_eq!(array.to_dense_buffer().unwrap(), data);
}

#[test]
fn buffers_must_reach_to_the_last_item() {
    let (mut array, data) = small_array();
    let selection = [vec![1, 8], vec![2, 7]];
    let values = [12, 17, 82, 87];
    let bytes = |items: &[i32]| -> Vec<u8> { items.iter().flat_map(|i| i.to_le_bytes()).collect() };
    for (shape, nbytes) in [
        ([2, 2], 4),
        ([2, 2], 12),
        ([2, 2], 15),
        ([2, 1], 16),
        ([3, 5], 24),
        ([2, 2], -1),
    ] {
        let mut buffer = vec![7; 60];
        assert_eq!(
            b2nd_get_orthogonal_selection_cbuffer_c(
                &array,
                &selection,
                &mut buffer,
                &shape,
                nbytes
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(buffer, [7; 60]);
        assert_eq!(
            b2nd_set_orthogonal_selection_cbuffer_c(
                &mut array, &selection, &shape, &buffer, nbytes
            ),
            BLOSC2_ERROR_INVALID_PARAM
        );
    }
    // A slice that is shorter than the size given for it.
    assert_eq!(
        b2nd_get_orthogonal_selection_cbuffer_c(&array, &selection, &mut [0; 16], &[2, 2], 20),
        BLOSC2_ERROR_INVALID_PARAM
    );
    assert_eq!(
        b2nd_set_orthogonal_selection_cbuffer_c(&mut array, &selection, &[2, 2], &[0; 16], 20),
        BLOSC2_ERROR_INVALID_PARAM
    );
    assert_eq!(array.to_dense_buffer().unwrap(), data);

    for (shape, nbytes, places) in [([2, 2], 60, [0, 1, 2, 3]), ([3, 5], 28, [0, 1, 5, 6])] {
        let mut expected = [-7; 15];
        for (place, value) in places.into_iter().zip(values) {
            expected[place] = value;
        }
        let mut buffer = bytes(&[-7; 15]);
        assert_eq!(
            b2nd_get_orthogonal_selection_cbuffer_c(
                &array,
                &selection,
                &mut buffer,
                &shape,
                nbytes
            ),
            0
        );
        assert_eq!(buffer, bytes(&expected));
        let mut expected_array: Vec<i32> = (0..100).collect();
        for (place, value) in places.into_iter().zip(values) {
            expected[place] = -value;
            expected_array[value as usize] = -value;
        }
        let new = bytes(&expected);
        assert_eq!(
            b2nd_set_orthogonal_selection_cbuffer_c(&mut array, &selection, &shape, &new, nbytes),
            0
        );
        assert_eq!(array.to_dense_buffer().unwrap(), bytes(&expected_array));
        array
            .set_orthogonal_selection(&selection, &bytes(&values))
            .unwrap();
    }
    // Nothing selected needs no buffer.
    let empty = [vec![], vec![2, 7]];
    let rc = b2nd_get_orthogonal_selection_cbuffer_c(&array, &empty, &mut [], &[0, 2], 0);
    assert_eq!(rc, 0);
    let rc = b2nd_set_orthogonal_selection_cbuffer_c(&mut array, &empty, &[0, 2], &[], 0);
    assert_eq!(rc, 0);
}
