//! Changing contiguous frames in place, with the readers of this crate. The same with C is
//! in `frame_file_c.rs`.

mod frame_file_util;

use blosc2_pure_rs::schunk::frame_file::{
    trailer_with, DiskFile, Edit, FrameError, FrameFile, MetadataEdit, Snapshot, Storage,
};
use blosc2_pure_rs::schunk::Metalayer;
use frame_file_util::*;
use std::borrow::Cow;

const KINDS: [Kind; 3] = [Kind::Regular, Kind::Variable, Kind::VlBlocks];

fn update(idx: usize, item: Item) -> Edit<'static> {
    Edit {
        replaced: vec![(idx, Cow::Owned(item.chunk()))],
        ..Edit::default()
    }
}

/// Random edits, some of them opened again in between. Each file is read completely, and
/// for some edits every state that a kill can leave.
fn edit_at_random(kind: Kind, seed: u64, rounds: usize, prefix: usize, no_cutting: bool) {
    let mut random = Random(seed);
    let count = [0, 1, 4, 40][seed as usize % 4];
    let mut model = Model::new(kind, 4096, count, seed);
    let mut content = vec![b'J'; prefix];
    content.extend(model.frame());
    let store = Memory::new(content);
    store.faults.lock().unwrap().no_cutting = no_cutting;
    let mut frame = FrameFile::with_storage(store.clone(), prefix as u64).unwrap();
    for round in 0..rounds {
        if random.chance(20) {
            frame = FrameFile::with_storage(store.reopen().unwrap(), prefix as u64).unwrap();
        }
        frame.options.sync = random.chance(10);
        let before = model.clone();
        let old = store.content();
        let with_cuts = random.chance(20);
        store.faults.lock().unwrap().log = with_cuts.then(Vec::new);
        let edit = model.edit(&mut random, 1 + round % 5);
        frame
            .commit(&edit)
            .unwrap_or_else(|err| panic!("{err:?} in round {round}"));
        model.check_frame(&frame);
        let now = store.content();
        assert!(now[..prefix].iter().all(|&byte| byte == b'J'));
        model.check(&now, prefix);
        Model::live_bytes(&frame);
        if !no_cutting && !before.items.is_empty() {
            // Without chunks, the stamp of the version is behind the frame.
            let extra = if model.items.is_empty() { 56 } else { 0 };
            assert_eq!(now.len() as u64, prefix as u64 + frame.frame_len() + extra);
        }
        let log = store.faults.lock().unwrap().log.take();
        for (state, switches) in log.map_or(vec![], |log| {
            cuts(&old, &log, prefix, frame.header().len(), &mut random)
        }) {
            // Taking the last chunk out can need two switches, the first without a change.
            let is_new = match model.items.is_empty() {
                true => {
                    before.items.is_empty() && switches > 0
                        || FrameFile::with_storage(Memory::new(state.clone()), prefix as u64)
                            .unwrap()
                            .nchunks()
                            == 0
                }
                false => switches > 0,
            };
            let expected = if is_new { &model } else { &before };
            let mut frame = expected.check(&state, prefix);
            // Go on from there.
            let mut model = expected.clone();
            let edit = model.edit(&mut random, 3);
            frame.commit(&edit).unwrap();
            model.check_frame(&frame);
        }
    }
}

#[test]
fn random_edits_and_kills() {
    std::thread::scope(|scope| {
        for (nr, kind) in KINDS.into_iter().enumerate() {
            for seed in 0..4 {
                scope.spawn(move || {
                    let seed = nr as u64 * 4 + seed;
                    edit_at_random(kind, seed, 80, 0, false);
                    edit_at_random(kind, seed + 100, 40, 5000, false);
                    edit_at_random(kind, seed + 200, 40, 0, true);
                });
            }
        }
    });
}

/// The space stays small, also with a new handle for each edit.
#[test]
fn freed_space_is_used_again() {
    let mut random = Random(1);
    let mut model = Model::new(Kind::Regular, 4096, 300, 1);
    let store = Memory::new(model.frame());
    let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
    for round in 0..4000 {
        if round % 2 == 0 {
            frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        }
        let idx = random.below(300);
        let item = model.new_item(&mut random);
        model.items[idx] = item;
        frame.commit(&update(idx, item)).unwrap();
        if round % 500 == 499 {
            let live = Model::live_bytes(&frame);
            let unused = (frame.frame_len() - live) as f64 / live as f64;
            println!("{round}: live {live}, unused {:.1}%", 100.0 * unused);
            assert!(unused < 0.33);
        }
    }
    model.check(&store.content(), 0);

    // Appending.
    let mut model = Model::new(Kind::Regular, 4096, 1, 2);
    let store = Memory::new(model.frame());
    let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
    for idx in 1..2000 {
        let item = model.new_item(&mut random);
        model.items.push(item);
        let chunk = Cow::Owned(item.chunk());
        let edit = Edit {
            inserted: vec![(idx, chunk)],
            ..Edit::default()
        };
        frame.commit(&edit).unwrap();
    }
    model.check(&store.content(), 0);
    let live = Model::live_bytes(&frame);
    let unused = (frame.frame_len() - live) as f64 / live as f64;
    println!("appended: unused {:.2}%", 100.0 * unused);
    assert!(unused < 0.01);
}

/// Every single write or cut fails once, or all of them from there on.
#[test]
fn failed_writes_keep_the_old_version() {
    let mut random = Random(5);
    let (mut failed, mut done, mut unknown) = (0, 0, 0);
    for round in 0..60 {
        let kind = KINDS[round % 3];
        let mut model = Model::new(kind, 2048, 1 + random.below(12), round as u64);
        let store = Memory::new(model.frame());
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        for _ in 0..3 {
            frame.commit(&model.edit(&mut random, 3)).unwrap();
        }
        let content = store.content();
        for fail_in in 0..8 {
            for (count, short) in [(1, 0), (1, 7), (2, 7), (100, 0), (100, 7)] {
                let store = Memory::new(content.clone());
                let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
                frame.options.sync = random.chance(30);
                let mut after = model.clone();
                let edit = after.edit(&mut random, 3);
                {
                    let mut faults = store.faults.lock().unwrap();
                    faults.fail_in = Some(fail_in);
                    faults.fail_count = count;
                    faults.short = short;
                }
                let result = frame.commit(&edit);
                store.faults.lock().unwrap().fail_in = None;
                // Not after an error of that, see `a_failed_sync_is_not_forgotten`.
                frame.options.sync = false;
                let mut expected = match &result {
                    Ok(()) => after,
                    Err(FrameError::Io(_)) => model.clone(),
                    Err(FrameError::NotSynced(_)) => after,
                    Err(FrameError::Unknown(_)) => {
                        // The header is half written and cannot be written again.
                        assert!(count > 1 && short > 0);
                        unknown += 1;
                        continue;
                    }
                    Err(err) => panic!("{err:?}"),
                };
                match result.is_ok() {
                    true => done += 1,
                    false => failed += 1,
                }
                expected.check_frame(&frame);
                expected.check(&store.content(), 0);
                // The same handle goes on.
                for _ in 0..3 {
                    frame.commit(&expected.edit(&mut random, 3)).unwrap();
                    expected.check(&store.content(), 0);
                }
            }
        }
    }
    println!("{failed} failed, {done} done, {unknown} unknown");
    assert!(failed > 300 && done > 300 && unknown < 300);
}

#[test]
fn data_around_the_frame_stay() {
    let mut random = Random(9);
    for (kind, limit) in KINDS
        .into_iter()
        .flat_map(|kind| [(kind, 0), (kind, 1 << 20)])
    {
        let mut model = Model::new(kind, 4096, 40, 3);
        let prefix = vec![b'J'; 5000];
        let suffix = b"FOREIGN!".repeat(999);
        // Make some free space first.
        let mut frame = FrameFile::with_storage(Memory::new(model.frame()), 0).unwrap();
        for _ in 0..20 {
            frame.commit(&model.edit(&mut random, 2)).unwrap();
        }
        let mut frame = Vec::new();
        frame.extend(&prefix);
        let file = {
            let store = Memory::new(model.frame());
            let mut inner = FrameFile::with_storage(store.clone(), 0).unwrap();
            for _ in 0..30 {
                inner.commit(&model.edit(&mut random, 2)).unwrap();
            }
            store.content()
        };
        frame.extend(&file);
        frame.extend(&suffix);
        let store = Memory::new(frame);
        let mut frame = FrameFile::with_storage(store.clone(), 5000).unwrap();
        frame.options.rewrite_limit = limit;
        let (mut done, mut refused) = (0, 0);
        for round in 0..300 {
            if round % 20 == 0 {
                frame = FrameFile::with_storage(store.reopen().unwrap(), 5000).unwrap();
                frame.options.rewrite_limit = limit;
            }
            let mut after = model.clone();
            let old = store.content();
            store.faults.lock().unwrap().log = Some(vec![]);
            let result = frame.commit(&after.edit(&mut random, 1));
            let log = store.faults.lock().unwrap().log.take().unwrap();
            if is_no_room(&result) {
                assert_eq!(limit, 0);
                assert_eq!(store.content(), old);
                refused += 1;
                continue;
            }
            result.unwrap();
            done += 1;
            if round % 10 == 0 && !after.items.is_empty() {
                for (state, switches) in cuts(&old, &log, 5000, frame.header().len(), &mut random) {
                    assert!(state.starts_with(&prefix) && state.ends_with(&suffix));
                    let expected = if switches > 0 { &after } else { &model };
                    expected.check(&state, 5000);
                }
            }
            model = after;
            let now = store.content();
            assert!(now.starts_with(&prefix) && now.ends_with(&suffix));
            assert!(limit > 0 || now.len() == old.len());
            model.check(&now, 5000);
        }
        println!("{kind:?}, up to {limit} written again: {done} edits, {refused} refused");
        assert!(done > 30 && (refused == 0 || limit == 0));
    }
}

/// A frame that somebody wrote right behind what a killed process left.
#[test]
fn left_overs_are_told_from_other_data() {
    let mut random = Random(11);
    let mut model = Model::new(Kind::Regular, 4096, 10, 1);
    let store = Memory::new(model.frame());
    let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
    let before = model.clone();
    let old = store.content();
    store.faults.lock().unwrap().log = Some(vec![]);
    let item = Item {
        id: 1,
        ..model.new_item(&mut random)
    };
    model.items.push(item);
    let edit = Edit {
        inserted: vec![(10, Cow::Owned(item.chunk()))],
        ..Edit::default()
    };
    frame.commit(&edit).unwrap();
    let log = store.faults.lock().unwrap().log.take().unwrap();
    for (mut state, switches) in cuts(&old, &log, 0, frame.header().len(), &mut random) {
        let mut model = if switches > 0 {
            model.clone()
        } else {
            before.clone()
        };
        let start = state.len();
        state.extend(b"FOREIGN!".repeat(3000));
        let store = Memory::new(state);
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        for _ in 0..20 {
            let _ = frame.refresh().unwrap();
            let mut after = model.clone();
            frame.options.rewrite_limit = 0;
            let result = frame.commit(&after.edit(&mut random, 1));
            if result.is_ok() {
                model = after;
            } else {
                assert!(is_no_room(&result), "{result:?}");
            }
            assert_eq!(store.content()[start..], b"FOREIGN!".repeat(3000));
        }
        model.check(&store.content(), 0);
    }
}

#[test]
fn snapshots_keep_their_chunks() {
    let mut random = Random(13);
    for kind in KINDS {
        let mut model = Model::new(kind, 4096, 30, 4);
        let store = Memory::new(model.frame());
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        let mut held: Vec<(Snapshot<Memory>, Model)> = Vec::new();
        let mut largest = 0;
        for round in 0..400 {
            if random.chance(20) && round < 300 {
                held.push((frame.snapshot(), model.clone()));
            }
            if held.len() > 5 || round >= 300 {
                let gone = random.below(held.len());
                if gone < held.len() {
                    held.swap_remove(gone);
                }
            }
            frame.commit(&model.edit(&mut random, 3)).unwrap();
            for (snapshot, model) in &held {
                model.check_frame(snapshot);
            }
            model.check(&store.content(), 0);
            largest = largest.max(store.content().len());
        }
        assert!(held.is_empty());
        println!(
            "{kind:?}: {largest} bytes at most, {} in the end",
            store.content().len()
        );
    }
}

/// Handles on disk of the same file know about each other, also by other names.
#[test]
fn handles_on_disk_share_what_they_know() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let mut random = Random(17);
    let mut model = Model::new(Kind::Regular, 4096, 30, 5);
    std::fs::write(&path, model.frame()).unwrap();
    let mut writer = FrameFile::open(&path, 0, true).unwrap();
    let mut other = FrameFile::open(&path, 0, true).unwrap();
    let reader = FrameFile::open(&path, 0, false).unwrap();
    let old = model.clone();
    for _ in 0..200 {
        writer.commit(&model.edit(&mut random, 2)).unwrap();
        old.check_frame(&reader);
        old.check_frame(&other);
    }
    // The other one has to look first.
    let edit = model.clone().edit(&mut random, 1);
    assert!(matches!(other.commit(&edit), Err(FrameError::Changed)));
    assert!(other.refresh().unwrap() && !other.refresh().unwrap());
    other.commit(&model.edit(&mut random, 1)).unwrap();
    model.check_frame(&other);
    assert!(writer.refresh().unwrap());
    model.check_frame(&writer);

    // Another file with the same name.
    let model = Model::new(Kind::Variable, 1000, 7, 6);
    let new = dir.path().join("new");
    std::fs::write(&new, model.frame()).unwrap();
    std::fs::rename(&new, &path).unwrap();
    assert!(matches!(writer.commit(&edit), Err(FrameError::Changed)));
    assert!(writer.refresh().unwrap());
    model.check_frame(&writer);
    old.check_frame(&reader);
}

/// Threads that read while another one writes.
#[test]
fn reading_goes_on_while_writing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let mut model = Model::new(Kind::Regular, 4096, 30, 5);
    std::fs::write(&path, model.frame()).unwrap();
    let mut frame = FrameFile::open(&path, 0, true).unwrap();
    let latest = std::sync::Mutex::new((frame.snapshot(), model.clone()));
    let is_done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                while !is_done.load(std::sync::atomic::Ordering::SeqCst) {
                    let (snapshot, model) = latest.lock().unwrap().clone();
                    model.check_frame(&snapshot);
                    // A new handle finds some version.
                    FrameFile::open(&path, 0, false).unwrap();
                }
            });
        }
        let mut random = Random(19);
        for _ in 0..500 {
            frame.commit(&model.edit(&mut random, 2)).unwrap();
            *latest.lock().unwrap() = (frame.snapshot(), model.clone());
        }
        is_done.store(true, std::sync::atomic::Ordering::SeqCst);
    });
}

#[test]
fn compacting_moves_chunks_down() {
    let mut random = Random(21);
    for kind in KINDS {
        let mut model = Model::new(kind, 4096, 400, 7);
        let store = Memory::new(model.frame());
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        let mut deleted: Vec<usize> = (0..400).filter(|_| random.chance(60)).collect();
        deleted.reverse();
        for &idx in &deleted {
            model.items.remove(idx);
        }
        let edit = Edit {
            deleted,
            ..Edit::default()
        };
        frame.commit(&edit).unwrap();
        let before = store.content().len();
        let held = frame.snapshot();
        let old = model.clone();
        for _ in 0..3 {
            let content = store.content();
            store.faults.lock().unwrap().log = Some(vec![]);
            assert!(!frame.compact(10_000).unwrap().done);
            let log = store.faults.lock().unwrap().log.take().unwrap();
            for (state, _) in cuts(&content, &log, 0, frame.header().len(), &mut random) {
                model.check(&state, 0);
            }
            old.check_frame(&held);
        }
        drop(held);
        while !frame.compact(50_000).unwrap().done {
            model.check(&store.content(), 0);
        }
        model.check(&store.content(), 0);
        let live = Model::live_bytes(&frame);
        println!(
            "{kind:?}: {before} -> {}, live {live}",
            store.content().len()
        );
        assert!((store.content().len() as f64) < live as f64 * 1.1 + 5000.0);
    }
}

#[test]
fn emptying_and_filling() {
    let mut random = Random(23);
    for kind in KINDS {
        let mut model = Model::new(kind, 4096, 20, 8);
        model.vlmeta = "x".repeat(10);
        let store = Memory::new(model.frame());
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        for _ in 0..3 {
            while !model.items.is_empty() {
                let idx = random.below(model.items.len());
                model.items.remove(idx);
                let edit = Edit {
                    deleted: vec![idx],
                    ..Edit::default()
                };
                frame.commit(&edit).unwrap();
                model.check(&store.content(), 0);
            }
            for idx in 0..10 {
                let item = model.new_item(&mut random);
                model.items.push(item);
                let edit = Edit {
                    inserted: vec![(idx, Cow::Owned(item.chunk()))],
                    ..Edit::default()
                };
                frame.commit(&edit).unwrap();
                model.check(&store.content(), 0);
            }
        }
        // Only a new file can do this without chunks.
        let edit = Edit {
            deleted: (0..10).collect(),
            ..Edit::default()
        };
        frame.commit(&edit).unwrap();
        model.items.clear();
        model.vlmeta = "other".into();
        let edit = Edit {
            metadata: MetadataEdit {
                trailer: Some(trailer_with(&model.vlmetalayers()).unwrap()),
                ..Default::default()
            },
            ..Edit::default()
        };
        frame.commit(&edit).unwrap();
        model.check_frame(&frame);
        model.check(&store.content(), 0);
    }
}

/// A smaller chunk at the end, others behind it, and special chunks that need data then.
#[test]
fn chunk_sizes_can_become_different() {
    for special in [false, true] {
        let mut model = Model::new(Kind::Regular, 4096, 0, 1);
        // Zeros if the rest is 5.
        let ids = if special { [5, 22, 7] } else { [1, 2, 3] };
        let item = |id, size| Item {
            id,
            size,
            kind: Kind::Regular,
        };
        model.items = ids.map(|id| item(id, 4096)).to_vec();
        let store = Memory::new(model.frame());
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        for (idx, size) in [(3, 100), (4, 4096), (2, 8), (0, 5000)] {
            let new = item(5 + 17 * idx as u64, size);
            model.items.insert(idx, new);
            let edit = Edit {
                inserted: vec![(idx, Cow::Owned(new.chunk()))],
                ..Edit::default()
            };
            frame.commit(&edit).unwrap();
            assert_eq!(frame.chunksize(), if idx == 3 { 4096 } else { 0 });
            model.check(&store.content(), 0);
        }
    }
}

#[test]
fn wrong_edits_change_nothing() {
    let model = Model::new(Kind::Regular, 4096, 5, 1);
    let store = Memory::new(model.frame());
    let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
    let chunk = || Cow::Owned(model.items[0].chunk());
    let vlblocks = Model::new(Kind::VlBlocks, 4096, 1, 1).items[0].chunk();
    let layer = |name: &str, len| Metalayer {
        name: name.into(),
        content: vec![0; len],
    };
    let metadata = |layer| Edit {
        metadata: MetadataEdit {
            metalayers: vec![layer],
            trailer: None,
        },
        ..Edit::default()
    };
    let edits = [
        Edit {
            deleted: vec![5],
            ..Edit::default()
        },
        Edit {
            deleted: vec![1, 1],
            ..Edit::default()
        },
        Edit {
            deleted: vec![1],
            replaced: vec![(1, chunk())],
            ..Edit::default()
        },
        Edit {
            replaced: vec![(5, chunk())],
            ..Edit::default()
        },
        Edit {
            inserted: vec![(6, chunk())],
            ..Edit::default()
        },
        Edit {
            order: Some(vec![0, 1, 2, 3]),
            ..Edit::default()
        },
        Edit {
            order: Some(vec![0, 1, 2, 3, 3]),
            ..Edit::default()
        },
        Edit {
            replaced: vec![(0, Cow::Owned(vec![1; 50]))],
            ..Edit::default()
        },
        Edit {
            replaced: vec![(0, Cow::Owned(chunk()[..40].to_vec()))],
            ..Edit::default()
        },
        Edit {
            replaced: vec![(0, Cow::Owned(vlblocks))],
            ..Edit::default()
        },
        metadata(layer("nothing", 10)),
        metadata(layer("mymeta", 11)),
        Edit {
            metadata: MetadataEdit {
                trailer: Some(vec![0x94; 50]),
                ..Default::default()
            },
            ..Edit::default()
        },
    ];
    for edit in edits {
        let result = frame.commit(&edit);
        let is_refused = matches!(
            result,
            Err(FrameError::Invalid(_) | FrameError::NotInPlace(_))
        );
        assert!(is_refused, "{edit:?}: {result:?}");
        assert_eq!(store.content(), model.frame());
    }
    frame.commit(&Edit::default()).unwrap();
    assert_eq!(store.content(), model.frame());
}

/// Damaged files give errors, and edits never touch anything but free space.
#[test]
fn damaged_files() {
    let mut random = Random(25);
    let (mut opened, mut edited, mut refused) = (0, 0, 0);
    for round in 0..2500 {
        let kind = KINDS[round % 3];
        let mut model = Model::new(kind, 512, 1 + random.below(20), round as u64);
        let store = Memory::new(model.frame());
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        for _ in 0..4 {
            frame.commit(&model.edit(&mut random, 3)).unwrap();
        }
        let mut file = store.content();
        let index = frame.header().len() + frame.cbytes() as usize;
        for _ in 0..1 + random.below(3) {
            let at = match random.below(4) {
                0 => 10 + random.below(77),
                1 => index + random.below(file.len() - index),
                _ if model.items.is_empty() => random.below(file.len()),
                _ => {
                    let offset = frame.offsets()[random.below(frame.offsets().len())];
                    let offset = if offset >> 63 == 0 {
                        offset as usize
                    } else {
                        0
                    };
                    (frame.header().len() + offset + random.below(32)).min(file.len() - 1)
                }
            };
            file[at] = match random.below(3) {
                0 => 0,
                1 => 0xff,
                _ => random.next() as u8,
            };
        }
        if random.chance(10) {
            file.truncate(random.below(file.len()));
        }
        let store = Memory::new(file);
        let Ok(mut frame) = FrameFile::with_storage(store.clone(), 0) else {
            continue;
        };
        opened += 1;
        frame.options.rewrite_limit = 1 << 20;
        for _ in 0..3 {
            let chunks: Vec<_> = (0..frame.nchunks().min(1000))
                .map(|idx| frame.read_chunk(idx))
                .collect();
            let _ = (frame.metalayers(), frame.vlmetalayers());
            if chunks.is_empty() {
                break;
            }
            let idx = random.below(chunks.len());
            let old_offsets = frame.offsets().to_vec();
            let item = model.new_item(&mut random);
            match frame.commit(&update(idx, item)) {
                Err(_) => refused += 1,
                Ok(()) => {
                    edited += 1;
                    assert_eq!(frame.nchunks().min(1000), chunks.len());
                    for (other, chunk) in chunks.iter().enumerate() {
                        let Ok(chunk) = chunk else { continue };
                        // A damaged length can cover other chunks. Those are kept.
                        let offset = old_offsets[other];
                        let end = offset.saturating_add(chunk.len() as u64);
                        let covers_others =
                            offset >> 63 == 0 && old_offsets.iter().any(|&o| offset < o && o < end);
                        if other == idx || covers_others {
                            continue;
                        }
                        // Special chunks get data when the sizes become different.
                        let now = frame.read_chunk(other).unwrap();
                        assert!(now == *chunk || frame.chunksize() == 0);
                    }
                }
            }
            if random.chance(30) {
                let _ = frame.compact(1 << 20);
            }
        }
    }
    println!("{opened} opened, {edited} edits, {refused} refused");
    assert!(opened > 200 && edited > 200);
}

const KILL_DIR: &str = "BLOSC2_TEST_KILL_DIR";

/// The process that [`killed_processes`] kills. It writes how many edits it has begun.
#[test]
fn killed_process() {
    let Some(dir) = std::env::var_os(KILL_DIR) else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let round: u64 = std::fs::read_to_string(dir.join("round"))
        .unwrap()
        .parse()
        .unwrap();
    let mut model = Model::new(KINDS[round as usize % 3], 1 << 16, 20, round);
    let mut frame = FrameFile::open(dir.join("frame"), 0, true).unwrap();
    model.check_frame(&frame);
    let mut random = Random(round);
    let count = DiskFile::open(dir.join("count"), true).unwrap();
    let mut edit = 0u64;
    loop {
        edit += 1;
        let change = model.edit(&mut random, 3);
        count.write_at(&edit.to_le_bytes(), 0).unwrap();
        frame.commit(&change).unwrap();
    }
}

#[test]
#[cfg(unix)]
fn killed_processes() {
    let dir = tempfile::tempdir().unwrap();
    let (mut before, mut after, mut edits) = (0, 0, 0);
    for round in 0..60u64 {
        let mut model = Model::new(KINDS[round as usize % 3], 1 << 16, 20, round);
        std::fs::write(dir.path().join("frame"), model.frame()).unwrap();
        std::fs::write(dir.path().join("round"), round.to_string()).unwrap();
        std::fs::write(dir.path().join("count"), 0u64.to_le_bytes()).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "killed_process"])
            .env(KILL_DIR, dir.path())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let count = || {
            let count = std::fs::read(dir.path().join("count")).unwrap();
            u64::from_le_bytes(count.try_into().unwrap())
        };
        while count() < 2 {
            std::thread::sleep(std::time::Duration::from_millis(1));
            assert!(
                child.try_wait().unwrap().is_none(),
                "the other process failed"
            );
        }
        std::thread::sleep(std::time::Duration::from_micros(round * 997 % 30_000));
        // SIGKILL.
        child.kill().unwrap();
        child.wait().unwrap();
        let count = count();
        edits += count;
        let mut random = Random(round);
        for _ in 1..count {
            model.edit(&mut random, 3);
        }
        let content = std::fs::read(dir.path().join("frame")).unwrap();
        let old = model.clone();
        model.edit(&mut random, 3);
        let frame = FrameFile::with_storage(Memory::new(content.clone()), 0).unwrap();
        if old.is_in(&frame) {
            old.check(&content, 0);
            before += 1;
        } else {
            model.check(&content, 0);
            after += 1;
        }
    }
    println!("{edits} edits, the old version {before} times and the new one {after} times");
}

/// Frames at any place in a page. A cut write to the header can only be read as one version
/// or the other if it does not cross a page, which is not tested here.
#[test]
fn headers_can_cross_pages() {
    let mut random = Random(31);
    for prefix in [4040, 4060, 4079, 4095, 4096] {
        let mut model = Model::new(Kind::Regular, 1024, 5, 1);
        let mut content = vec![b'J'; prefix];
        content.extend(model.frame());
        let store = Memory::new(content);
        let mut frame = FrameFile::with_storage(store.clone(), prefix as u64).unwrap();
        for _ in 0..20 {
            store.faults.lock().unwrap().log = Some(vec![]);
            frame.commit(&model.edit(&mut random, 2)).unwrap();
            model.check(&store.content(), prefix);
            let log = store.faults.lock().unwrap().log.take().unwrap();
            let end = prefix as u64 + frame.header().len() as u64;
            let to_header = |op: &&Op| matches!(op, Op::Write(pos, _) if *pos < end);
            assert!(log.iter().filter(to_header).count() <= 2);
        }
    }
}

/// Nobody has changed the frame then.
#[test]
fn errors_of_reading_are_told() {
    let model = Model::new(Kind::Regular, 2048, 5, 1);
    let store = Memory::new(model.frame());
    let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
    let old = frame.snapshot();
    store.faults.lock().unwrap().read_fails = Some(std::io::ErrorKind::TimedOut);
    let err = frame.refresh().unwrap_err();
    assert!(matches!(err, FrameError::Io(_)), "{err}");
    assert!(!frame.refresh().unwrap());
    old.read_chunk(0).unwrap();
}
