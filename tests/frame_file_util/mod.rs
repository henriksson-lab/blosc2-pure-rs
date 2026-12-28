//! Frames in memory that can fail, and a model of what they should hold.
#![allow(dead_code)]

pub mod random;

use blosc2_pure_rs::compress::{self, CParams, DParams};
use blosc2_pure_rs::schunk::frame_file::{
    trailer_with, Edit, FrameError, FrameFile, MetadataEdit, Replaced, Storage,
};
use blosc2_pure_rs::schunk::{Metalayer, Schunk};
use std::borrow::Cow;
use std::io;
use std::sync::{Arc, Mutex};

pub struct Random(pub u64);

impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    pub fn below(&mut self, end: usize) -> usize {
        (self.next() % end.max(1) as u64) as usize
    }

    pub fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
}

#[derive(Clone, Debug)]
pub enum Op {
    Write(u64, Vec<u8>),
    Size(u64),
    Sync,
    Replace(Vec<u8>),
}

/// Do `op`, or only the first bytes of it, to a file.
pub fn redo(file: &mut Vec<u8>, op: &Op, only: Option<usize>) {
    match op {
        Op::Write(pos, data) => {
            let data = &data[..only.unwrap_or(data.len())];
            let end = *pos as usize + data.len();
            if file.len() < end && !data.is_empty() {
                file.resize(end, 0);
            }
            if !data.is_empty() {
                file[*pos as usize..end].copy_from_slice(data);
            }
        }
        Op::Size(size) => file.resize(*size as usize, 0),
        Op::Sync => {}
        Op::Replace(content) => *file = content.clone(),
    }
}

#[derive(Debug, Default)]
pub struct Faults {
    pub log: Option<Vec<Op>>,
    /// Number of changing calls until one fails.
    pub fail_in: Option<usize>,
    /// How many calls fail from then on.
    pub fail_count: usize,
    /// The failing write writes this many bytes.
    pub short: usize,
    pub no_cutting: bool,
    pub no_replacing: bool,
    /// After the new file is in place.
    pub no_reopening: bool,
    pub replace_not_synced: Option<io::Error>,
    /// How many calls to sync succeed until one fails.
    pub sync_fails_in: Option<usize>,
    /// Only the next call.
    pub read_fails: Option<io::ErrorKind>,
    pub bytes_read: u64,
    pub bytes_written: u64,
}

type File = Arc<Mutex<Vec<u8>>>;

/// A file with a name, in memory.
#[derive(Clone, Debug)]
pub struct Memory {
    file: File,
    name: Arc<Mutex<File>>,
    pub faults: Arc<Mutex<Faults>>,
}

impl Memory {
    pub fn new(content: Vec<u8>) -> Self {
        let file = Arc::new(Mutex::new(content));
        Self {
            name: Arc::new(Mutex::new(file.clone())),
            file,
            faults: Arc::default(),
        }
    }

    /// What is in the file with this name now.
    pub fn content(&self) -> Vec<u8> {
        self.name.lock().unwrap().lock().unwrap().clone()
    }

    pub fn put(&self, content: Vec<u8>) {
        *self.name.lock().unwrap().lock().unwrap() = content;
    }

    fn change(&self, op: Op) -> io::Result<()> {
        let mut faults = self.faults.lock().unwrap();
        let mut file = self.file.lock().unwrap();
        if let Some(left) = faults.fail_in {
            if left > 0 {
                faults.fail_in = Some(left - 1);
            } else if faults.fail_count > 0 {
                faults.fail_count -= 1;
                if let Op::Write(_, data) = &op {
                    redo(&mut file, &op, Some(faults.short.min(data.len())));
                }
                return Err(io::ErrorKind::StorageFull.into());
            }
        }
        if let Op::Write(_, data) = &op {
            faults.bytes_written += data.len() as u64;
        }
        redo(&mut file, &op, None);
        if let Some(log) = &mut faults.log {
            log.push(op);
        }
        Ok(())
    }
}

impl Storage for Memory {
    fn read_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()> {
        let file = self.file.lock().unwrap();
        let mut faults = self.faults.lock().unwrap();
        faults.bytes_read += buf.len() as u64;
        if let Some(kind) = faults.read_fails.take() {
            return Err(kind.into());
        }
        let pos = usize::try_from(pos).map_err(|_| io::ErrorKind::UnexpectedEof)?;
        let end = pos
            .checked_add(buf.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        buf.copy_from_slice(file.get(pos..end).ok_or(io::ErrorKind::UnexpectedEof)?);
        Ok(())
    }

    fn write_at(&self, buf: &[u8], pos: u64) -> io::Result<()> {
        self.change(Op::Write(pos, buf.to_vec()))
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.file.lock().unwrap().len() as u64)
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        if self.faults.lock().unwrap().no_cutting && size < self.size()? {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.change(Op::Size(size))
    }

    fn sync(&self) -> io::Result<()> {
        let mut faults = self.faults.lock().unwrap();
        match faults.sync_fails_in {
            Some(0) => {
                // The system tells it only once.
                faults.sync_fails_in = None;
                return Err(io::ErrorKind::StorageFull.into());
            }
            Some(left) => faults.sync_fails_in = Some(left - 1),
            None => {}
        }
        drop(faults);
        self.change(Op::Sync)
    }

    fn is_current(&self) -> bool {
        Arc::ptr_eq(&self.file, &self.name.lock().unwrap())
    }

    fn reopen(&self) -> io::Result<Self> {
        let file = self.name.lock().unwrap().clone();
        Ok(Self {
            file,
            ..self.clone()
        })
    }

    fn replace(&self, content: &[u8], _sync: bool) -> io::Result<Replaced<Self>> {
        if self.faults.lock().unwrap().no_replacing {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let file = Arc::new(Mutex::new(content.to_vec()));
        *self.name.lock().unwrap() = file.clone();
        if let Some(log) = &mut self.faults.lock().unwrap().log {
            log.push(Op::Replace(content.to_vec()));
        }
        let mut faults = self.faults.lock().unwrap();
        let store = Self {
            file,
            ..self.clone()
        };
        Ok(Replaced {
            store: match faults.no_reopening {
                true => Err(io::ErrorKind::PermissionDenied.into()),
                false => Ok(store),
            },
            not_synced: faults.replace_not_synced.take(),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Regular,
    Variable,
    VlBlocks,
}

/// Stands for a chunk with certain data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Item {
    pub id: u64,
    pub size: usize,
    pub kind: Kind,
}

pub const TYPESIZE: usize = 4;

impl Item {
    pub fn data(&self) -> Vec<u8> {
        let mut random = Random(self.id);
        let first = random.next();
        let mut data = vec![self.id as u8; self.size];
        match self.id % 17 {
            5 => data.fill(0),
            6 => {
                let value = first.to_le_bytes();
                data.iter_mut()
                    .zip(value[..4].iter().cycle())
                    .for_each(|(d, v)| *d = *v);
            }
            _ => {
                let noise = random.below(self.size + 1);
                for (at, byte) in data[..noise].iter_mut().enumerate() {
                    *byte = (first.rotate_left(at as u32 % 64) as u8) ^ random.next() as u8;
                }
                let id = self.id.to_le_bytes();
                data.iter_mut().zip(id).for_each(|(d, v)| *d = v);
            }
        }
        data
    }

    pub fn chunk(&self) -> Vec<u8> {
        let data = self.data();
        match self.kind {
            Kind::VlBlocks => {
                let middle = 1 + self.id as usize % (self.size - 1);
                let (left, right) = data.split_at(middle);
                compress::vlcompress(&[left, right], &cparams()).unwrap()
            }
            _ => compress::compress_chunk(&data, &cparams()).unwrap(),
        }
    }
}

pub fn cparams() -> CParams {
    CParams {
        typesize: TYPESIZE as i32,
        ..Default::default()
    }
}

#[derive(Clone, Debug)]
pub struct Model {
    pub kind: Kind,
    pub chunksize: usize,
    pub items: Vec<Item>,
    pub vlmeta: String,
    pub meta: [u8; 10],
    pub next_id: u64,
}

impl Model {
    pub fn new(kind: Kind, chunksize: usize, count: usize, seed: u64) -> Self {
        let mut model = Self {
            kind,
            chunksize,
            items: Vec::new(),
            vlmeta: String::new(),
            meta: *b"0123456789",
            next_id: seed * 1_000_000,
        };
        let mut random = Random(seed);
        for _ in 0..count {
            let item = model.new_item(&mut random);
            model.items.push(item);
        }
        model
    }

    pub fn new_item(&mut self, random: &mut Random) -> Item {
        self.next_id += 1;
        let size = match self.kind {
            Kind::Regular => self.chunksize,
            _ => TYPESIZE * (2 + random.below(self.chunksize / 2)),
        };
        Item {
            id: self.next_id,
            size,
            kind: self.kind,
        }
    }

    pub fn vlmetalayers(&self) -> Vec<Metalayer> {
        let layer = |name: &str, content: &[u8]| Metalayer {
            name: name.into(),
            content: content.into(),
        };
        match self.vlmeta.is_empty() {
            true => vec![],
            false => vec![layer("vm", self.vlmeta.as_bytes())],
        }
    }

    /// A whole frame, written by the super-chunk.
    pub fn frame(&self) -> Vec<u8> {
        let mut schunk = Schunk::new(cparams(), DParams::default());
        schunk.add_metalayer("mymeta", &self.meta).unwrap();
        for item in &self.items {
            schunk.append_chunk(&item.chunk()).unwrap();
        }
        for layer in self.vlmetalayers() {
            schunk.add_vlmetalayer(&layer.name, &layer.content).unwrap();
        }
        schunk.to_contiguous_frame().unwrap()
    }

    /// Change the model at random and return the edit that does the same to a frame.
    pub fn edit(&mut self, random: &mut Random, max: usize) -> Edit<'static> {
        let mut edit = Edit::default();
        let old = self.items.len();
        let kind = random.below(100);
        let pick = |random: &mut Random| {
            let mut picked: Vec<usize> = (0..old).collect();
            for at in 0..old {
                let other = at + random.below(old - at);
                picked.swap(at, other);
            }
            picked.truncate(1 + random.below(max));
            picked
        };
        if !(55..95).contains(&kind) {
            for idx in pick(random) {
                let item = self.new_item(random);
                // Special chunks come often enough by themselves.
                self.items[idx] = item;
                edit.replaced.push((idx, Cow::Owned(item.chunk())));
            }
        }
        if (55..70).contains(&kind) || kind >= 95 {
            let mut picked = pick(random);
            picked.retain(|idx| edit.replaced.iter().all(|(replaced, _)| replaced != idx));
            edit.deleted = picked.clone();
            picked.sort_unstable();
            for idx in picked.into_iter().rev() {
                self.items.remove(idx);
            }
        }
        if (70..85).contains(&kind) || kind >= 95 || old == 0 {
            let count = 1 + random.below(max);
            let len = self.items.len() + count;
            let mut places: Vec<usize> = (0..count)
                .map(|at| {
                    if random.chance(50) {
                        len - count + at
                    } else {
                        random.below(len)
                    }
                })
                .collect();
            places.sort_unstable();
            places.dedup();
            // Without holes at the end.
            let last_kept = self.items.len();
            for (at, idx) in places.into_iter().enumerate() {
                let idx = idx.min(last_kept + at);
                if edit.inserted.last().is_some_and(|&(last, _)| last >= idx) {
                    continue;
                }
                let item = self.new_item(random);
                self.items.insert(idx, item);
                edit.inserted.push((idx, Cow::Owned(item.chunk())));
            }
        }
        if (85..90).contains(&kind) || kind >= 98 {
            let by = random.below(self.items.len());
            let mut order: Vec<usize> = (0..self.items.len()).collect();
            order.rotate_left(by);
            self.items = order.iter().map(|&idx| self.items[idx]).collect();
            edit.order = Some(order);
        }
        if kind >= 90 {
            self.meta[random.below(10)] = random.next() as u8;
            let len = random.below(300);
            self.vlmeta = (0..len)
                .map(|_| (b'a' + random.below(6) as u8) as char)
                .collect();
            edit.metadata = MetadataEdit {
                metalayers: vec![Metalayer {
                    name: "mymeta".into(),
                    content: self.meta.to_vec(),
                }],
                trailer: Some(trailer_with(&self.vlmetalayers()).unwrap()),
            };
        }
        edit
    }

    /// Read everything with the frame file, and with the super-chunk if it is not empty.
    pub fn check(&self, file: &[u8], base: usize) -> FrameFile<Memory> {
        let frame = FrameFile::with_storage(Memory::new(file.to_vec()), base as u64).unwrap();
        self.check_frame(&frame);
        let schunk =
            Schunk::from_contiguous_frame(&file[base..][..frame.frame_len() as usize]).unwrap();
        assert_eq!(schunk.nchunks(), self.items.len() as i64);
        for (idx, item) in self.items.iter().enumerate() {
            assert_eq!(schunk.decompress_chunk(idx as i64).unwrap(), item.data());
        }
        assert_eq!(schunk.vlmetalayers.len(), self.vlmetalayers().len());
        frame
    }

    pub fn check_frame<S: Storage>(&self, frame: &blosc2_pure_rs::schunk::frame_file::Snapshot<S>) {
        assert_eq!(frame.nchunks(), self.items.len());
        let nbytes: usize = self.items.iter().map(|item| item.size).sum();
        assert_eq!(frame.nbytes(), nbytes as i64);
        for (idx, item) in self.items.iter().enumerate() {
            assert_eq!(frame.chunk_header(idx).unwrap().nbytes, item.size as i32);
            let chunk = frame.read_chunk(idx).unwrap();
            assert!(
                compress::decompress_chunk(&chunk).unwrap() == item.data(),
                "chunk {idx}"
            );
        }
        assert_eq!(frame.vlmetalayers().unwrap(), self.vlmetalayers());
        assert_eq!(frame.metalayers().unwrap()[0].content, self.meta);
    }

    /// Whether the frame has this content, for tests that expect one of two versions.
    pub fn is_in<S: Storage>(&self, frame: &FrameFile<S>) -> bool {
        frame.nchunks() == self.items.len()
            && frame.vlmetalayers().unwrap() == self.vlmetalayers()
            && frame.metalayers().unwrap()[0].content == self.meta
            && self.items.iter().enumerate().all(|(idx, item)| {
                let chunk = frame.read_chunk(idx).unwrap();
                compress::decompress_chunk(&chunk).unwrap() == item.data()
            })
    }

    /// Bytes of stored chunks, and an error for overlaps.
    pub fn live_bytes<S: Storage>(frame: &FrameFile<S>) -> u64 {
        let mut ranges = Vec::new();
        for (idx, &offset) in frame.offsets().iter().enumerate() {
            if offset >> 63 == 0 {
                let cbytes = frame.chunk_header(idx).unwrap().cbytes as u64;
                ranges.push((offset, offset + cbytes));
            }
        }
        ranges.sort_unstable();
        assert!(
            ranges.windows(2).all(|pair| pair[0].1 <= pair[1].0),
            "chunks overlap"
        );
        assert!(ranges.last().is_none_or(|last| last.1 <= frame.cbytes()));
        ranges.iter().map(|(start, end)| end - start).sum()
    }
}

/// States of a file that a kill can leave after `before`, and whether the edit is done.
/// Writes can be cut anywhere, but not the switch.
pub fn cuts(
    before: &[u8],
    log: &[Op],
    base: usize,
    header_len: usize,
    random: &mut Random,
) -> Vec<(Vec<u8>, usize)> {
    let is_switch = |op: &Op| {
        matches!(op, Op::Replace(_))
            || matches!(op, Op::Write(pos, data)
                if *pos as usize >= base && *pos as usize + data.len() <= base + header_len)
    };
    let (mut states, mut file, mut switches) = (vec![(before.to_vec(), 0)], before.to_vec(), 0);
    for op in log {
        if let (Op::Write(_, data), false) = (op, is_switch(op)) {
            for _ in 0..2 {
                let mut cut = file.clone();
                redo(&mut cut, op, Some(random.below(data.len())));
                states.push((cut, switches));
            }
        }
        redo(&mut file, op, None);
        switches += usize::from(is_switch(op));
        states.push((file.clone(), switches));
    }
    states
}

pub fn is_no_room(result: &Result<(), FrameError>) -> bool {
    matches!(result, Err(FrameError::NoRoom | FrameError::NotInPlace(_)))
}
