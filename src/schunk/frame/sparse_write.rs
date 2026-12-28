//! Writing and changing sparse frame directories.

use super::*;

/// Write a sparse frame directory with c-blosc2-compatible chunk files.
pub fn write_sframe_dir(schunk: &Schunk, path: &Path) -> std::io::Result<()> {
    let contents = schunk.last_contents();
    let parts = schunk.frame_parts(&contents);
    validate_info(&parts.info)?;
    let path = &resolve_sframe_dir(path);
    let _guard = schunk.lock_to_replace(path, true)?;
    let (_change, timeout) = lock_sframe_writers(sframe_slot(path));
    let staging = SframeStagingDir::new(path)?;
    write_sframe_dir_contents(&parts, staging.path())?;
    staging.publish(path, timeout).map(|_| ())
}

/// Make a change of an attached sparse frame, see [`store_frame`].
pub(in crate::schunk) fn store_sframe(
    frame: &AttachedFrame,
    old: Option<&StoredFrame>,
    change: &Change<'_>,
) -> std::io::Result<StoredFrame> {
    let dir = &resolve_sframe_dir(&frame.path);
    let index_path = dir.join("chunks.b2frame");
    // A new index would not need this, but it is up to its permissions who may change it.
    // Opening a FIFO would wait.
    if std::fs::metadata(&index_path).is_ok_and(|index| index.is_file()) {
        std::fs::OpenOptions::new().write(true).open(&index_path)?;
    }
    if let Some((old, file)) = old.and_then(|old| Some((old, old.file?))) {
        if let Some(stored) = change_sframe(frame, old, file, change)? {
            return Ok(stored);
        }
    }
    if index_path.exists() {
        // Replacing the directory would work without the permission to write to it.
        drop(ContiguousFrameStagingFile::create(&index_path)?);
    }
    let parts = FrameParts::new(change.info, change.chunks, Some(change.edit));
    let (stored, file) = replace_sframe(&parts, &frame.path, frame.offset)?;
    Ok(StoredFrame {
        file: file.filter(|_| change.info.nbytes > 0),
        index: file,
        ..stored
    })
}

/// Write all of the sparse frame at `offset` in the index file in `path`, keeping what
/// is around it there.
fn replace_sframe(
    parts: &FrameParts<'_>,
    path: &Path,
    offset: u64,
) -> std::io::Result<(StoredFrame, Option<FileIdentity>)> {
    let path = &resolve_sframe_dir(path);
    let index_path = path.join("chunks.b2frame");
    let (_change, timeout) = lock_sframe_writers(sframe_slot(path));
    // What surrounds the old frame in the index file.
    let surroundings = {
        if offset == 0 && !index_path.try_exists()? {
            None
        } else {
            let mut source = open_frame_file(&index_path)?;
            let old_frame_len = declared_frame_len(&mut source, offset)?;
            let (mut before, mut after) = (Vec::new(), Vec::new());
            source.rewind()?;
            Read::by_ref(&mut source)
                .take(offset)
                .read_to_end(&mut before)?;
            source.seek(SeekFrom::Start(offset + old_frame_len))?;
            source.read_to_end(&mut after)?;
            Some((before, after))
        }
    };
    let staging = SframeStagingDir::new(path)?;
    let stored = write_sframe_dir_contents(parts, staging.path())?;
    let staged_index = staging.path().join("chunks.b2frame");
    if let Some((mut index, after)) = surroundings {
        if !index.is_empty() || !after.is_empty() {
            index.extend(std::fs::read(&staged_index)?);
            index.extend(after);
            std::fs::write(&staged_index, index)?;
        }
    }
    Ok((stored, staging.publish(path, timeout)?))
}

/// Make a change of the sparse frame described by `old` by writing only the new chunks
/// and the index file. Returns its new state, or `None`, without any change, if the
/// whole directory has to be written.
///
/// This needs a lock against other processes, see [`lock_sframe_index`], and is only done
/// on Unix. Elsewhere chunks can only be appended without writing everything.
///
/// If [`sparse_ids_fit`] does not hold, everything is written. The frame then has fewer
/// bytes than its largest ID, so this costs little.
///
/// Chunk files are never overwritten: a new chunk gets a new ID, also in place of
/// another one. As the largest ID never gets smaller, none is used a second time as
/// long as the directory exists. So a reader with an old index gets the right chunk
/// or none, even in another process.
fn change_sframe(
    frame: &AttachedFrame,
    old: &StoredFrame,
    old_file: FileIdentity,
    change: &Change<'_>,
) -> std::io::Result<Option<StoredFrame>> {
    /// Stands for a new chunk in the list of offsets. No chunk has this one.
    const NEW: u64 = u64::MAX;
    let &Change { edit, info, chunks } = change;
    let special_typesize = info.special_typesize();
    let old_special_typesize = old.special_typesize();
    let same_specials = special_typesize == old_special_typesize;
    if old.offsets.len() != chunks.len()
        || info.nbytes == 0
        || (cfg!(not(unix)) && !(edit.only_appends(chunks.len()) && same_specials))
    {
        return Ok(None);
    }
    let is_id = |offset: u64| special_type_from_offset(offset).is_none();
    let old_ids = || old.offsets.iter().copied().filter(|&offset| is_id(offset));
    let old_max = old_ids().max();
    let mut new_ids = old_max.map_or(0, |id| id + 1)..=u64::from(u32::MAX);

    // What goes, and what is left of the data without it.
    let mut removed = Vec::new();
    let mut data_cbytes = old.data_cbytes;
    let chunk_of = |chunk| chunks.edited_chunk(chunk).map_err(std::io::Error::other);
    let mut remove = |id: u64, chunk: &ChunkBytes| {
        removed.push(id);
        // C can have put a chunk into a file that needs none.
        let len = match stored_frame_chunk_len(chunk, old_special_typesize) {
            0 => chunk.len(),
            len => len,
        };
        data_cbytes -= len as u64;
    };
    let gone = edit.replaced.iter().map(|&(idx, _)| idx);
    for idx in gone.chain(edit.deleted.iter().copied()) {
        if is_id(old.offsets[idx]) {
            remove(old.offsets[idx], &chunk_of(EditedChunk::Old(idx))?);
        }
    }

    let mut offsets = old.offsets.clone();
    let count_new = |chunks: &[(usize, ChunkBytes)]| std::iter::repeat_n(NEW, chunks.len());
    edit.apply_to(
        &mut offsets,
        count_new(&edit.replaced),
        count_new(&edit.inserted),
    );
    let mut new_chunks: Vec<(u64, ChunkBytes)> = Vec::new();
    let mut place = |chunk: &'_ ChunkBytes| match special_offset_for_chunk(chunk, special_typesize)
    {
        Some(special) => Some(special),
        None => new_ids.next(),
    };
    if same_specials {
        let mut replaced = edit.replaced.iter().map(|(_, chunk)| chunk);
        let mut inserted = edit.inserted.iter().peekable();
        for (idx, offset) in offsets.iter_mut().enumerate() {
            if *offset != NEW {
                continue;
            }
            let chunk = match inserted.next_if(|(inserted, _)| *inserted == idx) {
                Some((_, chunk)) => Some(chunk),
                None => replaced.next(),
            };
            let Some((chunk, new)) = chunk.and_then(|chunk| Some((chunk, place(chunk)?))) else {
                return Ok(None);
            };
            *offset = new;
            if let Some(stored) = stored_chunk(chunk, special_typesize)? {
                new_chunks.push((new, stored));
            }
        }
    } else {
        // Chunks that stay may have to be stored now, or not any more.
        for (chunk, offset) in edit.chunks_after(chunks.len()).zip(&mut offsets) {
            let chunk = &chunk_of(chunk)?;
            let stored = stored_chunk(chunk, special_typesize)?;
            if *offset != NEW && is_id(*offset) == stored.is_some() {
                continue;
            }
            if *offset != NEW && is_id(*offset) {
                remove(*offset, chunk);
            }
            let Some(new) = place(chunk) else {
                return Ok(None);
            };
            *offset = new;
            new_chunks.extend(stored.map(|stored| (new, stored)));
        }
    }
    data_cbytes += new_chunks
        .iter()
        .map(|(_, chunk)| chunk.len() as u64)
        .sum::<u64>();

    if new_chunks.is_empty() && old_max.is_some_and(|max| removed.contains(&max)) {
        // Without a new chunk, the largest ID would be free for another one later.
        // Moving any chunk keeps it from being used again, best a small one of the first.
        let small = edit.chunks_after(chunks.len()).enumerate();
        let small = small.filter(|&(idx, _)| is_id(offsets[idx])).take(1000);
        let small = small.filter_map(|(idx, chunk)| Some((idx, chunk_of(chunk).ok()?)));
        let small = small.min_by_key(|(_, chunk)| chunk.len());
        let (Some((idx, chunk)), Some(id)) = (small, new_ids.next()) else {
            return Ok(None);
        };
        let Some(stored) = stored_chunk(&chunk, special_typesize)? else {
            return Ok(None);
        };
        removed.push(std::mem::replace(&mut offsets[idx], id));
        new_chunks.push((id, stored));
    }

    if !sparse_ids_fit(&offsets, data_cbytes) {
        // The IDs start from zero again in a new directory.
        return Ok(None);
    }
    let (header, tail) = header_and_tail(&info, &offsets, data_cbytes, true);
    // Repeated appends do not look at all files each time.
    let is_append = edit.only_appends(chunks.len()) && !edit.is_empty();
    let kept = match old.is_only_read || !is_append {
        true => {
            let gone: std::collections::HashSet<u64> = removed.iter().copied().collect();
            old_ids().filter(|id| !gone.contains(id)).collect()
        }
        false => std::collections::HashSet::new(),
    };
    let new = StoredFrame {
        file: None,
        index: None,
        header,
        tail,
        offsets,
        data_cbytes,
        is_sparse: true,
        is_only_read: false,
    };
    let file = publish_sframe_change(frame, old, old_file, &new, &new_chunks, &removed, kept)?;
    Ok(file.map(|file| StoredFrame {
        file: Some(file),
        index: Some(file),
        ..new
    }))
}

/// [`stored_frame_chunk`] for a chunk that may be shared.
fn stored_chunk(
    chunk: &ChunkBytes,
    special_typesize: usize,
) -> std::io::Result<Option<ChunkBytes>> {
    Ok(
        stored_frame_chunk(chunk, special_typesize)?.map(|stored| match stored {
            Cow::Owned(stored) => stored.into(),
            Cow::Borrowed(_) => chunk.clone(),
        }),
    )
}

/// Add chunk files to the sparse frame described by `old`, then replace its
/// index file, and then remove the chunk files `removed`. There is a complete frame
/// at any time. Returns the identity of the index file, or `None`, without any
/// change, if this cannot be done. It is an error if the frame is not exactly as `old` says.
/// After an error there are no new files. Files that cannot be removed do not matter.
///
/// Nothing is changed either if a file of the chunk IDs `kept` is missing. Their lengths
/// are not compared, which would take longer than all the rest. Files that no
/// index refers to, left there by a crash, stay until all of the frame is written. They
/// could belong to a change by C or an older version, which do not know the lock.
fn publish_sframe_change(
    frame: &AttachedFrame,
    old: &StoredFrame,
    old_file: FileIdentity,
    new: &StoredFrame,
    chunks: &[(u64, ChunkBytes)],
    removed: &[u64],
    mut kept: std::collections::HashSet<u64>,
) -> std::io::Result<Option<FileIdentity>> {
    let dir = &frame.path;
    let index_path = dir.join("chunks.b2frame");
    // Nobody may replace the directory meanwhile.
    let slot = sframe_slot(dir);
    let (_change, timeout) = lock_sframe_writers(slot);
    // Without a lock, two processes could remove files that the other one needs. Other
    // systems only get here for chunks that are appended.
    let index_lock = lock_sframe_index(&index_path, Instant::now() + timeout)?;
    if cfg!(unix) && !matches!(index_lock, SframeLock::Locked(_)) {
        return Ok(None);
    }
    let _lock = lock_sframe_for_writing(slot);
    let index = std::fs::symlink_metadata(&index_path)?;
    if index.is_file() && FileIdentity::of(&index) != Some(old_file) {
        return Err(std::io::Error::other(FRAME_CHANGED));
    }
    let is_all_of_index = frame.offset == 0
        && index.is_file()
        && std::fs::read(&index_path).is_ok_and(|index| {
            index.strip_prefix(old.header.as_slice()) == Some(old.tail.as_slice())
        });
    if !is_all_of_index {
        return Ok(None);
    }
    if !kept.is_empty() {
        for entry in std::fs::read_dir(dir)? {
            if let Some(id) = sframe_chunk_id(&entry?.file_name()) {
                kept.remove(&id);
            }
        }
        if !kept.is_empty() {
            return Ok(None);
        }
    }

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut added = Vec::new();
    let mut write = || {
        #[cfg(unix)]
        let permissions = std::fs::metadata(&index_path)?.permissions();
        for (chunk_id, data) in chunks {
            let path = sframe_chunk_path_for_id(dir, *chunk_id)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
            let mut file = options.open(&path)?;
            added.push(path);
            #[cfg(unix)]
            let _ = file.set_permissions(permissions.clone());
            file.write_all(data)?;
            after_sframe_step("chunk");
        }
        let (staging, mut file) = ContiguousFrameStagingFile::create(&index_path)?;
        file.write_all(&new.header)?;
        file.write_all(&new.tail)?;
        if !removed.is_empty() {
            // The old one is not at its place any more while files are removed.
            #[cfg(unix)]
            file.try_lock()
                .map_err(|_| std::io::ErrorKind::Unsupported)?;
        }
        after_sframe_step("new index");
        let identity = staging.publish(&index_path)?;
        Ok(Some((identity.unwrap_or(old_file), file)))
    };
    let result: std::io::Result<_> = write();
    if result.is_ok() {
        after_sframe_step("index");
        for &id in removed {
            if let Ok(path) = sframe_chunk_path_for_id(dir, id) {
                let _ = std::fs::remove_file(path);
                after_sframe_step("removed");
            }
        }
    }
    if result.is_err() {
        for path in &added {
            let _ = std::fs::remove_file(path);
        }
    }
    match result {
        // Somebody else's file has the name of a new chunk, or there are no locks. Replacing
        // the directory may still work.
        Err(err)
            if matches!(
                err.kind(),
                std::io::ErrorKind::AlreadyExists | std::io::ErrorKind::Unsupported
            ) =>
        {
            Ok(None)
        }
        // This also unlocks the file.
        result => result.map(|written| written.map(|(identity, _)| identity)),
    }
}

/// What [`lock_sframe_index`] found.
pub(super) enum SframeLock {
    /// Nobody else changes or replaces the frame until this file is closed.
    Locked(std::fs::File),
    /// The file system or the operating system has no locks, so nobody changes the
    /// frame in place. Or we may not open the file, and others who may are not noticed.
    Unsupported,
    /// There is something else in place of the file, such as a FIFO.
    NotAFile,
    /// There is no index file, and maybe no directory.
    Missing,
}

/// Keep other processes from changing a sparse frame in place, or from replacing its
/// directory meanwhile. C does not know this lock, nor do older versions of this crate.
/// Some network file systems only lock out processes on the same machine.
///
/// If somebody else holds the lock until `deadline`, the error is `TimedOut`.
pub(super) fn lock_sframe_index(
    index_path: &Path,
    deadline: Instant,
) -> std::io::Result<SframeLock> {
    use std::io::ErrorKind;
    // Elsewhere the lock would be in the way of readers, and of replacing the file.
    while cfg!(unix) {
        // Opening a FIFO would wait.
        match std::fs::metadata(index_path) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => return Ok(SframeLock::NotAFile),
            Err(err) if err.kind() == ErrorKind::PermissionDenied => break,
            // A link that leads nowhere is there, too.
            Err(_) if std::fs::symlink_metadata(index_path).is_ok_and(|m| !m.is_file()) => {
                return Ok(SframeLock::NotAFile);
            }
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(SframeLock::Missing),
            Err(err) => return Err(err),
        }
        match open_for_locking(index_path) {
            Ok(file) => match file.try_lock() {
                Ok(()) => {
                    let now = std::fs::metadata(index_path);
                    let is_same = now.is_ok_and(|now| {
                        file.metadata()
                            .is_ok_and(|m| inode_of(&m) == inode_of(&now))
                    });
                    if is_same {
                        return Ok(SframeLock::Locked(file));
                    }
                }
                Err(std::fs::TryLockError::WouldBlock) => {}
                Err(std::fs::TryLockError::Error(err)) => {
                    if err.kind() != ErrorKind::Interrupted {
                        break;
                    }
                }
            },
            Err(err) if err.kind() == ErrorKind::PermissionDenied => break,
            // It is looked for again.
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            // Such as too many open files. Others may well have a lock.
            Err(err) => return Err(err),
        }
        wait_for_sframe_change(deadline)?;
    }
    Ok(SframeLock::Unsupported)
}

fn open_for_locking(path: &Path) -> std::io::Result<std::fs::File> {
    // Network file systems need a file that is open for writing.
    let mut options = std::fs::OpenOptions::new();
    let file = options.read(true).write(true).open(path);
    file.or_else(|_| std::fs::File::open(path))
}

/// Before looking again at what another process changes.
fn wait_for_sframe_change(deadline: Instant) -> std::io::Result<()> {
    if Instant::now() > deadline {
        let kind = std::io::ErrorKind::TimedOut;
        return Err(std::io::Error::new(kind, FRAME_LOCKED));
    }
    std::thread::sleep(Duration::from_millis(1));
    Ok(())
}

fn write_sframe_dir_contents(parts: &FrameParts<'_>, path: &Path) -> std::io::Result<StoredFrame> {
    let layout = parts.layout(true)?;
    if layout.offsets.len() > u32::MAX as usize {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "too many sparse frame chunks",
        ));
    }
    for (idx, chunk) in parts.stored_chunks(&layout) {
        let path = sframe_chunk_path_for_id(path, layout.offsets[idx])
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
        std::fs::write(path, &chunk?)?;
        after_sframe_step("new chunk of all");
    }
    let index = [&layout.header[..], &layout.tail].concat();
    std::fs::write(path.join("chunks.b2frame"), index)?;
    after_sframe_step("new index of all");
    Ok(layout)
}

/// A new sparse frame whose chunks are written one by one.
pub(in crate::schunk) struct SframeStreamWriter {
    index: StreamIndex,
    staging: SframeStagingDir,
    target: PathBuf,
}

impl SframeStreamWriter {
    /// `template` has the metadata, its chunks do not matter.
    pub(in crate::schunk) fn new(template: &Schunk, path: &Path) -> std::io::Result<Self> {
        let target = resolve_sframe_dir(path);
        Ok(Self {
            index: StreamIndex::new(template, true),
            staging: SframeStagingDir::new(&target)?,
            target,
        })
    }

    pub(in crate::schunk) fn append_compressed_chunk(
        &mut self,
        chunk: &[u8],
    ) -> std::io::Result<()> {
        let Some((id, stored)) = self.index.add(chunk)? else {
            return Ok(());
        };
        let path = sframe_chunk_path_for_id(self.staging.path(), id)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
        std::fs::write(path, &stored)
    }

    /// Put the frame in its place.
    pub(in crate::schunk) fn finish(self) -> std::io::Result<()> {
        let (header, tail) = self.index.header_and_tail();
        let index = [header, tail].concat();
        std::fs::write(self.staging.path().join("chunks.b2frame"), index)?;
        let (_change, timeout) = lock_sframe_writers(sframe_slot(&self.target));
        self.staging.publish(&self.target, timeout).map(|_| ())
    }
}

/// Whether `name` is a file name used inside sparse frame directories.
fn is_sframe_file_name(name: &std::ffi::OsStr) -> bool {
    name == "chunks.b2frame" || name == frame_lock::SUFFIX || sframe_chunk_id(name).is_some()
}

/// The ID of a chunk file.
pub(in crate::schunk) fn sframe_chunk_id(name: &std::ffi::OsStr) -> Option<u64> {
    let id = name.to_str()?.strip_suffix(".chunk")?;
    let is_id = id.len() == 8 && id.bytes().all(|b| b.is_ascii_hexdigit());
    u64::from_str_radix(id, 16).ok().filter(|_| is_id)
}

/// Refuse to replace a directory that does not hold a sparse frame.
///
/// C never replaces an existing directory. Here an existing sparse frame may
/// be rewritten; [`move_foreign_entries`] keeps whatever else is in it.
fn ensure_replaceable_sframe_dir(target: &Path) -> std::io::Result<()> {
    if !target.exists() {
        return Ok(());
    }
    let mut is_empty = true;
    let mut has_index = false;
    for entry in std::fs::read_dir(target)? {
        let entry = entry?;
        is_empty = false;
        has_index |= entry.file_name() == "chunks.b2frame" && !entry.file_type()?.is_dir();
    }
    if !is_empty && !has_index {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "directory exists and is not a sparse frame",
        ));
    }
    Ok(())
}

/// Move everything that is not a file of the frame from `from` to `to`. After
/// an error everything that was already moved is moved back.
fn move_foreign_entries(from: &Path, to: &Path) -> std::io::Result<()> {
    let mut moved = Vec::new();
    let mut move_all = || {
        for entry in std::fs::read_dir(from)? {
            let entry = entry?;
            let name = entry.file_name();
            if !is_sframe_file_name(&name) || entry.file_type()?.is_dir() {
                std::fs::rename(entry.path(), to.join(&name))?;
                moved.push(name);
            }
        }
        Ok(())
    };
    let result = move_all();
    if result.is_err() {
        for name in &moved {
            let _ = std::fs::rename(to.join(name), from.join(name));
        }
    }
    result
}

/// Remove the frame files of a sparse frame directory, and the directory
/// itself once nothing else is left in it.
pub(super) fn remove_sframe_dir(path: &Path) {
    #[cfg(unix)]
    if let Ok(metadata) = std::fs::metadata(path) {
        // Nothing can be removed from a read-only directory.
        use std::os::unix::fs::PermissionsExt;
        let mode = metadata.permissions().mode();
        if mode & 0o700 != 0o700 {
            let mode = std::fs::Permissions::from_mode(mode | 0o700);
            let _ = std::fs::set_permissions(path, mode);
        }
    }
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            if is_sframe_file_name(&entry.file_name()) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
    let _ = std::fs::remove_dir(path);
}

struct SframeStagingDir {
    path: PathBuf,
    cleanup: bool,
}

impl SframeStagingDir {
    fn new(target: &Path) -> std::io::Result<Self> {
        if target.exists() && !target.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "sparse frame path exists and is not a directory",
            ));
        }
        ensure_replaceable_sframe_dir(target)?;
        let parent = target.parent().unwrap_or_else(|| Path::new("."));
        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        if target.exists() {
            // Private until `publish` gives it the permissions of the old one.
            std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        }
        #[cfg(unix)]
        if let Ok(old) = std::fs::metadata(target) {
            // `remove_sframe_dir` can remove the old files if we own the directory,
            // so that we may set its permissions, or if we may write to it.
            if std::fs::set_permissions(target, old.permissions()).is_err() {
                let probe = target.join(staging_name(target, "sframe", "probe", 0));
                std::fs::create_dir(&probe)?;
                std::fs::remove_dir(&probe)?;
            }
        }
        for attempt in 0..1000u32 {
            let staging = parent.join(staging_name(target, "sframe", "tmp", attempt));
            match builder.create(&staging) {
                Ok(()) => {
                    return Ok(Self {
                        path: staging,
                        cleanup: true,
                    });
                }
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "could not create unique sparse frame staging directory",
        ))
    }

    fn path(&self) -> &Path {
        &self.path
    }

    /// Give the new files the permissions of the index file they replace.
    #[cfg(unix)]
    fn take_file_permissions(&self, target: &Path) -> std::io::Result<()> {
        let Ok(old) = std::fs::metadata(target.join("chunks.b2frame")) else {
            return Ok(());
        };
        let new = std::fs::metadata(self.path.join("chunks.b2frame"))?;
        if new.permissions() != old.permissions() {
            for entry in std::fs::read_dir(&self.path)? {
                let _ = std::fs::set_permissions(entry?.path(), old.permissions());
            }
        }
        Ok(())
    }

    /// Put the directory in place. Returns the identity of its index file.
    ///
    /// Another process may be changing the present frame in place. It finds all files
    /// by their paths, so it would change or remove those of the new one. Therefore a
    /// frame is only moved away with its lock, or if there are no locks at all.
    /// An error leaves the present one there if somebody has the lock for too long.
    fn publish(
        mut self,
        target: &Path,
        timeout: Duration,
    ) -> std::io::Result<Option<FileIdentity>> {
        let deadline = Instant::now() + timeout;
        loop {
            let lock = lock_sframe_index(&target.join("chunks.b2frame"), deadline)?;
            after_sframe_step("looked for index");
            let published = match lock {
                SframeLock::Missing => self.put_in_free_place(target)?,
                lock => self.replace(target, lock)?,
            };
            if let Some(identity) = published {
                self.cleanup = false;
                return Ok(identity);
            }
            wait_for_sframe_change(deadline)?;
        }
    }

    /// Make lazy handles notice that this is another frame.
    fn new_identity(&self, target: &Path) -> std::io::Result<Option<FileIdentity>> {
        let index = std::fs::metadata(self.path.join("chunks.b2frame"))?;
        let identity = FileIdentity::of_written(&index);
        FrameVersion::publish(&std::fs::metadata(&self.path)?, target);
        Ok(identity)
    }

    /// Put the directory in place if there is none, or an empty one. Returns `None` if
    /// there is a frame now.
    fn put_in_free_place(&self, target: &Path) -> std::io::Result<Option<Option<FileIdentity>>> {
        use std::io::ErrorKind;
        let _lock = lock_sframe_for_writing(sframe_slot(target));
        if let Ok(metadata) = std::fs::metadata(target) {
            let _ = std::fs::set_permissions(&self.path, metadata.permissions());
        }
        let identity = self.new_identity(target)?;
        // This never replaces a directory with anything in it.
        match std::fs::rename(&self.path, target) {
            Ok(()) => return Ok(Some(identity)),
            Err(err) => match err.kind() {
                ErrorKind::DirectoryNotEmpty | ErrorKind::AlreadyExists => {}
                _ => return Err(err),
            },
        }
        match ensure_replaceable_sframe_dir(target) {
            Err(err) if err.kind() != ErrorKind::NotFound => {
                // Directories of frames always come with their index file.
                let index = std::fs::symlink_metadata(target.join("chunks.b2frame"));
                index.map(|_| None).map_err(|_| err)
            }
            _ => Ok(None),
        }
    }

    /// Put the directory in the place of another one. Returns `None` if that one is
    /// still there and has to be locked first.
    fn replace(
        &self,
        target: &Path,
        lock: SframeLock,
    ) -> std::io::Result<Option<Option<FileIdentity>>> {
        #[cfg(unix)]
        self.take_file_permissions(target)?;
        match frame_lock::share_sidecar(target, &self.path) {
            // Without hard links, others that use the lock go on with a new file.
            Err(err) if !cfg!(unix) || err.kind() == std::io::ErrorKind::Unsupported => {}
            shared => shared?,
        }
        let _lock = lock_sframe_for_writing(sframe_slot(target));
        let identity = self.new_identity(target)?;
        let has_no_locks = matches!(lock, SframeLock::Unsupported);
        if has_no_locks && !target.exists() {
            std::fs::rename(&self.path, target)?;
            return Ok(Some(identity));
        }
        if !matches!(lock, SframeLock::Locked(_)) {
            ensure_replaceable_sframe_dir(target)?;
        }
        if let Ok(metadata) = std::fs::metadata(target) {
            let _ = std::fs::set_permissions(&self.path, metadata.permissions());
        }
        // An empty directory is replaced at once. So a backup is never empty, and no
        // other process can put its own one in the place of it.
        #[cfg(unix)]
        if has_no_locks && std::fs::rename(&self.path, target).is_ok() {
            return Ok(Some(identity));
        }

        // Nobody else may use the new frame before it is certain that it stays.
        let mut new_lock = open_for_locking(&self.path.join("chunks.b2frame"))
            .ok()
            .filter(|file| cfg!(unix) && file.try_lock().is_ok());

        let mut old_lock = None;
        let moved = match lock {
            SframeLock::Unsupported => Some(Self::move_to_backup(target)?),
            SframeLock::Locked(file) => match Self::move_locked_to_backup(target) {
                Ok(backup) => {
                    old_lock = Some(file);
                    Some(backup)
                }
                // Some file systems do not rename a directory with an open file.
                Err(_) => {
                    drop(file);
                    after_sframe_step("unlocked");
                    // Who has the lock now had it before the directory was moved, and
                    // goes on using the path. Others find out that it is gone.
                    Self::move_to_backup_if(target, |index| {
                        open_for_locking(index).is_ok_and(|file| file.try_lock().is_ok())
                    })?
                }
            },
            // Frames are only changed in place if the index is a file.
            SframeLock::NotAFile | SframeLock::Missing => {
                Self::move_to_backup_if(target, |index| {
                    !std::fs::metadata(index).is_ok_and(|metadata| metadata.is_file())
                })?
            }
        };
        let Some(backup) = moved else {
            return Ok(None);
        };
        after_sframe_step("moved away");
        let mut renamed = std::fs::rename(&self.path, target);
        if renamed.is_err() && new_lock.take().is_some() {
            renamed = std::fs::rename(&self.path, target);
        }
        let published = renamed.and_then(|()| {
            after_sframe_step("directory");
            move_foreign_entries(&backup, target).inspect_err(|_| {
                let _ = std::fs::rename(target, &self.path);
            })
        });
        drop(new_lock);
        match published {
            Ok(()) => {
                // The new frame is in place and stays there. Leftovers of the
                // old one are harmless, so a failed cleanup is not an error.
                // Some file systems do not remove a file that is open. It is not closed
                // earlier, as there is no directory between the two renames.
                drop(old_lock);
                remove_sframe_dir(&backup);
                Ok(Some(identity))
            }
            Err(err) => {
                Self::move_back(&backup, target, &err)?;
                Err(err)
            }
        }
    }

    /// Undo [`Self::move_to_backup`] because of `err`.
    fn move_back(backup: &Path, target: &Path, err: &std::io::Error) -> std::io::Result<()> {
        // This never replaces a directory with anything in it either.
        std::fs::rename(backup, target).map_err(|rollback_err| {
                std::io::Error::new(
                    err.kind(),
                    format!(
                        "failed to publish sparse frame: {err}; failed to restore previous frame: {rollback_err}"
                    ),
                )
            })
    }

    /// Move the old directory out of the way without its lock, and back again if
    /// `is_unused` tells from the path of its index file there that somebody may be
    /// changing it in place. Meanwhile there is no directory, which only gives that
    /// process an error, unless a third one puts a new directory there just then.
    fn move_to_backup_if(
        target: &Path,
        is_unused: impl FnOnce(&Path) -> bool,
    ) -> std::io::Result<Option<PathBuf>> {
        let backup = Self::move_to_backup(target)?;
        if is_unused(&backup.join("chunks.b2frame")) {
            return Ok(Some(backup));
        }
        let err = std::io::Error::new(std::io::ErrorKind::TimedOut, FRAME_LOCKED);
        Self::move_back(&backup, target, &err)?;
        Ok(None)
    }

    fn move_locked_to_backup(target: &Path) -> std::io::Result<PathBuf> {
        #[cfg(test)]
        if REFUSE_LOCKED_MOVES.get() {
            return Err(std::io::ErrorKind::PermissionDenied.into());
        }
        Self::move_to_backup(target)
    }

    /// Move the old directory out of the way, to the first name that is free.
    fn move_to_backup(target: &Path) -> std::io::Result<PathBuf> {
        let is_taken = |path: &Path| std::fs::symlink_metadata(path).is_ok();
        for attempt in 0..1000u32 {
            let backup = sframe_backup_path(target, attempt);
            if is_taken(&backup) {
                continue;
            }
            match std::fs::rename(target, &backup) {
                Ok(()) => return Ok(backup),
                // Another process, or a frame whose cut name is the same, was faster.
                Err(_) if is_taken(&backup) && is_taken(target) => continue,
                Err(err) => return Err(err),
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "could not create unique sparse frame backup directory",
        ))
    }
}

impl Drop for SframeStagingDir {
    fn drop(&mut self) {
        if self.cleanup {
            // Not `remove_dir_all`: after a failed `publish` that could not be
            // undone, files that do not belong to the frame may be in here.
            remove_sframe_dir(&self.path);
        }
    }
}

/// Whether C opens a sparse frame with these IDs and `data_cbytes` of compressed data.
/// Since 3.0.0 it checks IDs as if they were positions in a contiguous frame. Only
/// small frames that were changed often have larger ones. IDs counted from zero
/// always fit, as each chunk has a header.
pub(in crate::schunk) fn sparse_ids_fit(offsets: &[u64], data_cbytes: u64) -> bool {
    offsets
        .iter()
        .filter(|&&offset| special_type_from_offset(offset).is_none())
        .max()
        .is_none_or(|max| max + BLOSC_EXTENDED_HEADER_LENGTH as u64 <= data_cbytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;

    #[test]
    fn test_sparse_frame_publish_failure_leaves_existing_frame_intact() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("atomic-sframe.b2frame");

        let mut original = Schunk::new(CParams::default(), DParams::default());
        original.append_buffer(b"original").unwrap();
        original.write_sparse_frame_dir(&path).unwrap();

        for attempt in 0..1000u32 {
            let name = format!(".atomic-sframe.b2frame.old.{attempt}");
            std::fs::create_dir(dir.path().join(name)).unwrap();
        }

        let mut replacement = Schunk::new(CParams::default(), DParams::default());
        replacement.append_buffer(b"replacement").unwrap();
        let err = replacement.write_sparse_frame_dir(&path).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);

        let restored = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), b"original");
        assert_eq!(
            Schunk::open_lazy_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"original"
        );
    }

    #[test]
    fn test_sparse_frame_write_never_deletes_foreign_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();

        let foreign = dir.path().join("not-a-frame");
        std::fs::create_dir(&foreign).unwrap();
        schunk.write_sparse_frame_dir(&foreign).unwrap();
        assert_eq!(chunks_on_disk(&foreign).len(), 1);

        std::fs::remove_file(foreign.join("chunks.b2frame")).unwrap();
        assert!(schunk.write_sparse_frame_dir(&foreign).is_err());
        assert!(foreign.join("00000000.chunk").exists());

        let framed = dir.path().join("frame");
        schunk.write_sparse_frame_dir(&framed).unwrap();
        let mut opened = Schunk::open(framed.to_str().unwrap()).unwrap();
        std::fs::create_dir(framed.join("sub")).unwrap();
        std::fs::write(framed.join("sub").join("notes.txt"), b"keep").unwrap();
        std::fs::write(framed.join(".DS_Store"), b"finder").unwrap();
        let assert_foreign_kept = || {
            assert_eq!(
                std::fs::read(framed.join("sub").join("notes.txt")).unwrap(),
                b"keep"
            );
            assert_eq!(std::fs::read(framed.join(".DS_Store")).unwrap(), b"finder");
        };
        opened.append_buffer(&mixed_data(4000)).unwrap();
        opened.delete_chunk(0).unwrap();
        assert_foreign_kept();
        assert_eq!(chunks_on_disk(&framed).len(), 1);

        // Directories where the next chunk file has to go cannot be kept, neither for
        // one more file nor when all are numbered from zero again.
        for clash in ["00000000.chunk", "00000002.chunk"] {
            std::fs::create_dir(framed.join(clash)).unwrap();
            std::fs::write(framed.join(clash).join("inner"), b"keep").unwrap();
        }
        let kept = |clash: &str| std::fs::read(framed.join(clash).join("inner")).unwrap();
        assert!(opened.append_buffer(&mixed_data(4000)).is_err());
        assert_eq!(opened.nchunks(), 1);
        assert_foreign_kept();
        assert_eq!(kept("00000000.chunk"), b"keep");
        assert_eq!(kept("00000002.chunk"), b"keep");
        assert_eq!(chunks_on_disk(&framed).len(), 1);
        // The second is not in the way of a new directory.
        std::fs::remove_dir_all(framed.join("00000000.chunk")).unwrap();
        opened.append_buffer(&mixed_data(4000)).unwrap();
        assert_foreign_kept();
        assert_eq!(kept("00000002.chunk"), b"keep");
        assert_eq!(chunks_on_disk(&framed).len(), 2);
        // Nothing but the two directories is left behind.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn test_frames_with_long_file_names_can_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        for (idx, name) in ["n".repeat(250), "\u{e5}".repeat(125)].iter().enumerate() {
            let path = dir.path().join(name);
            if std::fs::write(&path, b"").is_err() {
                continue; // the file system has a lower limit
            }
            std::fs::remove_file(&path).unwrap();
            if idx == 0 {
                schunk.to_file(path.to_str().unwrap()).unwrap();
            } else {
                schunk.write_sparse_frame_dir(&path).unwrap();
            }
            let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
            opened.append_buffer(&mixed_data(4000)).unwrap();
            assert_eq!(chunks_on_disk(&path).len(), 2);
        }
    }

    #[test]
    fn test_concurrent_writes_to_one_path_do_not_remove_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.b2frame");
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..50 {
                        schunk.to_file(path.to_str().unwrap()).unwrap();
                    }
                });
            }
        });
        assert_eq!(chunks_on_disk(&path), vec![mixed_data(4000)]);
    }

    #[cfg(unix)]
    #[test]
    fn test_sparse_frame_in_a_read_only_directory_is_not_changed() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();
        // Files in a read-only directory cannot be unlinked.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o555)).unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        let result = opened.append_buffer(&mixed_data(3000));
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let mode = std::fs::Permissions::from_mode(0o755);
            std::fs::set_permissions(entry.unwrap().path(), mode).unwrap();
        }
        assert_eq!(result.unwrap_err(), READ_ONLY);
        assert_eq!(chunks_on_disk(&path), vec![mixed_data(4000)]);
        let names: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert_eq!(names.len(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn sparse_frame_is_not_read_again_for_each_append() {
        for lazy in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("frame");
            write_filled_sframe(&path, 1, 3);
            let (index, new_index) = (path.join("chunks.b2frame"), path.join("staging"));
            let append = move |_| {
                std::fs::copy(&index, &new_index).unwrap();
                std::fs::rename(&new_index, &index).unwrap();
            };
            let (result, calls) = with_chunk_hook(append, || match lazy {
                true => Schunk::open_lazy_frame(&path).map(|schunk| schunk.nchunks()),
                false => Schunk::open_sparse_frame(&path).map(|schunk| schunk.nchunks()),
            });
            // A lazy one only looks at the last chunk.
            let expected = if lazy { 1 } else { 3 };
            assert_eq!((result, calls), (Ok(3), expected));
        }
    }

    /// Changes of a sparse frame of four chunks.
    const SFRAME_CHANGES: [fn(&mut Schunk); 7] = [
        |schunk| assert!(schunk.update_chunk(1, &mixed_data(400)).is_ok()),
        |schunk| assert!(schunk.insert_buffer(1, &mixed_data(400)).is_ok()),
        |schunk| assert!(schunk.delete_chunk(1).is_ok()),
        |schunk| assert!(schunk.delete_chunk(3).is_ok()),
        |schunk| assert!(schunk.reorder_chunks(&[3, 1, 0, 2]).is_ok()),
        |schunk| assert!(schunk.set_slice(350, &mixed_data(500)).is_ok()),
        |schunk| assert!(schunk.add_vlmetalayer("vl", &mixed_data(400)).is_ok()),
    ];

    /// Tests that wait for a locked frame. Other frames can have the same mutex, and would
    /// have less time left.
    #[cfg(unix)]
    pub(super) static SFRAME_LOCK_TESTS: Mutex<()> = Mutex::new(());

    /// Without the lock the change could destroy the frame of another process.
    #[cfg(unix)]
    #[test]
    fn locked_sparse_frames_are_not_changed() {
        let _alone = lock_recovering(&SFRAME_LOCK_TESTS);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        write_filled_sframe(&path, 1, 4);
        let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
        let names = || -> std::collections::BTreeSet<_> {
            let entries = std::fs::read_dir(&path).unwrap();
            entries.map(|entry| entry.unwrap().file_name()).collect()
        };
        let before = (names(), schunk.decompress_all().unwrap());
        let lock = std::fs::File::open(path.join("chunks.b2frame")).unwrap();
        lock.lock().unwrap();
        for change in SFRAME_CHANGES {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                change(&mut schunk);
            }));
            assert!(result.is_err());
            assert_eq!(names(), before.0);
            assert_eq!(schunk.decompress_all().unwrap(), before.1);
        }
        assert_eq!(schunk.append_buffer(&mixed_data(400)), Err(FRAME_LOCKED));
        let start = std::time::Instant::now();
        assert!(schunk.write_sparse_frame_dir(&path).is_err());
        assert!(start.elapsed() < 5 * SFRAME_LOCK_TIMEOUT);
        assert_eq!(names(), before.0);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

        // Somebody who only needs it for a moment is waited for.
        std::thread::scope(|scope| {
            scope.spawn(move || {
                std::thread::sleep(SFRAME_LOCK_TIMEOUT / 5);
                drop(lock);
            });
            schunk.append_buffer(&mixed_data(400)).unwrap();
        });
        let saved = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(saved.nchunks(), 5);
    }

    /// The lock that another process has while it changes the frame in place.
    #[cfg(unix)]
    fn lock_of_other_process(frame: &Path) -> std::fs::File {
        let file = std::fs::File::open(frame.join("chunks.b2frame")).unwrap();
        file.try_lock().unwrap();
        file
    }

    /// Between looking for the lock and moving the directory, another frame can get there,
    /// which somebody is changing. It must not be replaced before that is done.
    #[cfg(unix)]
    #[test]
    fn sparse_frame_that_appears_while_replacing_it_is_locked_first() {
        let _alone = lock_recovering(&SFRAME_LOCK_TESTS);
        for was_missing in [true, false] {
            for is_released in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let [path, aside, old, new] =
                    ["frame", "aside", "old", "new"].map(|name| dir.path().join(name));
                write_filled_sframe(&aside, 1, 3);
                write_filled_sframe(&new, 2, 3);
                let schunk = Schunk::open_sparse_frame(&new).unwrap();
                if !was_missing {
                    // Nobody could lock this one.
                    std::fs::create_dir(&path).unwrap();
                    std::os::unix::fs::symlink("nowhere", path.join("chunks.b2frame")).unwrap();
                }
                let directory = inode_of(&std::fs::metadata(&aside).unwrap());
                let held = std::rc::Rc::new(std::cell::RefCell::new(None));
                let (target, holder) = (path.clone(), held.clone());
                at_sframe_step("looked for index", move || {
                    if !was_missing {
                        std::fs::rename(&target, &old).unwrap();
                    }
                    std::fs::rename(&aside, &target).unwrap();
                    let lock = lock_of_other_process(&target);
                    if is_released {
                        std::thread::spawn(move || {
                            std::thread::sleep(SFRAME_LOCK_TIMEOUT / 5);
                            drop(lock);
                        });
                    } else {
                        *holder.borrow_mut() = Some(lock);
                    }
                });
                let result = schunk.write_sparse_frame_dir(&path);
                AFTER_SFRAME_STEP.set(None);
                let what = format!("missing {was_missing}, released {is_released}");
                let value = if is_released { 2 } else { 1 };
                assert_eq!(result.is_ok(), is_released, "{what}: {result:?}");
                assert_eq!(sframe_filling(&path, false), Ok((3, vec![value])), "{what}");
                let now = inode_of(&std::fs::metadata(&path).unwrap());
                assert_eq!(now == directory, !is_released, "{what}");
                drop(held);
            }
        }
    }

    /// Some file systems do not rename a directory with an open file, so the lock is given
    /// up before.
    #[cfg(unix)]
    #[test]
    fn sparse_frame_is_only_moved_unlocked_if_nobody_else_has_the_lock() {
        let _alone = lock_recovering(&SFRAME_LOCK_TESTS);
        for is_changed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let [path, new] = ["frame", "new"].map(|name| dir.path().join(name));
            write_filled_sframe(&path, 1, 3);
            write_filled_sframe(&new, 2, 3);
            let schunk = Schunk::open_sparse_frame(&new).unwrap();
            let held = std::rc::Rc::new(std::cell::RefCell::new(None));
            let (target, holder) = (path.clone(), held.clone());
            at_sframe_step("unlocked", move || {
                if is_changed {
                    *holder.borrow_mut() = Some(lock_of_other_process(&target));
                }
            });
            REFUSE_LOCKED_MOVES.set(true);
            let result = schunk.write_sparse_frame_dir(&path);
            REFUSE_LOCKED_MOVES.set(false);
            AFTER_SFRAME_STEP.set(None);
            assert_eq!(result.is_ok(), !is_changed, "{result:?}");
            let value = if is_changed { 1 } else { 2 };
            assert_eq!(sframe_filling(&path, false), Ok((3, vec![value])));
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
        }
    }

    /// Until then the new directory may be moved away again.
    #[cfg(unix)]
    #[test]
    fn new_sparse_frame_is_locked_until_foreign_files_are_moved() {
        let dir = tempfile::tempdir().unwrap();
        let [path, new] = ["frame", "new"].map(|name| dir.path().join(name));
        write_filled_sframe(&path, 1, 3);
        write_filled_sframe(&new, 2, 3);
        std::fs::write(path.join("notes"), "text").unwrap();
        let is_locked = std::rc::Rc::new(std::cell::Cell::new(false));
        let (target, found) = (path.clone(), is_locked.clone());
        at_sframe_step("directory", move || {
            assert!(!target.join("notes").exists());
            let index = std::fs::File::open(target.join("chunks.b2frame")).unwrap();
            found.set(index.try_lock().is_err());
        });
        let schunk = Schunk::open_sparse_frame(&new).unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();
        AFTER_SFRAME_STEP.set(None);
        assert!(is_locked.get());
        assert_eq!(sframe_filling(&path, false), Ok((3, vec![2])));
        assert!(path.join("notes").exists());
        lock_of_other_process(&path);
    }

    #[cfg(unix)]
    #[test]
    fn threads_do_not_wait_for_a_locked_sparse_frame_one_after_the_other() {
        let _alone = lock_recovering(&SFRAME_LOCK_TESTS);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        write_filled_sframe(&path, 1, 3);
        let handles: Vec<_> = (0..4)
            .map(|_| Schunk::open_sparse_frame(&path).unwrap())
            .collect();
        let _lock = lock_of_other_process(&path);
        let start = Instant::now();
        std::thread::scope(|scope| {
            for (idx, mut schunk) in handles.into_iter().enumerate() {
                let path = &path;
                scope.spawn(move || match idx {
                    0 => assert!(schunk.write_sparse_frame_dir(path).is_err()),
                    _ => assert_eq!(schunk.append_buffer(&[2; 400]), Err(FRAME_LOCKED)),
                });
            }
        });
        let elapsed = start.elapsed();
        assert!(elapsed >= SFRAME_LOCK_TIMEOUT, "{elapsed:?}");
        assert!(elapsed < 2 * SFRAME_LOCK_TIMEOUT, "{elapsed:?}");
    }

    #[cfg(unix)]
    #[test]
    fn first_append_after_opening_writes_missing_files_again() {
        let changes: [fn(&mut Schunk); 2] = [
            |schunk| assert!(schunk.append_buffer(&mixed_data(400)).is_ok()),
            |schunk| assert!(schunk.add_vlmetalayer("vl", b"content").is_ok()),
        ];
        for change in changes {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("frame");
            let mut schunk = schunk_with_typesize(1);
            for value in 1..4u8 {
                let data: Vec<u8> = mixed_data(400).iter().map(|byte| byte ^ value).collect();
                schunk.append_buffer(&data).unwrap();
            }
            schunk.write_sparse_frame_dir(&path).unwrap();
            let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
            std::fs::remove_file(path.join("00000001.chunk")).unwrap();
            change(&mut schunk);
            let saved = Schunk::open_sparse_frame(&path).unwrap();
            assert_eq!(saved.stored_chunks(), schunk.stored_chunks());
        }
    }

    #[cfg(unix)]
    #[test]
    fn missing_files_of_kept_chunks_are_written_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        write_filled_sframe(&path, 1, 4);
        let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
        schunk.set_slice(0, &mixed_data(1600)).unwrap();
        let id = schunk.known_offsets().unwrap()[2];
        std::fs::remove_file(path.join(format!("{id:08X}.chunk"))).unwrap();
        schunk.update_chunk(0, &[3; 400]).unwrap();
        let saved = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(
            saved.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
    }

    #[test]
    fn changes_of_sparse_frames_write_only_what_is_new() {
        use crate::b2nd::{B2ndArray, B2ndMeta};
        type Change = fn(&mut Schunk);
        let changes: [Change; 10] = [
            |schunk| assert!(schunk.update_chunk(1, &mixed_data(400)).is_ok()),
            |schunk| {
                let mut other = schunk_with_typesize(1);
                other.append_buffer(&mixed_data(400)).unwrap();
                assert_eq!(
                    schunk.update_compressed_chunk_c(1, &other.stored_chunks()[0], true),
                    4
                );
            },
            |schunk| assert!(schunk.set_slice(350, &mixed_data(500)).is_ok()),
            |schunk| {
                let mut other = schunk_with_typesize(1);
                other.append_buffer(&mixed_data(400)).unwrap();
                let chunk = other.chunk(0).unwrap();
                let updates = vec![(0, chunk.clone()), (3, chunk)];
                assert!(schunk.replace_chunks(updates).is_ok());
            },
            |schunk| assert!(schunk.insert_buffer(1, &mixed_data(400)).is_ok()),
            |schunk| assert!(schunk.insert_buffer(4, &mixed_data(400)).is_ok()),
            |schunk| assert!(schunk.delete_chunk(1).is_ok()),
            |schunk| assert!(schunk.delete_chunk(3).is_ok()),
            |schunk| assert!(schunk.reorder_chunks(&[3, 1, 0, 2]).is_ok()),
            |schunk| assert!(schunk.append_buffer(&mixed_data(400)).is_ok()),
        ];
        let dir = tempfile::tempdir().unwrap();
        for (nth, change) in changes.into_iter().enumerate() {
            let path = dir.path().join(format!("frame{nth}"));
            let mut schunk = schunk_with_typesize(1);
            for idx in 0..4u8 {
                let data: Vec<u8> = mixed_data(400).iter().map(|b| b ^ (idx + 1)).collect();
                schunk.append_buffer(&data).unwrap();
            }
            schunk.write_sparse_frame_dir(&path).unwrap();
            let directory = inode_of(&std::fs::metadata(&path).unwrap());
            let mut memory = schunk;
            let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
            for round in 0..2 {
                if schunk.nchunks() < 4 {
                    break;
                }
                change(&mut schunk);
                change(&mut memory);
                let expected = memory.decompress_all().unwrap();
                let saved = Schunk::open_sparse_frame(&path).unwrap();
                assert!(saved.decompress_all().unwrap() == expected, "{nth} {round}");
                let ids = schunk.known_offsets().unwrap();
                assert!(ids.iter().all(|&id| id <= u64::from(u32::MAX)), "{nth}");
            }
            if cfg!(unix) {
                let now = inode_of(&std::fs::metadata(&path).unwrap());
                assert_eq!(now, directory, "change {nth} wrote everything again");
            }
        }

        let path = dir.path().join("array");
        let meta = B2ndMeta::new(vec![20, 20], vec![4, 4], vec![2, 2], "|u1", 0).unwrap();
        let cparams = schunk_with_typesize(1).cparams;
        let data: Vec<u8> = (0..400).map(|i| (i % 251 + 1) as u8).collect();
        let mut memory =
            B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
        memory.schunk.write_sparse_frame_dir(&path).unwrap();
        let mut array = B2ndArray::open(&path).unwrap();
        let changes: [fn(&mut B2ndArray); 6] = [
            |array| array.set_slice(&[3, 3], &[9, 9], &[77; 36]).unwrap(),
            |array| {
                let mut view = array.expand_dims_view(&[true, false, false]).unwrap();
                view.set_slice(&[0, 2, 2], &[1, 7, 7], &[78; 25]).unwrap();
            },
            |array| array.resize(vec![22, 23]).unwrap(),
            |array| array.set_slice(&[18, 18], &[22, 23], &[79; 20]).unwrap(),
            // Cuts chunks, whose other items become zeros.
            |array| array.resize(vec![13, 14]).unwrap(),
            |array| {
                array
                    .resize_with_start(vec![17, 14], Some(&[4, 0]))
                    .unwrap()
            },
        ];
        for (nth, change) in changes.into_iter().enumerate() {
            for array in [&mut memory, &mut array] {
                change(array);
            }
            let expected = memory.to_dense_buffer().unwrap();
            assert!(array.to_dense_buffer().unwrap() == expected, "{nth}");
            let saved = B2ndArray::open(&path).unwrap();
            assert!(saved.to_dense_buffer().unwrap() == expected, "{nth}");
        }
    }

    /// IDs that get too large for C start from zero in a new directory. A crash meanwhile
    /// leaves the old or the new frame.
    #[test]
    fn sparse_frame_is_complete_after_every_step_of_new_ids() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("one").join("frame");
        std::fs::create_dir(path.parent().unwrap()).unwrap();
        write_filled_sframe(&path, 1, 3);
        let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
        let fits_again = |schunk: &Schunk| {
            let max = schunk.known_offsets().unwrap().into_iter().max().unwrap();
            sparse_ids_fit(&[max + 1], schunk.cbytes as u64)
        };
        let mut value = 0u8;
        while fits_again(&schunk) {
            value = value.wrapping_add(1);
            let data: Vec<u8> = mixed_data(40).iter().map(|byte| byte ^ value).collect();
            schunk.update_chunk(i64::from(value % 3), &data).unwrap();
        }
        let old = schunk.decompress_all().unwrap();
        let steps = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let (seen, copies) = (steps.clone(), dir.path().to_path_buf());
        AFTER_SFRAME_STEP.set(Some(Box::new(move |step| {
            let mut seen = seen.borrow_mut();
            let copy = copies.join(format!("copy{}", seen.len()));
            std::fs::create_dir(&copy).unwrap();
            for entry in std::fs::read_dir(copies.join("one")).unwrap() {
                let entry = entry.unwrap();
                copy_dir(&entry.path(), &copy.join(entry.file_name()));
            }
            seen.push(step.to_string());
        })));
        schunk.update_chunk(1, &mixed_data(40)).unwrap();
        AFTER_SFRAME_STEP.set(None);
        assert_eq!(schunk.known_offsets().unwrap(), [0, 1, 2]);
        let new = schunk.decompress_all().unwrap();
        assert_eq!(chunks_on_disk(&path).concat(), new);

        let steps = steps.borrow();
        assert!(steps.iter().any(|step| step == "moved away"), "{steps:?}");
        let published = steps.iter().position(|step| step == "directory");
        for (idx, step) in steps.iter().enumerate() {
            let what = format!("step {idx} {step}");
            let copy = dir.path().join(format!("copy{idx}")).join("frame");
            let expected = match idx < published.unwrap() {
                true => &old,
                false => &new,
            };
            if step == "moved away" {
                // The old one is there under the name that writers use for it.
                assert!(!copy.exists());
                std::fs::rename(sframe_backup_path(&copy, 0), &copy).unwrap();
            }
            let mut found = Schunk::open_sparse_frame(&copy).unwrap();
            assert_eq!(&found.decompress_all().unwrap(), expected, "{what}");
            let lazy = Schunk::open_lazy_frame(&copy).unwrap();
            assert_eq!(&lazy.decompress_all().unwrap(), expected, "{what}");
            // Leftover files and directories are not in the way.
            for value in 0..3 {
                found.update_chunk(0, &[9 + value; 40]).unwrap();
                found.append_buffer(&mixed_data(40)).unwrap();
                let chunks = chunks_on_disk(&copy);
                assert_eq!(chunks.concat(), found.decompress_all().unwrap(), "{what}");
            }
        }
    }

    /// What is there after a crash at any moment is the old or the new frame, and it
    /// can be changed again.
    #[test]
    fn sparse_frame_is_complete_after_every_step_of_a_change() {
        for (nth, change) in SFRAME_CHANGES.into_iter().enumerate() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("frame");
            write_filled_sframe(&path, 1, 4);
            let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
            let content = |schunk: &Schunk| {
                (
                    schunk.decompress_all().unwrap(),
                    schunk.vlmetalayers.clone(),
                )
            };
            let old = content(&schunk);
            let steps = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
            let (seen, source, copies) = (steps.clone(), path.clone(), dir.path().to_path_buf());
            AFTER_SFRAME_STEP.set(Some(Box::new(move |step| {
                let mut seen = seen.borrow_mut();
                copy_dir(&source, &copies.join(format!("copy{}", seen.len())));
                seen.push(step.to_string());
            })));
            change(&mut schunk);
            AFTER_SFRAME_STEP.set(None);
            let new = content(&schunk);
            assert_eq!(content(&Schunk::open_sparse_frame(&path).unwrap()), new);

            let steps = steps.borrow();
            let published = steps.iter().position(|step| step == "index");
            let published = published.expect("it was not changed in place");
            for (idx, step) in steps.iter().enumerate() {
                let what = format!("change {nth}, step {idx} {step}");
                let copy = dir.path().join(format!("copy{idx}"));
                let expected = if idx < published { &old } else { &new };
                let mut found = Schunk::open_sparse_frame(&copy).unwrap();
                assert_eq!(&content(&found), expected, "{what}");
                let lazy = Schunk::open_lazy_frame(&copy).unwrap();
                assert_eq!(lazy.decompress_all().unwrap(), expected.0, "{what}");
                // Leftover files are not in the way.
                for step in 0..3 {
                    found.update_chunk(0, &[9 + step; 400]).unwrap();
                    found.append_buffer(&mixed_data(400)).unwrap();
                    let reopened = Schunk::open_sparse_frame(&copy).unwrap();
                    assert_eq!(content(&reopened), content(&found), "{what}");
                }
            }
        }
    }

    /// Whatever has the name of a backup stays as it is.
    #[cfg(unix)]
    #[test]
    fn sparse_frame_backups_use_free_names() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let taken = |n: u32| sframe_backup_path(&path, n);
        assert_eq!(taken(0), dir.path().join(".frame.old.0"));
        write_filled_sframe(&taken(0), 7, 2);
        std::fs::write(taken(1), b"file").unwrap();
        std::fs::create_dir(taken(2)).unwrap();
        std::os::unix::fs::symlink("nowhere", taken(3)).unwrap();
        // More than readers look for.
        for n in 4..SFRAME_BACKUP_LOOKUP_NAMES + 2 {
            std::fs::create_dir(taken(n)).unwrap();
        }
        let count = || std::fs::read_dir(dir.path()).unwrap().count();
        let before = count();
        // The first one finds an empty directory.
        std::fs::create_dir(&path).unwrap();
        for value in 1..4 {
            write_filled_sframe(&path, value, 3);
            assert_eq!(sframe_filling(&path, false), Ok((3, vec![value])));
            assert_eq!(count(), before + 1);
        }
        assert_eq!(sframe_filling(&taken(0), false), Ok((2, vec![7])));
        assert_eq!(std::fs::read(taken(1)).unwrap(), b"file");
        assert_eq!(std::fs::read_dir(taken(2)).unwrap().count(), 0);
        let link = std::fs::symlink_metadata(taken(3)).unwrap();
        assert!(link.file_type().is_symlink());

        // A file of that name does not make a missing frame worth waiting for.
        let missing = dir.path().join("missing");
        std::fs::write(sframe_backup_path(&missing, 0), b"file").unwrap();
        let not_found = std::io::ErrorKind::NotFound.into();
        assert!(!is_sframe_being_replaced(&missing, &not_found));
    }

    /// Frames whose names are cut to the same one use the same backup names, but not
    /// the same lock, like writers in other processes.
    #[cfg(unix)]
    #[test]
    fn writers_with_the_same_backup_names_keep_their_frames() {
        let dir = tempfile::tempdir().unwrap();
        let paths: Vec<_> = (0..4)
            .map(|idx| dir.path().join(format!("{}{idx}", "n".repeat(210))))
            .collect();
        assert_eq!(
            sframe_backup_path(&paths[0], 0),
            sframe_backup_path(&paths[1], 0)
        );
        std::thread::scope(|scope| {
            for (idx, path) in paths.iter().enumerate() {
                scope.spawn(move || {
                    for round in 0..100 {
                        let value = (idx * 50 + round % 50) as u8;
                        write_filled_sframe(path, value, 3);
                        assert_eq!(sframe_filling(path, false), Ok((3, vec![value])));
                    }
                });
            }
        });
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 4);
    }
}
