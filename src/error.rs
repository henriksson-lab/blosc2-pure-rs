//! The error of super-chunks, frames and B2ND arrays.

use crate::compress::blosc2_error_code;
use crate::constants::*;
use std::borrow::Cow;
use std::io::{self, ErrorKind};
use std::sync::Arc;

/// What went wrong with a [`Schunk`](crate::Schunk), a [`LazySchunk`](crate::LazySchunk) or a
/// [`B2ndArray`](crate::B2ndArray).
///
/// The texts are for people and can change. Programs should look at the variant or at
/// [`Self::code`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Error {
    /// An argument has a wrong value or size.
    Invalid(&'static str),
    /// There is no such chunk, item or dimension.
    OutOfRange(&'static str),
    /// The state or the kind of the schunk or array does not allow this.
    NotAllowed(&'static str),
    /// There is no metalayer with this name.
    NotFound(&'static str),
    /// The super-chunk is not a B2ND array.
    NotB2nd(&'static str),
    /// The destination does not have enough space.
    TooSmall(&'static str),
    /// Larger than what the format, or this platform, can have.
    TooLarge(&'static str),
    /// There is not enough memory.
    OutOfMemory(&'static str),
    /// The frame, or its metadata, is damaged or not supported.
    Frame(&'static str),
    /// A chunk could not be compressed or decompressed.
    Chunk(&'static str),
    /// The frame could not be locked, see [`FrameLock`](crate::FrameLock).
    Lock(Cow<'static, str>),
    /// Somebody else changed the frame. `refresh()` goes on with its present version, unless
    /// the text says something else.
    Changed(&'static str),
    /// The frame on disk cannot be changed like this. Nothing was done.
    CannotWrite(&'static str),
    /// A large change is done in parts, each of which is complete in the frame. One failed, but
    /// not the first. The schunk has the state of the frame.
    PartlyWritten,
    /// Writing the changes since `begin_updates()` failed for this reason. Those that were not
    /// written before are lost, and the schunk has the state of the frame.
    UpdatesLost(Arc<Error>),
    /// Reading or writing failed.
    Io {
        /// What was tried.
        what: &'static str,
        source: Arc<io::Error>,
    },
}

impl Error {
    /// For `map_err`.
    pub(crate) fn io(what: &'static str) -> impl Fn(io::Error) -> Self {
        // Functions that write a frame have `io::Error`, which can have one of ours inside.
        move |source| match source.downcast::<Self>() {
            Ok(err) => err,
            Err(source) => Self::Io {
                what,
                source: Arc::new(source),
            },
        }
    }

    /// Something that is wrong in a frame that is being read, and not in an argument.
    pub(crate) fn in_frame(err: impl Into<Self>) -> Self {
        match err.into() {
            Self::Invalid(what)
            | Self::NotAllowed(what)
            | Self::TooLarge(what)
            | Self::Chunk(what) => Self::Frame(what),
            err => err,
        }
    }

    /// For the errors of [`FrameLock`](crate::FrameLock).
    pub(crate) fn lock(err: io::Error) -> Self {
        Self::Lock(err.to_string().into())
    }

    /// The code that C-Blosc2 has for this, one of the `BLOSC2_ERROR_` constants. A single
    /// function with a C name can return another one, where C does.
    pub fn code(&self) -> i32 {
        match self {
            Self::Invalid(_) => BLOSC2_ERROR_INVALID_PARAM,
            Self::OutOfRange(_) => BLOSC2_ERROR_INVALID_INDEX,
            Self::NotAllowed(_) | Self::Changed(_) => BLOSC2_ERROR_FAILURE,
            Self::NotFound(_) => BLOSC2_ERROR_NOT_FOUND,
            Self::NotB2nd(_) => BLOSC2_ERROR_METALAYER_NOT_FOUND,
            Self::TooSmall(_) => BLOSC2_ERROR_WRITE_BUFFER,
            Self::TooLarge(_) => BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED,
            Self::OutOfMemory(_) => BLOSC2_ERROR_MEMORY_ALLOC,
            Self::Frame(_) => BLOSC2_ERROR_INVALID_HEADER,
            Self::Chunk(what) => blosc2_error_code(what),
            Self::Lock(_) => BLOSC2_ERROR_LOCK,
            Self::UpdatesLost(err) => err.code(),
            Self::CannotWrite(_) | Self::PartlyWritten => BLOSC2_ERROR_FILE_WRITE,
            Self::Io { source, .. } => match source.kind() {
                ErrorKind::NotFound | ErrorKind::PermissionDenied => BLOSC2_ERROR_FILE_OPEN,
                ErrorKind::OutOfMemory => BLOSC2_ERROR_MEMORY_ALLOC,
                _ => BLOSC2_ERROR_FILE_READ,
            },
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(what)
            | Self::OutOfRange(what)
            | Self::NotAllowed(what)
            | Self::NotFound(what)
            | Self::NotB2nd(what)
            | Self::TooSmall(what)
            | Self::TooLarge(what)
            | Self::OutOfMemory(what)
            | Self::Chunk(what)
            | Self::Changed(what)
            | Self::CannotWrite(what) => f.write_str(what),
            Self::Frame(what) => write!(f, "Invalid frame: {what}"),
            Self::Lock(what) => f.write_str(what),
            Self::PartlyWritten => {
                f.write_str("Only a part of the change was written, then it failed")
            }
            Self::UpdatesLost(err) => {
                write!(f, "The changes since begin_updates are lost: {err}")
            }
            Self::Io { what, source } => write!(f, "{what}: {source}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(&**source),
            Self::UpdatesLost(err) => Some(&**err),
            _ => None,
        }
    }
}

/// For tests. Two errors of the operating system are equal if their kind and text are.
impl PartialEq for Error {
    fn eq(&self, other: &Self) -> bool {
        let is_same_kind = match (self, other) {
            (Self::Io { source: a, .. }, Self::Io { source: b, .. }) => a.kind() == b.kind(),
            _ => std::mem::discriminant(self) == std::mem::discriminant(other),
        };
        is_same_kind && self.to_string() == other.to_string()
    }
}

/// The functions for single chunks have texts as errors.
impl From<&'static str> for Error {
    fn from(what: &'static str) -> Self {
        match what {
            "Destination too small" => Self::TooSmall(what),
            what => Self::Chunk(what),
        }
    }
}

impl From<io::Error> for Error {
    fn from(err: io::Error) -> Self {
        Self::io("Failed to access the frame")(err)
    }
}

/// For functions that write a frame. The error can be taken out again.
impl From<Error> for io::Error {
    fn from(err: Error) -> Self {
        let kind = match &err {
            Error::Io { source, .. } => source.kind(),
            Error::Frame(_) => ErrorKind::InvalidData,
            Error::Invalid(_) | Error::TooLarge(_) => ErrorKind::InvalidInput,
            _ => ErrorKind::Other,
        };
        Self::new(kind, err)
    }
}
