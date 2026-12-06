use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

/// Errors returned by [`Queue`](crate::Queue) operations.
///
/// The error is cheap to clone, so that [`Queue::close`](crate::Queue::close)
/// can return the same error to every caller.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Error {
    /// I/O was attempted on a closed queue.
    Closed,
    /// The queue directory was not specified.
    DirNotSpecified,
    /// The directory path starts with `~user`, which cannot be expanded.
    /// Only a bare `~` prefix is supported.
    ExpandHome,
    /// The queue directory path exists but is not a directory.
    NotADirectory(PathBuf),
    /// The queue directory cannot be created or written to.
    DirNotWritable {
        /// The queue directory.
        dir: PathBuf,
        /// The underlying error.
        source: Arc<io::Error>,
    },
    /// A queue file in the queue directory is a directory.
    IsDirectory(String),
    /// An item is smaller than the minimum or larger than the maximum item
    /// size.
    InvalidItemSize {
        /// Size of the rejected item.
        size: usize,
        /// Configured minimum item size.
        min: usize,
        /// Configured maximum item size.
        max: usize,
    },
    /// The queue options are inconsistent.
    InvalidConfig(String),
    /// A file system operation failed.
    Io {
        /// The operation that failed, such as "remove" or "rename".
        op: &'static str,
        /// The path of the file the operation was on.
        path: PathBuf,
        /// The underlying error.
        source: Arc<io::Error>,
    },
    /// Writing the tail queue to an overflow file failed twice in a row, and
    /// the item was not enqueued.
    WriteFailed(Box<Error>),
    /// More than one error occurred, such as while closing the queue.
    Multiple(Vec<Error>),
    /// The queue's event loop thread panicked.
    Panicked,
}

impl Error {
    pub(crate) fn io(op: &'static str, path: impl Into<PathBuf>, err: io::Error) -> Self {
        Error::Io {
            op,
            path: path.into(),
            source: Arc::new(err),
        }
    }

    /// Returns the underlying [`io::ErrorKind`] if this error, or the first
    /// error it wraps, is an I/O error.
    pub fn io_kind(&self) -> Option<io::ErrorKind> {
        match self {
            Error::Io { source, .. } | Error::DirNotWritable { source, .. } => Some(source.kind()),
            Error::WriteFailed(err) => err.io_kind(),
            Error::Multiple(errs) => errs.iter().find_map(Error::io_kind),
            _ => None,
        }
    }

    /// Combines errors into one, as Go's `errors.Join` does. Returns `Ok` if
    /// there are no errors.
    pub(crate) fn join(mut errs: Vec<Error>) -> Result<(), Error> {
        match errs.len() {
            0 => Ok(()),
            1 => Err(errs.pop().expect("one error")),
            _ => Err(Error::Multiple(errs)),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Closed => f.write_str("closed"),
            Error::DirNotSpecified => f.write_str("directory not specified"),
            Error::ExpandHome => f.write_str("cannot expand user-specific home dir"),
            Error::NotADirectory(dir) => write!(f, "not a directory: {}", dir.display()),
            Error::DirNotWritable { dir, source } => {
                write!(f, "directory not writable: {}: {}", dir.display(), source)
            }
            Error::IsDirectory(name) => {
                write!(
                    f,
                    "cannot read queue file {name:?}: queue file is a directory"
                )
            }
            Error::InvalidItemSize { size, min, max } => {
                write!(f, "invalid item size ({size}) min={min} max={max}")
            }
            Error::InvalidConfig(msg) => f.write_str(msg),
            Error::Io { op, path, source } => write!(f, "{op} {}: {source}", path.display()),
            Error::WriteFailed(err) => write!(f, "failed saving queue to file: {err}"),
            Error::Multiple(errs) => {
                for (i, err) in errs.iter().enumerate() {
                    if i != 0 {
                        f.write_str("\n")?;
                    }
                    write!(f, "{err}")?;
                }
                Ok(())
            }
            Error::Panicked => f.write_str("queue event loop panicked"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io { source, .. } | Error::DirNotWritable { source, .. } => Some(&**source),
            Error::WriteFailed(err) => Some(&**err),
            _ => None,
        }
    }
}

/// A specialized [`Result`](std::result::Result) for queue operations.
pub type Result<T, E = Error> = std::result::Result<T, E>;
