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
    IsDirectory(PathBuf),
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
    /// The queue's overflow writer thread exited unexpectedly.
    WriterExited,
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
    pub(crate) fn join(mut errs: Vec<Error>) -> Result<()> {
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
            Error::NotADirectory(dir) => write!(f, "not a directory: {}", dir.display()),
            Error::DirNotWritable { dir, .. } => {
                write!(f, "directory not writable: {}", dir.display())
            }
            Error::IsDirectory(path) => write!(
                f,
                "cannot read queue file {}: queue file is a directory",
                path.display()
            ),
            Error::InvalidItemSize { size, min, max } => {
                write!(f, "invalid item size ({size}) min={min} max={max}")
            }
            Error::InvalidConfig(msg) => f.write_str(msg),
            Error::Io { op, path, .. } => write!(f, "{op} {}", path.display()),
            Error::WriteFailed(_) => f.write_str("failed saving queue to file"),
            Error::Multiple(errs) => {
                // The errors are not reachable through source, so each is
                // shown with its chain of causes.
                for (i, err) in errs.iter().enumerate() {
                    if i != 0 {
                        f.write_str("\n")?;
                    }
                    write!(f, "{}", Report(err))?;
                }
                Ok(())
            }
            Error::Panicked => f.write_str("queue event loop panicked"),
            Error::WriterExited => f.write_str("queue overflow writer thread exited"),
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

/// Displays an error followed by its chain of causes, each after ": ", for
/// logging.
pub(crate) struct Report<'a>(pub(crate) &'a (dyn std::error::Error + 'static));

impl fmt::Display for Report<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)?;
        let mut source = self.0.source();
        while let Some(err) = source {
            write!(f, ": {err}")?;
            source = err.source();
        }
        Ok(())
    }
}

/// A specialized [`Result`](std::result::Result) for queue operations.
pub type Result<T, E = Error> = std::result::Result<T, E>;
