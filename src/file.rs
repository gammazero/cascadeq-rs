//! Queue file naming, reading, and writing, and the file system helpers the
//! queue needs.

use std::collections::VecDeque;
use std::collections::hash_map::RandomState;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::io::{self, BufReader, ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use flate2::{Compress, Compression, Crc, FlushCompress, Status};

use crate::error::Error;

/// Extension added to the name of a queue file that could not be read.
pub const BAD_FILE_EXT: &str = ".bad";

const FILE_EXT: &str = ".dat";
const FILE_PREFIX: &str = "cq-";
const GZIP_EXT: &str = ".gz";

/// Size of the buffers used to read and write queue files. Larger buffers
/// mean fewer read and write system calls for each file.
const IO_BUFFER_SIZE: usize = 64 * 1024;

/// Header of each gzip member written. It is the header that Go's gzip.Writer
/// writes: deflate compression, no flags, no modification time, and an
/// unknown OS.
const GZIP_HEADER: [u8; 10] = [0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff];

/// Returns the number of the queue file with the given name, which may have
/// the gzip extension. Returns `None` if name is not the name of a queue file.
pub(crate) fn parse_file_num(name: &str) -> Option<i64> {
    let name = name.strip_suffix(GZIP_EXT).unwrap_or(name);
    let name = name.strip_suffix(FILE_EXT)?;
    let name = name.strip_prefix(FILE_PREFIX)?;
    i64::from_str_radix(name, 16).ok()
}

/// Reports whether name is the name of a temp file written by
/// [`AtomicFile`]. Each queue file is written to a temp file named after the
/// queue file, followed by "-" and a random decimal number, and then renamed.
pub(crate) fn is_temp_file_name(name: &str) -> bool {
    let Some(i) = name.rfind('-') else {
        return false;
    };
    let random = &name[i + 1..];
    if random.is_empty() || !random.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    parse_file_num(&name[..i]).is_some()
}

/// Returns the name of the queue file with the given number.
pub(crate) fn make_file_name(file_num: i64, gzip: bool) -> String {
    let ext = if gzip { ".dat.gz" } else { FILE_EXT };
    if file_num < 0 {
        format!("{FILE_PREFIX}-{:x}{ext}", file_num.unsigned_abs())
    } else {
        format!("{FILE_PREFIX}{file_num:x}{ext}")
    }
}

/// Returns path with the gzip extension removed if it has one, or added if
/// it does not.
pub(crate) fn toggle_gzip_ext(path: &Path) -> PathBuf {
    let s = path.as_os_str();
    match s.to_str().and_then(|s| s.strip_suffix(GZIP_EXT)) {
        Some(p) => PathBuf::from(p),
        None => path_with_suffix(path, GZIP_EXT),
    }
}

fn has_gzip_ext(path: &Path) -> bool {
    path.as_os_str()
        .to_str()
        .is_some_and(|s| s.ends_with(GZIP_EXT))
}

/// Returns path with suffix appended to its last component.
pub(crate) fn path_with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut s = OsString::from(path.as_os_str());
    s.push(suffix);
    PathBuf::from(s)
}

/// Removes the named file or empty directory, as Go's os.Remove does. If both
/// fail, the error from removing it as a directory is returned, unless the
/// path is not a directory.
pub(crate) fn remove(path: &Path) -> io::Result<()> {
    let Err(file_err) = fs::remove_file(path) else {
        return Ok(());
    };
    match fs::remove_dir(path) {
        Ok(()) => Ok(()),
        Err(dir_err) if dir_err.kind() == ErrorKind::NotADirectory => Err(file_err),
        Err(dir_err) => Err(dir_err),
    }
}

/// Removes path, ignoring the error if it does not exist.
pub(crate) fn remove_if_exists(path: &Path) -> Result<(), Error> {
    match remove(path) {
        Err(err) if err.kind() != ErrorKind::NotFound => Err(Error::io("remove", path, err)),
        _ => Ok(()),
    }
}

/// Renames from to to, failing with [`ErrorKind::AlreadyExists`] if to is a
/// directory, as Go's os.Rename does.
pub(crate) fn rename_no_dir(from: &Path, to: &Path) -> io::Result<()> {
    if fs::symlink_metadata(to).is_ok_and(|md| md.is_dir()) {
        return Err(io::Error::from(ErrorKind::AlreadyExists));
    }
    fs::rename(from, to)
}

/// Returns a random number for temp file names.
fn random_u32() -> u32 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut h = RandomState::new().build_hasher();
    h.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    h.finish() as u32
}

/// Creates a new file with a unique name made of prefix followed by a random
/// decimal number, in the directory dir.
fn create_temp(dir: &Path, prefix: &str) -> io::Result<(File, PathBuf)> {
    let mut last_err = None;
    for _ in 0..10_000 {
        let path = dir.join(format!("{prefix}{}", random_u32()));
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
        match opts.open(&path) {
            Ok(file) => return Ok((file, path)),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => last_err = Some(err),
            Err(err) => return Err(err),
        }
    }
    Err(last_err.unwrap_or_else(|| io::Error::from(ErrorKind::AlreadyExists)))
}

/// A file that is written under a temporary name and renamed to its final
/// name when committed. If it is dropped without being committed, the temp
/// file is removed.
pub(crate) struct AtomicFile {
    file: Option<File>,
    temp_path: PathBuf,
    path: PathBuf,
}

impl AtomicFile {
    pub(crate) fn create(path: &Path) -> Result<Self, Error> {
        let dir = path.parent().unwrap_or(Path::new("."));
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let (file, temp_path) =
            create_temp(dir, &format!("{name}-")).map_err(|err| Error::io("create", path, err))?;
        Ok(AtomicFile {
            file: Some(file),
            temp_path,
            path: path.to_path_buf(),
        })
    }

    fn file(&mut self) -> &mut File {
        self.file.as_mut().expect("atomic file not committed")
    }

    /// Returns the temporary name of the file.
    #[cfg(test)]
    pub(crate) fn temp_path(&self) -> &Path {
        &self.temp_path
    }

    /// Closes the file and renames it to its final name. If sync is true, the
    /// file contents are synced to storage first, and the directory holding
    /// the file is synced after the rename, so that both are durable across
    /// a crash.
    pub(crate) fn commit(mut self, sync: bool) -> Result<(), Error> {
        let file = self.file.take().expect("atomic file not committed");
        if sync {
            if let Err(err) = file.sync_all() {
                drop(file);
                let _ = fs::remove_file(&self.temp_path);
                return Err(Error::io("sync", &self.temp_path, err));
            }
        }
        drop(file);
        if let Err(err) = fs::rename(&self.temp_path, &self.path) {
            let rename_err = Error::io("rename", &self.path, err);
            return match fs::remove_file(&self.temp_path) {
                Ok(()) => Err(rename_err),
                Err(rm_err) => Err(Error::Multiple(vec![
                    rename_err,
                    Error::io("remove", &self.temp_path, rm_err),
                ])),
            };
        }
        if sync {
            sync_dir(self.path.parent().unwrap_or(Path::new(".")))?;
        }
        Ok(())
    }
}

impl Drop for AtomicFile {
    fn drop(&mut self) {
        if self.file.take().is_some() {
            let _ = fs::remove_file(&self.temp_path);
        }
    }
}

/// Flushes a directory to storage, making a completed rename within that
/// directory durable. Directories cannot be synced on Windows, so this is a
/// no-op there.
fn sync_dir(dir: &Path) -> Result<(), Error> {
    #[cfg(unix)]
    {
        File::open(dir)
            .and_then(|d| d.sync_all())
            .map_err(|err| Error::io("sync", dir, err))?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Gzip compression state, kept so that it can be reused for each file.
struct GzipState {
    compress: Compress,
    crc: Crc,
    /// Compressed output waiting to be written to the file.
    out: Vec<u8>,
}

impl GzipState {
    fn new() -> Self {
        GzipState {
            compress: Compress::new(Compression::default(), false),
            crc: Crc::new(),
            out: Vec::with_capacity(IO_BUFFER_SIZE),
        }
    }

    fn reset(&mut self) {
        self.compress.reset();
        self.crc.reset();
        self.out.clear();
        self.out.extend_from_slice(&GZIP_HEADER);
    }

    /// Compresses data, writing compressed output to file as the output
    /// buffer fills. If finish is true, the deflate stream and the gzip
    /// member are ended, and all remaining output is written.
    fn compress(&mut self, file: &mut File, mut data: &[u8], finish: bool) -> io::Result<()> {
        self.crc.update(data);
        let flush = if finish {
            FlushCompress::Finish
        } else {
            FlushCompress::None
        };
        loop {
            if self.out.len() == self.out.capacity() {
                file.write_all(&self.out)?;
                self.out.clear();
            }
            let before = self.compress.total_in();
            let status = self
                .compress
                .compress_vec(data, &mut self.out, flush)
                .map_err(io::Error::other)?;
            let consumed = (self.compress.total_in() - before) as usize;
            data = &data[consumed..];
            if finish {
                if status == Status::StreamEnd {
                    break;
                }
            } else if data.is_empty() {
                return Ok(());
            }
        }
        self.out.extend_from_slice(&self.crc.sum().to_le_bytes());
        self.out.extend_from_slice(&self.crc.amount().to_le_bytes());
        file.write_all(&self.out)?;
        self.out.clear();
        Ok(())
    }
}

/// Writes queue files. Its buffer and gzip state are reused for each file,
/// since the gzip state alone is several hundred KiB.
pub(crate) struct FileWriter {
    buf: Vec<u8>,
    gzip: Option<GzipState>,
}

impl FileWriter {
    pub(crate) fn new() -> Self {
        FileWriter {
            buf: Vec::with_capacity(IO_BUFFER_SIZE),
            gzip: None,
        }
    }

    /// Atomically writes items to the file at path, as a sequence of
    /// big-endian u32 length-prefixed records, compressed if gzip is true.
    pub(crate) fn save<'a>(
        &mut self,
        path: &Path,
        items: impl IntoIterator<Item = &'a Vec<u8>>,
        gzip: bool,
        sync: bool,
    ) -> Result<(), Error> {
        let mut file = AtomicFile::create(path)?;
        self.write_items(file.file(), items, gzip)
            .map_err(|err| Error::io("write", path, err))?;
        file.commit(sync)
    }

    fn write_items<'a>(
        &mut self,
        file: &mut File,
        items: impl IntoIterator<Item = &'a Vec<u8>>,
        gzip: bool,
    ) -> io::Result<()> {
        self.buf.clear();
        let mut gz = if gzip {
            let gz = self.gzip.get_or_insert_with(GzipState::new);
            gz.reset();
            Some(gz)
        } else {
            None
        };

        for item in items {
            let len = u32::try_from(item.len()).map_err(|_| {
                io::Error::new(ErrorKind::InvalidInput, "item too large for queue file")
            })?;
            write_buffered(&mut self.buf, file, gz.as_deref_mut(), &len.to_be_bytes())?;
            write_buffered(&mut self.buf, file, gz.as_deref_mut(), item)?;
        }

        match gz {
            Some(gz) => {
                gz.compress(file, &self.buf, true)?;
                self.buf.clear();
            }
            None => flush_buf(&mut self.buf, file, None)?,
        }
        Ok(())
    }
}

/// Adds data to buf, first writing out buf if data does not fit. Data at
/// least as large as the buffer is written out directly.
fn write_buffered(
    buf: &mut Vec<u8>,
    file: &mut File,
    mut gz: Option<&mut GzipState>,
    data: &[u8],
) -> io::Result<()> {
    if buf.len() + data.len() <= buf.capacity() {
        buf.extend_from_slice(data);
        return Ok(());
    }
    flush_buf(buf, file, gz.as_deref_mut())?;
    if data.len() < buf.capacity() {
        buf.extend_from_slice(data);
        return Ok(());
    }
    match gz {
        Some(gz) => gz.compress(file, data, false),
        None => file.write_all(data),
    }
}

/// Writes the contents of buf to file, compressed if gz is not `None`, and
/// clears buf.
fn flush_buf(buf: &mut Vec<u8>, file: &mut File, gz: Option<&mut GzipState>) -> io::Result<()> {
    match gz {
        Some(gz) => gz.compress(file, buf, false)?,
        None => file.write_all(buf)?,
    }
    buf.clear();
    Ok(())
}

/// Error from reading a queue file.
pub(crate) enum ReadError {
    /// The file does not exist.
    NotFound,
    /// The file is a directory.
    IsDirectory,
    /// The file could not be read or is corrupt.
    Other(String),
}

/// Reads the items in the queue file at path and appends them to dst. Returns
/// the number of item bytes loaded, which includes items loaded before an
/// error. An item size outside of min..=max means that the file is corrupt.
pub(crate) fn read_queue_file(
    path: &Path,
    min: usize,
    max: usize,
    dst: &mut VecDeque<Vec<u8>>,
) -> (usize, Result<(), ReadError>) {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return (0, Err(ReadError::NotFound)),
        Err(err) => return (0, Err(ReadError::Other(err.to_string()))),
    };
    let md = match file.metadata() {
        Ok(md) => md,
        Err(err) => return (0, Err(ReadError::Other(err.to_string()))),
    };
    if md.is_dir() {
        return (0, Err(ReadError::IsDirectory));
    }
    if md.len() == 0 {
        return (0, Ok(())); // empty file
    }

    let reader = BufReader::with_capacity(IO_BUFFER_SIZE, file);
    if has_gzip_ext(path) {
        read_items(flate2::bufread::MultiGzDecoder::new(reader), min, max, dst)
    } else {
        read_items(reader, min, max, dst)
    }
}

fn read_items(
    mut r: impl Read,
    min: usize,
    max: usize,
    dst: &mut VecDeque<Vec<u8>>,
) -> (usize, Result<(), ReadError>) {
    let mut bytes_loaded = 0;
    let mut szbuf = [0u8; 4];
    loop {
        match read_full(&mut r, &mut szbuf) {
            Ok(true) => {}
            Ok(false) => break,
            Err(err) => {
                let msg = format!("failed to read item size: {err}");
                return (bytes_loaded, Err(ReadError::Other(msg)));
            }
        }
        let size = u32::from_be_bytes(szbuf) as usize;

        // A size out of range means the file is corrupt. There is no safe way
        // to skip to the next record, so return what was loaded and let the
        // caller rename the file.
        if size < min || size > max {
            let msg = format!("read invalid item size: {size}");
            return (bytes_loaded, Err(ReadError::Other(msg)));
        }

        let mut item = vec![0; size];
        if let Err(err) = r.read_exact(&mut item) {
            let msg = format!("failed to read item: {err}");
            return (bytes_loaded, Err(ReadError::Other(msg)));
        }
        dst.push_back(item);
        bytes_loaded += size;
    }
    (bytes_loaded, Ok(()))
}

/// Fills buf from r. Returns `Ok(false)` if r is at EOF before any bytes are
/// read, and an [`ErrorKind::UnexpectedEof`] error if r ends after only some
/// of buf is filled.
fn read_full(r: &mut impl Read, buf: &mut [u8]) -> io::Result<bool> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) if n == 0 => return Ok(false),
            Ok(0) => return Err(io::Error::from(ErrorKind::UnexpectedEof)),
            Ok(k) => n += k,
            Err(err) if err.kind() == ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}

/// Lexically cleans path, as Go's filepath.Clean does: repeated separators
/// and "." elements are removed, and each ".." element removes the element
/// before it where there is one.
pub(crate) fn clean_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    let mut normal = 0usize;
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir if normal > 0 => {
                out.pop();
                normal -= 1;
            }
            Component::ParentDir if out.has_root() => {}
            Component::Normal(_) => {
                out.push(comp);
                normal += 1;
            }
            _ => out.push(comp),
        }
    }
    if out.as_os_str().is_empty() {
        out.push(".");
    }
    out
}

/// Expands a leading `~` in path to the home directory. Only a bare `~`
/// prefix is supported; a `~user` prefix returns an error.
pub(crate) fn expand_home(path: &Path) -> Result<PathBuf, Error> {
    let Some(s) = path.to_str() else {
        return Ok(path.to_path_buf());
    };
    let Some(rest) = s.strip_prefix('~') else {
        return Ok(path.to_path_buf());
    };
    if !rest.is_empty() && !rest.starts_with(['/', '\\']) {
        return Err(Error::ExpandHome);
    }
    let home = std::env::home_dir().ok_or_else(|| {
        Error::io(
            "expand home",
            path,
            io::Error::new(ErrorKind::NotFound, "home directory not known"),
        )
    })?;
    Ok(clean_path(&home.join(rest.trim_start_matches(['/', '\\']))))
}

/// Checks that dir is a directory that files can be written in, creating it
/// if it does not exist. Its parent directory must exist.
pub(crate) fn dir_writable(dir: &Path) -> Result<(), Error> {
    let not_writable = |err: io::Error| Error::DirNotWritable {
        dir: dir.to_path_buf(),
        source: err.into(),
    };
    match fs::metadata(dir) {
        Ok(md) if !md.is_dir() => return Err(Error::NotADirectory(dir.to_path_buf())),
        Ok(_) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o775);
            return builder.create(dir).map_err(not_writable);
        }
        Err(err) => return Err(not_writable(err)),
    }

    // The directory exists. Check that a file can be written in it.
    let (file, path) = create_temp(dir, "writetest").map_err(not_writable)?;
    drop(file);
    fs::remove_file(&path).map_err(|err| Error::io("remove", &path, err))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names() {
        assert_eq!(make_file_name(0, false), "cq-0.dat");
        assert_eq!(make_file_name(26, true), "cq-1a.dat.gz");
        assert_eq!(make_file_name(-1, false), "cq--1.dat");
        assert_eq!(parse_file_num("cq-1a.dat"), Some(26));
        assert_eq!(parse_file_num("cq-1a.dat.gz"), Some(26));
        assert_eq!(parse_file_num("cq--1.dat"), Some(-1));
        assert_eq!(parse_file_num("cq-.dat"), None);
        assert_eq!(parse_file_num("cq-x.dat"), None);
        assert_eq!(parse_file_num("cq-1.dat.bad"), None);
        assert_eq!(parse_file_num("other-1.dat"), None);
        for n in [0, 1, 255, i64::MAX, -1, i64::MIN] {
            for gz in [false, true] {
                assert_eq!(parse_file_num(&make_file_name(n, gz)), Some(n));
            }
        }
    }

    #[test]
    fn temp_file_names() {
        for name in ["cq-0.dat-42", "cq-2.dat.gz-987654", "cq-a.dat-1"] {
            assert!(is_temp_file_name(name), "{name}");
        }
        for name in [
            "cq-1.dat",
            "cq-1.dat.bad",
            "cq-1.dat-tmp",
            "cq-1.dat-",
            "cq-.dat-1",
            "cq-x.dat-1",
            "other.dat-1",
            "somefile-1",
        ] {
            assert!(!is_temp_file_name(name), "{name}");
        }
        let dir = tempfile::tempdir().unwrap();
        let f = AtomicFile::create(&dir.path().join("cq-1.dat")).unwrap();
        let name = f.temp_path().file_name().unwrap().to_str().unwrap();
        assert!(is_temp_file_name(name), "{name}");
    }

    #[test]
    fn toggle_gzip() {
        assert_eq!(
            toggle_gzip_ext(Path::new("/a/cq-1.dat")),
            Path::new("/a/cq-1.dat.gz")
        );
        assert_eq!(
            toggle_gzip_ext(Path::new("/a/cq-1.dat.gz")),
            Path::new("/a/cq-1.dat")
        );
    }

    #[test]
    fn clean() {
        let cases = [
            ("a/b/../c", "a/c"),
            ("a//b/./c/", "a/b/c"),
            ("/../a", "/a"),
            ("../a", "../a"),
            ("a/..", "."),
            ("", "."),
            ("/", "/"),
        ];
        for (input, want) in cases {
            assert_eq!(clean_path(Path::new(input)), Path::new(want), "{input}");
        }
    }

    #[test]
    fn remove_like_go() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("sub");
        fs::create_dir(&sub).unwrap();
        remove(&sub).unwrap(); // empty directory is removed

        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("f"), b"").unwrap();
        let err = remove(&sub).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DirectoryNotEmpty);

        let err = remove(&dir.path().join("missing")).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
    }

    fn round_trip(items: &[Vec<u8>], gzip: bool) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(make_file_name(1, gzip));
        let mut w = FileWriter::new();
        // Write twice with the same writer to check that its state is reused
        // correctly.
        for _ in 0..2 {
            w.save(&path, items, gzip, false).unwrap();
            let mut dst = VecDeque::new();
            let (n, res) = read_queue_file(&path, 0, usize::MAX, &mut dst);
            assert!(res.is_ok());
            assert_eq!(n, items.iter().map(Vec::len).sum::<usize>());
            assert!(dst.iter().eq(items.iter()));
        }
    }

    #[test]
    fn write_read_round_trip() {
        let mut items: Vec<Vec<u8>> = (0..1000)
            .map(|i| format!("item-{i}").repeat(i % 50).into_bytes())
            .collect();
        items.push(Vec::new());
        // Items larger than the I/O buffer are written directly.
        items.push((0..3 * IO_BUFFER_SIZE).map(|i| (i % 251) as u8).collect());
        items.push(b"last".to_vec());
        round_trip(&items, false);
        round_trip(&items, true);
        round_trip(&[], false);
        round_trip(&[], true);
    }

    #[test]
    fn gzip_output_readable_by_standard_decoder() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cq-1.dat.gz");
        let items = vec![b"hello".to_vec(), b"world".to_vec()];
        FileWriter::new().save(&path, &items, true, false).unwrap();
        let mut data = Vec::new();
        flate2::read::GzDecoder::new(File::open(&path).unwrap())
            .read_to_end(&mut data)
            .unwrap();
        assert_eq!(data, b"\0\0\0\x05hello\0\0\0\x05world");
    }
}
