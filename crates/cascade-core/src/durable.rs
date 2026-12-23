//! Helpers for files that must survive a power loss.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;

use crate::error::Result;

/// Writes `data` to `path` and flushes it to disk.
pub fn write_and_sync(path: &Path, data: &[u8]) -> Result<()> {
    let mut f = File::create(path)?;
    f.write_all(data)?;
    f.sync_all()?;
    Ok(())
}

/// Flushes an already written file to disk.
pub fn sync_file(path: &Path) -> Result<()> {
    // Windows only flushes files that are open for writing.
    OpenOptions::new().write(true).open(path)?.sync_all()?;
    Ok(())
}

/// Makes files created in, or renamed into, `dir` survive a power loss.
///
/// Windows cannot flush a directory this way. NTFS journals changes to directories in order
/// instead: the latest ones may be lost, but none is left half done.
pub fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Replaces `path` with `data`, so that a crash leaves either the old or the new content.
pub fn replace_and_sync(path: &Path, data: &[u8]) -> Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = Path::new(&tmp);
    write_and_sync(tmp, data)?;
    // Also overwrites an existing file on Windows.
    std::fs::rename(tmp, path)?;
    if let Some(dir) = path.parent() {
        sync_dir(dir)?;
    }
    Ok(())
}
