use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use cascade_core::{CascadeError, Result};

const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;

/// Single decoded write-ahead log record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WalRecord {
    Put {
        seq: u64,
        cf: String,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        seq: u64,
        cf: String,
        key: Vec<u8>,
    },
}

impl WalRecord {
    fn seq(&self) -> u64 {
        match self {
            Self::Put { seq, .. } | Self::Delete { seq, .. } => *seq,
        }
    }
}

/// Append-only CRC32-checksummed write-ahead log writer.
pub struct WalWriter {
    file: File,
    sync_on_write: bool,
    /// End of the last successful append.
    len: u64,
    /// Set while the file may hold bytes of a failed append past `len`.
    needs_rollback: bool,
    #[cfg(test)]
    fail_next_write: bool,
}

impl WalWriter {
    pub fn open(path: impl AsRef<Path>, sync_on_write: bool) -> Result<Self> {
        // Not opened in append mode: Windows refuses `set_len` on append-only handles.
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)?;
        let len = file.seek(SeekFrom::End(0))?;
        Ok(Self {
            file,
            sync_on_write,
            len,
            needs_rollback: false,
            #[cfg(test)]
            fail_next_write: false,
        })
    }

    pub fn append_put(&mut self, seq: u64, cf: &str, key: &[u8], value: &[u8]) -> Result<()> {
        self.append_frame(OP_PUT, seq, cf.as_bytes(), key, value)
    }

    pub fn append_delete(&mut self, seq: u64, cf: &str, key: &[u8]) -> Result<()> {
        self.append_frame(OP_DELETE, seq, cf.as_bytes(), key, &[])
    }

    fn append_frame(
        &mut self,
        op: u8,
        seq: u64,
        cf: &[u8],
        key: &[u8],
        value: &[u8],
    ) -> Result<()> {
        let cf_len = u16::try_from(cf.len())
            .map_err(|_| CascadeError::State("column family name exceeds u16::MAX".to_string()))?;
        let key_len = u32::try_from(key.len())
            .map_err(|_| CascadeError::State("key exceeds u32::MAX".to_string()))?;
        let val_len = u32::try_from(value.len())
            .map_err(|_| CascadeError::State("value exceeds u32::MAX".to_string()))?;

        let payload_len = 1 + 8 + 2 + 4 + 4 + cf.len() + key.len() + value.len();
        let payload_len_u32 = u32::try_from(payload_len)
            .map_err(|_| CascadeError::State("WAL record exceeds u32::MAX".to_string()))?;

        let mut payload = Vec::with_capacity(payload_len);
        payload.push(op);
        payload.extend_from_slice(&seq.to_le_bytes());
        payload.extend_from_slice(&cf_len.to_le_bytes());
        payload.extend_from_slice(&key_len.to_le_bytes());
        payload.extend_from_slice(&val_len.to_le_bytes());
        payload.extend_from_slice(cf);
        payload.extend_from_slice(key);
        payload.extend_from_slice(value);

        let crc = crc32fast::hash(&payload);
        let mut frame = Vec::with_capacity(8 + payload.len());
        frame.extend_from_slice(&payload_len_u32.to_le_bytes());
        frame.extend_from_slice(&crc.to_le_bytes());
        frame.extend_from_slice(&payload);

        if self.needs_rollback {
            self.rollback()?;
        }
        if let Err(err) = self.write_frame(&frame) {
            // Left in place, the partial record would make later ones unreadable.
            self.needs_rollback = true;
            let _ = self.rollback();
            return Err(err);
        }
        self.len += frame.len() as u64;
        Ok(())
    }

    fn write_frame(&mut self, frame: &[u8]) -> Result<()> {
        #[cfg(test)]
        if std::mem::take(&mut self.fail_next_write) {
            self.file.write_all(frame.split_at(frame.len() / 2).0)?;
            return Err(std::io::Error::other("injected write failure").into());
        }
        self.file.write_all(frame)?;
        if self.sync_on_write {
            self.file.sync_data()?;
        }
        Ok(())
    }

    /// Cuts the file back to the last successful append.
    fn rollback(&mut self) -> Result<()> {
        self.file.set_len(self.len)?;
        self.file.seek(SeekFrom::Start(self.len))?;
        if self.sync_on_write {
            self.file.sync_data()?;
        }
        self.needs_rollback = false;
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        self.file.flush()?;
        self.file.sync_data()?;
        Ok(())
    }
}

/// Write-ahead log reader verifying CRC32 checksums on every record.
pub struct WalReader;

impl WalReader {
    /// Reads all records from `path`.
    ///
    /// An incomplete or damaged final record is a write torn by a crash: it is cut off the
    /// file so that later appends stay readable. Damage before that is an error.
    pub fn replay(path: impl AsRef<Path>) -> Result<Vec<WalRecord>> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(Vec::new());
        }

        let data = std::fs::read(path)?;
        let mut rest = data.as_slice();
        let mut records: Vec<WalRecord> = Vec::new();

        while !rest.is_empty() {
            if let Some((record, tail)) = read_record(rest) {
                records.push(record?);
                rest = tail;
                continue;
            }
            let next_seq = records.last().map_or(0, |r| r.seq() + 1);
            if !is_torn_tail(rest, next_seq) {
                return Err(CascadeError::Corruption(format!(
                    "damaged WAL record at offset {}",
                    data.len() - rest.len()
                )));
            }
            let file = OpenOptions::new().write(true).open(path)?;
            file.set_len((data.len() - rest.len()) as u64)?;
            file.sync_data()?;
            break;
        }

        Ok(records)
    }
}

/// Splits `buf` into a frame's payload, its expected CRC, and the bytes after it.
/// Returns `None` if the frame does not fit in `buf`.
fn split_frame(buf: &[u8]) -> Option<(&[u8], u32, &[u8])> {
    let (len, rest) = buf.split_first_chunk::<4>()?;
    let (crc, rest) = rest.split_first_chunk::<4>()?;
    let (payload, rest) = rest.split_at_checked(u32::from_le_bytes(*len) as usize)?;
    Some((payload, u32::from_le_bytes(*crc), rest))
}

/// Reads the record at the start of `buf`, or returns `None` if it is incomplete or fails
/// its CRC. The inner error reports a payload that is malformed despite a valid CRC.
fn read_record(buf: &[u8]) -> Option<(Result<WalRecord>, &[u8])> {
    let (payload, crc, rest) = split_frame(buf)?;
    if payload.is_empty() || crc32fast::hash(payload) != crc {
        return None;
    }
    Some((decode_payload(payload), rest))
}

/// Decides whether the bad record at the start of `buf` is the log's final one.
fn is_torn_tail(buf: &[u8], next_seq: u64) -> bool {
    match split_frame(buf) {
        // File systems can also leave a zero-filled tail after power loss.
        Some((_, _, rest)) => rest.is_empty() || buf.iter().all(|&b| b == 0),
        // The record runs past the end, unless a damaged length hides later records.
        None => !(1..buf.len()).any(|start| {
            let tail = buf.get(start..).unwrap_or_default();
            split_frame(tail).is_some_and(|(payload, crc, _)| {
                decode_payload(payload).is_ok_and(|r| r.seq() >= next_seq)
                    && crc32fast::hash(payload) == crc
            })
        }),
    }
}

fn decode_payload(payload: &[u8]) -> Result<WalRecord> {
    if payload.len() < 19 {
        return Err(CascadeError::Corruption(
            "WAL payload shorter than minimum header".to_string(),
        ));
    }
    let op = *payload
        .first()
        .ok_or_else(|| CascadeError::Corruption("WAL op missing".to_string()))?;
    let seq = u64::from_le_bytes(
        payload
            .get(1..9)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| CascadeError::Corruption("WAL seq missing".to_string()))?,
    );
    let cf_len = u16::from_le_bytes(
        payload
            .get(9..11)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| CascadeError::Corruption("WAL cf_len missing".to_string()))?,
    ) as usize;
    let key_len = u32::from_le_bytes(
        payload
            .get(11..15)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| CascadeError::Corruption("WAL key_len missing".to_string()))?,
    ) as usize;
    let val_len = u32::from_le_bytes(
        payload
            .get(15..19)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| CascadeError::Corruption("WAL val_len missing".to_string()))?,
    ) as usize;

    let expected_total = 19usize
        .saturating_add(cf_len)
        .saturating_add(key_len)
        .saturating_add(val_len);
    if payload.len() != expected_total {
        return Err(CascadeError::Corruption(
            "WAL record field lengths do not match payload size".to_string(),
        ));
    }

    let cf_start = 19;
    let key_start = cf_start + cf_len;
    let val_start = key_start + key_len;

    let cf_bytes = payload
        .get(cf_start..key_start)
        .ok_or_else(|| CascadeError::Corruption("WAL cf slice out of bounds".to_string()))?;
    let cf = std::str::from_utf8(cf_bytes)
        .map_err(|_| CascadeError::Corruption("WAL cf name invalid UTF-8".to_string()))?
        .to_string();
    let key = payload
        .get(key_start..val_start)
        .ok_or_else(|| CascadeError::Corruption("WAL key slice out of bounds".to_string()))?
        .to_vec();
    let value = payload
        .get(val_start..val_start + val_len)
        .ok_or_else(|| CascadeError::Corruption("WAL val slice out of bounds".to_string()))?
        .to_vec();

    match op {
        OP_PUT => Ok(WalRecord::Put {
            seq,
            cf,
            key,
            value,
        }),
        OP_DELETE => Ok(WalRecord::Delete { seq, cf, key }),
        other => Err(CascadeError::Corruption(format!(
            "WAL unknown op tag: {other}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_append_leaves_the_log_readable() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("test.wal");
        let mut wal = WalWriter::open(&path, true)?;
        wal.append_put(1, "cf", b"a", b"1")?;
        wal.fail_next_write = true;
        assert!(wal.append_put(2, "cf", b"failed", b"2").is_err());
        wal.append_put(3, "cf", b"b", b"3")?;
        drop(wal);

        // Reopening continues at the end of the file.
        let mut wal = WalWriter::open(&path, true)?;
        wal.append_put(4, "cf", b"c", b"4")?;
        drop(wal);
        let seqs: Vec<u64> = WalReader::replay(&path)?
            .iter()
            .map(WalRecord::seq)
            .collect();
        assert_eq!(seqs, [1, 3, 4]);
        Ok(())
    }
}
