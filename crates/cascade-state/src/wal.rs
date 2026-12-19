use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Write};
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

/// Append-only CRC32-checksummed write-ahead log writer.
pub struct WalWriter {
    file: File,
    sync_on_write: bool,
}

impl WalWriter {
    pub fn open(path: impl AsRef<Path>, sync_on_write: bool) -> Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            file,
            sync_on_write,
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
        self.file.write_all(&payload_len_u32.to_le_bytes())?;
        self.file.write_all(&crc.to_le_bytes())?;
        self.file.write_all(&payload)?;

        if self.sync_on_write {
            self.file.sync_data()?;
        }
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
    pub fn replay(path: impl AsRef<Path>) -> Result<Vec<WalRecord>> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(Vec::new());
        }

        let file = File::open(path)?;
        let mut reader = BufReader::new(file);
        let mut records = Vec::new();
        let mut header = [0u8; 8];

        loop {
            match reader.read_exact(&mut header) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e.into()),
            }

            let len_bytes: [u8; 4] = header
                .get(0..4)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| CascadeError::Corruption("WAL header length missing".to_string()))?;
            let crc_bytes: [u8; 4] = header
                .get(4..8)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| CascadeError::Corruption("WAL header CRC missing".to_string()))?;
            let payload_len = u32::from_le_bytes(len_bytes) as usize;
            let expected_crc = u32::from_le_bytes(crc_bytes);

            let mut payload = vec![0u8; payload_len];
            reader
                .read_exact(&mut payload)
                .map_err(|_| CascadeError::Corruption("WAL record payload truncated".to_string()))?;

            let actual_crc = crc32fast::hash(&payload);
            if actual_crc != expected_crc {
                return Err(CascadeError::Corruption(format!(
                    "WAL CRC mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
                )));
            }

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
                OP_PUT => records.push(WalRecord::Put {
                    seq,
                    cf,
                    key,
                    value,
                }),
                OP_DELETE => records.push(WalRecord::Delete { seq, cf, key }),
                other => {
                    return Err(CascadeError::Corruption(format!(
                        "WAL unknown op tag: {other}"
                    )));
                }
            }
        }

        Ok(records)
    }
}
