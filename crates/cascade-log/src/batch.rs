//! The format of a batch. A batch is written and flushed as a whole, so after a crash only the
//! last one of a partition can be incomplete, and it was not confirmed to anyone.
//!
//! ```text
//! body length: u32 | CRC32 of all that follows: u32 | base offset: u64 | records: u32 | body
//! body: [producer header if records has PRODUCER_FLAG]
//!       (key length: u32 | value length: u32 | key | value) for each record
//! producer header: producer_id_len: u16 | epoch: u64 | base_sequence: u64
//!                  | digest of the producer's earlier records: u128 | producer_id bytes
//! ```
//! All numbers are little-endian.

use cascade_core::{CascadeError, Result};

use crate::{ContentDigest, LogRecord};

pub(crate) const HEADER_LEN: usize = 20;
/// Bytes that each record takes besides its key and value.
pub(crate) const RECORD_OVERHEAD: usize = 8;
/// Largest body of a batch. Readers rely on it to not trust a damaged length.
pub(crate) const MAX_BODY_LEN: usize = 16 * 1024 * 1024;
/// High bit of header `records` field indicating a producer metadata prefix in the body.
pub(crate) const PRODUCER_FLAG: u32 = 1 << 31;
/// Fixed bytes of the producer prefix: `producer_id_len: u16`, `epoch: u64`, `base_sequence: u64`
/// and `digest: u128`.
pub(crate) const PRODUCER_MIN_OVERHEAD: usize = 2 + 8 + 8 + 16;
/// Maximum byte length of a producer identifier.
pub const MAX_PRODUCER_ID_LEN: usize = 128;

/// Producer identity and sequence metadata embedded in an idempotent batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchProducer {
    pub producer_id: String,
    pub epoch: u64,
    pub base_sequence: u64,
    /// Of the records with the sequences 0 to `base_sequence` in this partition and epoch.
    pub digest: ContentDigest,
}

pub(crate) struct Header {
    pub body_len: usize,
    crc: u32,
    pub base_offset: u64,
    pub records: u32,
    pub has_producer: bool,
}

impl Header {
    /// The offset after the last record.
    pub fn end_offset(&self) -> u64 {
        self.base_offset.saturating_add(u64::from(self.records))
    }

    pub fn total_len(&self) -> usize {
        HEADER_LEN + self.body_len
    }
}

/// Validates a producer identifier: 1..=128 ASCII bytes from `[a-zA-Z0-9._:-]`.
pub fn validate_producer_id(id: &str) -> Result<()> {
    let valid_char = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-');
    if id.is_empty() || id.len() > MAX_PRODUCER_ID_LEN || !id.bytes().all(valid_char) {
        return Err(CascadeError::Stream(format!(
            "invalid producer id '{id}': must be 1 to {MAX_PRODUCER_ID_LEN} ASCII characters from [a-zA-Z0-9._:-]"
        )));
    }
    Ok(())
}

fn u16_at(data: &[u8], pos: usize) -> Option<u16> {
    let bytes = data.get(pos..pos.checked_add(2)?)?;
    Some(u16::from_le_bytes(bytes.try_into().ok()?))
}

fn u32_at(data: &[u8], pos: usize) -> Option<u32> {
    let bytes = data.get(pos..pos.checked_add(4)?)?;
    Some(u32::from_le_bytes(bytes.try_into().ok()?))
}

fn u64_at(data: &[u8], pos: usize) -> Option<u64> {
    let bytes = data.get(pos..pos.checked_add(8)?)?;
    Some(u64::from_le_bytes(bytes.try_into().ok()?))
}

/// Reads a header, unless its values are impossible. Its checksum has not been checked then.
pub(crate) fn decode_header(data: &[u8]) -> Option<Header> {
    let raw_records = u32_at(data, 16)?;
    let has_producer = (raw_records & PRODUCER_FLAG) != 0;
    let records = raw_records & !PRODUCER_FLAG;
    let header = Header {
        body_len: u32_at(data, 0)? as usize,
        crc: u32_at(data, 4)?,
        base_offset: u64_at(data, 8)?,
        records,
        has_producer,
    };
    let producer_min = if has_producer {
        PRODUCER_MIN_OVERHEAD + 1
    } else {
        0
    };
    let min_body = (header.records as usize)
        .saturating_mul(RECORD_OVERHEAD)
        .saturating_add(producer_min);
    let possible = header.records > 0
        && header.body_len <= MAX_BODY_LEN
        && header.body_len >= min_body
        && header
            .base_offset
            .checked_add(u64::from(header.records))
            .is_some();
    possible.then_some(header)
}

fn decode_producer_prefix(body: &[u8], records: u32) -> Option<(BatchProducer, &[u8])> {
    let id_len = usize::from(u16_at(body, 0)?);
    if id_len == 0 || id_len > MAX_PRODUCER_ID_LEN {
        return None;
    }
    let epoch = u64_at(body, 2)?;
    let base_sequence = u64_at(body, 10)?;
    let digest = body.get(18..PRODUCER_MIN_OVERHEAD)?.try_into().ok()?;
    base_sequence.checked_add(u64::from(records))?;
    let (id_bytes, rest) = body
        .get(PRODUCER_MIN_OVERHEAD..)?
        .split_at_checked(id_len)?;
    let producer_id = std::str::from_utf8(id_bytes).ok()?;
    validate_producer_id(producer_id).ok()?;
    Some((
        BatchProducer {
            producer_id: producer_id.to_string(),
            epoch,
            base_sequence,
            digest: ContentDigest::from_le_bytes(digest),
        },
        rest,
    ))
}

/// Splits the first record off `body`: its key, its value and the rest.
fn split_record(body: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    let key_len = u32_at(body, 0)? as usize;
    let value_len = u32_at(body, 4)? as usize;
    let (key, rest) = body.get(RECORD_OVERHEAD..)?.split_at_checked(key_len)?;
    let (value, rest) = rest.split_at_checked(value_len)?;
    Some((key, value, rest))
}

/// Reads the header, the producer metadata and the digest after the last record of a producer
/// batch, after verifying its CRC32.
pub(crate) fn decode_producer_only(data: &[u8]) -> Option<(Header, BatchProducer, ContentDigest)> {
    let header = decode_header(data)?;
    let batch = data.get(..header.total_len())?;
    if crc32fast::hash(batch.get(8..)?) != header.crc {
        return None;
    }
    if !header.has_producer {
        return None;
    }
    let body = batch.get(HEADER_LEN..)?;
    let (producer, mut body) = decode_producer_prefix(body, header.records)?;
    let mut digest = producer.digest;
    for _ in 0..header.records {
        let (key, value, rest) = split_record(body)?;
        digest = digest.with_record(key, value);
        body = rest;
    }
    Some((header, producer, digest))
}

/// Reads the batch at the start of `data`, or `None` if there is no complete, undamaged one.
pub(crate) fn decode(data: &[u8]) -> Option<(Header, Vec<LogRecord>)> {
    let header = decode_header(data)?;
    let batch = data.get(..header.total_len())?;
    if crc32fast::hash(batch.get(8..)?) != header.crc {
        return None;
    }
    let mut body = batch.get(HEADER_LEN..)?;
    if header.has_producer {
        let (_, rest) = decode_producer_prefix(body, header.records)?;
        body = rest;
    }
    let mut records = Vec::with_capacity(header.records as usize);
    for i in 0..header.records {
        let (key, value, rest) = split_record(body)?;
        records.push(LogRecord {
            offset: header.base_offset + u64::from(i),
            key: key.to_vec(),
            value: value.to_vec(),
        });
        body = rest;
    }
    body.is_empty().then_some((header, records))
}

fn append_encoded_records<K: AsRef<[u8]>, V: AsRef<[u8]>>(
    out: &mut Vec<u8>,
    records: &[(K, V)],
) -> Result<()> {
    let too_large = || CascadeError::Stream(format!("a batch has more than {MAX_BODY_LEN} bytes"));
    for (key, value) in records {
        let (key, value) = (key.as_ref(), value.as_ref());
        for part in [key, value] {
            let len = u32::try_from(part.len()).map_err(|_| too_large())?;
            out.extend_from_slice(&len.to_le_bytes());
        }
        out.extend_from_slice(key);
        out.extend_from_slice(value);
        if out.len() - HEADER_LEN > MAX_BODY_LEN {
            return Err(too_large());
        }
    }
    Ok(())
}

fn finalize_header(out: &mut [u8], base_offset: u64, raw_records: u32) -> Result<()> {
    let too_large = || CascadeError::Stream(format!("a batch has more than {MAX_BODY_LEN} bytes"));
    let body_len = u32::try_from(out.len() - HEADER_LEN).map_err(|_| too_large())?;
    out[8..16].copy_from_slice(&base_offset.to_le_bytes());
    out[16..20].copy_from_slice(&raw_records.to_le_bytes());
    let crc = crc32fast::hash(&out[8..]);
    out[0..4].copy_from_slice(&body_len.to_le_bytes());
    out[4..8].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

pub(crate) fn encode<K: AsRef<[u8]>, V: AsRef<[u8]>>(
    base_offset: u64,
    records: &[(K, V)],
) -> Result<Vec<u8>> {
    let too_large = || CascadeError::Stream(format!("a batch has more than {MAX_BODY_LEN} bytes"));
    let count = u32::try_from(records.len()).map_err(|_| too_large())?;
    if (count & PRODUCER_FLAG) != 0 {
        return Err(too_large());
    }
    let mut out = vec![0; HEADER_LEN];
    append_encoded_records(&mut out, records)?;
    finalize_header(&mut out, base_offset, count)?;
    Ok(out)
}

pub(crate) fn encode_producer<K: AsRef<[u8]>, V: AsRef<[u8]>>(
    base_offset: u64,
    producer: &BatchProducer,
    records: &[(K, V)],
) -> Result<Vec<u8>> {
    validate_producer_id(&producer.producer_id)?;
    let too_large = || CascadeError::Stream(format!("a batch has more than {MAX_BODY_LEN} bytes"));
    let count = u32::try_from(records.len()).map_err(|_| too_large())?;
    if count == 0 || (count & PRODUCER_FLAG) != 0 {
        return Err(CascadeError::Stream(
            "a producer batch must contain between 1 and 2^31 - 1 records".to_string(),
        ));
    }
    if producer
        .base_sequence
        .checked_add(u64::from(count))
        .is_none()
    {
        return Err(CascadeError::Stream(
            "producer sequence number overflow".to_string(),
        ));
    }
    let id_bytes = producer.producer_id.as_bytes();
    let id_len = u16::try_from(id_bytes.len()).map_err(|_| too_large())?;
    let mut out = vec![0; HEADER_LEN];
    out.extend_from_slice(&id_len.to_le_bytes());
    out.extend_from_slice(&producer.epoch.to_le_bytes());
    out.extend_from_slice(&producer.base_sequence.to_le_bytes());
    out.extend_from_slice(&producer.digest.to_le_bytes());
    out.extend_from_slice(id_bytes);
    append_encoded_records(&mut out, records)?;
    finalize_header(&mut out, base_offset, count | PRODUCER_FLAG)?;
    Ok(out)
}
