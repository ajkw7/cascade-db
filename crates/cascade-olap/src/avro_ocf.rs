//! Pure-Rust, iterative, zero-`unsafe` Apache Avro 1.11 Object Container File (OCF)
//! writer and reader for Iceberg v2 manifests and manifest lists.

use std::collections::BTreeMap;

use cascade_core::{CascadeError, Result};

/// Avro Object Container File magic header (`Obj\x01`).
pub const AVRO_OCF_MAGIC: [u8; 4] = [b'O', b'b', b'j', 0x01];

/// Maximum number of blocks/items allowed in iterative loops (defensive bound).
const MAX_AVRO_ITEMS: usize = 1_000_000;

/// Maximum varint bytes for a 64-bit zigzag integer.
const MAX_VARINT_BYTES: usize = 10;

/// Deterministic 16-byte sync marker derived without external RNG dependencies.
pub fn deterministic_sync_marker(seed: &str) -> [u8; 16] {
    let mut a: u64 = 0xcbf2_9ce4_8422_2325;
    let mut b: u64 = 0x9e37_79b9_7f4a_7c15;
    for byte in seed.as_bytes() {
        a ^= u64::from(*byte);
        a = a.wrapping_mul(0x100_0000_01b3);
        b = b.wrapping_add(u64::from(*byte));
        b = b.rotate_left(13).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    }
    let mut marker = [0u8; 16];
    marker[..8].copy_from_slice(&a.to_le_bytes());
    marker[8..].copy_from_slice(&b.to_le_bytes());
    marker
}

/// Binary Avro encoder for record payloads and header metadata.
#[derive(Clone, Debug, Default)]
pub struct AvroEncoder {
    buf: Vec<u8>,
}

impl AvroEncoder {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.buf
    }

    pub fn write_bool(&mut self, v: bool) {
        self.buf.push(u8::from(v));
    }

    pub fn write_i32(&mut self, v: i32) {
        let zigzag = ((v << 1) ^ (v >> 31)) as u32;
        self.write_varuint64(u64::from(zigzag));
    }

    pub fn write_i64(&mut self, v: i64) {
        let zigzag = ((v << 1) ^ (v >> 63)) as u64;
        self.write_varuint64(zigzag);
    }

    pub fn write_union_index(&mut self, idx: i32) {
        self.write_i32(idx);
    }

    pub fn write_fixed(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn write_bytes(&mut self, bytes: &[u8]) {
        self.write_i64(bytes.len() as i64);
        self.buf.extend_from_slice(bytes);
    }

    pub fn write_string(&mut self, s: &str) {
        self.write_bytes(s.as_bytes());
    }

    pub fn write_raw(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn write_opt_i32(&mut self, v: Option<i32>) {
        match v {
            None => self.write_union_index(0),
            Some(x) => {
                self.write_union_index(1);
                self.write_i32(x);
            }
        }
    }

    pub fn write_opt_i64(&mut self, v: Option<i64>) {
        match v {
            None => self.write_union_index(0),
            Some(x) => {
                self.write_union_index(1);
                self.write_i64(x);
            }
        }
    }

    pub fn write_opt_string(&mut self, v: Option<&str>) {
        match v {
            None => self.write_union_index(0),
            Some(s) => {
                self.write_union_index(1);
                self.write_string(s);
            }
        }
    }

    pub fn write_array<T, F>(&mut self, items: &[T], mut encode_item: F)
    where
        F: FnMut(&mut Self, &T),
    {
        if !items.is_empty() {
            self.write_i64(items.len() as i64);
            for item in items {
                encode_item(self, item);
            }
        }
        self.write_i64(0);
    }

    pub fn write_map<V, F>(&mut self, entries: &BTreeMap<String, V>, mut encode_val: F)
    where
        F: FnMut(&mut Self, &V),
    {
        if !entries.is_empty() {
            self.write_i64(entries.len() as i64);
            for (k, v) in entries {
                self.write_string(k);
                encode_val(self, v);
            }
        }
        self.write_i64(0);
    }

    fn write_varuint64(&mut self, mut n: u64) {
        for _ in 0..MAX_VARINT_BYTES {
            let mut b = (n & 0x7f) as u8;
            n >>= 7;
            if n != 0 {
                b |= 0x80;
            }
            self.buf.push(b);
            if n == 0 {
                return;
            }
        }
    }
}

/// Serializes an Avro 1.11 Object Container File containing `record_count` encoded records.
pub fn write_ocf(
    schema_json: &str,
    extra_meta: &BTreeMap<String, Vec<u8>>,
    sync_marker: [u8; 16],
    record_count: usize,
    records_payload: &[u8],
) -> Vec<u8> {
    let mut enc = AvroEncoder::new();
    enc.write_fixed(&AVRO_OCF_MAGIC);

    let mut meta = extra_meta.clone();
    meta.insert("avro.schema".to_string(), schema_json.as_bytes().to_vec());
    meta.insert("avro.codec".to_string(), b"null".to_vec());
    enc.write_map(&meta, |e, v| e.write_bytes(v));
    enc.write_fixed(&sync_marker);

    if record_count > 0 {
        enc.write_i64(record_count as i64);
        enc.write_i64(records_payload.len() as i64);
        enc.write_raw(records_payload);
        enc.write_fixed(&sync_marker);
    }
    enc.into_bytes()
}

/// Binary Avro decoder over a borrowed byte slice.
pub struct AvroDecoder<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> AvroDecoder<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub fn is_eof(&self) -> bool {
        self.pos >= self.buf.len()
    }

    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub fn read_fixed(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| CascadeError::Corruption("Avro cursor overflow".to_string()))?;
        let slice = self.buf.get(self.pos..end).ok_or_else(|| {
            CascadeError::Corruption(format!(
                "truncated Avro data: need {len} bytes at {}, total {}",
                self.pos,
                self.buf.len()
            ))
        })?;
        self.pos = end;
        Ok(slice)
    }

    pub fn read_bool(&mut self) -> Result<bool> {
        let b = self.read_fixed(1)?[0];
        Ok(b != 0)
    }

    pub fn read_i32(&mut self) -> Result<i32> {
        let z = self.read_varuint64()?;
        if z > u64::from(u32::MAX) {
            return Err(CascadeError::Corruption(
                "Avro int varint exceeds 32 bits".to_string(),
            ));
        }
        let u = z as u32;
        Ok(((u >> 1) as i32) ^ (-((u & 1) as i32)))
    }

    pub fn read_i64(&mut self) -> Result<i64> {
        let u = self.read_varuint64()?;
        Ok(((u >> 1) as i64) ^ (-((u & 1) as i64)))
    }

    pub fn read_union_index(&mut self) -> Result<i32> {
        self.read_i32()
    }

    pub fn read_bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.read_i64()?;
        if len < 0 {
            return Err(CascadeError::Corruption(format!(
                "negative Avro bytes length {len}"
            )));
        }
        Ok(self.read_fixed(len as usize)?.to_vec())
    }

    pub fn read_string(&mut self) -> Result<String> {
        let raw = self.read_bytes()?;
        String::from_utf8(raw)
            .map_err(|e| CascadeError::Corruption(format!("invalid UTF-8 in Avro string: {e}")))
    }

    pub fn read_opt_i32(&mut self) -> Result<Option<i32>> {
        match self.read_union_index()? {
            0 => Ok(None),
            1 => self.read_i32().map(Some),
            other => Err(CascadeError::Corruption(format!(
                "invalid Avro optional int union index {other}"
            ))),
        }
    }

    pub fn read_opt_i64(&mut self) -> Result<Option<i64>> {
        match self.read_union_index()? {
            0 => Ok(None),
            1 => self.read_i64().map(Some),
            other => Err(CascadeError::Corruption(format!(
                "invalid Avro optional long union index {other}"
            ))),
        }
    }

    pub fn read_opt_string(&mut self) -> Result<Option<String>> {
        match self.read_union_index()? {
            0 => Ok(None),
            1 => self.read_string().map(Some),
            other => Err(CascadeError::Corruption(format!(
                "invalid Avro optional string union index {other}"
            ))),
        }
    }

    pub fn read_array<T, F>(&mut self, mut decode_item: F) -> Result<Vec<T>>
    where
        F: FnMut(&mut Self) -> Result<T>,
    {
        let mut out = Vec::new();
        for _ in 0..MAX_AVRO_ITEMS {
            let mut count = self.read_i64()?;
            if count == 0 {
                return Ok(out);
            }
            if count < 0 {
                count = count.saturating_neg();
                let _byte_size = self.read_i64()?;
            }
            for _ in 0..count {
                if out.len() >= MAX_AVRO_ITEMS {
                    return Err(CascadeError::Corruption(
                        "Avro array exceeded maximum item bound".to_string(),
                    ));
                }
                out.push(decode_item(self)?);
            }
        }
        Err(CascadeError::Corruption(
            "Avro array exceeded maximum block count".to_string(),
        ))
    }

    pub fn read_map<V, F>(&mut self, mut decode_val: F) -> Result<BTreeMap<String, V>>
    where
        F: FnMut(&mut Self) -> Result<V>,
    {
        let mut out = BTreeMap::new();
        for _ in 0..MAX_AVRO_ITEMS {
            let mut count = self.read_i64()?;
            if count == 0 {
                return Ok(out);
            }
            if count < 0 {
                count = count.saturating_neg();
                let _byte_size = self.read_i64()?;
            }
            for _ in 0..count {
                if out.len() >= MAX_AVRO_ITEMS {
                    return Err(CascadeError::Corruption(
                        "Avro map exceeded maximum item bound".to_string(),
                    ));
                }
                let k = self.read_string()?;
                let v = decode_val(self)?;
                out.insert(k, v);
            }
        }
        Err(CascadeError::Corruption(
            "Avro map exceeded maximum block count".to_string(),
        ))
    }

    fn read_varuint64(&mut self) -> Result<u64> {
        let mut result = 0u64;
        let mut shift = 0u32;
        for _ in 0..MAX_VARINT_BYTES {
            let byte = self.read_fixed(1)?[0];
            result |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(result);
            }
            shift += 7;
        }
        Err(CascadeError::Corruption(
            "Avro varint exceeded 10 bytes".to_string(),
        ))
    }
}

/// Decoded block inside an Avro Object Container File.
#[derive(Clone, Debug)]
pub struct AvroOcfBlock {
    pub object_count: usize,
    pub data: Vec<u8>,
}

/// Parsed Avro 1.11 Object Container File (codec `"null"`).
#[derive(Clone, Debug)]
pub struct AvroOcfFile {
    pub metadata: BTreeMap<String, Vec<u8>>,
    pub sync_marker: [u8; 16],
    pub blocks: Vec<AvroOcfBlock>,
}

impl AvroOcfFile {
    pub fn schema_json(&self) -> Result<&str> {
        let bytes = self.metadata.get("avro.schema").ok_or_else(|| {
            CascadeError::Corruption("Avro OCF missing 'avro.schema' metadata".to_string())
        })?;
        std::str::from_utf8(bytes)
            .map_err(|e| CascadeError::Corruption(format!("invalid UTF-8 in avro.schema: {e}")))
    }

    pub fn read(bytes: &[u8]) -> Result<Self> {
        let mut dec = AvroDecoder::new(bytes);
        let magic = dec.read_fixed(4)?;
        if magic != AVRO_OCF_MAGIC {
            return Err(CascadeError::Corruption(
                "invalid Avro OCF magic header".to_string(),
            ));
        }
        let metadata = dec.read_map(AvroDecoder::read_bytes)?;
        if let Some(codec) = metadata.get("avro.codec")
            && codec != b"null"
        {
            return Err(CascadeError::Corruption(format!(
                "unsupported Avro OCF codec '{}'",
                String::from_utf8_lossy(codec)
            )));
        }
        let sync_slice = dec.read_fixed(16)?;
        let mut sync_marker = [0u8; 16];
        sync_marker.copy_from_slice(sync_slice);

        let mut blocks = Vec::new();
        for _ in 0..MAX_AVRO_ITEMS {
            if dec.is_eof() {
                break;
            }
            let obj_count = dec.read_i64()?;
            let byte_count = dec.read_i64()?;
            if obj_count < 0 || byte_count < 0 {
                return Err(CascadeError::Corruption(
                    "negative block count or size in Avro OCF".to_string(),
                ));
            }
            let data = dec.read_fixed(byte_count as usize)?.to_vec();
            let block_sync = dec.read_fixed(16)?;
            if block_sync != sync_marker {
                return Err(CascadeError::Corruption(
                    "Avro OCF block sync marker mismatch".to_string(),
                ));
            }
            blocks.push(AvroOcfBlock {
                object_count: obj_count as usize,
                data,
            });
        }

        Ok(Self {
            metadata,
            sync_marker,
            blocks,
        })
    }
}
