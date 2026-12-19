use cascade_core::{CascadeError, Result};

/// Space-efficient probabilistic set membership filter using Kirsch-Mitzenmacher double hashing.
#[derive(Clone, Debug)]
pub struct BloomFilter {
    bits: Vec<u8>,
    num_bits: u64,
    num_hashes: u32,
}

impl BloomFilter {
    /// Creates a new Bloom filter sized for `expected_keys` at `bits_per_key`.
    pub fn new(expected_keys: usize, bits_per_key: usize) -> Self {
        let bits_per_key = bits_per_key.max(1);
        let num_bits = (expected_keys.max(1) * bits_per_key).max(64) as u64;
        let num_bytes = num_bits.div_ceil(8) as usize;
        // Optimal k = (m/n) * ln(2) ~= bits_per_key * 0.693
        let num_hashes = ((bits_per_key as f64) * std::f64::consts::LN_2)
            .round()
            .clamp(1.0, 30.0) as u32;
        Self {
            bits: vec![0u8; num_bytes],
            num_bits,
            num_hashes,
        }
    }

    pub fn insert(&mut self, key: &[u8]) {
        let (h1, h2) = hash_pair(key);
        for i in 0..self.num_hashes {
            let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
            let bit_idx = (combined % self.num_bits) as usize;
            if let Some(byte) = self.bits.get_mut(bit_idx / 8) {
                *byte |= 1u8 << (bit_idx % 8);
            }
        }
    }

    pub fn may_contain(&self, key: &[u8]) -> bool {
        if self.num_bits == 0 || self.bits.is_empty() {
            return true;
        }
        let (h1, h2) = hash_pair(key);
        for i in 0..self.num_hashes {
            let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
            let bit_idx = (combined % self.num_bits) as usize;
            match self.bits.get(bit_idx / 8) {
                Some(byte) if (*byte & (1u8 << (bit_idx % 8))) != 0 => {}
                _ => return false,
            }
        }
        true
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(12 + self.bits.len());
        out.extend_from_slice(&self.num_bits.to_le_bytes());
        out.extend_from_slice(&self.num_hashes.to_le_bytes());
        out.extend_from_slice(&self.bits);
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 12 {
            return Err(CascadeError::Corruption(
                "bloom filter section truncated".to_string(),
            ));
        }
        let num_bits_bytes: [u8; 8] = bytes
            .get(0..8)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| CascadeError::Corruption("bloom num_bits missing".to_string()))?;
        let num_hashes_bytes: [u8; 4] = bytes
            .get(8..12)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| CascadeError::Corruption("bloom num_hashes missing".to_string()))?;
        let num_bits = u64::from_le_bytes(num_bits_bytes);
        let num_hashes = u32::from_le_bytes(num_hashes_bytes);
        let bits = bytes.get(12..).unwrap_or_default().to_vec();
        let expected_bytes = num_bits.div_ceil(8) as usize;
        if bits.len() != expected_bytes {
            return Err(CascadeError::Corruption(format!(
                "bloom filter byte length mismatch: expected {expected_bytes}, got {}",
                bits.len()
            )));
        }
        Ok(Self {
            bits,
            num_bits,
            num_hashes,
        })
    }
}

fn fnv1a_64(seed: u64, data: &[u8]) -> u64 {
    let mut hash = seed;
    for &b in data {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn hash_pair(key: &[u8]) -> (u64, u64) {
    let h1 = splitmix64(fnv1a_64(0xcbf2_9ce4_8422_2325, key));
    let h2 = splitmix64(fnv1a_64(0x8422_2325_cbf2_9ce4, key)) | 1;
    (h1, h2)
}
