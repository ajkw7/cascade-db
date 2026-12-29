use std::fmt;

use cascade_core::CascadeError;
use serde::{Deserialize, Serialize};

/// A rolling digest of records in their order: 128-bit FNV-1a over the lengths, key and value of
/// each.
///
/// It tells a retry from other input. It is not cryptographic, so it does not stop someone who
/// makes up records on purpose to have the same digest.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ContentDigest(u128);

const FNV_PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013B;

impl ContentDigest {
    /// The digest of no records.
    pub const EMPTY: Self = Self(0x6c62_272e_07bb_0142_62b8_2175_6295_c58d);

    /// The digest once a record follows.
    #[must_use]
    pub fn with_record(self, key: &[u8], value: &[u8]) -> Self {
        self.with_bytes(&(key.len() as u64).to_le_bytes())
            .with_bytes(&(value.len() as u64).to_le_bytes())
            .with_bytes(key)
            .with_bytes(value)
    }

    fn with_bytes(self, bytes: &[u8]) -> Self {
        Self(bytes.iter().fold(self.0, |hash, byte| {
            (hash ^ u128::from(*byte)).wrapping_mul(FNV_PRIME)
        }))
    }

    pub(crate) fn to_le_bytes(self) -> [u8; 16] {
        self.0.to_le_bytes()
    }

    pub(crate) fn from_le_bytes(bytes: [u8; 16]) -> Self {
        Self(u128::from_le_bytes(bytes))
    }
}

impl fmt::Debug for ContentDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

impl From<ContentDigest> for String {
    fn from(digest: ContentDigest) -> Self {
        format!("{digest:?}")
    }
}

impl TryFrom<String> for ContentDigest {
    type Error = CascadeError;

    fn try_from(text: String) -> Result<Self, CascadeError> {
        u128::from_str_radix(&text, 16)
            .map(Self)
            .map_err(|_| CascadeError::Corruption(format!("invalid content digest '{text}'")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digests_stay_the_same() {
        // A published test vector of FNV-1a.
        let a = ContentDigest::EMPTY.with_bytes(b"a");
        assert_eq!(format!("{a:?}"), "d228cb696f1a8caf78912b704e4a8964");
        assert_eq!(ContentDigest::try_from(String::from(a)).ok(), Some(a));

        let of = |key: &str, value: &str| {
            ContentDigest::EMPTY.with_record(key.as_bytes(), value.as_bytes())
        };
        assert_ne!(of("ab", "c"), of("a", "bc"));
    }
}
