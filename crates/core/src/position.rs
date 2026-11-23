//! Opaque, order-preserving source positions.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// A source position. Encodings are chosen so that lexicographic byte order equals
/// the source's own ordering, so positions from one source compare with plain `Ord`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Position(#[serde(with = "crate::b64")] Bytes);

impl Position {
    /// Raw encoded bytes.
    pub fn from_bytes(bytes: Bytes) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Postgres position: commit LSN then ordinal within the transaction, both big-endian.
    pub fn postgres(lsn: u64, tx_ordinal: u64) -> Self {
        let mut buf = [0u8; 16];
        buf[..8].copy_from_slice(&lsn.to_be_bytes());
        buf[8..].copy_from_slice(&tx_ordinal.to_be_bytes());
        Self(Bytes::copy_from_slice(&buf))
    }

    /// Decode a Postgres position; `None` if the bytes are not 16 long.
    pub fn as_postgres(&self) -> Option<(u64, u64)> {
        let bytes: &[u8; 16] = self.0.as_ref().try_into().ok()?;
        let (lsn, ord) = bytes.split_at(8);
        Some((
            u64::from_be_bytes(lsn.try_into().ok()?),
            u64::from_be_bytes(ord.try_into().ok()?),
        ))
    }
}

/// A Postgres position (16 bytes) prints as `LSN:ordinal` with the LSN in Postgres' `X/X` form;
/// any other encoding prints as `0x` and its hex bytes.
impl std::fmt::Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some((lsn, ordinal)) = self.as_postgres() {
            return write!(f, "{:X}/{:X}:{ordinal}", lsn >> 32, lsn & 0xFFFF_FFFF);
        }
        f.write_str("0x")?;
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn position_pg_roundtrip() {
        assert_eq!(
            Position::postgres(0x16B3748, 7).as_postgres(),
            Some((0x16B3748, 7))
        );
    }

    #[test]
    fn position_order_explicit_cases() {
        let p = |a, b| Position::postgres(a, b);
        assert!(p(0, 0) < p(0, 1));
        assert!(p(0, 1) < p(1, 0));
        assert!(p(1, 0) < p(u64::MAX, u64::MAX));
    }

    proptest! {
        #[test]
        fn position_order_matches_numeric(a: (u64, u64), b: (u64, u64)) {
            prop_assert_eq!(
                Position::postgres(a.0, a.1).cmp(&Position::postgres(b.0, b.1)),
                a.cmp(&b)
            );
        }
    }
}
