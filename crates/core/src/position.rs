//! Opaque, order-preserving source positions.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// A source position. Encodings are chosen so that lexicographic byte order equals
/// the source's own ordering, so positions from one source compare with plain `Ord`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Position(#[serde(with = "crate::b64")] Bytes);

const BACKFILL_TAG: &[u8; 2] = b"bf";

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

    /// Backfill position: the tag `bf`, then the reader epoch and a per-epoch counter, both
    /// big-endian. 18 bytes, so it never equals a Postgres position, and ordered by
    /// `(epoch, counter)`.
    pub fn backfill(epoch: u64, counter: u64) -> Self {
        let mut buf = [0u8; 18];
        buf[..2].copy_from_slice(BACKFILL_TAG);
        buf[2..10].copy_from_slice(&epoch.to_be_bytes());
        buf[10..].copy_from_slice(&counter.to_be_bytes());
        Self(Bytes::copy_from_slice(&buf))
    }

    /// Decode a backfill position; `None` if the bytes are not one.
    pub fn as_backfill(&self) -> Option<(u64, u64)> {
        let bytes: &[u8; 18] = self.0.as_ref().try_into().ok()?;
        let rest = bytes.strip_prefix(BACKFILL_TAG)?;
        let (epoch, counter) = rest.split_at(8);
        Some((
            u64::from_be_bytes(epoch.try_into().ok()?),
            u64::from_be_bytes(counter.try_into().ok()?),
        ))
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
/// a backfill position prints as `bf/epoch:counter`; any other encoding prints as `0x` and its hex bytes.
impl std::fmt::Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some((lsn, ordinal)) = self.as_postgres() {
            return write!(f, "{:X}/{:X}:{ordinal}", lsn >> 32, lsn & 0xFFFF_FFFF);
        }
        if let Some((epoch, counter)) = self.as_backfill() {
            return write!(f, "bf/{epoch}:{counter}");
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

    #[test]
    fn backfill_position_is_distinct_and_ordered() {
        let p = Position::backfill(1, 2);
        assert_eq!(p.as_bytes().len(), 18);
        assert_eq!(p.as_backfill(), Some((1, 2)));
        assert_eq!(p.as_postgres(), None);
        assert_eq!(Position::postgres(1, 2).as_backfill(), None);
        assert!(Position::backfill(1, u64::MAX) < Position::backfill(2, 0));
        assert!(Position::backfill(1, 2) < Position::backfill(1, 3));
        assert_eq!(p.to_string(), "bf/1:2");

        let change = |position| crate::Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: crate::SourceId::from("src"),
            namespace: "public".into(),
            table: "t".into(),
            op: crate::Op::Read,
            key: crate::Row(vec![]),
            before: None,
            after: None,
            changed_cols: None,
            schema_version: 1,
            position,
            txn: None,
            origin: crate::Origin::Stream,
            message: None,
            schema: None,
            trace: None,
            route: None,
        };
        assert_ne!(
            change(Position::backfill(1, 2)).idempotency_key(),
            change(Position::postgres(1, 2)).idempotency_key()
        );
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
