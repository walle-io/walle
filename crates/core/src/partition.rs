//! Stable key → partition mapping.

/// Map a group key to a partition in `0..partitions`.
///
/// Stable across platforms and releases: changing it reshuffles every key.
///
/// # Panics
/// If `partitions == 0` (a caller bug).
pub fn partition_for(group_key: &[u8], partitions: u32) -> u32 {
    assert!(partitions > 0, "partition_for: partitions must be > 0");
    let hash = blake3::hash(group_key);
    let mut first = [0u8; 8];
    first.copy_from_slice(&hash.as_bytes()[..8]);
    (u64::from_le_bytes(first) % u64::from(partitions)) as u32
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn partition_golden() {
        // Pinned: changing these reshuffles every key across partitions.
        assert_eq!(partition_for(b"user:1", 16), 14);
        assert_eq!(partition_for(b"", 16), 15);
        assert_eq!(partition_for(b"user:2", 7), 1);
    }

    proptest! {
        #[test]
        fn single_partition_is_zero(key: Vec<u8>) {
            prop_assert_eq!(partition_for(&key, 1), 0);
        }

        #[test]
        fn partition_in_range(key: Vec<u8>, partitions in 1u32..=4096) {
            prop_assert!(partition_for(&key, partitions) < partitions);
        }
    }
}
