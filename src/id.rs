//! Monotonic 64-bit sequence ID generator for queue ordering and creation tie-breaking.
//!
//! Produces positive `i64` identifiers compatible with standard `BIGINT NOT NULL` primary keys
//! without relying on database `AUTO_INCREMENT` sequences. Each process initializes a random
//! 13-bit node identifier so concurrent workers across pods do not collide on queue primary keys.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Custom epoch: 2025-01-01T00:00:00Z in milliseconds since UNIX_EPOCH.
const CUSTOM_EPOCH_MILLIS: u64 = 1_735_689_600_000;

/// Bits reserved for the per-process random node identifier (8,192 distinct slots).
const NODE_BITS: u32 = 13;
const NODE_MASK: i64 = (1 << NODE_BITS) - 1;

/// Bits reserved for the intra-millisecond monotonic sequence counter (512 IDs/ms per process).
const SEQ_BITS: u32 = 9;
const MAX_SLOT: i64 = (i64::MAX >> NODE_BITS) - 1;
const MAX_MILLIS_OFFSET: u64 = (MAX_SLOT >> SEQ_BITS) as u64;

static LAST_SLOT: AtomicI64 = AtomicI64::new(0);
static LAST_WALL_MS: AtomicI64 = AtomicI64::new(0);
static PROCESS_NODE_ID: OnceLock<i64> = OnceLock::new();

fn process_node_id() -> i64 {
    *PROCESS_NODE_ID.get_or_init(|| {
        let bytes = *uuid::Uuid::new_v4().as_bytes();
        let raw = u16::from_le_bytes([bytes[0], bytes[1]]) as i64;
        raw & NODE_MASK
    })
}

/// Returns a monotonic wall-clock timestamp in milliseconds since Unix epoch.
///
/// Clamped so small backward NTP adjustments within a process never move `now_millis()` backward.
pub(crate) fn now_millis() -> i64 {
    let raw_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0);

    let mut prev = LAST_WALL_MS.load(Ordering::Relaxed);
    loop {
        let clamped = raw_ms.max(prev);
        match LAST_WALL_MS.compare_exchange_weak(prev, clamped, Ordering::SeqCst, Ordering::Relaxed)
        {
            Ok(_) => return clamped,
            Err(actual) => prev = actual,
        }
    }
}

/// Computes `now_millis() + duration` with saturating `i64` arithmetic.
pub(crate) fn timestamp_after(duration: std::time::Duration) -> i64 {
    let delta = duration.as_millis().min(i64::MAX as u128) as i64;
    now_millis().saturating_add(delta)
}

/// Computes `base_ms + duration` with saturating `i64` arithmetic.
pub(crate) fn offset_millis(base_ms: i64, duration: std::time::Duration) -> i64 {
    let delta = duration.as_millis().min(i64::MAX as u128) as i64;
    base_ms.saturating_add(delta)
}

fn compose_seq_id(slot: i64, node_id: i64) -> i64 {
    (slot << NODE_BITS) | (node_id & NODE_MASK)
}

/// Generates a strictly increasing positive `i64` suitable for `BIGINT NOT NULL` primary keys.
///
/// Layout (63 usable positive bits):
/// - Upper 41 bits: milliseconds since 2025-01-01 UTC (~69.7 years of range)
/// - Middle 9 bits: monotonic intra-millisecond sequence counter (512 IDs/ms per process before
///   borrowing the next millisecond slot)
/// - Lower 13 bits: random per-process node identifier to prevent cross-pod primary-key collisions
pub(crate) fn next_seq_id() -> i64 {
    let raw_millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(CUSTOM_EPOCH_MILLIS);

    let millis_offset = raw_millis
        .saturating_sub(CUSTOM_EPOCH_MILLIS)
        .min(MAX_MILLIS_OFFSET) as i64;
    let candidate_slot = (millis_offset << SEQ_BITS).max(1);

    let mut prev = LAST_SLOT.load(Ordering::Relaxed);
    let slot = loop {
        let next = if candidate_slot > prev {
            candidate_slot
        } else {
            prev.saturating_add(1).min(MAX_SLOT)
        };
        match LAST_SLOT.compare_exchange_weak(prev, next, Ordering::SeqCst, Ordering::Relaxed) {
            Ok(_) => break next,
            Err(actual) => prev = actual,
        }
    };

    compose_seq_id(slot, process_node_id())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seq_ids_are_positive_and_strictly_monotonic() {
        let mut prev = 0;
        for _ in 0..10_000 {
            let id = next_seq_id();
            assert!(id > prev, "expected {id} > {prev}");
            prev = id;
        }
    }

    #[test]
    fn distinct_nodes_do_not_collide_at_same_slot() {
        let a = compose_seq_id(123_456, 7);
        let b = compose_seq_id(123_456, 8);
        assert!(a > 0 && b > 0);
        assert_ne!(a, b);
    }

    #[test]
    fn now_millis_is_monotonic() {
        let a = now_millis();
        let b = now_millis();
        assert!(b >= a);
    }
}
