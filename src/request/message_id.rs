//! Opaque request-response [`MessageId`].
//!
//! # S27 Tournament Lock (`Candidate A: SlotGen64`)
//!
//! Empirical 5-scenario tournament (`benches/message_id_tournament.rs`, archived
//! in `performance/s27_results/message_id_tournament_raw.json`):
//! - **A (`SlotGen64`)**: **74.50 Mops/s** geomean (`11.5–16.4 ns/op`, 8 bytes) —
//!   **+427.3%** faster than D (14.13 Mops/s) and **+63.1%** faster than E
//!   (45.66 Mops/s, 16 bytes / +8B wire overhead).
//!
//! Per SPEC §5.2's 10% decision rule, **Candidate A (`SlotGen64`)** is locked as
//! the sole production representation:
//!
//! ```text
//! Bits  0..26 (26 bits): slab slot index   (up to 67,108,863 concurrent slots/shard)
//! Bits 26..32 ( 6 bits): shard index       (0..=63; 0 for single-table endpoints,
//!                                           direct O(1) shard routing for AsyncClient)
//! Bits 32..64 (32 bits): generation        (1..=u32::MAX, strictly non-zero so
//!                                           MessageId::NONE == 0 never collides)
//! ```

use std::fmt;

/// Maximum slot index encodable in the 26-bit slot field (`67,108,863`).
pub(crate) const MAX_SLOT_INDEX: u32 = (1u32 << 26) - 1;
/// Mask for the 26-bit slab slot index.
const SLOT_MASK: u64 = (1u64 << 26) - 1;
/// Bit shift for the 6-bit shard index (`0..=63`).
const SHARD_SHIFT: u32 = 26;
/// Mask for the 6-bit shard index after shifting right.
const SHARD_MASK: u64 = 0x3F;
/// Bit shift for the 32-bit non-zero generation counter.
const GEN_SHIFT: u32 = 32;

/// Opaque 8-byte request correlation identifier.
///
/// # Example
///
/// ```
/// use raf::MessageId;
///
/// let none = MessageId::NONE;
/// assert!(none.is_none());
/// assert_eq!(none.to_string(), "mid#none");
/// assert_eq!(MessageId::default(), MessageId::NONE);
/// ```
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
#[repr(transparent)]
pub struct MessageId(pub(crate) u64);

impl MessageId {
    /// Sentinel value for one-way messages carrying no request correlation ID.
    pub const NONE: Self = Self(0);

    /// Packs `(slot, shard, generation)` into a non-zero 64-bit [`MessageId`].
    #[inline]
    pub(crate) const fn pack(slot: u32, shard: u8, generation: u32) -> Self {
        debug_assert!(slot <= MAX_SLOT_INDEX);
        debug_assert!(shard < 64);
        debug_assert!(generation > 0);
        let raw = ((generation as u64) << GEN_SHIFT)
            | (((shard as u64) & SHARD_MASK) << SHARD_SHIFT)
            | ((slot as u64) & SLOT_MASK);
        Self(raw)
    }

    /// Extracts the 26-bit slab slot index.
    #[inline]
    pub(crate) const fn slot_index(self) -> usize {
        (self.0 & SLOT_MASK) as usize
    }

    /// Extracts the 6-bit shard index (`0..=63`).
    #[inline]
    pub(crate) const fn shard_index(self) -> usize {
        ((self.0 >> SHARD_SHIFT) & SHARD_MASK) as usize
    }

    /// Extracts the 32-bit generation tag (`0` only for [`MessageId::NONE`]).
    #[inline]
    pub(crate) const fn generation(self) -> u32 {
        (self.0 >> GEN_SHIFT) as u32
    }

    /// Creates a `MessageId` from a raw `u64` (internal wire/service decoding).
    #[allow(dead_code)]
    #[inline]
    pub(crate) const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the raw 64-bit wire representation (exact 8-byte frame offset).
    #[allow(dead_code)]
    #[inline]
    pub(crate) const fn as_raw(self) -> u64 {
        self.0
    }

    /// Returns `true` if this is the sentinel [`MessageId::NONE`].
    #[inline]
    pub const fn is_none(self) -> bool {
        self.0 == 0
    }
}

impl fmt::Display for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 == 0 {
            f.write_str("mid#none")
        } else {
            write!(f, "mid#{}", self.0)
        }
    }
}
