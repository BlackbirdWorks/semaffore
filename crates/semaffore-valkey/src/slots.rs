//! The hash slots of a cluster and the commands grouped by slot.

use std::collections::BTreeMap;

use super::SLOTS;

/// CRC16 (XMODEM) of the cluster key hashing.
fn crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for byte in data {
        crc ^= u16::from(*byte) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 == 0 {
                crc << 1
            } else {
                (crc << 1) ^ 0x1021
            };
        }
    }
    crc
}

/// The hash slot of a key: only the part inside the first non-empty `{...}` counts.
#[must_use]
pub fn slot_of(key: &str) -> u16 {
    let bytes = key.as_bytes();
    let tagged = memchr::memchr(b'{', bytes)
        .and_then(|open| {
            let rest = bytes.get(open.checked_add(1)?..)?;
            let close = memchr::memchr(b'}', rest)?;
            rest.get(..close)
        })
        .filter(|tag| !tag.is_empty())
        .unwrap_or(bytes);
    crc16(tagged) % SLOTS
}

/// The commands of the start check split by the hash slot of their key, in the order of the slots.
///
/// A transaction on a cluster holds the keys of one slot only, as the lookups send them. A command with no key goes
/// with slot 0.
#[must_use]
pub fn slot_groups(commands: &[Vec<String>]) -> Vec<Vec<Vec<String>>> {
    let mut groups: BTreeMap<u16, Vec<Vec<String>>> = BTreeMap::new();
    for words in commands {
        let slot = words.get(1).map_or(0, |key| slot_of(key));
        groups.entry(slot).or_default().push(words.clone());
    }
    groups.into_values().collect()
}
