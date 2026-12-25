// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Shared helpers for index mutation sidecars.
//!
//! Text and vector indexes store mutation keys through the same generic
//! [`lakesoul_vector::rabitq::mutation`] records.  The key encoding is the
//! only kind-specific part: vector keys come from Arrow rows, while a text
//! primary key is the `u64` already stored in the split.

use lakesoul_vector::IndexKey;

/// Canonical mutation key of one text primary key.
///
/// The key is the big-endian `u64` that the text index stores as the document
/// primary key, so a search hit maps to its mutation entry without decoding an
/// Arrow row.  Both signed and unsigned primary keys are mapped to `u64` when
/// the split is built, so this encoding is deterministic for both.
pub fn text_mutation_key(id: u64) -> IndexKey {
    IndexKey::new(id.to_be_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_mutation_key_is_the_big_endian_primary_key() {
        let key = text_mutation_key(0x0102_0304_0506_0708);
        assert_eq!(key.as_bytes(), &[1, 2, 3, 4, 5, 6, 7, 8]);
        assert_ne!(text_mutation_key(1), text_mutation_key(2));
    }
}
