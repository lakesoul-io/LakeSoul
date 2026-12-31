// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Deterministic L1/L2 placement for a multi-split text shard.
//!
//! Exhaustive text queries touch every split of a shard.  Letting every split
//! compete for L1 when the shard is larger than the cache makes a sequential
//! scan evict entries before they can be reused.  Instead, choose a fixed
//! placement per commit:
//!
//! * `l1`: splits pinned in L1 (served from L1 only);
//! * `l2`: splits cached in L2 (2Q fill, reopened with mmap);
//! * everything else is deliberately left uncached and read from L3 on every
//!   query.  Uncached splits never enter L1/L2, so they cannot evict pinned
//!   splits.
//!
//! The placement is deterministic for a commit and is stored in the shard
//! view.  When L1/L2 cover all splits it is a full hit; otherwise it is a
//! partial pinned placement whose benefit is proportional to the covered bytes.

use lakesoul_text::TextSplitEntry;

/// Conservative fixed byte estimate for one cached split entry (reader
/// metadata, mapping/bookkeeping).  The payload itself is charged separately.
pub const SPLIT_ENTRY_FIXED_ESTIMATE_BYTES: u64 = 8 * 1024;

/// Conservative fixed byte estimate for the shard view entry (split
/// descriptors, mutation bookkeeping and the 128KiB statistics reservation).
pub const SHARD_VIEW_BASE_ESTIMATE_BYTES: u64 = 160 * 1024;

/// Fixed cost of a prepared reader beyond its per-segment metadata.
pub const PREPARED_READER_BASE_BYTES: usize = 4096;

/// Estimated metadata cost of one segment reader.
pub const PREPARED_SEGMENT_READER_BYTES: usize = 1024;

/// L2 splits at or below this payload size are reopened into heap memory, so
/// a retained composed reader must account for their payloads as L1 heap.
pub const COMPOSED_HEAP_CACHE_MAX_SPLIT_BYTES: u64 = 1024 * 1024;

/// Require at least this fraction of the shard's bytes to be covered before
/// using a partial placement; smaller coverage is not worth the bookkeeping
/// and only adds cache-state noise.
pub const MIN_PARTIAL_COVERAGE_DIVISOR: u64 = 8;

/// Estimated reader metadata charged to a view that retains the composed
/// multi-split reader.  Most splits have one segment; the estimate mirrors the
/// per-split reader accounting.
pub fn composed_reader_estimate_bytes(splits: usize) -> usize {
    PREPARED_READER_BASE_BYTES
        .saturating_add(splits.saturating_mul(PREPARED_SEGMENT_READER_BYTES))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextShardPlacementMode {
    /// Every split is covered by L1 and/or L2.
    Full,
    /// Some splits are covered; the rest are deliberately read from L3.
    Partial,
    /// No split is worth caching; serve the shard like cache-off.
    Bypass,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextShardPlacement {
    /// Split indices pinned in L1 (sorted ascending).
    pub l1: Vec<usize>,
    /// Split indices cached in L2 (sorted ascending).
    pub l2: Vec<usize>,
    /// `l1.len() + l2.len() == splits.len()`.
    pub mode: TextShardPlacementMode,
    /// Whether the shard view may retain the composed multi-split reader.
    ///
    /// Only a Full placement can retain it, and only when the view's
    /// conservative payload/reader charge fits the L1 budget together with the
    /// split entries it anticipates.  Otherwise queries build a transient
    /// composed reader and drop it after the query.
    pub composed_cache: bool,
    /// Sum of `file_size` over covered splits.
    pub covered_bytes: u64,
    /// Sum of `file_size` over all splits.
    pub total_bytes: u64,
}

impl TextShardPlacement {
    pub fn is_bypass(&self) -> bool {
        self.mode == TextShardPlacementMode::Bypass
    }

    pub fn is_full(&self) -> bool {
        self.mode == TextShardPlacementMode::Full
    }

    pub fn is_partial(&self) -> bool {
        self.mode == TextShardPlacementMode::Partial
    }

    /// Whether split `index` is pinned in L1.
    pub fn in_l1(&self, index: usize) -> bool {
        self.l1.binary_search(&index).is_ok()
    }

    /// Whether split `index` is placed in L2.
    pub fn in_l2(&self, index: usize) -> bool {
        self.l2.binary_search(&index).is_ok()
    }

    /// Split indices that are deliberately left uncached.
    pub fn uncached(&self, split_count: usize) -> Vec<usize> {
        (0..split_count)
            .filter(|index| !self.in_l1(*index) && !self.in_l2(*index))
            .collect()
    }

    fn bypass(total_bytes: u64) -> Self {
        Self {
            l1: Vec::new(),
            l2: Vec::new(),
            mode: TextShardPlacementMode::Bypass,
            composed_cache: false,
            covered_bytes: 0,
            total_bytes,
        }
    }
}

/// Budgets and eligibility inputs used to plan one shard commit.
#[derive(Debug, Clone)]
pub struct TextShardPlacementBudget {
    /// L1 capacity, or `None` when the shared in-memory cache is disabled.
    pub l1_capacity: Option<u64>,
    /// L2 capacity; `0` disables L2.
    pub l2_capacity: u64,
    /// Per-split L2 eligibility (half-budget, cache enabled).
    pub l2_eligible: Vec<bool>,
    /// Exact L2 cache file length per split (`cache_file_len`).
    pub l2_file_bytes: Vec<u64>,
    /// Estimated L1 bytes for the shard view entry.
    pub view_estimate_bytes: u64,
    /// Estimated fixed L1 bytes per cached split entry.
    pub split_fixed_bytes: u64,
    /// Conservative heap reserve for the commit's mutation chain.
    ///
    /// The chain is loaded with the shard view; planning without this reserve
    /// would pin splits whose entries plus view exceed the L1 budget as soon
    /// as a mutation-backed commit is opened.
    pub mutation_reserve_bytes: u64,
    /// Extra headroom kept out of the L1 budget (0 by default).
    pub l1_reserve_bytes: u64,
    /// Minimum fraction denominator for a partial placement.
    pub min_partial_coverage_divisor: u64,
}

impl TextShardPlacementBudget {
    pub fn new(l1_capacity: Option<u64>, l2_capacity: u64, split_count: usize) -> Self {
        Self {
            l1_capacity,
            l2_capacity,
            l2_eligible: vec![false; split_count],
            l2_file_bytes: vec![0; split_count],
            view_estimate_bytes: SHARD_VIEW_BASE_ESTIMATE_BYTES
                .saturating_add((split_count as u64).saturating_mul(256)),
            split_fixed_bytes: SPLIT_ENTRY_FIXED_ESTIMATE_BYTES,
            mutation_reserve_bytes: 0,
            l1_reserve_bytes: 0,
            min_partial_coverage_divisor: MIN_PARTIAL_COVERAGE_DIVISOR,
        }
    }
}

/// Choose a deterministic P/S/U placement.
///
/// 1. Fill L2 first with eligible splits (largest first), because an L2 split
///    does not consume L1 heap.
/// 2. Fill the remaining splits into L1 (largest first) while the estimated
///    L1 footprint fits.
/// 3. Everything else is `U`: read from L3 on every query.
///
/// If no split is covered, or the covered fraction is below
/// `min_partial_coverage_divisor`, the shard bypasses the cache.  A partial
/// placement that covers enough bytes is used; it is never a "some splits
/// enter and thrash the pinned ones" plan because uncovered splits never enter
/// L1 or L2.
pub fn plan_text_shard_placement(
    splits: &[TextSplitEntry],
    budget: &TextShardPlacementBudget,
) -> TextShardPlacement {
    let split_count = splits.len();
    let total_bytes: u64 = splits
        .iter()
        .fold(0u64, |sum, split| sum.saturating_add(split.file_size));
    if split_count == 0 {
        return TextShardPlacement::bypass(total_bytes);
    }

    let mut in_l2 = vec![false; split_count];
    let mut in_l1 = vec![false; split_count];

    // 1) L2: largest first, deterministic tie-break on split id.
    if budget.l2_capacity > 0 {
        let mut order: Vec<usize> = (0..split_count)
            .filter(|index| {
                budget.l2_eligible.get(*index).copied().unwrap_or(false)
                    && budget.l2_file_bytes.get(*index).copied().unwrap_or(0) > 0
            })
            .collect();
        order.sort_by(|left, right| {
            splits[*right]
                .file_size
                .cmp(&splits[*left].file_size)
                .then_with(|| splits[*left].split_id.cmp(&splits[*right].split_id))
        });
        let mut l2_used = 0u64;
        for index in order {
            let Some(bytes) = budget.l2_file_bytes.get(index).copied() else {
                continue;
            };
            if l2_used
                .checked_add(bytes)
                .is_some_and(|next| next <= budget.l2_capacity)
            {
                in_l2[index] = true;
                l2_used += bytes;
            }
        }
    }

    // 2) L1: largest remaining splits first.  L1 must also hold the view and
    //    the (small) mmap entries of the L2 splits.
    let l2_count = in_l2.iter().filter(|selected| **selected).count() as u64;
    let fixed = budget.split_fixed_bytes;
    let mut l1_available: i128 = match budget.l1_capacity {
        Some(capacity) => {
            let subtrahends = budget
                .view_estimate_bytes
                .saturating_add(l2_count.saturating_mul(fixed))
                .saturating_add(budget.mutation_reserve_bytes)
                .saturating_add(budget.l1_reserve_bytes);
            if capacity > subtrahends {
                (capacity - subtrahends) as i128
            } else {
                -1
            }
        }
        None => -1,
    };
    if l1_available >= 0 {
        let mut order: Vec<usize> =
            (0..split_count).filter(|index| !in_l2[*index]).collect();
        order.sort_by(|left, right| {
            splits[*right]
                .file_size
                .cmp(&splits[*left].file_size)
                .then_with(|| splits[*left].split_id.cmp(&splits[*right].split_id))
        });
        for index in order {
            let cost = splits[index].file_size.saturating_add(fixed);
            if i128::from(cost) <= l1_available {
                in_l1[index] = true;
                l1_available -= i128::from(cost);
            }
        }
    }

    let l1: Vec<usize> = (0..split_count).filter(|index| in_l1[*index]).collect();
    let l2: Vec<usize> = (0..split_count).filter(|index| in_l2[*index]).collect();
    let covered_bytes: u64 = (0..split_count)
        .filter(|index| in_l1[*index] || in_l2[*index])
        .fold(0u64, |sum, index| {
            sum.saturating_add(splits[index].file_size)
        });
    let covered_count = l1.len() + l2.len();

    if covered_count == 0
        || (total_bytes > 0
            && budget.min_partial_coverage_divisor > 0
            && u128::from(covered_bytes)
                .saturating_mul(u128::from(budget.min_partial_coverage_divisor))
                < u128::from(total_bytes))
    {
        return TextShardPlacement::bypass(total_bytes);
    }

    let mode = if covered_count == split_count {
        TextShardPlacementMode::Full
    } else {
        TextShardPlacementMode::Partial
    };
    // A Full placement retains the composed reader on the cached view.  Its
    // payload charge is deliberately conservative: split entries also account
    // for their own heap payloads, and the composed reader may outlive an
    // evicted split entry.  Admit the composed cache only when the view plus
    // the split entries it anticipates actually fit the L1 budget; otherwise
    // keep the placement Full and build a transient reader per query instead
    // of letting a double-charged view/split set thrash the cache.
    let composed_cache = mode == TextShardPlacementMode::Full
        && split_count > 1
        && budget.l1_capacity.is_some_and(|capacity| {
            let mut required = budget
                .view_estimate_bytes
                .saturating_add(budget.mutation_reserve_bytes)
                .saturating_add(composed_reader_estimate_bytes(split_count) as u64);
            let mut split_fixed_total = 0u64;
            let mut split_payload_total = 0u64;
            for (index, split) in splits.iter().enumerate() {
                split_fixed_total = split_fixed_total.saturating_add(fixed);
                if in_l1[index]
                    || (in_l2[index]
                        && split.file_size <= COMPOSED_HEAP_CACHE_MAX_SPLIT_BYTES)
                {
                    split_payload_total =
                        split_payload_total.saturating_add(split.file_size);
                }
            }
            // The view charges the composed payload and each cached split
            // entry charges its own heap payload; the shared `Arc` means this
            // is conservative by one payload copy, which is the point of the
            // admission check.  Both copies are added so an admitted view is
            // backed by real budget headroom.
            required = required
                .saturating_add(split_fixed_total)
                .saturating_add(split_payload_total.saturating_mul(2));
            required <= capacity
        });
    TextShardPlacement {
        l1,
        l2,
        mode,
        composed_cache,
        covered_bytes,
        total_bytes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(id: &str, bytes: u64) -> TextSplitEntry {
        TextSplitEntry {
            split_id: id.to_string(),
            filename: format!("{id}.split"),
            num_docs: 1,
            file_size: bytes,
            format_version: 1,
            data_files: vec!["f".to_string()],
            cdc_visibility_complete: false,
            cdc_delta: false,
            birth_version: 0,
            cdc_change_column: None,
            clean_chain: true,
            build_id: String::new(),
            part_index: 0,
            part_count: 1,
            key_min: None,
            key_max: None,
        }
    }

    fn splits(count: usize, bytes: u64) -> Vec<TextSplitEntry> {
        (0..count)
            .map(|index| split(&format!("s{index:02}"), bytes))
            .collect()
    }

    fn budget(
        l1: Option<u64>,
        l2: u64,
        splits: &[TextSplitEntry],
        eligible: bool,
    ) -> TextShardPlacementBudget {
        let mut budget = TextShardPlacementBudget::new(l1, l2, splits.len());
        for (index, split) in splits.iter().enumerate() {
            budget.l2_eligible[index] = eligible;
            budget.l2_file_bytes[index] = split.file_size + 256;
        }
        budget
    }

    #[test]
    fn l1_only_pins_a_deterministic_subset_and_bypasses_the_rest() {
        // 11 x 60MiB = 660MiB; 500MiB L1 can hold 8 splits (480MiB + view).
        let splits = splits(11, 60 * 1024 * 1024);
        let plan = plan_text_shard_placement(
            &splits,
            &budget(Some(500 * 1024 * 1024), 0, &splits, false),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Partial);
        assert!(plan.l1.len() >= 7 && plan.l1.len() <= 8, "l1={:?}", plan.l1);
        assert!(plan.l2.is_empty());
        assert!(!plan.composed_cache);
        assert_eq!(
            plan.l1.len() + plan.uncached(splits.len()).len(),
            splits.len()
        );
        assert!(plan.covered_bytes >= 420 * 1024 * 1024);
        // Deterministic and disjoint.
        let again = plan_text_shard_placement(
            &splits,
            &budget(Some(500 * 1024 * 1024), 0, &splits, false),
        );
        assert_eq!(plan, again);
        for &index in &plan.l1 {
            assert!(!plan.in_l2(index));
        }
    }

    #[test]
    fn l2_covers_all_when_it_fits() {
        let splits = splits(11, 60 * 1024 * 1024);
        let plan = plan_text_shard_placement(
            &splits,
            &budget(Some(500 * 1024 * 1024), 1024 * 1024 * 1024, &splits, true),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert_eq!(plan.l2.len(), 11);
        assert!(plan.l1.is_empty());
        assert!(
            plan.composed_cache,
            "large L2 splits are mapped, so the composed reader fits L1"
        );
    }

    #[test]
    fn hybrid_places_l2_subset_then_l1_rest() {
        let splits = splits(11, 60 * 1024 * 1024);
        let plan = plan_text_shard_placement(
            &splits,
            &budget(Some(500 * 1024 * 1024), 256 * 1024 * 1024, &splits, true),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert_eq!(plan.l2.len(), 4);
        assert_eq!(plan.l1.len(), 7);
        assert!(
            !plan.composed_cache,
            "double-charged L1 payloads do not fit this L1 budget"
        );
    }

    #[test]
    fn partial_uses_both_tiers_when_neither_alone_fits() {
        let splits = splits(12, 60 * 1024 * 1024); // 720MiB
        let plan = plan_text_shard_placement(
            &splits,
            &budget(Some(256 * 1024 * 1024), 512 * 1024 * 1024, &splits, true),
        );
        assert!(matches!(
            plan.mode,
            TextShardPlacementMode::Partial | TextShardPlacementMode::Full
        ));
        assert!(plan.l2.len() >= 7);
        assert!(plan.l1.len() >= 2);
        assert!(plan.covered_bytes > 660 * 1024 * 1024);
    }

    #[test]
    fn tiny_cache_bypasses_when_coverage_is_negligible() {
        let splits = splits(11, 60 * 1024 * 1024);
        let plan = plan_text_shard_placement(
            &splits,
            &budget(Some(1024 * 1024), 1024 * 1024, &splits, false),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Bypass);
        assert!(plan.l1.is_empty() && plan.l2.is_empty());
    }

    #[test]
    fn legacy_single_split_behavior_is_preserved() {
        let one = vec![split("only", 656 * 1024 * 1024)];
        // Fits L2 with 2GiB: same as the old L2 path.
        let plan = plan_text_shard_placement(
            &one,
            &budget(Some(500 * 1024 * 1024), 2 * 1024 * 1024 * 1024, &one, true),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert_eq!(plan.l2, vec![0]);
        // L1 too small and L2 disabled: bypass (old behavior for a 656MiB split).
        let plan = plan_text_shard_placement(
            &one,
            &budget(Some(500 * 1024 * 1024), 0, &one, false),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Bypass);
        // L1 large enough: full L1.
        let plan = plan_text_shard_placement(
            &one,
            &budget(Some(2 * 1024 * 1024 * 1024), 0, &one, false),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert_eq!(plan.l1, vec![0]);
        assert!(!plan.composed_cache, "single-split shards never compose");
    }

    #[test]
    fn l2_half_budget_ineligibility_keeps_split_in_l1() {
        let splits = splits(2, 60 * 1024 * 1024);
        let mut budget =
            budget(Some(500 * 1024 * 1024), 128 * 1024 * 1024, &splits, true);
        budget.l2_eligible[0] = false; // e.g. an oversized split
        let plan = plan_text_shard_placement(&splits, &budget);
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert_eq!(plan.l1, vec![0]);
        assert_eq!(plan.l2, vec![1]);
    }

    #[test]
    fn empty_shard_bypasses() {
        let plan = plan_text_shard_placement(
            &[],
            &TextShardPlacementBudget::new(Some(500), 0, 0),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Bypass);
    }

    const MIB: u64 = 1024 * 1024;
    const KIB: u64 = 1024;

    fn sized_splits(sizes: &[u64]) -> Vec<TextSplitEntry> {
        sizes
            .iter()
            .enumerate()
            .map(|(index, bytes)| split(&format!("s{index:03}"), *bytes))
            .collect()
    }

    /// Build the same budget production code builds: L2 eligibility is the
    /// per-split half-budget rule on the exact cache file length, and every
    /// L2-selected split is charged its real cache-file size.
    fn production_budget(
        l1: Option<u64>,
        l2: u64,
        splits: &[TextSplitEntry],
    ) -> TextShardPlacementBudget {
        let mut budget = TextShardPlacementBudget::new(l1, l2, splits.len());
        for (index, split) in splits.iter().enumerate() {
            let key = format!("identity\0test/prefix/{}", split.filename);
            let file_bytes = lakesoul_text::cache_file_len(&key, split.file_size);
            budget.l2_file_bytes[index] = file_bytes;
            budget.l2_eligible[index] = l2 > 0 && file_bytes <= l2 / 2;
        }
        budget
    }

    /// Planner invariants across a matrix of shard sizes and cache budgets.
    ///
    /// The placement must always be a deterministic partition, must never
    /// select an ineligible or over-budget L2 split, must fit the selected
    /// splits plus the view into the L1 budget, and must respect the partial
    /// coverage threshold.  For a fixed L2 budget, a larger L1 budget never
    /// drops a pinned split and never covers fewer bytes.
    #[test]
    fn placement_invariants_hold_across_budgets_and_shard_shapes() {
        let patterns: Vec<Vec<u64>> = vec![
            Vec::new(),
            vec![10 * MIB],
            vec![60 * MIB; 11],
            vec![120 * KIB; 11],
            vec![MIB, 5 * MIB, 17 * MIB, 60 * MIB, 64 * MIB + 1, 31 * MIB],
            vec![300 * MIB, 400 * MIB, 20 * MIB],
            vec![4 * KIB, 64 * KIB, 512 * KIB, 2 * MIB],
            vec![721 * MIB],
        ];
        let l1_capacities: Vec<Option<u64>> = vec![
            None,
            Some(0),
            Some(64 * KIB),
            Some(256 * KIB),
            Some(MIB),
            Some(10 * MIB),
            Some(64 * MIB),
            Some(128 * MIB),
            Some(500 * MIB),
            Some(2 * 1024 * MIB),
        ];
        let l2_capacities: Vec<u64> = vec![
            0,
            64 * KIB,
            MIB,
            16 * MIB,
            128 * MIB,
            256 * MIB,
            512 * MIB,
            1024 * MIB,
            2 * 1024 * MIB,
        ];

        for sizes in &patterns {
            let splits = sized_splits(sizes);
            let total: u64 = sizes.iter().sum();
            for l2 in &l2_capacities {
                let mut previous_l1: Option<(u64, Vec<usize>)> = None;
                for l1 in &l1_capacities {
                    let budget = production_budget(*l1, *l2, &splits);
                    let plan = plan_text_shard_placement(&splits, &budget);
                    let again = plan_text_shard_placement(&splits, &budget);
                    assert_eq!(plan, again, "placement must be deterministic");

                    assert_eq!(plan.total_bytes, total);
                    assert!(plan.l1.windows(2).all(|pair| pair[0] < pair[1]));
                    assert!(plan.l2.windows(2).all(|pair| pair[0] < pair[1]));
                    assert!(plan.l1.iter().all(|&i| i < splits.len()));
                    assert!(plan.l2.iter().all(|&i| i < splits.len()));
                    assert!(
                        plan.l1.iter().all(|i| !plan.in_l2(*i)),
                        "a split cannot be pinned in L1 and cached in L2: {plan:?}"
                    );

                    let covered: Vec<usize> = (0..splits.len())
                        .filter(|i| plan.in_l1(*i) || plan.in_l2(*i))
                        .collect();
                    let covered_bytes: u64 =
                        covered.iter().map(|&i| splits[i].file_size).sum();
                    assert_eq!(plan.covered_bytes, covered_bytes);
                    let uncached = plan.uncached(splits.len());
                    assert_eq!(uncached.len() + covered.len(), splits.len());
                    assert_eq!(
                        plan.mode,
                        match covered.len() {
                            0 => TextShardPlacementMode::Bypass,
                            n if n == splits.len() => TextShardPlacementMode::Full,
                            _ => TextShardPlacementMode::Partial,
                        },
                        "mode must describe the covered set exactly: {plan:?}"
                    );
                    assert_eq!(
                        plan.is_bypass(),
                        plan.mode == TextShardPlacementMode::Bypass
                    );
                    assert_eq!(plan.is_full(), plan.mode == TextShardPlacementMode::Full);
                    assert_eq!(
                        plan.is_partial(),
                        plan.mode == TextShardPlacementMode::Partial
                    );
                    if plan.is_bypass() {
                        assert!(plan.l1.is_empty() && plan.l2.is_empty());
                        assert_eq!(plan.covered_bytes, 0);
                    }
                    if plan.is_partial() {
                        assert!(
                            total == 0
                                || u128::from(covered_bytes) * 8 >= u128::from(total),
                            "partial placement must meet the coverage threshold: {plan:?}"
                        );
                        assert!(!covered.is_empty() && covered.len() < splits.len());
                    }
                    if splits.len() == 1 {
                        assert!(
                            !plan.is_partial(),
                            "a single split is either fully covered or bypassed"
                        );
                    }

                    // L2 selection honors eligibility and the exact budget.
                    let l2_bytes: u64 =
                        plan.l2.iter().map(|&i| budget.l2_file_bytes[i]).sum();
                    assert!(
                        l2_bytes <= *l2,
                        "L2 selection exceeds the L2 budget: {} > {l2}",
                        l2_bytes
                    );
                    for &index in &plan.l2 {
                        assert!(
                            budget.l2_eligible[index],
                            "ineligible split {index} placed in L2: {plan:?}"
                        );
                        assert!(budget.l2_file_bytes[index] > 0);
                    }

                    // L1 selected payloads, fixed entries, the view and the
                    // L2 mmap entries must fit the L1 budget.
                    if let Some(capacity) = *l1 {
                        let fixed = budget.split_fixed_bytes;
                        let subtrahends = budget
                            .view_estimate_bytes
                            .saturating_add((plan.l2.len() as u64).saturating_mul(fixed))
                            .saturating_add(budget.l1_reserve_bytes);
                        if !plan.l1.is_empty() {
                            assert!(
                                capacity > subtrahends,
                                "L1 pins splits without room for view/L2 entries: {plan:?}"
                            );
                            let l1_cost: u64 = plan
                                .l1
                                .iter()
                                .map(|&i| splits[i].file_size.saturating_add(fixed))
                                .sum();
                            assert!(
                                l1_cost <= capacity - subtrahends,
                                "L1 pins exceed budget: {l1_cost} > {}",
                                capacity - subtrahends
                            );
                        }
                    } else {
                        assert!(
                            plan.l1.is_empty(),
                            "a disabled L1 cache must never pin splits"
                        );
                    }

                    // With L2 fixed, a larger L1 budget keeps every split it
                    // pinned before and can only cover more bytes.
                    if let Some((previous_bytes, previous_l1)) = &previous_l1 {
                        for &index in previous_l1 {
                            assert!(
                                plan.in_l1(index),
                                "larger L1 dropped previously pinned split {index}: {plan:?}"
                            );
                        }
                        assert!(
                            plan.covered_bytes >= *previous_bytes,
                            "larger L1 reduced covered bytes: {} < {previous_bytes}",
                            plan.covered_bytes
                        );
                    }
                    previous_l1 = Some((plan.covered_bytes, plan.l1.clone()));
                }
            }
        }
    }

    #[test]
    fn partial_coverage_threshold_is_exact_at_the_boundary() {
        // 8 x 10MiB = 80MiB.  A single pinned split covers exactly 1/8.
        let splits = sized_splits(&[10 * MIB; 8]);
        let budget = production_budget(Some(0), 0, &splits);
        let view = budget.view_estimate_bytes;
        let fixed = budget.split_fixed_bytes;
        // Exactly enough room for the view, one fixed entry and one split.
        let at_boundary = Some(view + fixed + 10 * MIB);
        let plan = plan_text_shard_placement(
            &splits,
            &production_budget(at_boundary, 0, &splits),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Partial);
        assert_eq!(plan.l1.len(), 1);
        assert_eq!(plan.covered_bytes, 10 * MIB);

        // One byte less pins nothing and bypasses.
        let below = plan_text_shard_placement(
            &splits,
            &production_budget(Some(view + fixed + 10 * MIB - 1), 0, &splits),
        );
        assert_eq!(below.mode, TextShardPlacementMode::Bypass);
        assert!(below.l1.is_empty() && below.l2.is_empty());

        // 7 x 10MiB = 70MiB; one split covers 1/7 > 1/8 and is worth pinning.
        let seven = sized_splits(&[10 * MIB; 7]);
        let plan =
            plan_text_shard_placement(&seven, &production_budget(at_boundary, 0, &seven));
        assert_eq!(plan.mode, TextShardPlacementMode::Partial);
        assert_eq!(plan.l1.len(), 1);
    }

    #[test]
    fn l2_full_plan_is_full_even_when_l1_cannot_cache_the_view() {
        // L2 holds every split; a tiny L1 only affects L1 residency, not the
        // shard's logical cache coverage.
        let splits = sized_splits(&[10 * MIB; 3]);
        let budget = production_budget(Some(64 * KIB), 128 * MIB, &splits);
        let plan = plan_text_shard_placement(&splits, &budget);
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert_eq!(plan.l2, vec![0, 1, 2]);
        assert!(plan.l1.is_empty());
        assert!(
            !plan.composed_cache,
            "64KiB cannot hold the view, composed reader and L2 entries"
        );
    }

    #[test]
    fn mutation_reserve_reduces_l1_selection() {
        let splits = sized_splits(&[10 * MIB; 2]);
        let base = production_budget(None, 0, &splits);
        let capacity = base.view_estimate_bytes + 2 * (base.split_fixed_bytes + 10 * MIB);
        let mut budget = production_budget(Some(capacity), 0, &splits);
        let plan = plan_text_shard_placement(&splits, &budget);
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert_eq!(plan.l1.len(), 2);

        // Once the view must reserve mutation heap, only one split fits.
        budget.mutation_reserve_bytes = 5 * MIB;
        let plan = plan_text_shard_placement(&splits, &budget);
        assert_eq!(plan.mode, TextShardPlacementMode::Partial);
        assert_eq!(plan.l1.len(), 1);
    }

    #[test]
    fn composed_cache_requires_headroom_for_double_charged_payload() {
        let splits = sized_splits(&[20 * MIB; 2]);
        let base = production_budget(None, 0, &splits);
        let view = base.view_estimate_bytes;
        let fixed = base.split_fixed_bytes;
        let reader = composed_reader_estimate_bytes(splits.len()) as u64;
        let payload = 2 * 20 * MIB;
        // The planner itself only needs the view plus split entries.  The
        // composed reader charges its payload again, so the view must not
        // retain it without the extra headroom.
        let split_only = view + 2 * fixed + payload;
        let plan = plan_text_shard_placement(
            &splits,
            &production_budget(Some(split_only), 0, &splits),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert!(!plan.composed_cache);

        let with_reader = view + reader + 2 * fixed + 2 * payload;
        let plan = plan_text_shard_placement(
            &splits,
            &production_budget(Some(with_reader), 0, &splits),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert!(plan.composed_cache);

        // Large L2 splits are mapped (zero heap payload), so a Full L2 shard
        // needs only the view base, reader metadata and per-split entries.
        let l2_splits = sized_splits(&[10 * MIB; 3]);
        let l2_base = production_budget(None, 128 * MIB, &l2_splits);
        let l2_capacity = l2_base.view_estimate_bytes
            + composed_reader_estimate_bytes(l2_splits.len()) as u64
            + 3 * l2_base.split_fixed_bytes;
        let plan = plan_text_shard_placement(
            &l2_splits,
            &production_budget(Some(l2_capacity), 128 * MIB, &l2_splits),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert!(plan.composed_cache);
    }

    #[test]
    fn l2_only_partial_placement_uses_l2_until_full() {
        // 11 x 60MiB = 660MiB, L2 = 512MiB (half budget 256MiB, all eligible):
        // 8 splits fit L2 (480MiB); L1 disabled leaves 3 splits uncached.
        let splits = sized_splits(&[60 * MIB; 11]);
        let budget = production_budget(None, 512 * MIB, &splits);
        let plan = plan_text_shard_placement(&splits, &budget);
        assert_eq!(plan.mode, TextShardPlacementMode::Partial);
        assert_eq!(plan.l2.len(), 8);
        assert!(plan.l1.is_empty());
        assert_eq!(plan.uncached(11).len(), 3);
        assert_eq!(plan.covered_bytes, 480 * MIB);

        // A 128MiB budget cannot retain one 60MiB split?  Its cache file is
        // below 64MiB, so it can: two splits fit, while a 64MiB+1B split is
        // over the half-budget limit and is never selected.
        let mixed = sized_splits(&[64 * MIB + 1, 60 * MIB, 60 * MIB]);
        let plan = plan_text_shard_placement(
            &mixed,
            &production_budget(Some(2 * 1024 * MIB), 128 * MIB, &mixed),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert_eq!(plan.l2, vec![1, 2]);
        assert_eq!(plan.l1, vec![0]);
    }

    #[test]
    fn l1_only_places_the_largest_splits_first() {
        let splits = sized_splits(&[10 * MIB, 50 * MIB, 30 * MIB, 40 * MIB]);
        let budget = production_budget(Some(100 * MIB), 0, &splits);
        let view = budget.view_estimate_bytes;
        let fixed = budget.split_fixed_bytes;
        // Room for the view and two splits: 50MiB + 40MiB fit, 30MiB does not.
        let capacity = view + fixed + 50 * MIB + fixed + 40 * MIB + 1024;
        let plan = plan_text_shard_placement(
            &splits,
            &production_budget(Some(capacity), 0, &splits),
        );
        assert_eq!(plan.mode, TextShardPlacementMode::Partial);
        assert_eq!(plan.l1, vec![1, 3]);
        assert_eq!(plan.covered_bytes, 90 * MIB);
    }

    #[test]
    fn equal_sized_splits_break_ties_deterministically_by_split_id() {
        let mut splits = sized_splits(&[10 * MIB; 4]);
        splits[1].split_id = "b".to_string();
        splits[2].split_id = "a".to_string();
        splits[0].split_id = "d".to_string();
        splits[3].split_id = "c".to_string();
        let budget = production_budget(Some(100 * MIB), 0, &splits);
        let view = budget.view_estimate_bytes;
        let fixed = budget.split_fixed_bytes;
        let capacity = view + fixed + 10 * MIB + 1;
        let plan = plan_text_shard_placement(
            &splits,
            &production_budget(Some(capacity), 0, &splits),
        );
        // Largest-first ties sort by split_id ascending: "a" is index 2.
        assert_eq!(plan.mode, TextShardPlacementMode::Partial);
        assert_eq!(plan.l1, vec![2]);
    }
}
