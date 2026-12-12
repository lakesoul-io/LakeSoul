//! Pure-computation prototype for cluster split / merge maintenance and the
//! boundary-vector NPA (neighbour posting adjustment) checks.
//!
//! This module is intentionally independent of the index, storage and
//! quantisation layers: it takes raw `Vec<f32>` vectors as input and returns
//! plans as output, so the split/merge decisions can be exercised by unit
//! tests and benchmarks before they are wired into the IVF maintenance path.
//!
//! # Conventions
//!
//! * All distances are **squared** Euclidean distances (`L2²`), i.e.
//!   `d(a, b) = Σ_k (a_k - b_k)²`, accumulated in `f64` for numerical
//!   stability and compared without a square root.
//! * A split produces clusters labelled `0` and `1`. Cluster `0` is seeded
//!   from the farthest-point initialisation described on [`split_cluster`],
//!   so the label order is *not* related to the input order. Callers that
//!   need a stable ordering must sort the centroids themselves.
//! * The "balance" of a two-way split is `min(size) / max(size)`; `1.0` is a
//!   perfectly even split.
//!
//! # NPA conditions
//!
//! When a centroid is split or merged, two posting lists are affected and both
//! checks below are conservative: `true` means "the posting list must be
//! re-checked", not "the vector must be reassigned".
//!
//! * Equation 1 ([`old_posting_needs_check`]): a vector `v` recorded in the
//!   old posting list of `A_o` still needs a check while `d(v, A_o) <= d(v,
//!   A_i)` holds for *any* new centroid `A_i` — `v` may remain closest to the
//!   old centroid.
//! * Equation 2 ([`neighbor_needs_check`]): a vector `v` in a neighbouring
//!   posting list needs a check while `d(v, A_i) <= d(v, A_o)` holds for *any*
//!   new centroid `A_i` — a new centroid may have crossed in front of the old
//!   one.

/// Minimum tolerated `min(size) / max(size)` ratio for a split.
///
/// Below this ratio the post-Lloyd balance pass moves boundary points from the
/// larger cluster to the smaller one.
pub const MIN_SPLIT_BALANCE: f32 = 0.4;

/// Upper bound on the number of single-point moves performed by the balance
/// pass. Each move strictly improves the ratio, so this only bounds
/// pathologically unbalanced inputs (spread clusters converge in a few moves).
const MAX_BALANCE_MOVES: usize = 2048;

/// Plan returned by [`split_cluster`].
#[derive(Debug, Clone)]
pub struct SplitPlan {
    /// Final centroids of the two child clusters, indexed by assignment label.
    pub centroids: [Vec<f32>; 2],
    /// Child label (`0` or `1`) for every input vector, in input order.
    pub assignment: Vec<u8>,
    /// Number of Lloyd (assign + recompute) rounds that were executed.
    pub iterations: usize,
    /// `min_size / max_size` of the resulting split, in `[0, 1]`.
    pub balance: f32,
}

/// Plan returned by [`merge_clusters`] / [`merge_clusters_with_sources`].
#[derive(Debug, Clone)]
pub struct MergePlan {
    /// Point-count weighted mean of both source clusters.
    pub centroid: Vec<f32>,
    /// Source cluster ids. [`merge_clusters`] cannot know them and fills `[0,
    /// 1]` as a placeholder; callers that track cluster ids should overwrite
    /// this or use [`merge_clusters_with_sources`].
    pub sources: [u32; 2],
    /// `min_size / max_size` of the two source clusters, in `(0, 1]`.
    pub balance: f32,
}

// ---------------------------------------------------------------------------
// Distance helpers
// ---------------------------------------------------------------------------

/// Squared Euclidean distance accumulated in `f64`.
///
/// All internal comparisons use this function; the `zip` makes mismatched
/// dimensions compare over the common prefix (callers validate dimensions
/// before invoking it).
#[inline]
fn sq_l2(v: &[f32], c: &[f32]) -> f64 {
    debug_assert_eq!(
        v.len(),
        c.len(),
        "squared L2 distance requires equally sized slices"
    );
    v.iter()
        .zip(c.iter())
        .map(|(&x, &y)| {
            let d = f64::from(x) - f64::from(y);
            d * d
        })
        .sum()
}

/// `min(size) / max(size)` for a two-way split. Returns `0.0` when both
/// clusters are empty.
#[inline]
fn balance_ratio(counts: [usize; 2]) -> f32 {
    let small = counts[0].min(counts[1]);
    let large = counts[0].max(counts[1]);
    if large == 0 {
        0.0
    } else {
        small as f32 / large as f32
    }
}

// ---------------------------------------------------------------------------
// Input validation / arithmetic helpers
// ---------------------------------------------------------------------------

/// Validate a non-empty vector list and return its common dimension.
fn validate_vectors(context: &str, vectors: &[Vec<f32>]) -> Result<usize, String> {
    let Some(first) = vectors.first() else {
        return Err(format!("{context}: vector list must not be empty"));
    };
    let dim = first.len();
    if dim == 0 {
        return Err(format!(
            "{context}: vectors must have a positive dimension, found 0"
        ));
    }
    for (i, v) in vectors.iter().enumerate() {
        if v.len() != dim {
            return Err(format!(
                "{context}: dimension mismatch at vector {i}: expected {dim}, found {}",
                v.len()
            ));
        }
    }
    Ok(dim)
}

/// Fail with an explicit error if a Lloyd step produced an empty cluster.
fn ensure_two_non_empty_clusters(
    counts: [usize; 2],
    context: &str,
) -> Result<(), String> {
    if counts[0] == 0 || counts[1] == 0 {
        return Err(format!(
            "{context}: empty cluster after assignment (sizes {}/{}); cannot split the input into two non-empty clusters",
            counts[0], counts[1]
        ));
    }
    Ok(())
}

/// Per-cluster coordinate sums (`f64`) and point counts for a two-way split.
fn accumulate(
    vectors: &[Vec<f32>],
    assignment: &[u8],
    dim: usize,
) -> ([Vec<f64>; 2], [usize; 2]) {
    let mut sums = [vec![0.0f64; dim], vec![0.0f64; dim]];
    let mut counts = [0usize; 2];
    for (v, &label) in vectors.iter().zip(assignment.iter()) {
        let slot = usize::from(label);
        counts[slot] += 1;
        let sum = &mut sums[slot];
        for (acc, &x) in sum.iter_mut().zip(v.iter()) {
            *acc += f64::from(x);
        }
    }
    (sums, counts)
}

/// Mean of an accumulated coordinate sum. The caller guarantees `count > 0`.
fn mean_centroid(sum: &[f64], count: usize) -> Vec<f32> {
    debug_assert!(count > 0, "centroid of an empty cluster is undefined");
    let inv = 1.0 / count as f64;
    sum.iter().map(|&s| (s * inv) as f32).collect()
}

/// Assign every vector to its nearest (ties: cluster `0`) centroid.
fn assign_all(vectors: &[Vec<f32>], centroids: &[Vec<f32>; 2]) -> Vec<u8> {
    vectors
        .iter()
        .map(|v| {
            if sq_l2(v, &centroids[0]) <= sq_l2(v, &centroids[1]) {
                0
            } else {
                1
            }
        })
        .collect()
}

/// Recompute both centroids and counts from an assignment.
fn centroids_from_assignment(
    vectors: &[Vec<f32>],
    assignment: &[u8],
    dim: usize,
    context: &str,
) -> Result<([Vec<f32>; 2], [usize; 2]), String> {
    let (sums, counts) = accumulate(vectors, assignment, dim);
    ensure_two_non_empty_clusters(counts, context)?;
    Ok((
        [
            mean_centroid(&sums[0], counts[0]),
            mean_centroid(&sums[1], counts[1]),
        ],
        counts,
    ))
}

/// Farthest-point initialisation:
///
/// 1. find `A`, the farthest input vector from `vectors[0]`;
/// 2. find `B`, the farthest input vector from `A`.
fn farthest_pair(vectors: &[Vec<f32>]) -> (Vec<f32>, Vec<f32>) {
    debug_assert!(!vectors.is_empty());

    let first = &vectors[0];
    let mut a_idx = 0usize;
    let mut best = f64::NEG_INFINITY;
    for (i, v) in vectors.iter().enumerate().skip(1) {
        let d = sq_l2(first, v);
        if d > best {
            best = d;
            a_idx = i;
        }
    }

    let mut b_idx = 0usize;
    let mut best = f64::NEG_INFINITY;
    for (i, v) in vectors.iter().enumerate() {
        let d = sq_l2(&vectors[a_idx], v);
        if d > best {
            best = d;
            b_idx = i;
        }
    }

    (vectors[a_idx].clone(), vectors[b_idx].clone())
}

// ---------------------------------------------------------------------------
// Split
// ---------------------------------------------------------------------------

/// Split `vectors` into two clusters with Lloyd iterations followed by a
/// size-balance pass.
///
/// Initialisation is the farthest-pair heuristic: `A` is the farthest vector
/// from `vectors[0]`, `B` is the farthest vector from `A`; `A` seeds centroid
/// `0`, `B` seeds centroid `1`. Lloyd then alternates nearest-centroid
/// assignment (ties go to `0`) and centroid recomputation for at most
/// `max_iterations` rounds (a value of `0` is treated as `1`, because at least
/// one assignment round is needed to produce a plan).
///
/// If the smaller cluster ends up below [`MIN_SPLIT_BALANCE`] of the larger
/// one, boundary points are moved from the larger to the smaller cluster: each
/// round moves the point with the smallest
/// `d(v, small_centroid) - d(v, large_centroid)` gap and recomputes both
/// centroids, for at most [`MAX_BALANCE_MOVES`] moves.
///
/// # Errors
///
/// * empty input, vectors with dimension `0`, or inconsistent dimensions;
/// * fewer than two vectors;
/// * an assignment/balance step produces an empty cluster (for example when
///   every vector is identical), which makes a two-way split impossible.
pub fn split_cluster(
    vectors: &[Vec<f32>],
    max_iterations: usize,
) -> Result<SplitPlan, String> {
    const CONTEXT: &str = "split_cluster";
    let dim = validate_vectors(CONTEXT, vectors)?;
    if vectors.len() < 2 {
        return Err(format!(
            "{CONTEXT}: need at least 2 vectors to split, got {}",
            vectors.len()
        ));
    }

    let (seed_a, seed_b) = farthest_pair(vectors);
    let mut assignment = assign_all(vectors, &[seed_a, seed_b]);

    let mut iterations = 0usize;
    let max_lloyd = max_iterations.max(1);
    for _ in 0..max_lloyd {
        let (new_centroids, _) =
            centroids_from_assignment(vectors, &assignment, dim, CONTEXT)?;
        let next_assignment = assign_all(vectors, &new_centroids);
        iterations += 1;
        let converged = next_assignment == assignment;
        assignment = next_assignment;
        if converged {
            break;
        }
    }

    // Self-consistent final centroids + counts for the returned assignment.
    let (mut sums, mut counts) = accumulate(vectors, &assignment, dim);
    ensure_two_non_empty_clusters(counts, CONTEXT)?;

    // Balance pass: repeatedly move the "most boundary-like" point from the
    // larger cluster to the smaller one and recompute the centroid. Reaching
    // the floor from the most lopsided possible split needs far fewer than
    // `len / 2 + 1` moves, so that is a natural hard stop in addition to the
    // global cap.
    let max_moves = (vectors.len() / 2 + 1).min(MAX_BALANCE_MOVES);
    let mut balance = balance_ratio(counts);
    let mut moves = 0usize;
    while balance < MIN_SPLIT_BALANCE && moves < max_moves {
        let small = usize::from(counts[1] < counts[0]);
        let large = 1 - small;
        if counts[large] <= 1 {
            break;
        }
        let small_centroid = mean_centroid(&sums[small], counts[small]);
        let large_centroid = mean_centroid(&sums[large], counts[large]);

        // Boundary point of the larger cluster: minimum distance gap towards
        // the smaller centroid.
        let mut candidate = None;
        let mut best_gap = f64::INFINITY;
        for (i, v) in vectors.iter().enumerate() {
            if usize::from(assignment[i]) != large {
                continue;
            }
            let gap = sq_l2(v, &small_centroid) - sq_l2(v, &large_centroid);
            if gap < best_gap {
                best_gap = gap;
                candidate = Some(i);
            }
        }
        let Some(point_idx) = candidate else {
            break;
        };

        let point = &vectors[point_idx];
        for (k, &x) in point.iter().enumerate() {
            let x = f64::from(x);
            sums[large][k] -= x;
            sums[small][k] += x;
        }
        counts[large] -= 1;
        counts[small] += 1;
        assignment[point_idx] = small as u8;
        balance = balance_ratio(counts);
        moves += 1;
    }

    let centroids = [
        mean_centroid(&sums[0], counts[0]),
        mean_centroid(&sums[1], counts[1]),
    ];
    let balance = balance_ratio(counts);

    Ok(SplitPlan {
        centroids,
        assignment,
        iterations,
        balance,
    })
}

// ---------------------------------------------------------------------------
// Merge
// ---------------------------------------------------------------------------

/// Merge two clusters of raw vectors into one.
///
/// The merged centroid is the point-count weighted mean of both clusters and
/// `balance` is `min(size) / max(size)`. `sources` is filled with `[0, 1]`
/// because this function does not know the caller's cluster ids; use
/// [`merge_clusters_with_sources`] to record them.
///
/// # Errors
///
/// * either cluster is empty;
/// * vectors have dimension `0` or inconsistent dimensions within a cluster
///   or across the two clusters.
pub fn merge_clusters(a: &[Vec<f32>], b: &[Vec<f32>]) -> Result<MergePlan, String> {
    merge_clusters_with_sources(a, b, [0, 1])
}

/// Same as [`merge_clusters`], but records the caller-provided source cluster
/// ids in [`MergePlan::sources`].
pub fn merge_clusters_with_sources(
    a: &[Vec<f32>],
    b: &[Vec<f32>],
    sources: [u32; 2],
) -> Result<MergePlan, String> {
    const CONTEXT: &str = "merge_clusters";
    let dim = validate_vectors(CONTEXT, a)?;
    if b.is_empty() {
        return Err(format!("{CONTEXT}: second cluster must not be empty"));
    }
    for (i, v) in b.iter().enumerate() {
        if v.len() != dim {
            return Err(format!(
                "{CONTEXT}: dimension mismatch in second cluster at vector {i}: expected {dim}, found {}",
                v.len()
            ));
        }
    }

    let total = a.len() + b.len();
    let mut sums = vec![0.0f64; dim];
    for v in a.iter().chain(b.iter()) {
        for (acc, &x) in sums.iter_mut().zip(v.iter()) {
            *acc += f64::from(x);
        }
    }
    let inv = 1.0 / total as f64;
    let centroid = sums.iter().map(|&s| (s * inv) as f32).collect();

    Ok(MergePlan {
        centroid,
        sources,
        balance: balance_ratio([a.len(), b.len()]),
    })
}

// ---------------------------------------------------------------------------
// NPA boundary checks
// ---------------------------------------------------------------------------

/// Equation 1: does the **old** posting list of `old_centroid` still need a
/// check after the split?
///
/// Returns `true` when `d(v, A_o) <= d(v, A_i)` holds for at least one new
/// centroid `A_i` (squared L2, ties inclusive): a posting recorded under the
/// old centroid may still be its nearest one, so it must be re-checked.
pub fn old_posting_needs_check(
    v: &[f32],
    old_centroid: &[f32],
    new_centroids: &[Vec<f32>],
) -> bool {
    let old_distance = sq_l2(v, old_centroid);
    new_centroids
        .iter()
        .any(|new_centroid| old_distance <= sq_l2(v, new_centroid))
}

/// Equation 2: does a **neighbouring** posting list need a check after the
/// split?
///
/// Returns `true` when `d(v, A_i) <= d(v, A_o)` holds for at least one new
/// centroid `A_i` (squared L2, ties inclusive): a new centroid may now be as
/// close as (or closer than) the old centroid, so the neighbour's posting must
/// be re-checked.
///
/// `current_centroid` is the centroid the neighbouring posting list belongs to
/// before maintenance. Equation 2 compares only the new centroids against
/// `old_centroid`, so `current_centroid` does not change the result; it is kept
/// in the signature because callers have it at hand and it documents the
/// posting list being adjusted (its dimension is validated in debug builds).
pub fn neighbor_needs_check(
    v: &[f32],
    current_centroid: &[f32],
    old_centroid: &[f32],
    new_centroids: &[Vec<f32>],
) -> bool {
    debug_assert_eq!(
        v.len(),
        current_centroid.len(),
        "neighbor_needs_check: current centroid dimension mismatch"
    );
    let old_distance = sq_l2(v, old_centroid);
    new_centroids
        .iter()
        .any(|new_centroid| sq_l2(v, new_centroid) <= old_distance)
}

// ---------------------------------------------------------------------------
// Split reassignment plan
// ---------------------------------------------------------------------------

/// Destination of a reassigned vector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReassignTarget {
    /// One of the two new centroids produced by the split.
    NewCentroid(u8),
    /// Another existing cluster (`cluster_id`).
    Cluster(u32),
}

/// One vector that LIRE moves after a split.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReassignMove {
    pub from_cluster: u32,
    /// Row index inside the source posting's vector slice.
    pub vector_index: usize,
    pub target: ReassignTarget,
}

/// Result of [`plan_split_reassign`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReassignPlan {
    pub moves: Vec<ReassignMove>,
    /// Vectors in the split posting that passed equation 1.
    pub old_candidates: usize,
    /// Neighbour-posting vectors that passed equation 2.
    pub neighbor_candidates: usize,
}

/// Plan the boundary reassignment after splitting `old_cluster` into
/// `new_centroids`, following the LIRE necessary conditions.
///
/// * every vector of the split posting is assigned to its nearest new
///   centroid; it moves to a neighbouring cluster only when that neighbour is
///   strictly closer than both new centroids (equation 2 makes those neighbours
///   worth checking);
/// * a neighbour-posting vector is moved only when equation 2 holds and one of
///   the new centroids is strictly closer than the vector's current centroid.
///
/// This is a pure planning function: it returns row indices and targets, not
/// encoded segments or catalog changes.
pub fn plan_split_reassign(
    old_cluster: u32,
    old_vectors: &[Vec<f32>],
    old_centroid: &[f32],
    new_centroids: &[Vec<f32>],
    neighbors: &[(u32, Vec<Vec<f32>>, Vec<f32>)],
) -> Result<ReassignPlan, String> {
    const CONTEXT: &str = "plan_split_reassign";
    if new_centroids.len() != 2 {
        return Err(format!(
            "{CONTEXT}: split planning needs exactly two new centroids, got {}",
            new_centroids.len()
        ));
    }
    if old_vectors.is_empty() {
        return Err(format!("{CONTEXT}: split posting must not be empty"));
    }
    let dim = validate_vectors(CONTEXT, old_vectors)?;
    if old_centroid.len() != dim
        || new_centroids.iter().any(|centroid| centroid.len() != dim)
    {
        return Err(format!(
            "{CONTEXT}: centroid dimension must match the vectors"
        ));
    }
    for (cluster, vectors, centroid) in neighbors {
        if centroid.len() != dim {
            return Err(format!(
                "{CONTEXT}: neighbour cluster {cluster} centroid dimension mismatch"
            ));
        }
        for vector in vectors {
            if vector.len() != dim {
                return Err(format!(
                    "{CONTEXT}: neighbour cluster {cluster} vector dimension mismatch"
                ));
            }
        }
    }

    let mut moves = Vec::new();
    let mut old_candidates = 0usize;
    for (index, vector) in old_vectors.iter().enumerate() {
        if !old_posting_needs_check(vector, old_centroid, new_centroids) {
            continue;
        }
        old_candidates += 1;
        let (slot, new_distance) = nearest_centroid(vector, new_centroids)
            .expect("two new centroids are non-empty");
        // A split posting is deleted, so every vector needs a new home; only a
        // strictly better neighbour can pull it out of the two new clusters.
        let mut best_cluster = None;
        let mut best_distance = new_distance;
        for (cluster, vectors, centroid) in neighbors {
            if vectors.is_empty() {
                continue;
            }
            let distance = sq_l2(vector, centroid);
            if distance < best_distance {
                best_distance = distance;
                best_cluster = Some(*cluster);
            }
        }
        moves.push(ReassignMove {
            from_cluster: old_cluster,
            vector_index: index,
            target: match best_cluster {
                Some(cluster) => ReassignTarget::Cluster(cluster),
                None => ReassignTarget::NewCentroid(slot as u8),
            },
        });
    }

    let mut neighbor_candidates = 0usize;
    for (cluster, vectors, current_centroid) in neighbors {
        for (index, vector) in vectors.iter().enumerate() {
            if !neighbor_needs_check(
                vector,
                current_centroid,
                old_centroid,
                new_centroids,
            ) {
                continue;
            }
            neighbor_candidates += 1;
            let (slot, new_distance) = nearest_centroid(vector, new_centroids)
                .expect("two new centroids are non-empty");
            if new_distance < sq_l2(vector, current_centroid) {
                moves.push(ReassignMove {
                    from_cluster: *cluster,
                    vector_index: index,
                    target: ReassignTarget::NewCentroid(slot as u8),
                });
            }
        }
    }

    Ok(ReassignPlan {
        moves,
        old_candidates,
        neighbor_candidates,
    })
}

fn nearest_centroid(vector: &[f32], centroids: &[Vec<f32>]) -> Option<(usize, f64)> {
    centroids
        .iter()
        .enumerate()
        .map(|(index, centroid)| (index, sq_l2(vector, centroid)))
        .min_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)))
}

#[cfg(test)]
mod tests {
    use super::*;

    const EPS: f32 = 1e-4;

    fn assert_close(actual: f32, expected: f32) {
        assert!(
            (actual - expected).abs() <= EPS,
            "expected {expected}, got {actual}"
        );
    }

    fn assert_slice_close(actual: &[f32], expected: &[f32]) {
        assert_eq!(actual.len(), expected.len(), "length mismatch");
        for (i, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
            assert!(
                (a - e).abs() <= EPS,
                "coordinate {i}: expected {e}, got {a}"
            );
        }
    }

    fn counts_of(assignment: &[u8]) -> [usize; 2] {
        let mut counts = [0usize; 2];
        for &label in assignment {
            counts[label as usize] += 1;
        }
        counts
    }

    #[test]
    fn split_two_blobs_recovers_centroids_and_balances() {
        let mut vectors = Vec::new();
        for (x, y) in [(0.0, 0.0), (1.0, 0.0), (0.0, 1.0), (1.0, 1.0)] {
            vectors.push(vec![x, y]);
        }
        for (x, y) in [(10.0, 10.0), (11.0, 10.0), (10.0, 11.0), (11.0, 11.0)] {
            vectors.push(vec![x, y]);
        }

        let plan = split_cluster(&vectors, 50).expect("split should succeed");
        assert_eq!(plan.assignment.len(), vectors.len());
        assert!(plan.iterations >= 1);
        assert!(plan.iterations <= 50);

        // The two centroids are the blob means, in either label order.
        let expected = [[0.5, 0.5], [10.5, 10.5]];
        assert!(plan.centroids.iter().any(|c| {
            c.iter()
                .zip(expected[0].iter())
                .map(|(a, b)| (a - b).abs())
                .sum::<f32>()
                <= EPS
        }));
        assert!(plan.centroids.iter().any(|c| {
            c.iter()
                .zip(expected[1].iter())
                .map(|(a, b)| (a - b).abs())
                .sum::<f32>()
                <= EPS
        }));

        // Both blobs are recovered exactly and share the same label.
        assert_eq!(plan.assignment[..4], [1, 1, 1, 1]);
        assert_eq!(plan.assignment[4..], [0, 0, 0, 0]);
        assert_eq!(counts_of(&plan.assignment), [4, 4]);
        assert_close(plan.balance, 1.0);
    }

    #[test]
    fn split_one_dimensional_points_is_balanced_and_contiguous() {
        let vectors: Vec<Vec<f32>> = (0..100).map(|i| vec![i as f32]).collect();
        let plan = split_cluster(&vectors, 100).expect("split should succeed");

        let counts = counts_of(&plan.assignment);
        assert_eq!(counts, [50, 50]);
        assert_close(plan.balance, 1.0);

        // Two centroids: means of 50..99 and 0..49 (label order is arbitrary).
        let mut centroids = plan.centroids.clone();
        centroids.sort_by(|a, b| a[0].total_cmp(&b[0]));
        assert_close(centroids[0][0], 24.5);
        assert_close(centroids[1][0], 74.5);

        // Points are sorted by coordinate, so a contiguous split has exactly one
        // label switch.
        let switches = plan.assignment.windows(2).filter(|w| w[0] != w[1]).count();
        assert_eq!(
            switches, 1,
            "assignment is not contiguous: {:?}",
            plan.assignment
        );

        // Every point still belongs to its nearest centroid.
        for (i, v) in vectors.iter().enumerate() {
            let label = plan.assignment[i] as usize;
            let nearest = if sq_l2(v, &plan.centroids[0]) <= sq_l2(v, &plan.centroids[1])
            {
                0
            } else {
                1
            };
            assert_eq!(
                label, nearest,
                "point {i} is assigned to the wrong centroid"
            );
        }
    }

    #[test]
    fn split_balances_a_skewed_cluster() {
        let mut vectors = vec![vec![0.0f32]; 80];
        vectors.extend(vec![vec![10.0f32]; 20]);

        let plan = split_cluster(&vectors, 50).expect("split should succeed");
        let counts = counts_of(&plan.assignment);
        assert!(counts[0] > 0 && counts[1] > 0);
        assert_eq!(counts[0] + counts[1], 100);
        assert!(
            plan.balance >= MIN_SPLIT_BALANCE,
            "balance {} is below {}: sizes {}/{}",
            plan.balance,
            MIN_SPLIT_BALANCE,
            counts[0],
            counts[1]
        );
        assert_close(plan.balance, balance_ratio(counts));
    }

    #[test]
    fn merge_clusters_uses_point_weighted_mean() {
        let a = vec![vec![0.0f32, 2.0], vec![2.0, 0.0]];
        let b = vec![vec![10.0f32, 20.0], vec![20.0, 30.0], vec![30.0, 40.0]];

        let plan = merge_clusters(&a, &b).expect("merge should succeed");
        assert_eq!(plan.sources, [0, 1]);
        assert_slice_close(&plan.centroid, &[12.4, 18.4]);
        assert_close(plan.balance, 2.0 / 3.0);

        let with_ids =
            merge_clusters_with_sources(&a, &b, [7, 9]).expect("merge should succeed");
        assert_eq!(with_ids.sources, [7, 9]);
        assert_slice_close(&with_ids.centroid, &plan.centroid);
        assert_close(with_ids.balance, plan.balance);
    }

    #[test]
    fn merge_single_points_is_the_midpoint() {
        let plan = merge_clusters(&[vec![1.0f32, 1.0]], &[vec![3.0f32, 3.0]])
            .expect("merge should succeed");
        assert_slice_close(&plan.centroid, &[2.0, 2.0]);
        assert_close(plan.balance, 1.0);
    }

    #[test]
    fn old_posting_check_equation_one() {
        let old = vec![0.0f32];
        let new = vec![vec![10.0f32], vec![20.0]];

        // Positive: v is still nearest to the old centroid.
        assert!(old_posting_needs_check(&[1.0], &old, &new));
        // Ties are inclusive (`<=`): v is equidistant to the new centroid.
        assert!(old_posting_needs_check(&[5.0], &old, &new));
        // Negative: every new centroid is strictly closer than the old one.
        assert!(!old_posting_needs_check(&[100.0], &old, &new));
        // Empty candidate set has no witness.
        assert!(!old_posting_needs_check(&[1.0], &old, &[]));
    }

    #[test]
    fn neighbor_posting_check_equation_two() {
        let old = vec![0.0f32];
        let new = vec![vec![10.0f32], vec![20.0]];
        let current = vec![15.0f32];

        // Positive: v is 5 away from new centroid 10 but 15 away from old 0.
        assert!(neighbor_needs_check(&[15.0], &current, &old, &new));
        // Ties are inclusive.
        assert!(neighbor_needs_check(&[5.0], &current, &old, &new));
        // Negative: v sits left of the old centroid, so all new centroids are
        // strictly farther away.
        assert!(!neighbor_needs_check(&[-5.0], &[-5.0], &old, &new));
        // Empty candidate set has no witness.
        assert!(!neighbor_needs_check(&[15.0], &current, &old, &[]));
    }

    #[test]
    fn split_rejects_invalid_inputs() {
        // Empty input.
        let err = split_cluster(&[], 10).unwrap_err();
        assert!(err.contains("must not be empty"), "unexpected error: {err}");

        // Dimension mismatch.
        let err = split_cluster(&[vec![0.0, 0.0], vec![1.0]], 10).unwrap_err();
        assert!(
            err.contains("dimension mismatch"),
            "unexpected error: {err}"
        );

        // Zero dimension.
        assert!(split_cluster(&[vec![], vec![]], 10).is_err());

        // A single vector cannot be split into two non-empty clusters.
        assert!(split_cluster(&[vec![0.0]], 10).is_err());
    }

    #[test]
    fn split_reports_empty_cluster_for_identical_vectors() {
        let identical = vec![vec![1.0f32, 2.0]; 4];
        let err = split_cluster(&identical, 10).unwrap_err();
        assert!(
            err.contains("empty cluster"),
            "expected an explicit empty-cluster error, got: {err}"
        );
    }

    #[test]
    fn merge_rejects_invalid_inputs() {
        let one = vec![vec![0.0f32]];
        assert!(merge_clusters(&[], &one).is_err());
        assert!(merge_clusters(&one, &[]).is_err());
        assert!(merge_clusters(&[vec![0.0, 1.0]], &[vec![0.0]]).is_err());
        assert!(merge_clusters(&[vec![0.0]], &[vec![0.0, 1.0]]).is_err());
        assert!(merge_clusters(&[vec![]], &[vec![]]).is_err());
    }
}

#[cfg(test)]
mod reassign_tests {
    use super::*;

    #[test]
    fn split_reassign_moves_boundary_vectors_with_npa() {
        // Old posting around the origin; split into x=-1 and x=+1.
        let old_vectors = vec![vec![-1.1, 0.0], vec![1.1, 0.0], vec![5.0, 0.0]];
        let old_centroid = vec![0.0, 0.0];
        let new_centroids = vec![vec![-1.0, 0.0], vec![1.0, 0.0]];
        // Neighbour posting around x=5 with a vector that should now go to +1.
        let neighbor_vectors = vec![vec![1.2, 0.0], vec![9.0, 0.0]];
        let neighbor_centroid = vec![5.0, 0.0];
        let plan = plan_split_reassign(
            7,
            &old_vectors,
            &old_centroid,
            &new_centroids,
            &[(9, neighbor_vectors, neighbor_centroid)],
        )
        .unwrap();
        assert_eq!(plan.old_candidates, 3);
        // The x=5 old-posting vector moves to the neighbour; x=-1.1/+1.1 stay
        // in their new half.
        assert!(plan.moves.iter().any(|m| m.from_cluster == 7
            && m.vector_index == 2
            && m.target == ReassignTarget::Cluster(9)));
        // Neighbour's x=1.2 vector is closer to the new +1 centroid.
        assert!(plan.moves.iter().any(|m| m.from_cluster == 9
            && m.vector_index == 0
            && m.target == ReassignTarget::NewCentroid(1)));
        // The far neighbour vector stays.
        assert!(
            !plan
                .moves
                .iter()
                .any(|m| m.from_cluster == 9 && m.vector_index == 1)
        );
    }

    #[test]
    fn split_reassign_rejects_bad_shapes() {
        assert!(
            plan_split_reassign(0, &[], &[0.0], &[vec![0.0], vec![1.0]], &[]).is_err()
        );
        assert!(
            plan_split_reassign(
                0,
                &[vec![0.0]],
                &[0.0],
                &[vec![0.0]], // one new centroid
                &[]
            )
            .is_err()
        );
    }
}

// ---------------------------------------------------------------------------
// Cluster segment construction (split/merge prototype)
// ---------------------------------------------------------------------------

/// Build v0 `ClusterSegmentData` objects for arbitrary cluster ids and
/// centroids from raw float rows. This is the encoding half of a split/merge:
/// the caller provides the rows that move/stay, the existing shard header
/// (rotator and bit width) and the new centroids; the returned segments can be
/// written with `write_segment` and published by a catalog transaction.
///
/// This helper is deliberately below the catalog layer: no source data, no
/// metadata and no existing segment is read or modified.
pub fn build_cluster_segments(
    header: &crate::rabitq::segment::IndexHeader,
    clusters: &[(u32, Vec<f32>, Vec<(crate::rabitq::key::IndexKey, Vec<f32>)>)],
) -> Result<Vec<crate::rabitq::segment::ClusterSegmentData>, String> {
    use crate::rabitq::RabitqConfig;
    use crate::rabitq::ivf::cluster::ClusterData;
    use crate::rabitq::quantizer::{QuantizeScratch, quantize_with_centroid_parts_into};
    use crate::rabitq::rotation::DynamicRotator;

    const CONTEXT: &str = "build_cluster_segments";
    if clusters.is_empty() {
        return Err(format!("{CONTEXT}: no clusters to build"));
    }
    let rotator = DynamicRotator::deserialize(
        header.dim,
        header.padded_dim,
        header.rotator_type,
        &header.rotator_data,
    )
    .map_err(|error| format!("{CONTEXT}: rotator: {error}"))?;
    let config = RabitqConfig::new(header.total_bits);

    let mut out = Vec::with_capacity(clusters.len());
    for (cluster_id, centroid, rows) in clusters {
        if centroid.len() != header.dim {
            return Err(format!(
                "{CONTEXT}: centroid dimension mismatch for cluster {cluster_id}"
            ));
        }
        let rotated_centroid = rotator.rotate(centroid);
        let mut cluster =
            ClusterData::new(rotated_centroid, header.padded_dim, header.ex_bits);
        let mut scratch = QuantizeScratch::new(header.padded_dim);
        for (key, raw) in rows {
            if raw.len() != header.dim {
                return Err(format!(
                    "{CONTEXT}: vector dimension mismatch for cluster {cluster_id}"
                ));
            }
            let rotated = rotator.rotate(raw);
            let params = quantize_with_centroid_parts_into(
                &rotated,
                &cluster.centroid,
                &config,
                header.metric,
                &mut scratch,
            );
            cluster.append_packed_for_build(
                key.clone(),
                &scratch.packed_binary,
                &scratch.packed_ex,
                params,
            );
        }
        cluster.flush_build_pending();
        out.push(
            crate::rabitq::segment::ClusterSegmentData::from_cluster_data(
                *cluster_id,
                0,
                cluster.centroid,
                header.padded_dim,
                header.ex_bits,
                cluster.ids,
                cluster.batch_data,
                cluster.ex_codes_packed,
                cluster.f_add_ex,
                cluster.f_rescale_ex,
                cluster.delta,
                cluster.vl,
            ),
        );
    }
    Ok(out)
}
