// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Request-local exclusions must run before top-k and retain durable masks.
//! All fixtures use in-memory object stores; no catalog or native data changes.

use std::collections::HashSet;
use std::sync::Arc;

use lakesoul_vector::rabitq::mutation::MutationState;
use lakesoul_vector::{
    IdAndVecBatch, IndexHeader, IndexKey, IndexStore, IvfRabitqBuilder, IvfRabitqIndex,
    LazyIvfIndex, Metric, RotatorType, SearchParams, SearchResult, SegmentEntry,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;

const DIM: usize = 32;
const NLIST: usize = 2;
const COUNT: usize = 99;
const TOP_K: usize = 9;

fn key(id: usize) -> IndexKey {
    IndexKey::new(id.to_le_bytes())
}

fn point(id: usize) -> Vec<f32> {
    let center = if id % NLIST == 0 { -4.0 } else { 4.0 };
    (0..DIM)
        .map(|d| {
            center
                + (id / NLIST + 1) as f32 * 0.017
                + ((id * 13 + d * 7) % 31) as f32 * 0.003
        })
        .collect()
}

fn index(metric: Metric, bits: usize) -> IvfRabitqIndex {
    let data: Vec<_> = (0..COUNT).map(point).collect();
    let centroids = vec![vec![-4.0; DIM], vec![4.0; DIM]];
    let assignments: Vec<_> = (0..COUNT).map(|id| id % NLIST).collect();
    IvfRabitqIndex::train_with_clusters(
        &data,
        &centroids,
        &assignments,
        bits,
        metric,
        RotatorType::FhtKacRotator,
        42,
        false,
    )
    .unwrap()
}

fn expected_without(
    all: &[SearchResult],
    excluded: &HashSet<IndexKey>,
    top_k: usize,
) -> Vec<SearchResult> {
    all.iter()
        .filter(|hit| !excluded.contains(&hit.id))
        .take(top_k)
        .cloned()
        .collect()
}

fn assert_results(actual: &[SearchResult], expected: &[SearchResult]) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.id, expected.id);
        assert_eq!(actual.version, expected.version);
        assert_eq!(actual.birth_version, expected.birth_version);
        assert_eq!(actual.score.to_bits(), expected.score.to_bits());
    }
}

fn assert_remaining(
    actual: &[SearchResult],
    all: &[SearchResult],
    excluded: &HashSet<IndexKey>,
    top_k: usize,
) {
    let expected = expected_without(all, excluded, top_k);
    assert_eq!(actual.len(), expected.len());
    let mut seen = HashSet::new();
    for (hit, expected) in actual.iter().zip(&expected) {
        assert!(!excluded.contains(&hit.id));
        assert!(seen.insert(&hit.id));
        let original = all
            .iter()
            .find(|candidate| candidate.id == hit.id)
            .expect("returned key must be durably live");
        assert_eq!(hit.version, original.version);
        assert_eq!(hit.birth_version, original.birth_version);
        assert_eq!(hit.score.to_bits(), original.score.to_bits());
        // Heap order among exactly tied scores is intentionally unspecified.
        // The remaining top-k score multiset must still be identical.
        assert_eq!(hit.score.to_bits(), expected.score.to_bits());
    }
}

#[test]
fn nearest_exclusions_keep_full_remaining_topk_and_cached_index_unchanged() {
    for bits in [1, 3, 7] {
        for metric in [Metric::L2, Metric::InnerProduct] {
            let index = index(metric, bits);
            let query = point(11);
            let params = SearchParams::new(TOP_K, NLIST);
            let all = index
                .search(&query, SearchParams::new(COUNT, NLIST))
                .unwrap();
            assert_eq!(all.len(), COUNT);
            let original = index.search(&query, params).unwrap();
            let excluded: HashSet<_> =
                all.iter().take(37).map(|hit| hit.id.clone()).collect();
            let expected = expected_without(&all, &excluded, TOP_K);
            assert_eq!(expected.len(), TOP_K);

            for parallelism in [1, 2] {
                let params = params.with_parallelism(parallelism);
                let actual = index.search_excluding(&query, params, &excluded).unwrap();
                assert_remaining(&actual, &all, &excluded, TOP_K);
                let refs = [query.as_slice(), query.as_slice()];
                for result in index.batch_search_excluding(&refs, params, &excluded) {
                    assert_remaining(&result.unwrap(), &all, &excluded, TOP_K);
                }
            }
            let exclude_all: HashSet<_> = all.iter().map(|hit| hit.id.clone()).collect();
            assert!(
                index
                    .search_excluding(&query, params, &exclude_all)
                    .unwrap()
                    .is_empty()
            );
            for result in index.batch_search_excluding(&[&query], params, &exclude_all) {
                assert!(result.unwrap().is_empty());
            }
            assert_results(&index.search(&query, params).unwrap(), &original);
            assert_results(
                &index
                    .search_excluding(&query, params, &HashSet::new())
                    .unwrap(),
                &original,
            );
            assert_eq!(index.live_len(), COUNT);
        }
    }
}

#[test]
fn unbatched_pending_rows_obey_request_exclusions_before_topk() {
    let mut index = index(Metric::L2, 7);
    let query = point(0);
    let pending: Vec<_> = (0..7)
        .map(|i| {
            query
                .iter()
                .map(|value| value + i as f32 * 0.0001)
                .collect::<Vec<_>>()
        })
        .collect();
    let excluded: HashSet<_> = (1000..1007).map(key).collect();
    index
        .insert_batch(IdAndVecBatch {
            ids: (1000..1007).map(key).collect(),
            vectors: pending.into_iter().flatten().collect(),
        })
        .unwrap();
    let params = SearchParams::new(TOP_K, NLIST);
    let all = index
        .search(&query, SearchParams::new(index.len(), NLIST))
        .unwrap();
    assert_eq!(all.len(), COUNT + 7);
    let original = index.search(&query, params).unwrap();
    assert!(original.iter().any(|hit| excluded.contains(&hit.id)));
    assert_remaining(
        &index.search_excluding(&query, params, &excluded).unwrap(),
        &all,
        &excluded,
        TOP_K,
    );
    for result in index.batch_search_excluding(&[&query], params, &excluded) {
        assert_remaining(&result.unwrap(), &all, &excluded, TOP_K);
    }
    assert_results(&index.search(&query, params).unwrap(), &original);
}

struct MaskedFixture {
    store: Arc<dyn ObjectStore>,
    header: IndexHeader,
    segments: Vec<SegmentEntry>,
    mutation: MutationState,
    eager: IvfRabitqIndex,
}

impl MaskedFixture {
    async fn new(metric: Metric) -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let istore = IndexStore::new(Arc::clone(&store), "request-key-mask".into());
        let base = index(metric, 7);
        let (header, mut segments) = base.write_base_segments(&istore).await.unwrap();
        for entry in &mut segments {
            entry.birth_version = 2;
        }
        let mut builder = IvfRabitqBuilder::load(&istore, &header, &segments)
            .await
            .unwrap();
        builder
            .insert_batch(IdAndVecBatch {
                ids: vec![key(0)],
                vectors: point(31),
            })
            .unwrap();
        let (_, mut replacement) = builder.flush(&istore).await.unwrap();
        for entry in &mut replacement {
            entry.birth_version = 20;
        }
        segments.extend(replacement);
        // A fresh copy of key0 must survive while its old copy and key1 do not.
        let mutation = MutationState::new(30, 2, vec![(key(0), 20), (key(1), 30)]);
        let eager = IvfRabitqIndex::load_from_segments_with_mutations(
            &istore,
            &header,
            &segments,
            Some(&mutation),
        )
        .await
        .unwrap();
        assert_eq!(eager.live_len(), COUNT - 1);
        Self {
            store,
            header,
            segments,
            mutation,
            eager,
        }
    }
}

#[tokio::test]
async fn eager_request_masks_never_resurrect_old_mutations_or_overwrite_revisions() {
    for metric in [Metric::L2, Metric::InnerProduct] {
        let fixture = MaskedFixture::new(metric).await;
        let query = point(0);
        let params = SearchParams::new(TOP_K, NLIST);
        let all = fixture
            .eager
            .search(&query, SearchParams::new(COUNT + 1, NLIST))
            .unwrap();
        assert_eq!(all.len(), COUNT - 1);
        assert!(all.iter().all(|hit| hit.id != key(1)));
        let newest: Vec<_> = all.iter().filter(|hit| hit.id == key(0)).collect();
        assert_eq!(newest.len(), 1);
        assert_eq!(newest[0].birth_version, 20);
        let original = fixture.eager.search(&query, params).unwrap();
        for excluded in [
            HashSet::from([key(0)]),
            all.iter().take(37).map(|hit| hit.id.clone()).collect(),
            HashSet::from([key(1), key(9999)]),
        ] {
            assert_remaining(
                &fixture
                    .eager
                    .search_excluding(&query, params, &excluded)
                    .unwrap(),
                &all,
                &excluded,
                TOP_K,
            );
            for result in
                fixture
                    .eager
                    .batch_search_excluding(&[&query, &query], params, &excluded)
            {
                assert_remaining(&result.unwrap(), &all, &excluded, TOP_K);
            }
            assert_results(&fixture.eager.search(&query, params).unwrap(), &original);
        }
        assert_eq!(fixture.mutation.latest_revision(&key(0)), Some(20));
        assert_eq!(fixture.mutation.latest_revision(&key(1)), Some(30));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lazy_cached_payload_masks_are_request_local_and_keep_durable_validity() {
    for metric in [Metric::L2, Metric::InnerProduct] {
        let fixture = MaskedFixture::new(metric).await;
        let lazy = LazyIvfIndex::open(
            Arc::clone(&fixture.store),
            "request-key-mask",
            91,
            &fixture.header,
            &fixture.segments,
            Some(fixture.mutation.clone()),
        )
        .await
        .unwrap();
        let queries = [point(0), point(31)];
        let refs: Vec<_> = queries.iter().map(Vec::as_slice).collect();
        let originals: Vec<_> = lazy
            .search_batch(&refs, TOP_K, NLIST, 2)
            .into_iter()
            .map(Result::unwrap)
            .collect();
        let all: Vec<_> = lazy
            .search_batch(&refs, COUNT + 1, NLIST, 2)
            .into_iter()
            .map(Result::unwrap)
            .collect();
        for hits in &all {
            assert_eq!(hits.len(), COUNT - 1);
            assert!(hits.iter().all(|hit| hit.id != key(1)));
        }
        for excluded in [
            all[0].iter().take(37).map(|hit| hit.id.clone()).collect(),
            HashSet::from([key(0)]),
            HashSet::from([key(1), key(9999)]),
        ] {
            for (query, result) in lazy
                .search_batch_excluding(&refs, TOP_K, NLIST, 2, &excluded)
                .into_iter()
                .enumerate()
            {
                let actual = result.unwrap();
                assert_eq!(actual.len(), TOP_K);
                assert_remaining(&actual, &all[query], &excluded, TOP_K);
            }
            for (query, result) in lazy
                .search_batch(&refs, TOP_K, NLIST, 2)
                .into_iter()
                .enumerate()
            {
                assert_results(&result.unwrap(), &originals[query]);
            }
        }
    }
}
