// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end test: build a text split, upload it to an object store,
//! download/materialize it in the split cache, and search it.

use std::sync::Arc;

use lakesoul_text::{
    PreparedTextIndex, SplitBundle, TextError, TextIndexConfig, TextSplitMode,
    TextSplitWriter, search_index, search_splits, write_split,
};
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;

const BUDGET: usize = 32 * 1024 * 1024;

async fn open_split(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    entry: &lakesoul_text::TextSplitEntry,
) -> lakesoul_text::tantivy::Index {
    let object = object_store::path::Path::from(format!("{prefix}/{}", entry.filename));
    let bytes = store
        .get(&object)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    SplitBundle::from_bytes(bytes)
        .unwrap()
        .open_index()
        .unwrap()
}

fn config() -> TextIndexConfig {
    TextIndexConfig {
        column_name: "body".to_string(),
        tokenizer: "jieba".to_string(),
        with_positions: true,
        stored: false,
    }
}

fn english_docs() -> Vec<(u64, String)> {
    vec![
        (1, "The Old Man and the Sea".to_string()),
        (2, "The quick brown fox jumps over the lazy dog".to_string()),
        (3, "Rust is a systems programming language".to_string()),
    ]
}

fn chinese_docs() -> Vec<(u64, String)> {
    vec![
        (10, "机器学习与向量检索".to_string()),
        (11, "LakeSoul 是一个云原生湖仓框架".to_string()),
        (12, "全文检索使用倒排索引".to_string()),
    ]
}

#[tokio::test]
async fn build_upload_materialize_and_search_english() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let prefix = "table/_text_index/body/-5/0";

    let entry = write_split(&store, prefix, &config(), &english_docs(), BUDGET)
        .await
        .unwrap();
    assert_eq!(entry.num_docs, 3);
    assert!(entry.file_size > 0);
    assert!(entry.filename.ends_with(".split"));

    let index = open_split(&store, prefix, &entry).await;

    let hits = search_index(&index, "old man sea", 3).unwrap();
    assert_eq!(hits[0].id, 1, "top hit should be the old man");

    let hits = search_index(&index, "systems programming", 3).unwrap();
    assert_eq!(hits[0].id, 3);

    // Reopening from the immutable bundle works.
    let reopened = open_split(&store, prefix, &entry).await;
    assert_eq!(search_index(&reopened, "fox", 1).unwrap()[0].id, 2);

    // Stray syntax characters in user text are dropped leniently, and valid
    // query syntax keeps working.
    let hits = search_index(&reopened, "old man ) sea (", 3).unwrap();
    assert_eq!(hits[0].id, 1);
    let hits = search_index(&reopened, "\"old man\"", 3).unwrap();
    assert_eq!(hits[0].id, 1);
}

#[tokio::test]
async fn chinese_text_is_segmented_by_jieba() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let prefix = "table/_text_index/body/part=1/0";

    let entry = write_split(&store, prefix, &config(), &chinese_docs(), BUDGET)
        .await
        .unwrap();

    let index = open_split(&store, prefix, &entry).await;

    let hits = search_index(&index, "机器学习", 3).unwrap();
    assert_eq!(hits[0].id, 10);

    let hits = search_index(&index, "倒排索引", 3).unwrap();
    assert_eq!(hits[0].id, 12);
}

#[tokio::test]
async fn multiple_splits_merge_into_a_global_top_k() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let prefix = "table/_text_index/body/-5/0";

    let english = write_split(&store, prefix, &config(), &english_docs(), BUDGET)
        .await
        .unwrap();
    let chinese = write_split(&store, prefix, &config(), &chinese_docs(), BUDGET)
        .await
        .unwrap();

    let indexes = vec![
        open_split(&store, prefix, &english).await,
        open_split(&store, prefix, &chinese).await,
    ];

    // "old" only appears in the English split, "机器学习" only in the Chinese
    // one; a merged search returns hits from both.
    let hits = search_splits(&indexes, "old 机器学习", 10, 5).unwrap();
    let ids: Vec<u64> = hits.iter().map(|hit| hit.id).collect();
    assert!(ids.contains(&1), "english hit missing: {ids:?}");
    assert!(ids.contains(&10), "chinese hit missing: {ids:?}");
}

#[tokio::test]
async fn large_batches_are_merged_into_a_single_segment() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let prefix = "table/_text_index/body/-5/0";
    let config = TextIndexConfig {
        column_name: "body".to_string(),
        tokenizer: "en_stem".to_string(),
        with_positions: false,
        stored: false,
    };

    // More text than the minimum memory budget forces the writer to flush
    // several segments while indexing; the split must still be a single
    // segment and keep every live document.
    let filler = "lakesoul distributed lakehouse storage engine ".repeat(6);
    let docs: Vec<(u64, String)> = (0..80_000)
        .map(|id| (id, format!("document {id} {filler}")))
        .collect();
    let entry = write_split(&store, prefix, &config, &docs, 15_000_000)
        .await
        .unwrap();
    assert_eq!(entry.num_docs, docs.len() as u64);

    let index = open_split(&store, prefix, &entry).await;
    assert_eq!(
        index.searchable_segment_ids().unwrap().len(),
        1,
        "the split must be force-merged into one segment"
    );

    let hits = search_index(&index, "distributed lakehouse", 5).unwrap();
    assert_eq!(hits.len(), 5);
}

#[tokio::test]
async fn duplicate_primary_keys_keep_the_last_document() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let prefix = "table/_text_index/body/-5/0";

    // A rebuilt shard reads overlapping versions from several data files;
    // only the last document of each primary key may survive.
    let docs = vec![
        (1, "apple pie".to_string()),
        (2, "banana bread".to_string()),
        (1, "cherry tart".to_string()),
        (1, "date cake".to_string()),
    ];
    let entry = write_split(&store, prefix, &config(), &docs, BUDGET)
        .await
        .unwrap();
    assert_eq!(entry.num_docs, 2, "superseded documents must be deleted");

    let index = open_split(&store, prefix, &entry).await;

    assert!(search_index(&index, "apple", 10).unwrap().is_empty());
    assert!(search_index(&index, "cherry", 10).unwrap().is_empty());
    assert_eq!(search_index(&index, "date", 10).unwrap()[0].id, 1);
    assert_eq!(search_index(&index, "banana", 10).unwrap()[0].id, 2);

    // Statistics must use the same alive bitset as search: the superseded
    // "apple" and "cherry" documents are deleted terms inside the segment and
    // must not contribute to num_docs, token totals, or document frequencies.
    let prepared = PreparedTextIndex::open(&index).unwrap();
    let stats = prepared
        .collect_live_stats(
            &[
                "apple".to_string(),
                "cherry".to_string(),
                "date".to_string(),
                "banana".to_string(),
            ],
            |_| true,
        )
        .unwrap();
    assert_eq!(stats.num_docs, 2);
    assert_eq!(stats.total_tokens, 4);
    assert_eq!(stats.doc_freq.get("apple").copied().unwrap_or(0), 0);
    assert_eq!(stats.doc_freq.get("cherry").copied().unwrap_or(0), 0);
    assert_eq!(stats.doc_freq.get("date"), Some(&1));
    assert_eq!(stats.doc_freq.get("banana"), Some(&1));
}

#[tokio::test]
async fn prepared_index_matches_compatibility_search() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let prefix = "table/_text_index/body/-5/0";
    let entry = write_split(&store, prefix, &config(), &english_docs(), BUDGET)
        .await
        .unwrap();
    let index = open_split(&store, prefix, &entry).await;

    let prepared = PreparedTextIndex::open(&index).unwrap();
    assert_eq!(prepared.num_segments(), 1);
    for query in ["old man sea", "systems programming", "fruit"] {
        assert_eq!(
            prepared.search(query, 3).unwrap(),
            search_index(&index, query, 3).unwrap(),
            "query {query:?}"
        );
    }
    assert!(prepared.search("old man", 0).unwrap().is_empty());
}

#[tokio::test]
async fn strictly_increasing_writer_rejects_repeated_or_reversed_keys() {
    let mut writer =
        TextSplitWriter::new(&config(), BUDGET, TextSplitMode::StrictlyIncreasing)
            .unwrap();
    writer.add_document(2, "first").unwrap();
    assert!(matches!(
        writer.add_document(2, "same key").unwrap_err(),
        TextError::NonIncreasingKey {
            current: 2,
            previous: 2
        }
    ));
    assert!(matches!(
        writer.add_document(1, "reverse").unwrap_err(),
        TextError::NonIncreasingKey {
            current: 1,
            previous: 2
        }
    ));
    // Dropping an unfinished writer discards the staging index and publishes
    // nothing.
    drop(writer);
}

#[tokio::test]
async fn sorted_unique_input_does_not_emit_delete_tombstones() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let prefix = "table/_text_index/body/-5/0";
    let entry = write_split(&store, prefix, &config(), &english_docs(), BUDGET)
        .await
        .unwrap();
    let index = open_split(&store, prefix, &entry).await;
    let segments = index.searchable_segment_metas().unwrap();
    assert_eq!(segments.len(), 1);
    assert!(
        !segments[0].has_deletes(),
        "sorted unique input must not need per-document deletes"
    );
    assert_eq!(segments[0].num_docs(), 3);
}

#[tokio::test]
async fn chinese_sentence_query_is_matched_by_terms() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let prefix = "table/_text_index/body/-5/0";
    // The judged document shares words with the query but not the whole
    // phrase, which is how real Chinese queries behave.  QueryParser turns
    // a whitespace-free token sequence into a phrase, so the query must be
    // analyzed into OR-combined terms instead.
    let target = "重新获取取件码。首先来到丰巢快递柜前,点击屏幕上的取快递;\
                  然后选择取件码取件;输入快递使用的手机号码,点击获取验证码。";
    let mut docs = vec![(1u64, target.to_string())];
    for id in 2..50u64 {
        docs.push((id, format!("文档编号{id}关于机器学习与向量检索的说明")));
    }
    let entry = write_split(&store, prefix, &config(), &docs, BUDGET)
        .await
        .unwrap();

    let index = open_split(&store, prefix, &entry).await;

    let hits = search_index(&index, "蜂巢取快递验证码摁错怎么办", 10).unwrap();
    assert_eq!(hits.first().map(|hit| hit.id), Some(1));

    // Explicit syntax still works: a quoted phrase keeps phrase semantics.
    let hits = search_index(&index, "\"重新获取取件码\"", 10).unwrap();
    assert_eq!(hits.first().map(|hit| hit.id), Some(1));
    let hits = search_index(&index, "\"机器学习 向量检索\"", 10).unwrap();
    assert!(
        hits.is_empty(),
        "a phrase must not match across the intervening word: {hits:?}"
    );
    let hits = search_index(&index, "机器学习 AND 向量检索", 10).unwrap();
    assert_eq!(hits.first().map(|hit| hit.id), Some(2));
}

#[tokio::test]
async fn cache_file_roundtrips_real_split_and_rejects_wrong_key() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let prefix = "table/_text_index/body/-5/1";
    let entry = write_split(&store, prefix, &config(), &english_docs(), BUDGET)
        .await
        .unwrap();
    let object = object_store::path::Path::from(format!("{prefix}/{}", entry.filename));
    let bytes = store
        .get(&object)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    let bundle = SplitBundle::from_bytes(bytes).unwrap();
    let key = format!("store-a\0{prefix}/{}", entry.filename);
    let payload_len = bundle.as_bytes().len() as u64;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("split.cache");
    let written = bundle.write_cache_file(&path, &key).unwrap();
    assert_eq!(written, SplitBundle::cache_file_len(&key, payload_len));
    assert_eq!(
        std::fs::metadata(&path).unwrap().len(),
        written,
        "write_cache_file must return the exact cache file length"
    );

    let opened = SplitBundle::from_cache_file(&path, &key, payload_len).unwrap();
    assert_eq!(opened.as_bytes(), bundle.as_bytes());
    let index = opened.open_index().unwrap();
    let hits = search_index(&index, "old man sea", 3).unwrap();
    assert_eq!(hits[0].id, 1);

    let error =
        SplitBundle::from_cache_file(&path, "other-store", payload_len).unwrap_err();
    assert!(
        matches!(&error, TextError::CacheKeyMismatch),
        "unexpected error: {error}"
    );
}
