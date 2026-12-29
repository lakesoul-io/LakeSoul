// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

/// Key for keeping row order in output
pub static OPTION_KEY_KEEP_ORDERS: &str = "keep_orders";
/// Default value for keeping row order
pub static OPTION_DEFAULT_VALUE_KEEP_ORDERS: &str = "false";

/// Key for memory limit in bytes
pub static OPTION_KEY_MEM_LIMIT: &str = "mem_limit";
/// Key for memory pool size in bytes
pub static OPTION_KEY_POOL_SIZE: &str = "pool_size";
/// Key for memory pool spill dir
pub static OPTION_KEY_POOL_DIR: &str = "pool_dir";
/// Key for hash bucket ID for partitioning
pub static OPTION_KEY_HASH_BUCKET_ID: &str = "hash_bucket_id";
/// Key for CDC (Change Data Capture) column name
pub static OPTION_KEY_CDC_COLUMN: &str = "cdc_column";
/// Key for indicating if data is compacted
pub static OPTION_KEY_IS_COMPACTED: &str = "is_compacted";
/// Key for skipping merge operation during read
pub static OPTION_KEY_SKIP_MERGE_ON_READ: &str = "skip_merge_on_read";
/// Key for maximum file size in bytes
pub static OPTION_KEY_MAX_FILE_SIZE: &str = "max_file_size";
/// Key for pushdown filters in file format
pub static OPTION_KEY_FILE_FILTER_PUSHDOWN: &str = "file_filter_pushdown";
/// Key for spill dir
pub static OPTION_KEY_SPILL_DIR: &str = "spill_dir";
/// Key for using stable sort algorithm
pub static OPTION_KEY_STABLE_SORT: &str = "stable_sort";
/// Key for repartition memory
pub static OPTION_KEY_REPARTITION_MEM_RATIO: &str = "repartition_mem_ratio";
/// Key for selecting the physical file format used by writers
pub static OPTION_KEY_PHYSICAL_FORMAT: &str = "physical_format";
/// Key for the number of batches the reader keeps in flight ahead of the consumer
pub static OPTION_KEY_PREFETCH_SIZE: &str = "prefetch_size";
/// Key for externalizing binary columns into side pack files (JSON object)
pub static OPTION_KEY_BLOB_COLUMNS: &str = "blob_columns";
/// Vector search: column name of the vector index to query
pub static OPTION_KEY_VECTOR_SEARCH_COLUMN: &str = "vector_search_column";
/// Vector search: comma-separated f32 values of the query vector
pub static OPTION_KEY_VECTOR_SEARCH_QUERY: &str = "vector_search_query";
/// Vector search: top-K results to return
pub static OPTION_KEY_VECTOR_SEARCH_TOP_K: &str = "vector_search_top_k";
/// Vector search: number of IVF clusters to probe (default 64)
pub static OPTION_KEY_VECTOR_SEARCH_NPROBE: &str = "vector_search_nprobe";
/// Vector search: clusters probed concurrently, 1 = sequential (default 1)
pub static OPTION_KEY_VECTOR_SEARCH_PARALLELISM: &str = "vector_search_parallelism";
/// Vector search: distance metric (default "L2")
pub static OPTION_KEY_VECTOR_SEARCH_METRIC: &str = "vector_search_metric";
/// Vector search: order the candidates by the index distance instead of the
/// exact re-rank over the vector column (default false).  The reserved
/// `__lakesoul_vector_distance` column carries the L2 (sqrt) distance.
pub static OPTION_KEY_VECTOR_SEARCH_ORDER_BY: &str = "vector_search_order_by";
/// Vector search: direct index prefix path (alternative to auto-detection from files)
pub static OPTION_KEY_VECTOR_SEARCH_INDEX_PREFIX: &str = "vector_search_index_prefix";
/// Vector search: JSON list of several column queries, e.g.
/// `[{"column":"a","query":"0.1,0.2","top_k":10,"weight":0.7}]`.  The
/// candidate sets are intersected; with `vector_search_order_by` the
/// reserved distance column carries the weighted sum of the per-column
/// index distances.
pub static OPTION_KEY_VECTOR_SEARCH_REQUESTS: &str = "vector_search_requests";
/// Text search: column name of the text index to query
pub static OPTION_KEY_TEXT_SEARCH_COLUMN: &str = "text_search_column";
/// Text search: query string parsed by the text index
pub static OPTION_KEY_TEXT_SEARCH_QUERY: &str = "text_search_query";
/// Text search: top-K candidates to retrieve
pub static OPTION_KEY_TEXT_SEARCH_TOP_K: &str = "text_search_top_k";
/// Text search: run the exact post-merge verification pass (default true);
/// SQL pushdown disables it because the residual `text_match` predicate
/// verifies above the scan.
pub static OPTION_KEY_TEXT_SEARCH_VERIFY: &str = "text_search_verify";
/// Text search: expose the BM25 score of each verified row in a
/// `__lakesoul_text_score` column (default false).  Requesting scores also
/// enables the verification pass, which drops stale candidates.
pub static OPTION_KEY_TEXT_SEARCH_SCORES: &str = "text_search_scores";
/// Text search: opt in to returning PK/score candidates directly from the
/// index when one immutable split covers the bucket's only active data file,
/// the index configuration matches the table, and no CDC column or residual
/// filter is present.  The reader still validates every precondition.
pub static OPTION_KEY_TEXT_SEARCH_INDEX_ONLY: &str = "text_search_index_only";
/// Text search: serialized cross-shard BM25 statistics supplied by the SQL
/// executor when one query spans several hash buckets.  Readers score every
/// bucket with these corpus-wide numbers so merged scores and ordering are
/// comparable across buckets; unset keeps shard-local statistics.
pub static OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS: &str = "text_search_global_stats";
/// Text search: internal comma-separated primary keys to exclude from index
/// candidates before top-k truncation.  The SQL prefix+tail touched-set fast
/// path supplies tail-touched keys so the Tantivy collector never lets a
/// stale prefix document occupy a top-k slot.  This is an internal execution
/// option, not a user query parameter; unset means no exclusion.
pub static OPTION_KEY_TEXT_SEARCH_EXCLUDED_PKS: &str = "text_search_excluded_pks";
/// Text search: analyzer configuration the caller expects the index header
/// to match before `text_search_index_only` may bypass row verification.
pub static OPTION_KEY_TEXT_SEARCH_EXPECTED_TOKENIZER: &str =
    "text_search_expected_tokenizer";
pub static OPTION_KEY_TEXT_SEARCH_EXPECTED_POSITIONS: &str =
    "text_search_expected_positions";
pub static OPTION_KEY_TEXT_SEARCH_EXPECTED_STORED: &str = "text_search_expected_stored";
/// Vortex: target row block size (rows) for every column of a written file.
/// Unset keeps the Vortex writer default (8192 rows); columns declared in a
/// table's `vector_index_columns` property have a separate small-block default.
pub static OPTION_KEY_VORTEX_ROW_BLOCK_SIZE: &str = "vortex_row_block_size";
/// Vortex: target uncompressed bytes per data block of a written file.
/// Unset keeps the Vortex writer default (1 MiB); vector columns have a
/// separate small-block default.
pub static OPTION_KEY_VORTEX_DATA_BLOCK_TARGET_BYTES: &str =
    "vortex_data_block_target_bytes";
/// Vortex: target row block size (rows) for the table's vector columns.
/// Unset uses the small vector layout default (1024 rows) whenever the table
/// declares vector columns; other columns keep the Vortex writer default.
pub static OPTION_KEY_VORTEX_VECTOR_ROW_BLOCK_SIZE: &str = "vortex_vector_row_block_size";
/// Vortex: target uncompressed bytes per data block for the table's vector
/// columns. Unset uses the small vector layout default (128 KiB).
pub static OPTION_KEY_VORTEX_VECTOR_DATA_BLOCK_TARGET_BYTES: &str =
    "vortex_vector_data_block_target_bytes";
