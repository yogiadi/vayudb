//! Correctness tests: VayuDB's optimizations must never change a query's answer.
//!
//! A small TPC-H dataset (scale factor 0.1) is generated once. Every benchmark query
//! runs on plain DataFusion and on VayuDB, and the results must be identical.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{RecordBatch, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::file::metadata::SortingColumn;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;
use vayudb::bench::summarize;
use vayudb::datagen;
use vayudb::engine::{EngineConfig, create_context};

const JOIN: &str = "SELECT COUNT(*) FROM lineitem JOIN orders ON l_orderkey = o_orderkey";

/// Generate the test data once per test run. The generator records each table's
/// sort order in the Parquet metadata, so VayuDB detects it without flags.
fn data_dir() -> &'static Path {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("vayudb-test-{}", std::process::id()));
        let tables = ["orders", "lineitem", "customer"].map(String::from);
        datagen::generate(0.1, &dir, 8, &tables).expect("generate test data");
        dir
    })
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vayudb-test-{name}-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    dir
}

fn setting(key: &str, value: &str) -> (String, String) {
    (key.to_string(), value.to_string())
}

/// The test data is tiny, so DataFusion would collect one side into a single hash
/// table (CollectLeft). These settings force the partitioned join big tables get.
fn big_join_config() -> EngineConfig {
    EngineConfig {
        settings: vec![
            setting(
                "datafusion.optimizer.hash_join_single_partition_threshold",
                "0",
            ),
            setting(
                "datafusion.optimizer.hash_join_single_partition_threshold_rows",
                "0",
            ),
        ],
        ..Default::default()
    }
}

fn plain_config() -> EngineConfig {
    EngineConfig {
        plain: true,
        ..Default::default()
    }
}

fn benchmark_queries() -> Vec<(String, String)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("benchmarks/joins");
    let files = vayudb::bench::query_files(&dir, None).expect("benchmark queries");
    files
        .into_iter()
        .map(|f| {
            let name = f.file_stem().unwrap().to_string_lossy().to_string();
            (name, std::fs::read_to_string(&f).unwrap())
        })
        .collect()
}

async fn run(ctx: &SessionContext, sql: &str) -> String {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    summarize(&batches).unwrap()
}

async fn plan_text(ctx: &SessionContext, sql: &str) -> String {
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    displayable(plan.as_ref()).indent(true).to_string()
}

/// Copy `orders` and `lineitem`, rewriting each file. `reverse` reverses the rows;
/// `sorted_metadata` controls whether the files claim to be sorted by their key.
fn rewrite_tables(dst: &Path, reverse: bool, sorted_metadata: bool) {
    for (table, key) in [("orders", 0), ("lineitem", 0)] {
        std::fs::create_dir_all(dst.join(table)).unwrap();
        for entry in std::fs::read_dir(data_dir().join(table)).unwrap() {
            let path = entry.unwrap().path();
            let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap())
                .unwrap()
                .build()
                .unwrap();
            let mut batches: Vec<RecordBatch> = reader.map(|b| b.unwrap()).collect();
            if reverse {
                batches.reverse();
                for b in &mut batches {
                    let idx = UInt32Array::from_iter_values((0..b.num_rows() as u32).rev());
                    *b = take_record_batch(b, &idx).unwrap();
                }
            }
            let mut props = WriterProperties::builder();
            if sorted_metadata {
                props = props.set_sorting_columns(Some(vec![SortingColumn {
                    column_idx: key,
                    descending: false,
                    nulls_first: false,
                }]));
            }
            let out = File::create(dst.join(table).join(path.file_name().unwrap())).unwrap();
            let schema = Arc::clone(&batches[0].schema());
            let mut writer = ArrowWriter::try_new(out, schema, Some(props.build())).unwrap();
            for b in &batches {
                writer.write(b).unwrap();
            }
            writer.close().unwrap();
        }
    }
}

#[tokio::test]
async fn every_benchmark_query_matches_plain_datafusion() {
    let plain = create_context(&plain_config(), data_dir()).await.unwrap();

    // Tiny batches make runs of equal keys cross batch boundaries often, which
    // exercises the merge join's slow path.
    let mut tiny_batches = big_join_config();
    tiny_batches
        .settings
        .push(setting("datafusion.execution.batch_size", "100"));
    // Explicit `--sorted` declarations must behave like the detected order.
    let mut declared = big_join_config();
    declared.sorted_by = vec![
        ("orders".into(), "o_orderkey".into()),
        ("lineitem".into(), "l_orderkey".into()),
    ];
    let configs = [
        ("partitioned", big_join_config()),
        ("collect-left", EngineConfig::default()),
        ("tiny-batches", tiny_batches),
        ("declared", declared),
    ];

    for (label, config) in configs {
        let vayu = create_context(&config, data_dir()).await.unwrap();
        for (name, sql) in benchmark_queries() {
            let expected = run(&plain, &sql).await;
            let actual = run(&vayu, &sql).await;
            assert_eq!(
                actual, expected,
                "{label}/{name}: result differs from DataFusion"
            );
            let plan = plan_text(&vayu, &sql).await;
            assert!(
                plan.contains("VayuMergeJoinExec"),
                "{label}/{name}: expected a merge join:\n{plan}"
            );
        }
    }
}

#[tokio::test]
async fn sort_order_is_detected_from_parquet_metadata() {
    let vayu = create_context(&big_join_config(), data_dir())
        .await
        .unwrap();
    let plan = plan_text(&vayu, JOIN).await;
    assert!(
        plan.contains("VayuMergeJoinExec"),
        "expected a merge join:\n{plan}"
    );
    assert!(
        !plan.contains("RepartitionExec"),
        "a colocated join needs no shuffle:\n{plan}"
    );
}

#[tokio::test]
async fn hash_join_is_kept_without_sort_metadata() {
    let dir = temp_dir("unsorted-metadata");
    rewrite_tables(&dir, false, false);
    let vayu = create_context(&big_join_config(), &dir).await.unwrap();
    let plain = create_context(&plain_config(), &dir).await.unwrap();
    let plan = plan_text(&vayu, JOIN).await;
    assert!(plan.contains("HashJoinExec"), "{plan}");
    assert!(!plan.contains("VayuMergeJoinExec"), "{plan}");
    assert_eq!(run(&vayu, JOIN).await, run(&plain, JOIN).await);
    std::fs::remove_dir_all(&dir).ok();
}

/// Files whose metadata claims a sort order they don't have must make the query
/// fail, never return a wrong answer.
#[tokio::test]
async fn mislabeled_sort_order_is_an_error_not_a_wrong_answer() {
    let dir = temp_dir("mislabeled");
    rewrite_tables(&dir, true, true);
    let vayu = create_context(&big_join_config(), &dir).await.unwrap();
    let plan = plan_text(&vayu, JOIN).await;
    assert!(plan.contains("VayuMergeJoinExec"), "{plan}");
    let result = vayu.sql(JOIN).await.unwrap().collect().await;
    let err = result.expect_err("a mislabeled file must not produce an answer");
    assert!(err.to_string().contains("not sorted"), "{err}");
    std::fs::remove_dir_all(&dir).ok();
}

/// If a table's files overlap in key range, merging them in file order would not
/// be sorted, so the rule must back off and the answer must stay correct.
#[tokio::test]
async fn overlapping_files_fall_back_to_hash_join() {
    let dir = temp_dir("overlap");
    for table in ["orders", "lineitem"] {
        std::fs::create_dir_all(dir.join(table)).unwrap();
        for entry in std::fs::read_dir(data_dir().join(table)).unwrap() {
            let path = entry.unwrap().path();
            std::fs::copy(&path, dir.join(table).join(path.file_name().unwrap())).unwrap();
        }
    }
    // A second copy of lineitem's first file overlaps it completely.
    std::fs::copy(
        data_dir().join("lineitem/part-001.parquet"),
        dir.join("lineitem/part-001-copy.parquet"),
    )
    .unwrap();

    let vayu = create_context(&big_join_config(), &dir).await.unwrap();
    let plain = create_context(&plain_config(), &dir).await.unwrap();
    let plan = plan_text(&vayu, JOIN).await;
    assert!(
        !plan.contains("VayuMergeJoinExec"),
        "must not merge overlapping files:\n{plan}"
    );
    assert_eq!(run(&vayu, JOIN).await, run(&plain, JOIN).await);
    std::fs::remove_dir_all(&dir).ok();
}
