//! Correctness tests: VayuDB's optimizations must never change a query's answer.
//!
//! A small TPC-H dataset (scale factor 0.1) is generated once. Every benchmark query
//! runs on plain DataFusion and on VayuDB, and the results must be identical.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;
use vayudb::bench::summarize;
use vayudb::datagen;
use vayudb::engine::{EngineConfig, create_context};

/// Generate the test data once per test run.
fn data_dir() -> &'static Path {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("vayudb-test-{}", std::process::id()));
        let tables = ["orders", "lineitem", "customer"].map(String::from);
        datagen::generate(0.1, &dir, 8, &tables).expect("generate test data");
        dir
    })
}

/// The test data is tiny, so DataFusion would collect one side into a single hash
/// table (CollectLeft). Force the partitioned join that big tables get.
fn big_join_settings() -> Vec<(String, String)> {
    [
        "datafusion.optimizer.hash_join_single_partition_threshold",
        "datafusion.optimizer.hash_join_single_partition_threshold_rows",
    ]
    .map(|k| (k.to_string(), "0".to_string()))
    .to_vec()
}

fn sorted_config() -> EngineConfig {
    EngineConfig {
        settings: big_join_settings(),
        sorted_by: vec![
            ("orders".into(), "o_orderkey".into()),
            ("lineitem".into(), "l_orderkey".into()),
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

#[tokio::test]
async fn every_benchmark_query_matches_plain_datafusion() {
    let plain = create_context(&plain_config(), data_dir()).await.unwrap();
    let vayu = create_context(&sorted_config(), data_dir()).await.unwrap();
    for (name, sql) in benchmark_queries() {
        let expected = run(&plain, &sql).await;
        let actual = run(&vayu, &sql).await;
        assert_eq!(
            actual, expected,
            "{name}: VayuDB result differs from DataFusion"
        );
    }
}

#[tokio::test]
async fn colocated_merge_join_is_used_for_sorted_big_joins() {
    let vayu = create_context(&sorted_config(), data_dir()).await.unwrap();
    let sql = "SELECT COUNT(*) FROM lineitem JOIN orders ON l_orderkey = o_orderkey";
    let plan = plan_text(&vayu, sql).await;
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
async fn hash_join_is_kept_when_sort_order_is_not_declared() {
    let ctx = create_context(&EngineConfig::default(), data_dir())
        .await
        .unwrap();
    let sql = "SELECT COUNT(*) FROM lineitem JOIN orders ON l_orderkey = o_orderkey";
    let plan = plan_text(&ctx, sql).await;
    assert!(plan.contains("HashJoinExec"), "{plan}");
    assert!(!plan.contains("VayuMergeJoinExec"), "{plan}");
}

/// If a table's files overlap in key range, merging them in file order would not
/// be sorted, so the rule must back off and the answer must stay correct.
#[tokio::test]
async fn overlapping_files_fall_back_to_hash_join() {
    let src = data_dir();
    let dir = std::env::temp_dir().join(format!("vayudb-test-overlap-{}", std::process::id()));
    for table in ["orders", "lineitem"] {
        std::fs::create_dir_all(dir.join(table)).unwrap();
        for entry in std::fs::read_dir(src.join(table)).unwrap() {
            let path = entry.unwrap().path();
            std::fs::copy(&path, dir.join(table).join(path.file_name().unwrap())).unwrap();
        }
    }
    // A second copy of lineitem's first file overlaps it completely.
    std::fs::copy(
        src.join("lineitem/part-001.parquet"),
        dir.join("lineitem/part-001-copy.parquet"),
    )
    .unwrap();

    let sql = "SELECT COUNT(*) FROM lineitem JOIN orders ON l_orderkey = o_orderkey";
    let vayu = create_context(&sorted_config(), &dir).await.unwrap();
    let plain = create_context(&plain_config(), &dir).await.unwrap();
    let plan = plan_text(&vayu, sql).await;
    assert!(
        !plan.contains("VayuMergeJoinExec"),
        "must not merge overlapping files:\n{plan}"
    );
    assert_eq!(run(&vayu, sql).await, run(&plain, sql).await);
    std::fs::remove_dir_all(&dir).ok();
}
