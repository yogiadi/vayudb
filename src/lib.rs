//! VayuDB: a join-focused analytical query engine for data that lives in a lake
//! (Parquet today, Iceberg next), built on Apache DataFusion.
//!
//! DataFusion supplies SQL parsing, planning and Arrow-based execution. VayuDB's own
//! work goes into joins: join ordering, runtime filters and memory-bounded hash joins
//! for the case where two large tables are joined and the engine does not control
//! how the data is laid out.
//!
//! Modules:
//! * [`engine`]  – builds a DataFusion session and registers Parquet tables
//! * [`datagen`] – writes TPC-H tables as Parquet, for benchmarks
//! * [`bench`]   – runs the join benchmark and measures time and peak memory
//! * [`colocated_join`] – merge-joins tables whose files are already aligned by the join key
//! * [`runtime_filter`] – turns on row-level runtime filtering only for joins where it pays off

pub mod bench;
pub mod colocated_join;
pub mod datagen;
pub mod engine;
pub mod merge_join;
pub mod runtime_filter;
