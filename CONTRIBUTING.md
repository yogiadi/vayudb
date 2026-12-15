# Contributing to VayuDB

## Build and test

```bash
cargo build --release
cargo test                      # correctness tests (generate a small TPC-H dataset)
cargo fmt --all                 # format
cargo clippy --all-targets -- -D warnings
(cd prototype && python -m pytest tests)   # Python learning prototype
```

CI runs all of these on every push and pull request; a change must pass them to merge.

## Rules for optimizations

- **Never change an answer.** Every optimization must be covered by
  `tests/correctness.rs`, which checks VayuDB against plain DataFusion on every
  benchmark query. Add a test for each new rule, including the cases where it must
  back off.
- **Fall back safely.** If a rule cannot prove its preconditions (for example, that
  files are sorted and don't overlap), it must leave the plan unchanged.

## Benchmarks

```bash
./target/release/vayudb gen --sf 10 --out data/sf10
./target/release/vayudb bench --data data/sf10 --runs 5
```

When comparing against another engine:

- Run the other engine on its **default settings**; don't tune it per query.
- Use the same files, on the same machine, and alternate runs between engines so
  machine noise affects both equally.
- Report time and peak memory, and report losses as well as wins (see BENCHMARKS.md).

## Releases

Push a version tag (`git tag v0.2.0 && git push origin v0.2.0`). The release workflow
builds Linux and macOS binaries and publishes a GitHub Release.

## License

By contributing, you agree that your contributions are licensed under Apache-2.0.
