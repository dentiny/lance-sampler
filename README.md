# lance-sampler

Create a new local Lance dataset from a uniform random sample without replacement.

Build with a recent stable Rust toolchain, a C/C++ compiler, and `protoc` on PATH.

```sh
cargo build --locked --release
# 500 rows from the latest main snapshot
target/release/lance-sampler source.lance sample.lance --rows 500
# 1% of the visible rows at version 7 of the experiment branch
target/release/lance-sampler source.lance subset.lance --branch experiment --version 7 --percent 1 --seed 42
```

The second path is the output dataset directory itself. An existing Lance dataset
will never be overwritten. Output contains the sampled columns and rows in source
order, with its own version history and no copied indexes.

- Omit `--branch` for `main`. Omit `--version` for the latest version of the chosen branch.
- Choose exactly one of `--rows N` or `--percent P`. Requesting more rows than
  the snapshot contains fails. Percentages range from 0 to 100 with up to two
  decimal places. The row count rounds down, so 1% of 99 rows produces an empty
  dataset with the original schema.
- Pass `--seed` to repeat a selection with the same build and snapshot.

Partial samples keep the selected offsets in memory and read up to 8,192 rows
per batch. A full sample scans the dataset directly.

Run `cargo test --locked` to exercise the library and CLI against temporary Lance datasets.
