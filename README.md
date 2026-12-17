# lance-sampler

Create a new local Lance dataset from a uniform random sample without replacement.

## CLI

Install with a recent stable Rust toolchain, a C/C++ compiler, and `protoc` on PATH.

```sh
cargo install lance-sampler-cli --locked
# 500 rows from the latest main snapshot
lance-sampler source.lance sample.lance --rows 500
# 1% of the visible rows at version 7 of the experiment branch
lance-sampler source.lance subset.lance --branch experiment --version 7 --percent 1 --seed 42
```

The second path is the output dataset directory itself. An existing Lance dataset
will never be overwritten. Output contains the sampled columns and rows in source
order, with its own version history and no copied indexes.

- Omit `--branch` for `main`. Omit `--version` for the latest version of the chosen branch.
- Choose exactly one of `--rows N` or `--percent P`. Requesting more rows than
  the snapshot contains fails. Percentages must be whole numbers
  from 0 to 100. The row count rounds down, so 1% of 99 rows produces an empty
  dataset with the original schema.
- Pass `--seed` to repeat a selection with the same build and snapshot.

Partial samples keep the selected offsets in memory and read up to 8,192 rows
per batch. `--sample-concurrency` limits the number of in-flight batch reads
(default 64). Set it to 1 for serial reads or lower it to reduce memory use
for wide rows. Results stay in source order. Full samples use a direct scan
and ignore the batch concurrency limit.

## Rust library

Add the library with `cargo add lance-sampler`. In an async context, request a
stream of record batches from the latest main snapshot with a fixed seed.

```rust
use lance_sampler::{Size, sample};

let batches = sample("source.lance", None, None, Size::Rows(500), Some(42), None).await?;
```

## Development

Build from source with `cargo build --workspace --release --locked`.
Run `cargo test --workspace --locked` to exercise the library and CLI against temporary Lance datasets.
