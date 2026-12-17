use anyhow::{Context, Result};
use clap::Parser;
use lance::dataset::write::InsertBuilder;
use lance_sampler::{Size, sample};

#[derive(Parser)]
#[command(about = "Sample rows without replacement into a new Lance dataset")]
struct Args {
    /// Source Lance dataset directory.
    source: String,
    /// Destination Lance dataset directory (create only).
    destination: String,
    /// Exact number of rows.
    #[arg(long, required_unless_present = "percent", conflicts_with = "percent")]
    rows: Option<usize>,
    /// Whole percentage from 0 to 100, rounded down to whole rows.
    #[arg(long, value_parser = clap::value_parser!(u8).range(0..=100))]
    percent: Option<u8>,
    /// Source branch (defaults to main).
    #[arg(long)]
    branch: Option<String>,
    /// Snapshot number (defaults to the latest on the selected branch).
    #[arg(long)]
    version: Option<u64>,
    /// Repeat a selection on the same snapshot.
    #[arg(long)]
    seed: Option<u64>,
    /// Maximum concurrent batch reads for partial samples (default 64, use 1 for serial).
    #[arg(long)]
    sample_concurrency: Option<std::num::NonZeroUsize>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let size = match (args.rows, args.percent) {
        (Some(n), None) => Size::Rows(n),
        (None, Some(p)) => Size::Percent(p),
        _ => unreachable!("clap requires exactly one size"),
    };
    let batches = sample(
        &args.source,
        args.branch.as_deref(),
        args.version,
        size,
        args.seed,
        args.sample_concurrency.map(|n| n.get()),
    )
    .await?;
    let output = InsertBuilder::new(args.destination.as_str())
        .execute_stream(batches)
        .await
        .with_context(|| format!("creating {}", args.destination))?;
    println!(
        "Wrote {} rows to {}",
        output.count_rows(None).await?,
        args.destination
    );
    Ok(())
}
