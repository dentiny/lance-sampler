//! Random sampling from one immutable Lance snapshot.

use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use arrow_schema::{ArrowError, Schema};
use datafusion_physical_plan::{SendableRecordBatchStream, stream::RecordBatchStreamAdapter};
use futures::stream;
use lance::dataset::builder::DatasetBuilder;
use rand::{SeedableRng, rngs::StdRng, seq::index};

#[derive(Clone, Copy, Debug)]
pub enum Size {
    Rows(usize),
    /// Whole percentage from 0 to 100. The row count rounds down.
    Percent(u8),
}

impl Size {
    fn count(self, total: usize) -> Result<usize> {
        match self {
            Self::Rows(n) => {
                ensure!(n <= total, "requested {n} rows but snapshot has {total}");
                Ok(n)
            }
            Self::Percent(percent) => {
                ensure!(percent <= 100, "percentage must be between 0 and 100");
                Ok((total as u128 * u128::from(percent) / 100) as usize)
            }
        }
    }
}

/// Select distinct logical offsets, then read batches in source order.
/// Omit the branch for main and the version for the latest snapshot on that branch.
pub async fn sample(
    source: &str,
    branch: Option<&str>,
    version: Option<u64>,
    size: Size,
    seed: Option<u64>,
) -> Result<SendableRecordBatchStream> {
    let branch = branch.unwrap_or("main");
    let builder = DatasetBuilder::from_uri(source);
    let builder = match (branch, version) {
        ("main", None) => builder,
        ("main", Some(v)) => builder.with_version(v),
        _ => builder.with_branch(branch, version),
    };
    let dataset = builder
        .load()
        .await
        .with_context(|| format!("opening {source} on {branch}"))?;
    let total = dataset.count_rows(None).await?;
    let n = size.count(total)?;
    if n == total && n > 0 {
        return Ok(dataset.scan().try_into_stream().await?.into());
    }

    let mut rng = seed
        .map(StdRng::seed_from_u64)
        .unwrap_or_else(StdRng::from_os_rng);
    let mut offsets: Vec<u64> = index::sample(&mut rng, total, n)
        .into_iter()
        .map(|i| i as u64)
        .collect();
    offsets.sort_unstable();

    let schema = Arc::new(Schema::from(dataset.schema()));
    let batches = stream::try_unfold(
        (dataset, offsets, 0usize),
        |(ds, offsets, start)| async move {
            if start == offsets.len() {
                return Ok(None);
            }
            let end = (start + 8192).min(offsets.len());
            let batch = ds
                .take(&offsets[start..end], ds.schema().clone())
                .await
                .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
            Ok(Some((batch, (ds, offsets, end))))
        },
    );
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_sizes() {
        assert!(Size::Rows(3).count(2).is_err());
        assert_eq!(Size::Rows(0).count(0).unwrap(), 0);
        assert_eq!(Size::Percent(1).count(199).unwrap(), 1);
        assert_eq!(Size::Percent(0).count(9).unwrap(), 0);
        assert_eq!(Size::Percent(100).count(usize::MAX).unwrap(), usize::MAX);
        assert!(Size::Percent(101).count(10).is_err());
    }
}
