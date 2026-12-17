//! Random sampling from one immutable Lance snapshot.

use std::{str::FromStr, sync::Arc};

use anyhow::{Context, Result, ensure};
use arrow_schema::{ArrowError, Schema};
use datafusion_physical_plan::{SendableRecordBatchStream, stream::RecordBatchStreamAdapter};
use futures::stream;
use lance::dataset::builder::DatasetBuilder;
use rand::{SeedableRng, rngs::StdRng, seq::index};

/// A percentage stored in basis points to avoid floating-point rounding.
#[derive(Clone, Copy, Debug)]
pub struct Percent(u16);

impl FromStr for Percent {
    type Err = anyhow::Error;

    fn from_str(input: &str) -> Result<Self> {
        let (whole, fraction) = input.split_once('.').unwrap_or((input, ""));
        ensure!(
            !whole.is_empty()
                && whole.bytes().all(|c| c.is_ascii_digit())
                && fraction.len() <= 2
                && fraction.bytes().all(|c| c.is_ascii_digit()),
            "expected a percentage with at most two decimal places"
        );
        let points = format!("{whole}{fraction:0<2}").parse::<u16>()?;
        ensure!(points <= 10000, "percentage must be between 0 and 100");
        Ok(Self(points))
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Size {
    Rows(usize),
    Percent(Percent),
}

impl Size {
    fn count(self, total: usize) -> Result<usize> {
        match self {
            Self::Rows(n) => {
                ensure!(n <= total, "requested {n} rows but snapshot has {total}");
                Ok(n)
            }
            Self::Percent(Percent(points)) => Ok((total as u128 * points as u128 / 10000) as usize),
        }
    }
}

/// Select distinct logical offsets, then read batches in source order.
pub async fn sample(
    source: &str,
    branch: &str,
    version: Option<u64>,
    size: Size,
    seed: Option<u64>,
) -> Result<SendableRecordBatchStream> {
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
        for (input, total, expected) in [
            ("1", 199, 1),
            ("0.29", 10000, 29),
            ("100", 13, 13),
            ("0", 9, 0),
            ("2.5", 200, 5),
        ] {
            assert_eq!(
                Size::Percent(input.parse().unwrap()).count(total).unwrap(),
                expected
            );
        }
        for bad in ["-1", "NaN", "100.01", "0.001", ""] {
            assert!(bad.parse::<Percent>().is_err());
        }
    }
}
