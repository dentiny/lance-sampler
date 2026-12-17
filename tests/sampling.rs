mod common;

use anyhow::Result;
use arrow_array::Int32Array;
use common::rows;
use futures::TryStreamExt;
use lance::Dataset;
use lance_sampler::{Size, sample};

async fn ids(path: &str, branch: Option<&str>, version: Option<u64>, n: usize) -> Result<Vec<i32>> {
    ids_with_concurrency(path, branch, version, n, None).await
}

async fn ids_with_concurrency(
    path: &str,
    branch: Option<&str>,
    version: Option<u64>,
    n: usize,
    concurrency: Option<usize>,
) -> Result<Vec<i32>> {
    let batches: Vec<_> = sample(path, branch, version, Size::Rows(n), Some(42), concurrency)
        .await?
        .try_collect()
        .await?;
    let mut result = vec![];
    for batch in batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        result.extend_from_slice(values.values());
    }
    Ok(result)
}

#[tokio::test]
async fn snapshots_and_live_rows() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().to_str().unwrap();
    let mut main = Dataset::write(rows(0..100), path, None).await?;
    let mut branch = main.create_branch("dev", 1u64, None).await?;
    let base = branch.version().version;
    branch.append(rows(500..510), None).await?;
    main.append(rows(100..200), None).await?;
    main.delete("id < 50").await?;

    let selected = ids(path, None, None, 120).await?;
    assert_eq!(selected.len(), 120);
    assert!(selected.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(selected.iter().all(|id| (50..200).contains(id)));
    assert_eq!(selected, ids(path, Some("main"), None, 120).await?);
    assert_eq!(
        ids(path, None, Some(1), 100).await?,
        (0..100).collect::<Vec<_>>()
    );
    assert_eq!(
        ids(path, Some("dev"), None, 110).await?,
        (0..100).chain(500..510).collect::<Vec<_>>()
    );
    assert_eq!(
        ids(path, Some("dev"), Some(base), 100).await?,
        (0..100).collect::<Vec<_>>()
    );
    assert!(ids(path, Some("missing"), None, 1).await.is_err());
    assert!(ids(path, None, Some(999), 1).await.is_err());
    Ok(())
}

#[tokio::test]
async fn partial_sample_spans_multiple_batches() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().to_str().unwrap();
    Dataset::write(rows(0..50000), path, None).await?;
    let selected = ids(path, None, None, 40001).await?;
    assert_eq!(selected.len(), 40001);
    for concurrency in [1, 2] {
        assert_eq!(
            selected,
            ids_with_concurrency(path, None, None, 40001, Some(concurrency)).await?
        );
    }
    assert!(
        ids_with_concurrency(path, None, None, 1, Some(0))
            .await
            .is_err()
    );
    assert!(selected.windows(2).all(|pair| pair[0] < pair[1]));
    Ok(())
}
