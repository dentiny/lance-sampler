mod common;

use anyhow::Result;
use common::rows;
use lance::Dataset;
use std::process::Command;

fn run(source: &str, dest: &str, args: &[&str], success: bool) {
    let output = Command::new(env!("CARGO_BIN_EXE_lance-sampler"))
        .args([source, dest])
        .args(args)
        .output()
        .unwrap();
    assert_eq!(
        output.status.success(),
        success,
        "{args:?} {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn writes_new_datasets_only() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = |name| tmp.path().join(name).to_str().unwrap().to_owned();
    let source = path("source.lance");
    let mut ds = Dataset::write(rows(0..199), source.as_str(), None).await?;
    ds.append(rows(199..10000), None).await?;

    for (name, args, count) in [
        ("fraction", vec!["--percent", "1"], 100),
        ("historical", vec!["--version", "1", "--percent", "1"], 1),
        (
            "multiple-batches",
            vec!["--rows", "9000", "--seed", "7", "--sample-concurrency", "2"],
            9000,
        ),
        ("empty", vec!["--rows", "0"], 0),
    ] {
        let dest = path(name);
        run(&source, &dest, &args, true);
        let output = Dataset::open(&dest).await?;
        assert_eq!(output.count_rows(None).await?, count);
        assert_eq!(output.schema(), ds.schema());
    }

    run(&source, &path("fraction"), &["--rows", "5"], false);
    assert_eq!(
        Dataset::open(&path("fraction"))
            .await?
            .count_rows(None)
            .await?,
        100
    );
    for bad in [
        vec![],
        vec!["--rows", "1", "--percent", "2"],
        vec!["--rows", "10001"],
        vec!["--rows", "1", "--sample-concurrency", "0"],
        vec!["--percent", "101"],
        vec!["--percent", "1.5"],
    ] {
        run(&source, &path("invalid"), &bad, false);
    }
    assert!(!tmp.path().join("invalid").exists());
    Ok(())
}
