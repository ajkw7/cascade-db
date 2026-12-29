#![allow(clippy::expect_used)]

use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

use cascade_core::Result;
use cascade_log::{ConsumerGroup, LogReader, partition_of};
use cascade_olap::{Catalog, QueryEngine};
use tempfile::TempDir;

fn cascade(dir: &Path, args: &[&str]) -> Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_cascade"))
        .current_dir(dir)
        .args(args)
        .output()?)
}

fn ok(dir: &Path, args: &[&str]) -> Result<String> {
    let out = cascade(dir, args)?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{args:?}: {stderr}");
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn fails(dir: &Path, args: &[&str], message: &str) -> Result<()> {
    let out = cascade(dir, args)?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{args:?} must fail");
    assert!(stderr.contains(message), "{args:?}: {stderr}");
    Ok(())
}

fn rows(dir: &Path, table: &str) -> Result<Vec<String>> {
    let mut catalog = Catalog::new();
    catalog.register_path("t", dir.join(table))?;
    let table = QueryEngine::new(catalog)
        .execute_sql("SELECT * FROM t")?
        .format_table()?;
    let mut rows: Vec<String> = table.lines().map(str::to_string).collect();
    rows.sort();
    Ok(rows)
}

/// Orders that are created, moved to another region and partly deleted.
fn changes(range: std::ops::Range<i64>) -> String {
    let mut out = String::new();
    for i in range {
        let ts = i * 700;
        let row = |id: i64, region: &str, amount: i64| {
            format!(r#"{{"id":{id},"region":"{region}","amount":{amount}}}"#)
        };
        out += &format!(r#"{{"op":"c","after":{},"ts_ms":{ts}}}"#, row(i, "eu", i));
        out.push('\n');
        if i % 3 == 0 && i > 5 {
            let (old, new) = (row(i - 5, "eu", i - 5), row(i - 5, "us", i));
            out += &format!(r#"{{"op":"u","before":{old},"after":{new},"ts_ms":{ts}}}"#);
            out.push('\n');
        }
        if i % 4 == 0 && i > 8 {
            out += &format!(r#"{{"op":"d","before":{{"id":{}}},"ts_ms":{ts}}}"#, i - 7);
            out.push('\n');
        }
    }
    out
}

const LOG_JOB: [&str; 9] = [
    "stream",
    "--input-log",
    "log",
    "--group",
    "job",
    "--primary-key",
    "id",
    "--output-parquet",
    "out",
];

fn log_job<'a>(extra: &[&'a str]) -> Vec<&'a str> {
    [&LOG_JOB[..], &["--checkpoint-dir", "ckpt"], extra].concat()
}

fn append(dir: &Path, events: &str) -> Result<()> {
    fs::write(dir.join("in.jsonl"), events)?;
    ok(
        dir,
        &[
            "log",
            "append",
            "--dir",
            "log",
            "--input",
            "in.jsonl",
            "--key-field",
            "id",
            "--batch-size",
            "5",
        ],
    )?;
    Ok(())
}

fn job(partitions: &str, events: &str) -> Result<TempDir> {
    let dir = TempDir::new()?;
    let create = ["log", "create", "--dir", "log", "--segment-bytes", "300"];
    ok(
        dir.path(),
        &[&create[..], &["--partitions", partitions]].concat(),
    )?;
    append(dir.path(), events)?;
    Ok(dir)
}

#[test]
fn a_log_gives_the_result_of_the_file_it_was_filled_from() -> Result<()> {
    let dir = job("1", &changes(0..60))?;
    ok(dir.path(), &log_job(&[]))?;
    ok(
        dir.path(),
        &[
            "stream",
            "--input",
            "in.jsonl",
            "--primary-key",
            "id",
            "--output-parquet",
            "file_out",
            "--checkpoint-dir",
            "file_ckpt",
        ],
    )?;
    assert_eq!(rows(dir.path(), "out")?, rows(dir.path(), "file_out")?);
    Ok(())
}

/// Deletes the newest checkpoints one by one, and with them everything that came later, as if
/// the job had crashed right after an earlier one.
#[test]
fn a_restart_from_any_checkpoint_gives_the_same_result() -> Result<()> {
    for every in ["1", "7"] {
        let extra = ["--checkpoint-every", every];
        let dir = job("3", &changes(0..40))?;
        ok(dir.path(), &log_job(&extra))?;
        let expected = rows(dir.path(), "out")?;
        for _ in 0..4 {
            let mut checkpoints: Vec<_> = fs::read_dir(dir.path().join("ckpt"))?
                .map(|e| e.map(|e| e.path()))
                .collect::<std::io::Result<_>>()?;
            checkpoints.retain(|p| {
                let name = p
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned();
                name.starts_with("chk-")
            });
            checkpoints.sort();
            fs::remove_dir_all(checkpoints.last().expect("checkpoints"))?;
            let out = ok(dir.path(), &log_job(&extra))?;
            assert!(out.contains("Resuming from"), "{out}");
            assert_eq!(rows(dir.path(), "out")?, expected, "every {every}");
        }
    }
    Ok(())
}

#[test]
fn a_job_goes_on_after_append_and_trim() -> Result<()> {
    let extra = ["--checkpoint-every", "5"];
    let reference = job("1", &(changes(0..40) + &changes(40..80)))?;
    ok(reference.path(), &log_job(&extra))?;

    let dir = job("1", &changes(0..40))?;
    ok(dir.path(), &log_job(&extra))?;
    let trimmed = ok(dir.path(), &["log", "trim", "--dir", "log"])?;
    assert!(!trimmed.contains("Deleted 0 files"), "{trimmed}");
    append(dir.path(), &changes(40..80))?;
    ok(dir.path(), &log_job(&extra))?;
    assert_eq!(rows(dir.path(), "out")?, rows(reference.path(), "out")?);

    let described = ok(dir.path(), &["log", "describe", "--dir", "log"])?;
    assert!(described.contains("Group job: at ["), "{described}");
    Ok(())
}

#[test]
fn refuses_what_would_give_wrong_results() -> Result<()> {
    let dir = job("2", &changes(0..20))?;
    let dir = dir.path();
    // The same job without --primary-key.
    let without_pk = [
        "stream",
        "--input-log",
        "log",
        "--group",
        "other",
        "--output-parquet",
        "out2",
        "--checkpoint-dir",
        "ckpt2",
    ];
    fails(dir, &without_pk, "--primary-key")?;

    // Filled by region, the changes of an order can be in several partitions.
    ok(dir, &["log", "create", "--dir", "by_region"])?;
    let line = r#"{"op":"c","after":{"id":1,"region":"eu","amount":1},"ts_ms":5}"#;
    fs::write(dir.join("one.jsonl"), line)?;
    let append = [
        "log",
        "append",
        "--dir",
        "by_region",
        "--input",
        "one.jsonl",
    ];
    ok(dir, &[&append[..], &["--key-field", "region"]].concat())?;
    let mut by_region = log_job(&[]);
    by_region[2] = "by_region";
    fails(dir, &by_region, "not the value of the primary key")?;

    let moved = r#"{"op":"u","before":{"id":1},"after":{"id":2},"ts_ms":5}"#;
    fs::write(dir.join("one.jsonl"), format!("{line}\n{moved}\n"))?;
    fails(
        dir,
        &[&append[..], &["--key-field", "id"]].concat(),
        "the 1 lines before it were appended",
    )?;

    // Another log at the same path.
    fs::remove_dir_all(dir.join("ckpt"))?;
    fs::remove_dir_all(dir.join("out"))?;
    ok(dir, &log_job(&[]))?;
    fs::remove_dir_all(dir.join("log"))?;
    ok(dir, &["log", "create", "--dir", "log", "--partitions", "2"])?;
    fails(dir, &log_job(&[]), "different log_id")?;
    Ok(())
}

#[test]
fn idempotent_producer_retry_different_batch_sizes_growth_fencing_and_trim() -> Result<()> {
    let dir = TempDir::new()?;
    let root = dir.path();
    ok(
        root,
        &[
            "log",
            "create",
            "--dir",
            "log",
            "--partitions",
            "3",
            "--segment-bytes",
            "300",
        ],
    )?;

    // 1. Simulate interrupted mid-file write (only first 12 events written).
    let partial = changes(0..12);
    let full = changes(0..24);
    let grown = changes(0..32);
    fs::write(root.join("partial.jsonl"), &partial)?;
    fs::write(root.join("full.jsonl"), &full)?;
    fs::write(root.join("grown.jsonl"), &grown)?;

    let out1 = ok(
        root,
        &[
            "log",
            "append",
            "--dir",
            "log",
            "--input",
            "partial.jsonl",
            "--key-field",
            "id",
            "--batch-size",
            "5",
            "--producer",
            "ingest-1",
            "--epoch",
            "0",
        ],
    )?;
    assert!(out1.contains("Appended "), "{out1}");
    assert!(!out1.contains("duplicates skipped"), "{out1}");

    // 2. Retry full file with a DIFFERENT --batch-size: earlier records skipped, remainder appended.
    let out2 = ok(
        root,
        &[
            "log",
            "append",
            "--dir",
            "log",
            "--input",
            "full.jsonl",
            "--key-field",
            "id",
            "--batch-size",
            "7",
            "--producer",
            "ingest-1",
            "--epoch",
            "0",
        ],
    )?;
    assert!(out2.contains("duplicates skipped"), "{out2}");

    // 3. Re-running full file again appends 0 records.
    let out3 = ok(
        root,
        &[
            "log",
            "append",
            "--dir",
            "log",
            "--input",
            "full.jsonl",
            "--key-field",
            "id",
            "--batch-size",
            "3",
            "--producer",
            "ingest-1",
            "--epoch",
            "0",
        ],
    )?;
    assert!(out3.contains("Appended 0 records"), "{out3}");
    assert!(out3.contains("duplicates skipped"), "{out3}");

    // 4. Stream from log and compare with direct file stream to prove zero duplicates!
    ok(root, &log_job(&["--checkpoint-every", "4"]))?;
    ok(
        root,
        &[
            "stream",
            "--input",
            "full.jsonl",
            "--primary-key",
            "id",
            "--output-parquet",
            "file_out",
            "--checkpoint-dir",
            "file_ckpt",
        ],
    )?;
    assert_eq!(rows(root, "out")?, rows(root, "file_out")?);

    // 5. Trim consumed segments and re-append grown file: old records still deduplicated!
    let trimmed = ok(root, &["log", "trim", "--dir", "log"])?;
    assert!(!trimmed.contains("Deleted 0 files"), "{trimmed}");
    let out4 = ok(
        root,
        &[
            "log",
            "append",
            "--dir",
            "log",
            "--input",
            "grown.jsonl",
            "--key-field",
            "id",
            "--batch-size",
            "4",
            "--producer",
            "ingest-1",
            "--epoch",
            "0",
        ],
    )?;
    assert!(out4.contains("duplicates skipped"), "{out4}");

    // 6. Describe prints producer states.
    let desc = ok(root, &["log", "describe", "--dir", "log"])?;
    assert!(desc.contains("Producer ingest-1:"), "{desc}");

    // 7. Higher epoch succeeds, then lower epoch is fenced.
    let epoch1 = ok(
        root,
        &[
            "log",
            "append",
            "--dir",
            "log",
            "--input",
            "partial.jsonl",
            "--key-field",
            "id",
            "--producer",
            "ingest-1",
            "--epoch",
            "1",
        ],
    )?;
    assert!(!epoch1.contains("duplicates skipped"), "{epoch1}");
    fails(
        root,
        &[
            "log",
            "append",
            "--dir",
            "log",
            "--input",
            "partial.jsonl",
            "--key-field",
            "id",
            "--producer",
            "ingest-1",
            "--epoch",
            "0",
        ],
        "fenced",
    )?;
    Ok(())
}

/// Appends `events` as the producer `p`, from a file or through the standard input.
fn produce(dir: &Path, events: &str, stdin: bool, extra: &[&str]) -> Result<Output> {
    let input = if stdin { "-" } else { "produce.jsonl" };
    if !stdin {
        fs::write(dir.join(input), events)?;
    }
    let mut child = Command::new(env!("CARGO_BIN_EXE_cascade"))
        .current_dir(dir)
        .args(["log", "append", "--dir", "log", "--key-field", "id"])
        .args(["--input", input])
        .args(extra)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(mut pipe) = child.stdin.take()
        && stdin
    {
        // The command may refuse the input before it has read all of it.
        let _ = pipe.write_all(events.as_bytes());
    }
    Ok(child.wait_with_output()?)
}

const P: [&str; 2] = ["--producer", "p"];

fn produced(dir: &Path, events: &str, stdin: bool, extra: &[&str], message: &str) -> Result<()> {
    let out = produce(dir, events, stdin, &[&P[..], extra].concat())?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(stdout.trim(), message);
    Ok(())
}

/// Appending `events` must fail with `message` and leave the log as it is.
fn refused(dir: &Path, events: &str, extra: &[&str], message: &str) -> Result<()> {
    let before = ok(dir, &["log", "describe", "--dir", "log"])?;
    for stdin in [false, true] {
        let out = produce(dir, events, stdin, &[&P[..], extra].concat())?;
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{events}");
        assert!(stderr.contains(message), "{stderr}");
        assert_eq!(ok(dir, &["log", "describe", "--dir", "log"])?, before);
    }
    Ok(())
}

fn numbered(range: std::ops::Range<i64>, value: &str) -> String {
    range
        .map(|i| format!("{{\"id\":{i},\"v\":\"{value}\"}}\n"))
        .collect()
}

#[test]
fn producer_refuses_other_content_and_stores_none_of_it() -> Result<()> {
    for partitions in ["1", "3"] {
        let tmp = TempDir::new()?;
        let dir = tmp.path();
        let create = ["log", "create", "--dir", "log", "--segment-bytes", "1"];
        ok(dir, &[&create[..], &["--partitions", partitions]].concat())?;
        let a = numbered(0..30, "a");
        produced(
            dir,
            &a,
            false,
            &["--batch-size", "7"],
            "Appended 30 records",
        )?;

        let hint = "another producer ID (--producer) or a higher --epoch";
        // Longer, as long and shorter than what is stored, and different only at the end.
        refused(dir, &numbered(0..40, "b"), &[], hint)?;
        refused(dir, &numbered(0..30, "b"), &["--batch-size", "4"], hint)?;
        refused(dir, &numbered(0..5, "b"), &[], hint)?;
        let late = numbered(0..29, "a") + &numbered(29..60, "b");
        refused(dir, &late, &["--batch-size", "1"], hint)?;
        // New records of other partitions come before the first one that differs.
        let last = partition_of(b"29", partitions.parse().expect("number"));
        let new: String = (30..60)
            .filter(|i: &i64| partition_of(i.to_string().as_bytes(), 3) != last)
            .map(|i| numbered(i..i + 1, "a"))
            .collect();
        let shuffled = numbered(0..29, "a") + &new + &numbered(29..30, "b");
        refused(dir, &shuffled, &["--batch-size", "1"], hint)?;
        // Without some of the stored records, new ones do not belong to a retry.
        let gap = numbered(0..29, "a") + &new;
        refused(dir, &gap, &["--batch-size", "1"], hint)?;
        refused(
            dir,
            &(numbered(0..9, "a") + &numbered(40..99, "a")),
            &[],
            hint,
        )?;

        for stdin in [false, true] {
            let all_there = "Appended 0 records (30 duplicates skipped)";
            produced(dir, &a, stdin, &["--batch-size", "4"], all_there)?;
            produced(dir, &a.replace('\n', "\r\n"), stdin, &[], all_there)?;
        }
        let start = numbered(0..11, "a");
        produced(
            dir,
            &start,
            false,
            &[],
            "Appended 0 records (11 duplicates skipped)",
        )?;

        // Once a group has consumed the records, only the digests are left to compare with.
        let log = LogReader::open(dir.join("log"))?;
        let ends = (0..log.info().partitions).map(|p| Ok(log.offsets(p)?.1));
        ConsumerGroup::join(dir.join("log"), "g")?.commit(&ends.collect::<Result<Vec<_>>>()?)?;
        let trimmed = ok(dir, &["log", "trim", "--dir", "log"])?;
        assert!(!trimmed.contains("Deleted 0 files"), "{trimmed}");
        refused(dir, &numbered(0..40, "b"), &["--batch-size", "3"], hint)?;
        refused(dir, &numbered(0..30, "b"), &[], hint)?;
        let grown = numbered(0..33, "a");
        let message = "Appended 3 records (30 duplicates skipped)";
        produced(
            dir,
            &grown,
            partitions == "3",
            &["--batch-size", "2"],
            message,
        )?;

        // Other input goes in as another producer, or with a higher epoch.
        let b = numbered(0..4, "b");
        let out = produce(dir, &b, false, &["--producer", "q"])?;
        assert!(out.status.success());
        produced(dir, &b, true, &["--epoch", "1"], "Appended 4 records")?;
    }
    Ok(())
}

#[test]
fn a_higher_epoch_fences_the_old_one_on_all_partitions() -> Result<()> {
    let tmp = TempDir::new()?;
    let dir = tmp.path();
    ok(dir, &["log", "create", "--dir", "log", "--partitions", "3"])?;
    produced(
        dir,
        &numbered(0..1, "a"),
        false,
        &["--epoch", "1"],
        "Appended 1 records",
    )?;
    let old = ["--epoch", "0", "--batch-size", "1"];
    refused(dir, &numbered(1..20, "a"), &old, "fenced")?;
    Ok(())
}

#[test]
fn an_interrupted_append_counts_skipped_lines_too() -> Result<()> {
    let tmp = TempDir::new()?;
    let dir = tmp.path();
    ok(dir, &["log", "create", "--dir", "log", "--partitions", "2"])?;
    let good = numbered(0..5, "a");
    produced(dir, &good, false, &[], "Appended 5 records")?;
    let bad = numbered(0..7, "a") + "\nnot json\n";
    let out = produce(dir, &bad, false, &P)?;
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    let expected = "all 7 lines before it (not counting blank ones) are in the log: \
                    2 appended now, 5 already there";
    assert!(
        stderr.contains("line 9:") && stderr.contains(expected),
        "{stderr}"
    );
    Ok(())
}
