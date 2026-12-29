#![allow(clippy::expect_used)]

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use cascade_core::Result;
use cascade_olap::{Catalog, QueryEngine};
use tempfile::TempDir;

fn events(range: std::ops::Range<i64>) -> String {
    range
        .map(|i| {
            let region = if i % 3 == 0 { "eu" } else { "us" };
            // Some events arrive late, a few of them too late for their window.
            let ts = match (i % 7, i % 11) {
                (6, _) => i * 1_000 - 9_000,
                (_, 10) => i * 1_000 - 25_000,
                _ => i * 1_000,
            };
            format!(r#"{{"op":"c","after":{{"region":"{region}","amount":{i}.5}},"ts_ms":{ts}}}"#)
                + "\n"
        })
        .collect()
}

/// Runs `cascade stream` on `dir/in.jsonl`, writing to `dir/out` and `dir/ckpt`.
fn stream(dir: &Path, extra: &[&str]) -> Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_cascade"))
        .arg("stream")
        .arg("--input")
        .arg(dir.join("in.jsonl"))
        .arg("--output-parquet")
        .arg(dir.join("out"))
        .arg("--checkpoint-dir")
        .arg(dir.join("ckpt"))
        .arg("--late-output")
        .arg(dir.join("late.jsonl"))
        .args(extra)
        .output()?)
}

fn stream_ok(dir: &Path, extra: &[&str]) -> Result<()> {
    let out = stream(dir, extra)?;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}

/// All output rows and late events, in a comparable order.
fn output(dir: &Path) -> Result<(Vec<String>, String)> {
    let mut catalog = Catalog::new();
    catalog.register_path("t", dir.join("out"))?;
    let table = QueryEngine::new(catalog)
        .execute_sql("SELECT * FROM t")?
        .format_table()?;
    let mut rows: Vec<String> = table.lines().map(str::to_string).collect();
    rows.sort();
    Ok((rows, fs::read_to_string(dir.join("late.jsonl"))?))
}

fn part_files(out: &Path) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in fs::read_dir(out)? {
        names.push(entry?.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    Ok(names)
}

fn job(input: &str) -> Result<TempDir> {
    let dir = TempDir::new()?;
    fs::write(dir.path().join("in.jsonl"), input)?;
    Ok(dir)
}

fn reference(input: &str, extra: &[&str]) -> Result<(Vec<String>, String)> {
    let dir = job(input)?;
    stream_ok(dir.path(), extra)?;
    output(dir.path())
}

#[test]
fn rerun_after_completion_or_crash_does_not_double_count() -> Result<()> {
    for extra in [
        &["--checkpoint-every", "10"][..],
        // No checkpoint is ever taken.
        &["--checkpoint-every", "0"][..],
        &["--checkpoint-every", "10", "--window", "session"][..],
    ] {
        let expected = reference(&events(0..45), extra)?;
        if !extra.contains(&"session") {
            assert!(!expected.1.is_empty(), "the input must produce late events");
        }
        let dir = job(&events(0..45))?;
        stream_ok(dir.path(), extra)?;
        assert_eq!(output(dir.path())?, expected);

        stream_ok(dir.path(), extra)?;
        assert_eq!(output(dir.path())?, expected, "clean rerun, {extra:?}");

        // Crash before the end: operator state is ahead of the checkpoint, the final part
        // is missing, and a part of a checkpoint that never committed is left behind.
        let out = dir.path().join("out");
        let last = part_files(&out)?.pop().expect("final part");
        assert!(last.contains("final"), "{last}");
        let last = out.join(last);
        fs::rename(last, out.join("part-chk-000005-0005.parquet"))?;
        stream_ok(dir.path(), extra)?;
        assert_eq!(
            output(dir.path())?,
            expected,
            "rerun after a crash, {extra:?}"
        );
    }
    Ok(())
}

#[test]
fn rerun_continues_with_appended_input() -> Result<()> {
    let extra = ["--checkpoint-every", "10"];
    let expected = reference(&events(0..80), &extra)?;
    let dir = job(&events(0..45))?;
    stream_ok(dir.path(), &extra)?;
    fs::write(dir.path().join("in.jsonl"), events(0..80))?;
    stream_ok(dir.path(), &extra)?;
    assert_eq!(output(dir.path())?, expected);
    Ok(())
}

#[test]
fn a_different_job_is_refused_and_leaves_the_output_alone() -> Result<()> {
    let extra = ["--checkpoint-every", "10"];
    let dir = job(&events(0..45))?;
    stream_ok(dir.path(), &extra)?;
    let before = output(dir.path())?;

    let refused = |extra: &[&str]| -> Result<String> {
        let out = stream(dir.path(), extra)?;
        assert!(!out.status.success());
        assert_eq!(output(dir.path())?, before);
        Ok(String::from_utf8_lossy(&out.stderr).into_owned())
    };
    assert!(refused(&["--window-size-ms", "5000"])?.contains("different window"));

    // The input was replaced instead of appended to.
    let input = dir.path().join("in.jsonl");
    fs::write(&input, events(100..200))?;
    assert!(refused(&extra)?.contains("input"));
    fs::write(&input, events(0..45))?;

    // New checkpoint directory, old output.
    fs::rename(dir.path().join("ckpt"), dir.path().join("ckpt-old"))?;
    assert!(refused(&extra)?.contains("part files"));
    fs::rename(dir.path().join("ckpt-old"), dir.path().join("ckpt"))?;

    // Committed output that disappeared cannot be rebuilt from the checkpoint.
    fs::rename(
        dir.path().join("out/part-chk-000002-0002.parquet"),
        dir.path().join("moved"),
    )?;
    let out = stream(dir.path(), &extra)?;
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("part-chk-000002-0002.parquet"));
    Ok(())
}

#[test]
fn restore_keeps_unrelated_parquet_files_and_adopts_older_checkpoints() -> Result<()> {
    let extra = ["--checkpoint-every", "10"];
    let dir = job(&events(0..45))?;
    stream_ok(dir.path(), &extra)?;
    let expected = output(dir.path())?;

    // Checkpoint directories written before the job file existed.
    fs::remove_file(dir.path().join("ckpt/_stream_job.json"))?;
    let other = dir.path().join("out/other.parquet");
    fs::write(&other, "mine")?;
    stream_ok(dir.path(), &extra)?;
    assert_eq!(fs::read_to_string(&other)?, "mine");
    fs::remove_file(&other)?;
    assert_eq!(output(dir.path())?, expected);
    Ok(())
}

#[test]
fn updates_without_a_before_image_need_a_primary_key() -> Result<()> {
    let with_before = [
        r#"{"op":"c","after":{"id":1,"region":"us","amount":10.0},"ts_ms":1000}"#,
        r#"{"op":"c","after":{"id":2,"region":"us","amount":5.0},"ts_ms":2000}"#,
        r#"{"op":"u","before":{"id":1,"region":"us","amount":10.0},"after":{"id":1,"region":"us","amount":30.0},"ts_ms":1000}"#,
        r#"{"op":"u","before":{"id":2,"region":"us","amount":5.0},"after":{"id":2,"region":"eu","amount":6.0},"ts_ms":2000}"#,
        r#"{"op":"u","before":{"id":1,"region":"us","amount":30.0},"after":{"id":1,"region":"us","amount":40.0},"ts_ms":1000}"#,
        r#"{"op":"d","before":{"id":2,"region":"eu","amount":6.0},"ts_ms":2000}"#,
        r#"{"op":"c","after":{"id":3,"region":"us","amount":1.0},"ts_ms":30000}"#,
    ];
    let without: Vec<String> = with_before
        .iter()
        .enumerate()
        .map(
            |(i, line)| match (line.find(r#""before""#), line.find(r#""after""#)) {
                // The last update keeps its image, so both kinds are mixed.
                (Some(before), Some(after)) if i < 4 => {
                    format!("{}{}", &line[..before], &line[after..])
                }
                _ => line.to_string(),
            },
        )
        .collect();
    // Out-of-orderness keeps every window open until the end, so only final rows appear.
    let extra = ["--checkpoint-every", "2", "--out-of-order-ms", "60000"];
    let expected = reference(&(with_before.join("\n") + "\n"), &extra)?;

    let dir = job(&(without.join("\n") + "\n"))?;
    let out = stream(dir.path(), &extra)?;
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--primary-key"));

    let extra = [&extra[..], &["--primary-key", "id"]].concat();
    stream_ok(dir.path(), &extra)?;
    assert_eq!(output(dir.path())?, expected);
    stream_ok(dir.path(), &extra)?;
    assert_eq!(output(dir.path())?, expected, "rerun from a checkpoint");
    Ok(())
}

#[test]
fn changes_in_a_later_window_need_a_primary_key() -> Result<()> {
    let insert = r#"{"op":"c","after":{"id":1,"region":"us","amount":10.0},"ts_ms":1000}"#;
    let repeated = r#"{"op":"r","after":{"id":1,"region":"us","amount":10.0},"ts_ms":1000}"#;
    let other = r#"{"op":"c","after":{"id":2,"region":"us","amount":5.0},"ts_ms":2000}"#;
    let update = r#"{"op":"u","before":{"id":1,"region":"us","amount":10.0},"after":{"id":1,"region":"us","amount":30.0},"ts_ms":25000}"#;
    let delete = r#"{"op":"d","before":{"id":1,"region":"us","amount":10.0},"ts_ms":25000}"#;
    let moved = r#"{"op":"c","after":{"id":1,"region":"us","amount":30.0},"ts_ms":25000}"#;
    let lines = |lines: &[&str]| lines.join("\n") + "\n";
    // Keeps every window open until the end, so only final rows appear.
    let extra = ["--out-of-order-ms", "60000"];
    let with_key = [&extra[..], &["--primary-key", "id"]].concat();

    for change in [update, delete] {
        let input = lines(&[insert, other, change]);
        let dir = job(&input)?;
        let out = stream(dir.path(), &extra)?;
        assert!(!out.status.success());
        let err = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(err.contains("--primary-key"), "{err}");
        // Nothing is left behind, so the same directories can be used with the option.
        stream_ok(dir.path(), &with_key)?;
        if change == update {
            assert_eq!(
                output(dir.path())?,
                reference(&lines(&[other, moved]), &extra)?
            );
        }
    }

    // Reading a snapshot again changes nothing.
    assert_eq!(
        reference(&lines(&[insert, other, repeated]), &with_key)?,
        reference(&lines(&[insert, other]), &with_key)?
    );
    Ok(())
}

#[test]
fn before_images_may_hold_only_the_primary_key() -> Result<()> {
    let lines = |before: [&str; 2]| {
        [
            r#"{"op":"c","after":{"id":1,"region":"us","amount":10.0},"ts_ms":1000}"#.to_string(),
            r#"{"op":"c","after":{"id":2,"region":"us","amount":5.0},"ts_ms":2000}"#.to_string(),
            r#"{"op":"c","after":{"id":3,"region":"us"},"ts_ms":3000}"#.to_string(),
            format!(r#"{{"op":"d","before":{},"ts_ms":2000}}"#, before[0]),
            format!(r#"{{"op":"d","before":{},"ts_ms":3000}}"#, before[1]),
            r#"{"op":"c","after":{"id":4,"region":"eu","amount":1.0},"ts_ms":30000}"#.to_string(),
        ]
        .join("\n")
            + "\n"
    };
    let extra = [
        "--checkpoint-every",
        "2",
        "--out-of-order-ms",
        "60000",
        "--primary-key",
        "id",
    ];
    let full = [
        r#"{"id":2,"region":"us","amount":5.0}"#,
        r#"{"id":3,"region":"us"}"#,
    ];
    let expected = reference(&lines(full), &extra)?;
    assert!(
        expected
            .0
            .iter()
            .any(|row| row.contains("| us ") && row.contains("| 10 "))
    );

    for key_only in [
        [r#"{"id":2}"#, r#"{"id":3}"#],
        [
            r#"{"id":2,"region":null,"amount":null}"#,
            r#"{"id":3,"region":null,"amount":null}"#,
        ],
    ] {
        assert_eq!(reference(&lines(key_only), &extra)?, expected);
        let dir = job(&lines(key_only))?;
        let out = stream(dir.path(), &extra[..4])?;
        assert!(!out.status.success());
        let err = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(err.contains("--primary-key"), "{err}");
    }
    Ok(())
}

#[test]
fn a_damaged_checkpoint_falls_back_to_the_one_before() -> Result<()> {
    let extra = ["--checkpoint-every", "10"];
    let expected = reference(&events(0..45), &extra)?;
    let dir = job(&events(0..45))?;
    stream_ok(dir.path(), &extra)?;
    let meta = |id: u64| dir.path().join(format!("ckpt/chk-{id:06}/_metadata.json"));
    fs::write(meta(4), "{\"checkpoint_id\": 4,")?;

    let out = stream(dir.path(), &extra)?;
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{stderr}");
    assert!(stderr.contains("chk-000004"), "{stderr}");
    assert!(String::from_utf8_lossy(&out.stdout).contains("Resuming from chk-000003"));
    assert_eq!(output(dir.path())?, expected);

    // With none left, the output is not thrown away without asking.
    for id in 1..=9 {
        if meta(id).exists() {
            fs::write(meta(id), "")?;
        }
    }
    assert!(!stream(dir.path(), &extra)?.status.success());
    assert_eq!(output(dir.path())?, expected);
    Ok(())
}

fn copy_dir(from: &Path, to: &Path) -> Result<()> {
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

/// The fixture is what a run over `events(0..45)` left behind when the project still used
/// `parquet` 54, without the job file, which holds absolute paths.
#[test]
fn a_job_written_with_parquet_54_can_be_queried_and_continued() -> Result<()> {
    let extra = ["--checkpoint-every", "10"];
    let dir = job(&events(0..45))?;
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/parquet-54-job");
    copy_dir(&fixture, dir.path())?;
    assert_eq!(output(dir.path())?, reference(&events(0..45), &extra)?);

    // The statistics in the old files still rule out row groups, and only the right ones.
    let mut catalog = Catalog::new();
    catalog.register_path("t", dir.path().join("out"))?;
    let engine = QueryEngine::new(catalog);
    let sql = "SELECT region FROM t WHERE window_start_ms >= 40000";
    let found = engine.execute_sql(sql)?.total_rows();
    let all = engine
        .execute_sql("SELECT window_start_ms + 0 AS w FROM t WHERE window_start_ms + 0 >= 40000")?;
    assert!(found > 0);
    assert_eq!(found, all.total_rows());
    let plan = engine.execute_sql(&format!("EXPLAIN ANALYZE {sql}"))?;
    let plan = plan.explain_text.unwrap_or_default();
    assert!(plan.contains("row_groups=4/5 pruned"), "{plan}");

    fs::write(dir.path().join("in.jsonl"), events(0..80))?;
    let out = stream(dir.path(), &extra)?;
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(stdout.contains("Resuming from chk-000004"), "{stdout}");
    assert_eq!(output(dir.path())?, reference(&events(0..80), &extra)?);
    Ok(())
}
