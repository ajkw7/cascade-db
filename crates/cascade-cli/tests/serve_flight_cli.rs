#![allow(clippy::expect_used)]

use std::process::Command;

use cascade_core::{ColumnSpec, ColumnType, Result, Row, Scalar, TableSchema};
use cascade_olap::write_rows_to_parquet;
use tempfile::TempDir;

#[test]
fn serve_flight_refuses_non_loopback_without_auth_or_override() -> Result<()> {
    let tmp = TempDir::new()?;
    let parquet_path = tmp.path().join("t.parquet");
    let schema = TableSchema::new(vec![ColumnSpec::new("id", ColumnType::Int64, false)]);
    let rows = vec![Row::new().with_field("id", Scalar::Int64(1))];
    write_rows_to_parquet(&parquet_path, &schema, &rows, 10)?;

    let out = Command::new(env!("CARGO_BIN_EXE_cascade"))
        .args([
            "serve-flight",
            "--bind",
            "0.0.0.0:50051",
            "--table",
            &format!("t={}", parquet_path.display()),
        ])
        .env_remove("CASCADE_FLIGHT_TOKEN")
        .output()?;
    assert!(
        !out.status.success(),
        "must refuse non-loopback without auth"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("non-loopback"), "{stderr}");
    Ok(())
}

/// Runs `serve-flight` on an address that no machine has, so that it ends at the latest when it
/// binds, and returns what it says.
fn serve(token: Option<&str>, args: &[&str]) -> Result<String> {
    let tmp = TempDir::new()?;
    let parquet_path = tmp.path().join("t.parquet");
    let schema = TableSchema::new(vec![ColumnSpec::new("id", ColumnType::Int64, false)]);
    let rows = vec![Row::new().with_field("id", Scalar::Int64(1))];
    write_rows_to_parquet(&parquet_path, &schema, &rows, 10)?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_cascade"));
    command
        .args(["serve-flight", "--bind", "192.0.2.1:50051", "--table"])
        .arg(format!("t={}", parquet_path.display()))
        .args(args)
        .env_remove("CASCADE_FLIGHT_TOKEN");
    if let Some(token) = token {
        command.env("CASCADE_FLIGHT_TOKEN", token);
    }
    let out = command.output()?;
    assert!(!out.status.success());
    Ok(String::from_utf8_lossy(&out.stderr).into_owned())
}

#[test]
fn serve_flight_refuses_an_empty_token() -> Result<()> {
    for token in ["", " \n"] {
        // Not even with this flag: a token was meant to be there.
        let stderr = serve(Some(token), &["--allow-unauthenticated"])?;
        assert!(stderr.contains("must not be empty"), "{stderr}");
        let stderr = serve(None, &["--auth-token", token])?;
        assert!(stderr.contains("must not be empty"), "{stderr}");
    }
    Ok(())
}

#[test]
fn serve_flight_warns_about_a_token_without_tls() -> Result<()> {
    let stderr = serve(Some("secret\n"), &[])?;
    assert!(
        stderr.contains("WARNING") && stderr.contains("clear text"),
        "{stderr}"
    );

    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../cascade-flight/tests/tls");
    let (cert, key) = (format!("{dir}/server.pem"), format!("{dir}/server.key"));
    let tls = ["--auth-token", "secret", "--tls-cert", &cert, "--tls-key"];
    let stderr = serve(None, &[&tls[..], &[&key]].concat())?;
    assert!(!stderr.contains("WARNING"), "{stderr}");
    let stderr = serve(None, &[&tls[..], &["missing.key"]].concat())?;
    assert!(stderr.contains("missing.key"), "{stderr}");
    let stderr = serve(None, &tls[..4])?;
    assert!(stderr.contains("--tls-key"), "{stderr}");
    Ok(())
}
