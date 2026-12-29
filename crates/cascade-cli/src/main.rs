//! CascadeDB CLI binary — Flink-lite streaming + DuckDB-lite vectorized OLAP engine.

mod log_cmd;

use std::env::VarError;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand, ValueEnum};

use cascade_core::durable::replace_and_sync;
use cascade_core::{AlignmentMode, CascadeError, ColumnSpec, ColumnType, Result, TableSchema};
use cascade_flight::{DEFAULT_MAX_CONCURRENT_QUERIES, FlightServerConfig, TlsFiles};
use cascade_log::LogInfo;
use cascade_olap::{
    Catalog, IcebergStreamSink, ParquetStreamSink, QueryEngine, is_iceberg_table, part_files,
    reset_iceberg_table, retain_part_files, write_rows_to_parquet,
};
use cascade_state::LsmConfig;
use cascade_stream::{
    AggSpec, CdcNormalizerOperator, JsonlCdcSource, JsonlSideOutputSink, LateDataConfig,
    LateEmissionMode, LogSource, LogSourceConfig, MemorySink, PipelineConfig, StreamPipeline,
    StreamSource, WindowAggregateOperator, WindowAssigner, decode_records, inspect_checkpoint_root,
    latest_completed_checkpoint, summarize_window_rows,
};

#[derive(Parser)]
#[command(
    name = "cascade",
    about = "CascadeDB: Flink-lite streaming & DuckDB-lite vectorized columnar engine (Arrow/Parquet)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Clone, Copy, ValueEnum)]
enum CliAlignmentMode {
    Aligned,
    Unaligned,
}

impl From<CliAlignmentMode> for AlignmentMode {
    fn from(m: CliAlignmentMode) -> Self {
        match m {
            CliAlignmentMode::Aligned => AlignmentMode::Aligned,
            CliAlignmentMode::Unaligned => AlignmentMode::Unaligned,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum CliWindowKind {
    Tumbling,
    Sliding,
    Session,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum CliSinkFormat {
    Parquet,
    Iceberg,
}

#[derive(clap::Args)]
struct StreamArgs {
    /// JSONL file to read.
    #[arg(
        long,
        required_unless_present = "input_log",
        conflicts_with = "input_log"
    )]
    input: Option<PathBuf>,
    /// Log to read instead of a file (see `cascade log`).
    #[arg(long, requires = "group")]
    input_log: Option<PathBuf>,
    /// Consumer group of this job in the log. Each job needs its own.
    #[arg(long, requires = "input_log")]
    group: Option<String>,
    #[arg(long)]
    output_parquet: PathBuf,
    #[arg(long)]
    checkpoint_dir: PathBuf,
    #[arg(long, value_enum, default_value = "parquet")]
    sink_format: CliSinkFormat,
    #[arg(long, value_enum, default_value = "tumbling")]
    window: CliWindowKind,
    #[arg(long, default_value_t = 10_000)]
    window_size_ms: i64,
    #[arg(long)]
    slide_ms: Option<i64>,
    #[arg(long, default_value_t = 2_000)]
    out_of_order_ms: i64,
    #[arg(long, default_value_t = 5_000)]
    allowed_lateness_ms: i64,
    #[arg(long)]
    late_output: Option<PathBuf>,
    #[arg(long, value_enum, default_value = "aligned")]
    checkpoint_mode: CliAlignmentMode,
    #[arg(long, default_value_t = 10)]
    checkpoint_every: usize,
    #[arg(long, default_value = "region")]
    key_field: String,
    /// Field identifying a row. Needed if updates in the input have no `before` image, if
    /// `before` images hold only this field, or if rows are changed in a later window than the
    /// one they were counted in; the previous row is then taken from state.
    #[arg(long)]
    primary_key: Option<String>,
    #[arg(long, default_value = "amount")]
    value_field: String,
    #[arg(long, default_value = "ts_ms")]
    ts_field: String,
}

#[derive(Subcommand)]
enum Commands {
    /// Run an end-to-end demo: CDC ingestion, late data, Chandy-Lamport crash/recovery, Parquet, and vectorized SQL.
    Demo {
        #[arg(long)]
        work_dir: Option<PathBuf>,
        #[arg(long, value_enum, default_value = "aligned")]
        mode: CliAlignmentMode,
    },
    /// Stream a JSONL CDC file or a log through watermarked windows into Parquet files.
    ///
    /// Running the same command again resumes from the latest checkpoint.
    Stream(Box<StreamArgs>),
    /// Execute a vectorized SQL query against one or more Parquet or Iceberg tables.
    Query {
        /// Table binding in the form `name=path` (file, Parquet directory, or Iceberg v2 directory).
        #[arg(long = "table", required = true)]
        tables: Vec<String>,
        #[arg(long)]
        sql: String,
    },
    /// Serve registered Parquet and Iceberg tables over read-only Apache Arrow Flight SQL.
    ServeFlight {
        /// Socket address to listen on (non-loopback requires --auth-token or --allow-unauthenticated).
        #[arg(long, default_value = "127.0.0.1:50051")]
        bind: String,
        /// Table binding in the form `name=path` (file, Parquet directory, or Iceberg v2 directory).
        #[arg(long = "table", required = true)]
        tables: Vec<String>,
        /// Bearer authentication token (falls back to CASCADE_FLIGHT_TOKEN env var). Whitespace
        /// around it is ignored, and an empty one is an error.
        #[arg(long)]
        auth_token: Option<String>,
        /// Allow binding to a non-loopback address without authentication.
        #[arg(long, default_value_t = false)]
        allow_unauthenticated: bool,
        /// PEM file with the server's certificate chain. Without TLS, tokens and results cross the
        /// network in clear text.
        #[arg(long, requires = "tls_key")]
        tls_cert: Option<PathBuf>,
        /// PEM file with the private key of --tls-cert.
        #[arg(long, requires = "tls_cert")]
        tls_key: Option<PathBuf>,
        /// Queries that may run or have their results in memory at the same time. Results are held
        /// completely until the client has received them. Further queries get RESOURCE_EXHAUSTED.
        #[arg(long, default_value_t = DEFAULT_MAX_CONCURRENT_QUERIES as u32,
              value_parser = clap::value_parser!(u32).range(1..))]
        max_concurrent_queries: u32,
    },
    /// Create, fill and inspect a partitioned log.
    #[command(subcommand)]
    Log(log_cmd::LogCommand),
    /// Inspect retained checkpoints and the shared RocksDB-style SSTable pool.
    InspectCheckpoint {
        #[arg(long)]
        dir: PathBuf,
    },
}

fn main() {
    if let Err(err) = run() {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Demo { work_dir, mode } => run_demo(work_dir, mode.into()),
        Commands::Stream(args) => {
            let StreamArgs {
                input,
                input_log,
                group,
                output_parquet,
                checkpoint_dir,
                sink_format,
                window,
                window_size_ms,
                slide_ms,
                out_of_order_ms,
                allowed_lateness_ms,
                late_output,
                checkpoint_mode,
                checkpoint_every,
                key_field,
                primary_key,
                value_field,
                ts_field,
            } = *args;
            let assigner = match window {
                CliWindowKind::Tumbling => WindowAssigner::tumbling(window_size_ms),
                CliWindowKind::Sliding => {
                    WindowAssigner::sliding(window_size_ms, slide_ms.unwrap_or(window_size_ms / 2))
                }
                CliWindowKind::Session => WindowAssigner::session(window_size_ms),
            };
            let source: Box<dyn StreamSource> = match (&input, &input_log, &group) {
                (Some(input), _, _) => Box::new(open_jsonl_source(
                    input,
                    &key_field,
                    &ts_field,
                    primary_key.as_deref(),
                    &assigner,
                )?),
                (None, Some(log_dir), Some(group)) => Box::new(LogSource::open(
                    "src-0",
                    LogSourceConfig {
                        log_dir: log_dir.clone(),
                        group: group.clone(),
                        key_field: key_field.clone(),
                        ts_field: ts_field.clone(),
                        primary_key: primary_key.clone(),
                    },
                )?),
                _ => {
                    return Err(CascadeError::Stream(
                        "either --input or --input-log with --group is needed".to_string(),
                    ));
                }
            };
            let mut job = serde_json::json!({
                "input": input.as_ref().or(input_log.as_ref()).map(|p| p.canonicalize()).transpose()?,
                "output_parquet": std::path::absolute(&output_parquet)?,
                "sink_format": match sink_format {
                    CliSinkFormat::Parquet => "parquet",
                    CliSinkFormat::Iceberg => "iceberg",
                },
                "late_output": late_output.as_ref().map(std::path::absolute).transpose()?,
                "window": assigner,
                "allowed_lateness_ms": allowed_lateness_ms,
                "key_field": key_field,
                "primary_key": primary_key,
                "value_field": value_field,
                "ts_field": ts_field,
            });
            if let Some(log_dir) = &input_log {
                job["log_id"] = LogInfo::open(log_dir)?.id.into();
                job["group"] = group.into();
            }
            prepare_stream_job(&checkpoint_dir, input.as_deref(), &output_parquet, job)?;
            // Working state only: a checkpoint brings its own copy, and a run without one
            // starts from empty state.
            let state_dir = checkpoint_dir.join("_operator_state");
            let normalizer_dir = checkpoint_dir.join("_normalizer_state");
            for dir in [&state_dir, &normalizer_dir] {
                if dir.exists() {
                    fs::remove_dir_all(dir)?;
                }
            }
            let op = WindowAggregateOperator::new(
                "window_agg",
                &state_dir,
                LsmConfig::default(),
                &key_field,
                assigner,
                vec![
                    AggSpec::count("order_count"),
                    AggSpec::sum("total_revenue", &value_field),
                    AggSpec::avg("avg_amount", &value_field),
                    AggSpec::min("min_amount", &value_field),
                    AggSpec::max("max_amount", &value_field),
                ],
                LateDataConfig {
                    allowed_lateness_ms,
                    side_output_tag: Some("late_events".to_string()),
                    emission_mode: LateEmissionMode::AccumulatingAndRetracting,
                },
                1,
            )?;

            let schema = window_output_schema(&key_field);
            let sink: Box<dyn cascade_stream::StreamSink> = match sink_format {
                CliSinkFormat::Parquet => Box::new(ParquetStreamSink::new(
                    "parquet_sink",
                    &output_parquet,
                    schema,
                    256,
                )?),
                CliSinkFormat::Iceberg => Box::new(IcebergStreamSink::new(
                    "iceberg_sink",
                    &output_parquet,
                    schema,
                    256,
                )?),
            };
            let side_sink: Option<Box<dyn cascade_stream::StreamSink>> = late_output.map(|p| {
                Box::new(JsonlSideOutputSink::new("late_sink", p))
                    as Box<dyn cascade_stream::StreamSink>
            });

            let cfg = PipelineConfig {
                checkpoint_mode: checkpoint_mode.into(),
                checkpoint_every_n_records: checkpoint_every,
                max_out_of_orderness_ms: out_of_order_ms,
                max_retained_checkpoints: 5,
            };

            let mut pipe =
                StreamPipeline::new(cfg, vec![source], op, sink, side_sink, &checkpoint_dir)?;
            if let Some(pk) = primary_key {
                pipe = pipe.with_normalizer(CdcNormalizerOperator::new(
                    "cdc_normalizer",
                    &normalizer_dir,
                    LsmConfig::default(),
                    pk,
                )?);
            }
            if let Some(ckpt) = pipe.restore_from_latest_checkpoint()? {
                println!(
                    "Resuming from chk-{:06} at offsets {:?}",
                    ckpt.checkpoint_id, ckpt.source_offsets
                );
            }
            let stats = pipe.run_until_eof()?;
            println!(
                "Stream complete: ingested={}, emitted={}, late_side_output={}, watermarks={}, checkpoints={}",
                stats.records_ingested,
                stats.records_emitted,
                stats.side_output_records,
                stats.watermarks_emitted,
                stats.checkpoints_completed
            );
            Ok(())
        }
        Commands::Query { tables, sql } => {
            let mut catalog = Catalog::new();
            for spec in tables {
                let (name, path) = parse_table_binding(&spec)?;
                catalog.register_path(name, path)?;
            }
            let engine = QueryEngine::new(catalog);
            let output = engine.execute_sql(&sql)?;
            print!("{}", output.format_table()?);
            if output.explain_text.is_some() && !output.batches.is_empty() {
                print!("{}", cascade_olap::format_record_batches(&output.batches)?);
            }
            Ok(())
        }
        Commands::ServeFlight {
            bind,
            tables,
            auth_token,
            allow_unauthenticated,
            tls_cert,
            tls_key,
            max_concurrent_queries,
        } => {
            let bind_addr: SocketAddr = bind.parse().map_err(|e| {
                CascadeError::Stream(format!("invalid --bind address '{bind}': {e}"))
            })?;
            let bindings = tables
                .iter()
                .map(|spec| parse_table_binding(spec))
                .collect::<Result<Vec<_>>>()?;
            let token = match (auth_token, std::env::var("CASCADE_FLIGHT_TOKEN")) {
                (Some(token), _) | (None, Ok(token)) => Some(token),
                (None, Err(VarError::NotPresent)) => None,
                (None, Err(e)) => {
                    return Err(CascadeError::Stream(format!("CASCADE_FLIGHT_TOKEN: {e}")));
                }
            };
            let config = FlightServerConfig {
                bind_addr,
                auth_token: token,
                allow_unauthenticated,
                tls: tls_cert
                    .zip(tls_key)
                    .map(|(cert, key)| TlsFiles { cert, key }),
                max_concurrent_queries: max_concurrent_queries as usize,
            };
            cascade_flight::serve_blocking(config, bindings)
        }
        Commands::Log(command) => log_cmd::run(command),
        Commands::InspectCheckpoint { dir } => {
            let report = inspect_checkpoint_root(&dir)?;
            println!("Checkpoint root: {}", report.root_dir);
            println!(
                "Shared SSTable pool: {} files ({} bytes)",
                report.shared_sst_count, report.shared_sst_bytes
            );
            println!(
                "Retained checkpoints: {}",
                report.retained_checkpoints.len()
            );
            for ckpt in &report.retained_checkpoints {
                println!(
                    "  chk-{:06} | mode={:?} | shared_ssts={} | newly_uploaded={} | bytes={} | offsets={:?}",
                    ckpt.checkpoint_id,
                    ckpt.mode,
                    ckpt.total_shared_ssts,
                    ckpt.newly_uploaded_ssts,
                    ckpt.total_state_bytes,
                    ckpt.source_offsets
                );
            }
            Ok(())
        }
    }
}

/// Parses a `--table name=path` CLI specification.
fn parse_table_binding(spec: &str) -> Result<(String, PathBuf)> {
    let (name, path) = spec.split_once('=').ok_or_else(|| {
        CascadeError::QueryExec(format!("invalid --table '{spec}', expected name=path"))
    })?;
    Ok((name.to_string(), PathBuf::from(path)))
}

/// Opens a JSONL file, and refuses changes in it that need a primary key if there is none.
fn open_jsonl_source(
    input: &Path,
    key_field: &str,
    ts_field: &str,
    primary_key: Option<&str>,
    assigner: &WindowAssigner,
) -> Result<JsonlCdcSource> {
    let source =
        JsonlCdcSource::open_with_primary_key("src-0", input, key_field, ts_field, primary_key)?;
    if primary_key.is_none() && source.has_update_without_before() {
        return Err(CascadeError::Stream(format!(
            "{} has updates without a 'before' image; name the field that identifies a row with \
             --primary-key",
            input.display()
        )));
    }
    if primary_key.is_none()
        && let Some(record) = source.misplaced_retraction(assigner)
    {
        return Err(CascadeError::Stream(format!(
            "{}: an update or delete at ts_ms {} changes a row of key '{}' that was counted in \
             another window; name the field that identifies a row with --primary-key, so that it \
             can be taken back there",
            input.display(),
            record.event_time_ms,
            record.key
        )));
    }
    Ok(source)
}

/// Checks that `checkpoint_dir` and `output_dir` belong to this job, and removes output that
/// an earlier run left without any checkpoint to resume from. `input` is the file that is read, if
/// it is not a log.
fn prepare_stream_job(
    checkpoint_dir: &Path,
    input: Option<&Path>,
    output_dir: &Path,
    mut job: serde_json::Value,
) -> Result<()> {
    let job_path = checkpoint_dir.join("_stream_job.json");
    let data = input.map(fs::read).transpose()?;
    let has_checkpoint = latest_completed_checkpoint(checkpoint_dir)?.is_some();

    if job_path.exists() {
        let mut saved: serde_json::Value = serde_json::from_slice(&fs::read(&job_path)?)?;
        if let Some(saved) = saved.as_object_mut() {
            // Jobs from before there was a choice.
            saved.entry("sink_format").or_insert("parquet".into());
        }
        if let Some(fields) = job.as_object() {
            for (name, value) in fields {
                if saved.get(name) != Some(value) {
                    return Err(CascadeError::Checkpoint(format!(
                        "{} belongs to a job with a different {name} ({} instead of {value}); \
                         use a new checkpoint directory and a new output directory",
                        checkpoint_dir.display(),
                        saved.get(name).unwrap_or(&serde_json::Value::Null),
                    )));
                }
            }
        }
        // Checkpoints store positions in the input, so it may only have grown. A log cannot
        // change in any other way.
        let saved_len = saved.get("input_len").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let saved_crc = saved.get("input_crc32").and_then(|v| v.as_u64());
        if let (Some(input), Some(data)) = (input, &data)
            && data.get(..saved_len).map(|d| u64::from(crc32fast::hash(d))) != saved_crc
        {
            return Err(CascadeError::Checkpoint(format!(
                "the input {} was changed since the last run, and can only be appended to; \
                 use a new checkpoint directory and a new output directory",
                input.display()
            )));
        }
        if !has_checkpoint && is_iceberg_table(output_dir) {
            reset_iceberg_table(output_dir)?;
        } else if !has_checkpoint {
            retain_part_files(output_dir, &[])?;
        }
    } else if !has_checkpoint
        && (is_iceberg_table(output_dir) || !part_files(output_dir)?.is_empty())
    {
        return Err(CascadeError::Checkpoint(format!(
            "{} contains part files of another run; delete them or use a new output directory",
            output_dir.display()
        )));
    }

    if let Some(data) = data {
        job["input_len"] = data.len().into();
        job["input_crc32"] = crc32fast::hash(&data).into();
    }
    fs::create_dir_all(checkpoint_dir)?;
    replace_and_sync(&job_path, &serde_json::to_vec_pretty(&job)?)
}

fn window_output_schema(key_field: &str) -> TableSchema {
    TableSchema::new(vec![
        ColumnSpec::new(key_field, ColumnType::Utf8, false),
        ColumnSpec::new("window_start_ms", ColumnType::TimestampMs, false),
        ColumnSpec::new("window_end_ms", ColumnType::TimestampMs, false),
        ColumnSpec::new("order_count", ColumnType::Int64, true),
        ColumnSpec::new("total_revenue", ColumnType::Float64, true),
        ColumnSpec::new("avg_amount", ColumnType::Float64, true),
        ColumnSpec::new("min_amount", ColumnType::Float64, true),
        ColumnSpec::new("max_amount", ColumnType::Float64, true),
        ColumnSpec::new("cdc_op", ColumnType::Utf8, false),
        ColumnSpec::new("is_late_update", ColumnType::Bool, false),
    ])
}

fn write_demo_cdc_files(dir: &Path) -> Result<(PathBuf, PathBuf)> {
    let p0 = dir.join("cdc_partition_0.jsonl");
    let p1 = dir.join("cdc_partition_1.jsonl");

    let part0_lines = [
        r#"{"op":"c","after":{"order_id":"o1","region":"us-east","amount":120.0},"ts_ms":1000}"#,
        r#"{"op":"c","after":{"order_id":"o2","region":"us-east","amount":80.0},"ts_ms":3000}"#,
        r#"{"op":"u","before":{"order_id":"o2","region":"us-east","amount":80.0},"after":{"order_id":"o2","region":"us-east","amount":150.0},"ts_ms":3000}"#,
        r#"{"op":"c","after":{"order_id":"o3","region":"us-east","amount":200.0},"ts_ms":11000}"#,
        r#"{"op":"c","after":{"order_id":"o4","region":"us-east","amount":90.0},"ts_ms":14000}"#,
        r#"{"op":"c","after":{"order_id":"o5","region":"us-east","amount":300.0},"ts_ms":22000}"#,
        // Late event inside allowed_lateness for [0, 10_000) when watermark advances.
        r#"{"op":"c","after":{"order_id":"o_late","region":"us-east","amount":55.0},"ts_ms":4000}"#,
        // Very late event beyond allowed_lateness (routed to side output).
        r#"{"op":"c","after":{"order_id":"o_too_late","region":"us-east","amount":999.0},"ts_ms":2000}"#,
        r#"{"op":"c","after":{"order_id":"o6","region":"us-east","amount":250.0},"ts_ms":35000}"#,
        r#"{"op":"c","after":{"order_id":"o7","region":"us-east","amount":180.0},"ts_ms":42000}"#,
    ];

    let part1_lines = [
        r#"{"op":"c","after":{"order_id":"e1","region":"eu-west","amount":95.0},"ts_ms":2000}"#,
        r#"{"op":"c","after":{"order_id":"e2","region":"eu-west","amount":60.0},"ts_ms":5000}"#,
        r#"{"op":"d","before":{"order_id":"e2","region":"eu-west","amount":60.0},"ts_ms":5000}"#,
        r#"{"op":"c","after":{"order_id":"e3","region":"eu-west","amount":175.0},"ts_ms":12000}"#,
        r#"{"op":"c","after":{"order_id":"e4","region":"eu-west","amount":110.0},"ts_ms":18000}"#,
        r#"{"op":"c","after":{"order_id":"e5","region":"ap-south","amount":210.0},"ts_ms":24000}"#,
        r#"{"op":"c","after":{"order_id":"e6","region":"ap-south","amount":140.0},"ts_ms":26000}"#,
        r#"{"op":"c","after":{"order_id":"e7","region":"eu-west","amount":230.0},"ts_ms":36000}"#,
        r#"{"op":"c","after":{"order_id":"e8","region":"ap-south","amount":190.0},"ts_ms":44000}"#,
        r#"{"op":"c","after":{"order_id":"e9","region":"eu-west","amount":160.0},"ts_ms":46000}"#,
    ];

    for (path, lines) in [(&p0, &part0_lines[..]), (&p1, &part1_lines[..])] {
        let mut w = BufWriter::new(File::create(path)?);
        for line in lines {
            writeln!(w, "{line}")?;
        }
        w.flush()?;
    }

    Ok((p0, p1))
}

fn run_demo(work_dir: Option<PathBuf>, mode: AlignmentMode) -> Result<()> {
    let _tmp_guard;
    let root = match work_dir {
        Some(dir) => {
            fs::create_dir_all(&dir)?;
            dir
        }
        None => {
            let tmp = tempfile::TempDir::new()?;
            let path = tmp.path().to_path_buf();
            _tmp_guard = tmp;
            path
        }
    };

    println!("=== CascadeDB End-to-End Demo ({mode:?} Chandy-Lamport) ===");
    let (p0, p1) = write_demo_cdc_files(&root)?;

    let agg_specs = vec![
        AggSpec::count("order_count"),
        AggSpec::sum("total_revenue", "amount"),
        AggSpec::avg("avg_amount", "amount"),
        AggSpec::min("min_amount", "amount"),
        AggSpec::max("max_amount", "amount"),
    ];
    let late_cfg = LateDataConfig {
        allowed_lateness_ms: 8_000,
        side_output_tag: Some("late_events".to_string()),
        emission_mode: LateEmissionMode::AccumulatingAndRetracting,
    };
    let pipe_cfg = PipelineConfig {
        checkpoint_mode: mode,
        checkpoint_every_n_records: 6,
        max_out_of_orderness_ms: 2_000,
        max_retained_checkpoints: 5,
    };
    let lsm_cfg = LsmConfig {
        write_buffer_size_bytes: 2048,
        l0_compaction_trigger: 4,
        ..LsmConfig::default()
    };

    // 1. Reference uninterrupted run for exactness verification.
    let ref_op = WindowAggregateOperator::new(
        "window_agg",
        root.join("ref_state"),
        lsm_cfg.clone(),
        "region",
        WindowAssigner::tumbling(10_000),
        agg_specs.clone(),
        late_cfg.clone(),
        2,
    )?;
    let mut ref_pipe = StreamPipeline::new(
        pipe_cfg.clone(),
        vec![
            Box::new(JsonlCdcSource::open("p0", &p0, "region", "ts_ms")?),
            Box::new(JsonlCdcSource::open("p1", &p1, "region", "ts_ms")?),
        ],
        ref_op,
        Box::new(MemorySink::new("mem_sink")),
        None,
        root.join("ref_ckpt"),
    )?;
    ref_pipe.run_until_eof()?;
    let (_, mut ref_sink, _) = ref_pipe.into_parts();
    let ref_records = decode_records(&ref_sink.on_checkpoint_barrier(999)?)?;
    let ref_summary = summarize_window_rows(&ref_records);

    // 2. Live run with simulated mid-stream crash after checkpoint.
    let ckpt_dir = root.join("checkpoints");
    let state_dir = root.join("lsm_state");
    let parquet_dir = root.join("lakehouse_parquet");
    let late_path = root.join("late_events.jsonl");

    {
        let op = WindowAggregateOperator::new(
            "window_agg",
            &state_dir,
            lsm_cfg.clone(),
            "region",
            WindowAssigner::tumbling(10_000),
            agg_specs.clone(),
            late_cfg.clone(),
            2,
        )?;
        let mut pipe = StreamPipeline::new(
            pipe_cfg.clone(),
            vec![
                Box::new(JsonlCdcSource::open("p0", &p0, "region", "ts_ms")?),
                Box::new(JsonlCdcSource::open("p1", &p1, "region", "ts_ms")?),
            ],
            op,
            Box::new(MemorySink::new("mem_sink")),
            Some(Box::new(JsonlSideOutputSink::new("late_sink", &late_path))),
            &ckpt_dir,
        )?;
        pipe.run_max_records(12)?;
        let ckpt = pipe.trigger_checkpoint()?;
        println!(
            "[checkpoint] committed chk-{:06} (shared_ssts={}, newly_uploaded={}, state_bytes={})",
            ckpt.checkpoint_id,
            ckpt.total_shared_ssts,
            ckpt.newly_uploaded_ssts,
            ckpt.total_state_bytes
        );
        // Simulate uncheckpointed progress before crash.
        pipe.run_max_records(3)?;
        println!("[crash] simulated crash after 3 uncheckpointed records!");
    }

    // 3. Recover from latest incremental Chandy-Lamport checkpoint and finish.
    let rec_op = WindowAggregateOperator::new(
        "window_agg",
        &state_dir,
        lsm_cfg,
        "region",
        WindowAssigner::tumbling(10_000),
        agg_specs,
        late_cfg,
        2,
    )?;
    let mut rec_pipe = StreamPipeline::new(
        pipe_cfg,
        vec![
            Box::new(JsonlCdcSource::open("p0", &p0, "region", "ts_ms")?),
            Box::new(JsonlCdcSource::open("p1", &p1, "region", "ts_ms")?),
        ],
        rec_op,
        Box::new(MemorySink::new("mem_sink")),
        Some(Box::new(JsonlSideOutputSink::new("late_sink", &late_path))),
        &ckpt_dir,
    )?;
    let restored = rec_pipe.restore_from_latest_checkpoint()?;
    if let Some(c) = &restored {
        println!(
            "[recovery] restored from chk-{:06} ({:?} mode, {} shared SSTs)",
            c.checkpoint_id, c.mode, c.total_shared_ssts
        );
    }
    rec_pipe.run_until_eof()?;
    let (win_op, mut rec_sink, _) = rec_pipe.into_parts();
    let rec_records = decode_records(&rec_sink.on_checkpoint_barrier(999)?)?;
    let rec_summary = summarize_window_rows(&rec_records);

    if rec_summary != ref_summary {
        return Err(CascadeError::Checkpoint(
            "recovered output diverged from reference uninterrupted run".to_string(),
        ));
    }
    let m = win_op.metrics();
    println!(
        "[verify] recovery EXACT MATCH ({} final windows) | on_time={} late_updated={} side_output={} retractions={}",
        rec_summary.len(),
        m.on_time_events,
        m.late_events_updated,
        m.late_events_side_output,
        m.retractions_emitted
    );

    // 4. Write multi-row-group Zstd Parquet Lakehouse table with zone maps (row_group_size=3).
    let schema = window_output_schema("region");
    let mut parquet_rows = Vec::with_capacity(rec_records.len());
    for rec in &rec_records {
        let mut row = rec.payload.clone();
        row.insert(
            "cdc_op",
            cascade_core::Scalar::Utf8(rec.op.as_tag().to_string()),
        );
        row.insert(
            "is_late_update",
            cascade_core::Scalar::Bool(rec.is_late_update),
        );
        parquet_rows.push(row);
    }
    let parquet_path = parquet_dir.join("windowed_revenue.parquet");
    write_rows_to_parquet(&parquet_path, &schema, &parquet_rows, 3)?;

    // 5. Inspect checkpoint pool.
    let report = inspect_checkpoint_root(&ckpt_dir)?;
    println!(
        "[checkpoints] retained={}, shared_sst_pool={} files ({} bytes)",
        report.retained_checkpoints.len(),
        report.shared_sst_count,
        report.shared_sst_bytes
    );

    // 6. Execute DuckDB-lite vectorized SQL + EXPLAIN ANALYZE over the Parquet lakehouse.
    let mut catalog = Catalog::new();
    catalog.register_parquet_file("windowed_revenue", &parquet_path)?;
    let engine = QueryEngine::new(catalog);

    let explain_sql = "EXPLAIN ANALYZE SELECT region, SUM(total_revenue) AS revenue, SUM(order_count) AS orders \
                       FROM windowed_revenue WHERE window_start_ms >= 20000 GROUP BY region ORDER BY revenue DESC";
    println!("\n--- Vectorized OLAP Query Plan & Results ---");
    let out = engine.execute_sql(explain_sql)?;
    if let Some(plan_text) = &out.explain_text {
        print!("{plan_text}");
    }
    if !out.batches.is_empty() {
        print!("{}", cascade_olap::format_record_batches(&out.batches)?);
    }

    Ok(())
}
