//! CascadeDB CLI binary — Flink-lite streaming + DuckDB-lite vectorized OLAP engine.

use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand, ValueEnum};

use cascade_core::{
    AlignmentMode, CascadeError, ColumnSpec, ColumnType, Result, StreamRecord, TableSchema,
};
use cascade_olap::{Catalog, ParquetStreamSink, QueryEngine, write_rows_to_parquet};
use cascade_state::LsmConfig;
use cascade_stream::{
    AggSpec, JsonlCdcSource, JsonlSideOutputSink, LateDataConfig, LateEmissionMode, MemorySink,
    PipelineConfig, StreamPipeline, WindowAggregateOperator, WindowAssigner,
    inspect_checkpoint_root, summarize_window_rows,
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

#[derive(clap::Args)]
struct StreamArgs {
    #[arg(long)]
    input: PathBuf,
    #[arg(long)]
    output_parquet: PathBuf,
    #[arg(long)]
    checkpoint_dir: PathBuf,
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
    /// Stream a JSONL CDC file through watermarked windows into Parquet files.
    Stream(Box<StreamArgs>),
    /// Execute a vectorized SQL query against one or more Parquet tables.
    Query {
        /// Table binding in the form `name=path` (file or directory of Parquet files).
        #[arg(long = "table", required = true)]
        tables: Vec<String>,
        #[arg(long)]
        sql: String,
    },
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
                output_parquet,
                checkpoint_dir,
                window,
                window_size_ms,
                slide_ms,
                out_of_order_ms,
                allowed_lateness_ms,
                late_output,
                checkpoint_mode,
                checkpoint_every,
                key_field,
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
            let source = JsonlCdcSource::open("src-0", &input, &key_field, &ts_field)?;
            let state_dir = checkpoint_dir.join("_operator_state");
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
            let sink = ParquetStreamSink::new("parquet_sink", &output_parquet, schema, 256)?;
            let side_sink: Option<Box<dyn cascade_stream::StreamSink>> = late_output
                .map(|p| Box::new(JsonlSideOutputSink::new("late_sink", p)) as Box<dyn cascade_stream::StreamSink>);

            let cfg = PipelineConfig {
                checkpoint_mode: checkpoint_mode.into(),
                checkpoint_every_n_records: checkpoint_every,
                max_out_of_orderness_ms: out_of_order_ms,
                max_retained_checkpoints: 5,
            };

            let mut pipe = StreamPipeline::new(
                cfg,
                vec![Box::new(source)],
                op,
                Box::new(sink),
                side_sink,
                &checkpoint_dir,
            )?;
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
                let (name, path) = spec.split_once('=').ok_or_else(|| {
                    CascadeError::QueryExec(format!(
                        "invalid --table '{spec}', expected name=path"
                    ))
                })?;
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
        Commands::InspectCheckpoint { dir } => {
            let report = inspect_checkpoint_root(&dir)?;
            println!("Checkpoint root: {}", report.root_dir);
            println!(
                "Shared SSTable pool: {} files ({} bytes)",
                report.shared_sst_count, report.shared_sst_bytes
            );
            println!("Retained checkpoints: {}", report.retained_checkpoints.len());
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
    let ref_records: Vec<StreamRecord> =
        serde_json::from_slice(&ref_sink.on_checkpoint_barrier(999)?)?;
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
    let rec_records: Vec<StreamRecord> =
        serde_json::from_slice(&rec_sink.on_checkpoint_barrier(999)?)?;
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
        row.insert("cdc_op", cascade_core::Scalar::Utf8(rec.op.as_tag().to_string()));
        row.insert("is_late_update", cascade_core::Scalar::Bool(rec.is_late_update));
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
