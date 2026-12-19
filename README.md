# CascadeDB

Streaming and columnar SQL engine in Rust using Arrow, Parquet, and an LSM state store.

- `cascade-core` — shared types, CDC envelopes (`+I`, `-U`, `+U`, `-D`), watermark/barrier messages, Arrow conversion.
- `cascade-state` — LSM-tree state backend (CRC32 WAL, MemTable, SSTables with Bloom filters, leveled compaction, hard-linked checkpoints).
- `cascade-stream` — watermarks, tumbling/sliding/session windows, retractable accumulators, aligned/unaligned Chandy-Lamport checkpoints.
- `cascade-olap` — columnar SQL over Arrow/Parquet (zone-map pruning, projection pushdown, hash agg/join, sort, limit, `EXPLAIN`).
- `cascade-cli` — `cascade` CLI (`demo`, `stream`, `query`, `inspect-checkpoint`).

```powershell
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run --bin cascade -- demo --mode unaligned --work-dir ./demo-work
cargo run --bin cascade -- inspect-checkpoint --dir ./demo-work/checkpoints
cargo run --bin cascade -- query --table rev=./demo-work/lakehouse_parquet/windowed_revenue.parquet `
  --sql "EXPLAIN ANALYZE SELECT region, SUM(total_revenue) AS revenue FROM rev WHERE window_start_ms >= 20000 GROUP BY region ORDER BY revenue DESC"
```
