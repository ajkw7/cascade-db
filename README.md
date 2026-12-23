# CascadeDB

Streaming and columnar SQL engine in Rust using Arrow, Parquet, and an LSM state store.

## Quick start

```powershell
cargo run --bin cascade -- demo --mode unaligned --work-dir ./demo-work
cargo run --bin cascade -- inspect-checkpoint --dir ./demo-work/checkpoints
cargo run --bin cascade -- query --table rev=./demo-work/lakehouse_parquet/windowed_revenue.parquet `
  --sql "EXPLAIN ANALYZE SELECT region, SUM(total_revenue) AS revenue FROM rev WHERE window_start_ms >= 20000 GROUP BY region ORDER BY revenue DESC"
```

## Checkpoints

`cascade stream` takes a checkpoint every `--checkpoint-every` records. Running the same command
again, after a crash or with lines appended to the input, continues from the latest checkpoint
without repeating output. Each job needs its own `--checkpoint-dir` and `--output-parquet`
directory; changed settings, a rewritten input or missing output files are refused.

Checkpoints are synced to disk. A checkpoint with damaged metadata is skipped with a warning, and
the job continues from the one before it. If every checkpoint is damaged, the job stops instead of
starting over.

The output directory can be queried while the job runs. `cascade query` then sees the output up to
the latest checkpoint, or all of it once the job has finished. Continuing a finished job first takes
back what it wrote after its last checkpoint. The committed files are listed in `_committed.json`, and
no others in that directory are read. Programs that do not know this list, such as DuckDB on
`*.parquet`, may also see output that a restart takes back. So may directories without the list, from
earlier versions, until the job runs again. Do not continue a job with an earlier version and then
query it with this one: the earlier version does not update the list.

State and checkpoints are written so that earlier versions can read them, too. The exception is the
very first version, whose `stream` command cannot continue from a checkpoint: it needs a new checkpoint
directory and a new output directory. Programs that restore checkpoints with that version of the
library can go back to it, unless the state holds infinities, NaN or timestamps from the input, which it
refuses. It also rounds integer sums beyond 2^53.

## CDC updates

CDC updates (`"op":"u"`) without a `before` image, and updates or deletes whose `before` image holds
only the primary key, need `--primary-key <field>`, so that the previous version of the row can be
looked up and retracted. A key-only delete of a row that was never seen is an error.

## SQL

`SELECT [DISTINCT] ... FROM ... [JOIN ... ON ...] [WHERE] [GROUP BY] [HAVING] [ORDER BY] [LIMIT n] [OFFSET n]`

- Joins: `[INNER]`, `LEFT`, `RIGHT` and `FULL [OUTER] JOIN`, any number of them, from left to right.
  Each `ON` compares one column or expression of the new table with one of the tables before it
  (`a.id = b.a_id`).
- Subqueries: `FROM (SELECT ...) AS name`, `(SELECT ...)` as a value, `[NOT] IN (SELECT ...)` and
  `[NOT] EXISTS (SELECT ...)`. Each runs once, before the query around it, so it cannot use columns
  of that query (correlated subqueries are an error). In a join, a subquery needs a name.
  - As a value, a subquery must return one column and at most one row. No row means NULL.
  - `x NOT IN (SELECT ...)` is never true if the subquery returns a NULL, as in standard SQL.
- Aggregates: `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, each also with `DISTINCT`. `SUM` always returns
  `DOUBLE`. Integers are added exactly, and only the total is rounded, if it is beyond 2^53 (about 9
  quadrillion).
- `[NOT] LIKE`: `%` and `_` are wildcards, a backslash escapes them. Case-sensitive.
- `CASE WHEN ... THEN ... [ELSE ...] END` and `CASE x WHEN ...`. Only the chosen branch is evaluated
  for a row.
- `CAST(x AS type)` to `BIGINT`, `DOUBLE`, `VARCHAR`, `BOOLEAN` or `TIMESTAMP`. All integers have 64
  bits (`INT` is the same as `BIGINT`), and fractions are cut off. A value that does not convert is an
  error, not NULL.
- Parquet columns of 8, 16 and 32-bit signed integers and 32-bit floats are widened to 64 bits. A
  32-bit `0.1` is therefore not equal to the literal `0.1`.
- A timestamp used or shown as a number is its milliseconds since 1970 in UTC. Microsecond
  timestamps keep their precision and show it as a fraction (`1700000000123.456`).

## Layout

- `cascade-core` — shared types, CDC envelopes (`+I`, `-U`, `+U`, `-D`), watermark/barrier messages, Arrow conversion.
- `cascade-state` — LSM-tree state backend (CRC32 WAL, MemTable, SSTables with Bloom filters, leveled compaction, hard-linked checkpoints).
- `cascade-stream` — watermarks, tumbling/sliding/session windows, retractable accumulators, aligned/unaligned Chandy-Lamport checkpoints.
- `cascade-olap` — columnar SQL over Arrow/Parquet (zone-map pruning, projection pushdown, hash agg/join, sort, limit, `EXPLAIN`).
- `cascade-cli` — `cascade` CLI (`demo`, `stream`, `query`, `inspect-checkpoint`).

## Testing

```powershell
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

The SQL engine is also compared with DuckDB, on fixed and on randomly generated queries. These tests
are ignored by default, because they need the [DuckDB command line program](https://duckdb.org/install/)
on the `PATH`, or its path in `CASCADE_DUCKDB`:

```powershell
cargo test -p cascade-olap --test duckdb -- --ignored
```

`CASCADE_DUCKDB_SEED` (default 1) gives other generated queries, and `CASCADE_DUCKDB_QUERIES` (default
500) sets how many.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
