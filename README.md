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

## Iceberg output

With `--sink-format iceberg`, `cascade stream` writes an Apache Iceberg table to `--output-parquet`.
Each checkpoint publishes one version, so readers never see output that is not in a checkpoint.
`cascade query --table name=<directory>` recognizes such a directory. DuckDB reads it with
`iceberg_scan('<directory>')`.

Continuing a job takes the table back to the version of the checkpoint and deletes later ones. The
metadata holds absolute paths, so the table cannot be moved. The format of a job is fixed; for another
one, use new directories.

## Partitioned log

Instead of a file, `cascade stream` can read a log: a directory of append-only partitions, where each
record keeps its offset and each job its position.

```powershell
cargo run --bin cascade -- log create --dir ./orders --partitions 4
cargo run --bin cascade -- log append --dir ./orders --input orders.jsonl --key-field order_id
cargo run --bin cascade -- stream --input-log ./orders --group revenue --primary-key order_id `
  --output-parquet ./out --checkpoint-dir ./ckpt
cargo run --bin cascade -- log describe --dir ./orders
cargo run --bin cascade -- log trim --dir ./orders
```

- **Order:** records with the same `--key-field` value go to the same partition and keep their order.
  Between partitions, `stream` takes the record with the earliest event time first. Input with updates or
  deletes needs `--primary-key`, and the log must have been filled with the same field as
  `--key-field`; `stream` checks this.
- **Durability:** records are on disk before `append` counts them, and readers only see those. An append
  that a crash cut off is removed the next time the log is opened for writing. Damage to confirmed
  records is an error.
- **Appending twice:** without `--producer`, `append` does not know what it has appended before. With
  `--producer <ID>`, running the same command again skips the records that are already stored, after an
  interruption, for a file that has grown, with another `--batch-size` and after `log trim`.
  - A producer ID stands for one growing input. If the input does not start with what the producer has
    stored, `append` fails and stores nothing. Append other input with another producer ID, or with a
    higher `--epoch <N>` (default `0`), which starts over. The log keeps a digest of what each producer
    has stored, so this also works for trimmed records. The digest is meant for mistakes, not attacks.
  - Input that ends before the stored records do is only accepted if it has nothing new and can still be
    compared.
  - Once a higher epoch has stored a record, lower ones are refused on all partitions.
  - With `--input -`, input that may be a retry is copied to a temporary file until it was compared.
  - `log describe` shows the epoch and next sequence of each producer.
  - `log trim` saves the state of the producers in `p-*/producers.json`. Do not delete these files: a
    producer whose records were all trimmed is then forgotten.
- **Earlier versions:** they cannot open a log once a producer has written to it. The first such append
  sets the format version in `log.json` to 2, which they refuse. This version reads and writes logs of
  earlier ones, and logs without producers stay readable for those.
- **Restarts:** a job continues from its checkpoint, not from the group's offsets, so its output has every
  record once. It reads up to the end that the log had when it started; run it again for later records.
- **Trimming:** nothing is deleted until `log trim`, which removes the files whose records every group has
  consumed. A job's group moves on with its checkpoints. Each job needs its own `--group`; remove unused
  ones with `log remove-group`, or they keep everything. After trimming, a damaged newest checkpoint can
  no longer be replaced by an older one, and new jobs only see what is left.
- **Limits:** one process writes at a time, while any number can read. The log is a local directory: there
  is no server and no replication. The number of partitions is fixed.

## Postgres changes

The library can read `pgoutput` frames (`PgCdcSource`), but does not connect to Postgres itself: a
program has to implement `PgReplicationSlot` for its connection. The slot is only advanced over
transactions that a checkpoint has covered. The checkpoint stores that log position, since a restarted
slot does not send earlier changes again. If the slot is ahead of the checkpoint, for example because
the newest checkpoint is damaged, the source refuses to continue, as rows would be missing.

## CDC updates

CDC updates (`"op":"u"`) without a `before` image, and updates or deletes whose `before` image holds
only the primary key, need `--primary-key <field>`, so that the previous version of the row can be
looked up and retracted. A key-only delete of a row that was never seen is an error.

`ts_ms` is the time of the change. An update or delete with a full `before` image therefore also needs
`--primary-key` if it falls into another window than the one its row was counted in, and is an error
without it. With `--primary-key`, an insert or snapshot read (`"op":"r"`) of a row that was already seen
replaces that row.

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

## Arrow Flight SQL server

`cascade serve-flight` exposes one or more Parquet files, Parquet stream output directories, or
Iceberg v2 tables over read-only Apache Arrow Flight SQL (gRPC):

```powershell
cargo run --bin cascade -- serve-flight --bind 127.0.0.1:50051 --table rev=./demo-work/lakehouse_parquet/windowed_revenue.parquet
```

- **Live refresh:** path-backed bindings re-read committed Parquet/Iceberg snapshots per query, so
  newly checkpointed streaming outputs appear automatically.
- **Read-only:** `DoPut`, `DoExchange`, update commands, and mutating/DDL SQL (`INSERT`, `UPDATE`,
  `DELETE`, `DROP`, `CREATE`, `ALTER`, `COPY`) are rejected with `PERMISSION_DENIED`.
- **Authentication:** binding to a non-loopback address is refused unless `--auth-token <TOKEN>`
  (or `CASCADE_FLIGHT_TOKEN`) or `--allow-unauthenticated` is supplied. Clients authenticate via
  `Authorization: Bearer <TOKEN>` or Flight `Handshake`. Whitespace around the token is ignored; an
  empty token is an error.
- **TLS:** `--tls-cert <PEM>` and `--tls-key <PEM>` (certificate chain and private key) turn on TLS.
  Without them, tokens, queries and results cross the network in clear text, and the server warns if it
  has a token and a non-loopback address. Otherwise keep it on a loopback address, behind a reverse
  proxy that does TLS (and HTTP/2, for gRPC) or a tunnel such as SSH. `FlightSqlClient::connect_tls`
  takes the CA certificate to trust.
- **Memory:** a result is computed and held in memory completely until the client has received it.
  `--max-concurrent-queries <N>` (default `16`) limits how many queries run or have their results in
  memory; further ones fail with `RESOURCE_EXHAUSTED` and can be tried again. There is no limit on the
  size of one result, and a client that stops reading keeps its place.
- **Message size:** results are split into messages of at most 3 MiB, below the 4 MiB that gRPC clients
  accept by default. Only a single row that is larger gives a larger message. For such rows, raise the
  limit of the client; `FlightSqlClient` accepts 256 MiB.
- **Stopping:** after Ctrl-C the server takes no more connections, and open requests have 10 seconds to
  finish. Then, or at a second Ctrl-C, it closes the remaining connections and ends.

## Layout

- `cascade-core` — shared types, CDC envelopes (`+I`, `-U`, `+U`, `-D`), watermark/barrier messages, Arrow conversion.
- `cascade-log` — partitioned log (CRC32 batches, segments, consumer groups, trimming, idempotent producers).
- `cascade-state` — LSM-tree state backend (CRC32 WAL, MemTable, SSTables with Bloom filters, leveled compaction, hard-linked checkpoints).
- `cascade-stream` — watermarks, tumbling/sliding/session windows, retractable accumulators, aligned/unaligned Chandy-Lamport checkpoints.
- `cascade-olap` — columnar SQL over Arrow/Parquet (zone-map pruning, projection pushdown, hash agg/join, sort, limit, `EXPLAIN`).
- `cascade-flight` — read-only Apache Arrow Flight SQL gRPC server and client.
- `cascade-cli` — `cascade` CLI (`demo`, `stream`, `query`, `serve-flight`, `log`, `inspect-checkpoint`).

## Testing

```powershell
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

The SQL engine is also compared with DuckDB, on fixed and on randomly generated queries. These tests
are ignored by default, because they need the [DuckDB command line program](https://duckdb.org/install/)
on the `PATH`, or its path in `CASCADE_DUCKDB`:

```powershell
cargo test -p cascade-olap --test duckdb --test duckdb_iceberg -- --ignored
```

`CASCADE_DUCKDB_SEED` (default 1) gives other generated queries, and `CASCADE_DUCKDB_QUERIES` (default
500) sets how many.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
