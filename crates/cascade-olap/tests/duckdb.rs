//! Runs the same queries on the same Parquet files here and in DuckDB, and compares the results.
//!
//! Needs the DuckDB command line program, on the `PATH` or named by `CASCADE_DUCKDB`:
//!
//! ```text
//! cargo test -p cascade-olap --test duckdb -- --ignored
//! ```
//!
//! `CASCADE_DUCKDB_SEED` and `CASCADE_DUCKDB_QUERIES` change the generated queries.

use std::fmt::{Display, Write as _};
use std::fs::File;
use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Stdio};
use std::str::FromStr;

use arrow::compute::cast;
use arrow::datatypes::{DataType, TimeUnit};
use arrow::record_batch::RecordBatch;
use cascade_core::{
    CascadeError, ColumnSpec, ColumnType, OrderedF64, Result, Row, Scalar, TableSchema,
    extract_scalar,
};
use cascade_olap::{Catalog, QueryEngine, write_rows_to_parquet};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tempfile::TempDir;

/// Each runs its share of the queries with a DuckDB of its own.
const THREADS: usize = 4;

const TABLES: [&str; 4] = ["t", "d", "empty", "special"];

/// Makes DuckDB divide integers as this engine does. The order of NULLs is its default, but
/// matters here. The tables are too small for more threads to help.
const DUCKDB_SETTINGS: &str =
    "SET integer_division = true;\nSET default_null_order = 'nulls_last';\nSET threads = 1;\n";

/// Queries that mean the same in both engines. With `ORDER BY`, the order must leave no ties
/// between different rows.
const SAME: &[&str] = &[
    // Precedence and arithmetic.
    "SELECT id, n + k * 2 - 3 AS a, (n + k) * 2 AS b, n - k - 1 AS c FROM t",
    "SELECT id, n / 7 AS a, n / -7 AS b, n / 2 * 2 AS c, f / 4 AS d FROM t",
    "SELECT id FROM t WHERE b OR k = 3 AND n > 0",
    "SELECT id FROM t WHERE NOT k = 3 AND n > 0",
    "SELECT id FROM t WHERE NOT (b AND n > 0)",
    // NULL.
    "SELECT id, n = NULL AS a, NULL IS NULL AS b, b AND NULL AS c, b OR NULL AS d FROM t",
    "SELECT id FROM t WHERE k IN (1, 2, NULL)",
    "SELECT id FROM t WHERE k NOT IN (1, 2, NULL)",
    "SELECT id FROM t WHERE k NOT IN (1, 2)",
    "SELECT id FROM t WHERE n NOT BETWEEN -100 AND 100",
    "SELECT id FROM t WHERE k BETWEEN 5 AND 3",
    "SELECT id, k, s FROM t ORDER BY k, s DESC, id",
    "SELECT id, k, s FROM t ORDER BY k DESC, s, id DESC LIMIT 50 OFFSET 20",
    "SELECT DISTINCT k, b FROM t",
    // Row groups skipped by their statistics.
    "SELECT id FROM t WHERE id >= 299 AND id < 301",
    "SELECT id FROM t WHERE 100 > id",
    "SELECT id FROM t WHERE id = 42.5",
    "SELECT id FROM t WHERE id > 41.5 AND id <= 43.5",
    "SELECT id FROM t WHERE id = 5 OR id = 595",
    "SELECT id FROM t WHERE NOT id > 10",
    "SELECT id FROM t WHERE n IS NULL AND id < 160",
    "SELECT id FROM t WHERE id > 100000",
    // Strings.
    "SELECT id FROM t WHERE s < 'b'",
    "SELECT id FROM t WHERE s LIKE '%a%'",
    "SELECT id FROM t WHERE s LIKE '_'",
    "SELECT id FROM t WHERE s NOT LIKE 'a%'",
    "SELECT id FROM t WHERE s = 'it''s'",
    "SELECT MIN(s) AS a, MAX(s) AS b, COUNT(DISTINCT s) AS c FROM t",
    // CASE and CAST.
    "SELECT id, CASE k WHEN 1 THEN 'one' WHEN 2 THEN 'two' END AS a FROM t",
    "SELECT id, CASE WHEN n > 0 THEN n ELSE f END AS a FROM t",
    "SELECT id, CASE WHEN k <> 0 THEN n / k ELSE 0 END AS a FROM t",
    "SELECT id, CAST(k AS DOUBLE) AS a, CAST(k AS VARCHAR) AS b, CAST(b AS BIGINT) AS c FROM t",
    "SELECT id, CAST(CAST(n AS VARCHAR) AS BIGINT) AS a, CAST(k AS BOOLEAN) AS b FROM t",
    // Aggregates.
    "SELECT COUNT(*) AS a, COUNT(n) AS b, SUM(n) AS c, AVG(n) AS d, MIN(n) AS e, MAX(f) AS f FROM t",
    "SELECT COUNT(*) AS a, COUNT(n) AS b, SUM(n) AS c, AVG(f) AS d, MIN(s) AS e FROM t WHERE id < 0",
    "SELECT k, COUNT(*) AS a FROM t WHERE id < 0 GROUP BY k",
    "SELECT COUNT(*) AS a, SUM(w) AS b, MAX(name) AS c FROM empty",
    "SELECT name, COUNT(*) AS a FROM empty GROUP BY name",
    "SELECT k, SUM(DISTINCT f) AS a, AVG(DISTINCT n) AS b, COUNT(DISTINCT b) AS c FROM t GROUP BY k",
    "SELECT k + 1 AS a, COUNT(*) + 1 AS b, SUM(f) / 2 AS c FROM t GROUP BY k + 1",
    "SELECT k, b, COUNT(*) AS c FROM t GROUP BY k, b HAVING COUNT(*) > 5 AND k IS NOT NULL",
    "SELECT b FROM t GROUP BY b HAVING SUM(n) > 0",
    "SELECT COUNT(*) AS a FROM t HAVING COUNT(*) > 100000",
    "SELECT MIN(ts) AS a, MAX(ts) AS b, COUNT(DISTINCT ts) AS c FROM t",
    // Joins.
    "SELECT a.id, b.name FROM t a JOIN d b ON a.k = b.k",
    "SELECT a.id, b.name FROM t a LEFT JOIN d b ON a.k = b.k",
    "SELECT a.id, b.name FROM t a RIGHT JOIN d b ON a.k = b.k",
    "SELECT a.id, b.name FROM t a FULL OUTER JOIN d b ON a.k = b.k",
    "SELECT a.id, b.name FROM t a LEFT JOIN d b ON a.k = b.k WHERE b.k IS NULL",
    "SELECT a.id, b.name FROM t a LEFT JOIN d b ON a.k = b.k WHERE b.w > 3",
    "SELECT a.id, b.name FROM t a FULL JOIN d b ON a.k = b.k WHERE a.id < 10",
    "SELECT a.id, b.name FROM t a RIGHT JOIN d b ON a.k = b.k WHERE a.id IS NULL",
    "SELECT a.id, b.name FROM t a LEFT JOIN empty b ON a.k = b.k",
    "SELECT a.id, b.name FROM empty b RIGHT JOIN t a ON a.k = b.k",
    "SELECT a.id, b.name FROM t a FULL JOIN empty b ON a.k = b.k",
    "SELECT a.id, b.w FROM t a JOIN d b ON a.k = b.w",
    "SELECT a.id, b.w FROM t a JOIN d b ON a.k + 1 = b.k * 2",
    "SELECT a.id, b.name, c.w FROM t a LEFT JOIN d b ON a.k = b.k JOIN d c ON b.k = c.k",
    "SELECT a.id, b.name, c.id AS e FROM t a JOIN d b ON a.k = b.k FULL JOIN t c ON b.w = c.n",
    "SELECT b.name, COUNT(*) AS a, COUNT(a.id) AS c FROM t a RIGHT JOIN d b ON a.k = b.k GROUP BY b.name",
    // Subqueries.
    "SELECT id FROM t WHERE k IN (SELECT k FROM d)",
    "SELECT id FROM t WHERE k NOT IN (SELECT k FROM d)",
    "SELECT id FROM t WHERE k NOT IN (SELECT k FROM d WHERE k IS NOT NULL)",
    "SELECT id FROM t WHERE k NOT IN (SELECT k FROM empty)",
    "SELECT id, k IN (SELECT k FROM d) AS a FROM t",
    "SELECT id FROM t WHERE k IN (SELECT w FROM d)",
    "SELECT id FROM t WHERE EXISTS (SELECT * FROM empty)",
    "SELECT id FROM t WHERE NOT EXISTS (SELECT * FROM empty)",
    "SELECT id, n - (SELECT AVG(n) FROM t) AS a, (SELECT k FROM empty) AS b FROM t",
    "SELECT q.k, q.c FROM (SELECT k, COUNT(*) AS c FROM t GROUP BY k) AS q WHERE q.c > 20",
    "SELECT a.id, q.c FROM t a LEFT JOIN (SELECT k, SUM(w) AS c FROM d GROUP BY k) AS q ON a.k = q.k",
    "SELECT COUNT(*) AS a FROM (SELECT id FROM t ORDER BY id LIMIT 10 OFFSET 595) AS q",
    // NaN, infinities and the two zeros.
    "SELECT id, f FROM special ORDER BY f, id",
    "SELECT id, f FROM special ORDER BY f DESC, id",
    "SELECT f, COUNT(*) AS a FROM special GROUP BY f",
    "SELECT DISTINCT f FROM special",
    "SELECT MIN(f) AS a, MAX(f) AS b, COUNT(DISTINCT f) AS c FROM special",
    "SELECT id FROM special WHERE f = 0",
    "SELECT id FROM special WHERE f > 1",
    "SELECT id FROM special WHERE f < 1",
    "SELECT a.id, b.id AS c FROM special a JOIN special b ON a.f = b.f",
    "SELECT id FROM special WHERE f IN (SELECT f FROM special)",
];

/// Queries that this engine means differently on purpose, with what they are in DuckDB.
const DIFFERENT: &[(&str, &str)] = &[
    // CAST cuts fractions off; DuckDB rounds.
    (
        "SELECT id, CAST(f AS BIGINT) AS a FROM t",
        "SELECT id, CAST(trunc(f) AS BIGINT) AS a FROM t",
    ),
    // The sum of integers is a DOUBLE.
    (
        "SELECT k, SUM(n) / 2 AS a FROM t GROUP BY k",
        "SELECT k, CAST(SUM(n) AS DOUBLE) / 2 AS a FROM t GROUP BY k",
    ),
    // A backslash escapes wildcards without `ESCAPE`.
    (
        r"SELECT id FROM t WHERE s LIKE '%\%%'",
        r"SELECT id FROM t WHERE s LIKE '%\%%' ESCAPE '\'",
    ),
    (
        r"SELECT id FROM t WHERE s LIKE 'a\_b'",
        r"SELECT id FROM t WHERE s LIKE 'a\_b' ESCAPE '\'",
    ),
    // Timestamps are also numbers of milliseconds.
    (
        "SELECT id FROM t WHERE ts >= 20000 AND ts < 90000",
        "SELECT id FROM t WHERE epoch_ms(ts) >= 20000 AND epoch_ms(ts) < 90000",
    ),
    (
        "SELECT id, CAST(ts AS BIGINT) / 1000 AS a FROM t",
        "SELECT id, epoch_ms(ts) / 1000 AS a FROM t",
    ),
];

// ---------------------------------------------------------------------------------------------
// Data

/// SplitMix64, so that the same seed gives the same data and queries everywhere.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn range(&mut self, low: i64, high: i64) -> i64 {
        low + self.below((high - low) as usize) as i64
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }

    /// `value`, or NULL one time in ten.
    fn nullable(&mut self, value: Scalar) -> Scalar {
        if self.chance(10) { Scalar::Null } else { value }
    }
}

const WORDS: &[&str] = &[
    "", "a", "A", "b", "ab", "a_b", "axb", "50%", "banana", "it's", "é", "zz",
];

fn float(v: f64) -> Scalar {
    Scalar::Float64(OrderedF64(v))
}

fn write_table(dir: &Path, name: &str, columns: &[(&str, ColumnType)], rows: &[Row]) -> Result<()> {
    let columns = columns
        .iter()
        .map(|(name, ty)| ColumnSpec::new(*name, *ty, true));
    let path = dir.join(format!("{name}.parquet"));
    write_rows_to_parquet(path, &TableSchema::new(columns.collect()), rows, 50)
}

fn write_tables(dir: &Path) -> Result<()> {
    let mut rng = Rng(1);
    let mut t = Vec::new();
    for id in 0..600 {
        let k = Scalar::Int64(rng.range(-3, 25));
        let n = Scalar::Int64(rng.range(-1000, 1000));
        // Quarters add up exactly, so the order of the additions does not matter.
        let f = float(rng.range(-400, 400) as f64 / 4.0);
        let s = Scalar::Utf8((*rng.pick(WORDS)).to_string());
        let b = Scalar::Bool(rng.chance(50));
        let ts = Scalar::TimestampMs(rng.range(-20, 120) * 1000 + 7);
        let row = Row::new()
            .with_field("id", Scalar::Int64(id))
            .with_field("k", rng.nullable(k))
            .with_field("f", rng.nullable(f))
            .with_field("s", rng.nullable(s))
            .with_field("b", rng.nullable(b))
            .with_field("ts", rng.nullable(ts));
        // One row group has only NULLs in `n`.
        let n = if (100..150).contains(&id) {
            Scalar::Null
        } else {
            rng.nullable(n)
        };
        t.push(row.with_field("n", n));
    }
    let t_columns = [
        ("id", ColumnType::Int64),
        ("k", ColumnType::Int64),
        ("n", ColumnType::Int64),
        ("f", ColumnType::Float64),
        ("s", ColumnType::Utf8),
        ("b", ColumnType::Bool),
        ("ts", ColumnType::TimestampMs),
    ];
    write_table(dir, "t", &t_columns, &t)?;

    let mut d = Vec::new();
    for _ in 0..40 {
        let k = Scalar::Int64(rng.range(0, 35));
        let name = Scalar::Utf8((*rng.pick(WORDS)).to_string());
        let w = float(rng.range(-10, 20) as f64 / 2.0);
        d.push(
            Row::new()
                .with_field("k", rng.nullable(k))
                .with_field("name", rng.nullable(name))
                .with_field("w", rng.nullable(w)),
        );
    }
    let d_columns = [
        ("k", ColumnType::Int64),
        ("name", ColumnType::Utf8),
        ("w", ColumnType::Float64),
    ];
    write_table(dir, "d", &d_columns, &d)?;
    write_table(dir, "empty", &d_columns, &[])?;

    let special = [
        Some(f64::NAN),
        Some(0.0),
        Some(f64::INFINITY),
        None,
        Some(-0.0),
        Some(1.5),
        Some(-f64::NAN),
        Some(f64::NEG_INFINITY),
        Some(-1.5),
    ];
    let special: Vec<Row> = (0..)
        .zip(special)
        .map(|(id, f)| {
            Row::new()
                .with_field("id", Scalar::Int64(id))
                .with_field("f", f.map_or(Scalar::Null, float))
        })
        .collect();
    let special_columns = [("id", ColumnType::Int64), ("f", ColumnType::Float64)];
    write_table(dir, "special", &special_columns, &special)
}

// ---------------------------------------------------------------------------------------------
// Generated queries

/// The same SQL for this engine and for DuckDB.
#[derive(Clone)]
struct Sql {
    ours: String,
    duck: String,
}

impl Sql {
    fn same(sql: impl Display) -> Self {
        Self {
            ours: sql.to_string(),
            duck: sql.to_string(),
        }
    }
}

/// Puts `parts` in the place of each `{}` in `template`.
fn fill(template: &str, parts: &[&Sql]) -> Sql {
    let mut out = Sql::same("");
    let mut parts = parts.iter();
    for (i, text) in template.split("{}").enumerate() {
        if i > 0
            && let Some(part) = parts.next()
        {
            out.ours += &part.ours;
            out.duck += &part.duck;
        }
        out.ours += text;
        out.duck += text;
    }
    out
}

/// `format!` for `Sql`, where every argument is an `Sql`. Each is evaluated only once, since
/// generating it again would give another one.
macro_rules! sql {
    ($template:literal $(, $part:expr)* $(,)?) => {
        fill($template, &[$(&$part),*])
    };
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Int,
    Float,
    Str,
    Bool,
}

const KINDS: [Kind; 4] = [Kind::Int, Kind::Float, Kind::Str, Kind::Bool];

type Columns = Vec<(String, Kind)>;

fn t_columns(prefix: &str) -> Columns {
    let columns = [
        ("id", Kind::Int),
        ("k", Kind::Int),
        ("n", Kind::Int),
        ("f", Kind::Float),
        ("s", Kind::Str),
        ("b", Kind::Bool),
    ];
    let named = columns.map(|(name, kind)| (format!("{prefix}{name}"), kind));
    named.into_iter().collect()
}

fn d_columns(prefix: &str) -> Columns {
    let columns = [("k", Kind::Int), ("name", Kind::Str), ("w", Kind::Float)];
    let named = columns.map(|(name, kind)| (format!("{prefix}{name}"), kind));
    named.into_iter().collect()
}

struct Generator {
    rng: Rng,
}

impl Generator {
    fn literal(&mut self, kind: Kind) -> Sql {
        match kind {
            // In parentheses, because `DISTINCT -1` subtracts from a column here.
            Kind::Int => Sql::same(format!("({})", self.rng.range(-30, 30))),
            Kind::Float => {
                let v = self.rng.range(-120, 120) as f64 / 4.0;
                // To DuckDB, a number with a point is a decimal.
                Sql {
                    ours: format!("({v:.2})"),
                    duck: format!("CAST({v:.2} AS DOUBLE)"),
                }
            }
            Kind::Str => Sql::same(format!("'{}'", self.rng.pick(WORDS).replace('\'', "''"))),
            Kind::Bool => Sql::same(if self.rng.chance(50) { "TRUE" } else { "FALSE" }),
        }
    }

    fn column(&mut self, columns: &Columns, kind: Kind) -> Option<Sql> {
        let of_kind: Vec<_> = columns.iter().filter(|(_, k)| *k == kind).collect();
        (!of_kind.is_empty()).then(|| Sql::same(&self.rng.pick(&of_kind).0))
    }

    fn leaf(&mut self, columns: &Columns, kind: Kind) -> Sql {
        if self.rng.chance(80)
            && let Some(column) = self.column(columns, kind)
        {
            return column;
        }
        self.literal(kind)
    }

    /// An expression of type `kind`. `depth` also keeps products of integers from overflowing.
    fn expr(&mut self, columns: &Columns, kind: Kind, depth: usize) -> Sql {
        if depth == 0 || self.rng.chance(30) {
            return self.leaf(columns, kind);
        }
        let depth = depth - 1;
        if self.rng.chance(15) {
            let when = self.expr(columns, Kind::Bool, depth);
            let then = self.expr(columns, kind, depth);
            if self.rng.chance(30) {
                return sql!("CASE WHEN {} THEN {} END", when, then);
            }
            let otherwise = self.expr(columns, kind, depth);
            return sql!("CASE WHEN {} THEN {} ELSE {} END", when, then, otherwise);
        }
        match kind {
            Kind::Int | Kind::Float => self.number(columns, kind, depth),
            Kind::Str => {
                let from = *self.rng.pick(&[Kind::Int, Kind::Bool]);
                sql!("CAST({} AS VARCHAR)", self.expr(columns, from, depth))
            }
            Kind::Bool => self.predicate(columns, depth),
        }
    }

    fn number(&mut self, columns: &Columns, kind: Kind, depth: usize) -> Sql {
        let left = self.expr(columns, kind, depth);
        match self.rng.below(5) {
            // Powers of two divide floats exactly.
            0 => {
                let by = *self.rng.pick(&["2", "4", "-8"]);
                sql!("({} / {})", left, Sql::same(by))
            }
            1 if kind == Kind::Int => {
                let float = self.expr(columns, Kind::Float, depth);
                Sql {
                    ours: format!("CAST({} AS BIGINT)", float.ours),
                    duck: format!("CAST(trunc({}) AS BIGINT)", float.duck),
                }
            }
            1 => sql!("CAST({} AS DOUBLE)", self.expr(columns, Kind::Int, depth)),
            _ => {
                let op = Sql::same(self.rng.pick(&["+", "-", "*"]));
                // Either may be an integer if the result is a float.
                let right = if kind == Kind::Float && self.rng.chance(30) {
                    Kind::Int
                } else {
                    kind
                };
                let right = self.expr(columns, right, depth);
                sql!("({} {} {})", left, op, right)
            }
        }
    }

    fn predicate(&mut self, columns: &Columns, depth: usize) -> Sql {
        let kind = *self.rng.pick(&KINDS);
        let not = Sql::same(if self.rng.chance(30) { "NOT " } else { "" });
        match self.rng.below(10) {
            0 | 1 => {
                let op = Sql::same(self.rng.pick(&["AND", "OR"]));
                let left = self.expr(columns, Kind::Bool, depth);
                let right = self.expr(columns, Kind::Bool, depth);
                sql!("({} {} {})", left, op, right)
            }
            2 => sql!("(NOT {})", self.expr(columns, Kind::Bool, depth)),
            3 => sql!("({} IS {}NULL)", self.expr(columns, kind, depth), not),
            4 => {
                let value = self.expr(columns, kind, depth);
                let (low, high) = (self.leaf(columns, kind), self.leaf(columns, kind));
                sql!("({} {}BETWEEN {} AND {})", value, not, low, high)
            }
            5 => {
                let value = self.expr(columns, kind, depth);
                let mut list = self.literal(kind);
                for _ in 0..self.rng.below(3) {
                    list = sql!("{}, {}", list, self.leaf(columns, kind));
                }
                if self.rng.chance(15) {
                    list = sql!("{}, NULL", list);
                }
                sql!("({} {}IN ({}))", value, not, list)
            }
            6 => {
                let value = self.expr(columns, Kind::Str, depth);
                let patterns = ["%a%", "a%", "%b", "_", "a_b", r"a\_b", r"%\%", "", "%"];
                let pattern = self.rng.pick(&patterns);
                Sql {
                    ours: format!("({} {}LIKE '{pattern}')", value.ours, not.ours),
                    duck: format!(r"({} {}LIKE '{pattern}' ESCAPE '\')", value.duck, not.duck),
                }
            }
            7 => {
                let value = self.expr(columns, Kind::Int, depth);
                let filter = self.expr(&d_columns(""), Kind::Bool, 1);
                sql!("({} {}IN (SELECT k FROM d WHERE {}))", value, not, filter)
            }
            _ => {
                let op = Sql::same(self.rng.pick(&["=", "<>", "<", "<=", ">", ">="]));
                // Integers and floats also compare with each other.
                let other = match kind {
                    Kind::Int if self.rng.chance(30) => Kind::Float,
                    Kind::Float if self.rng.chance(30) => Kind::Int,
                    _ => kind,
                };
                let left = self.expr(columns, kind, depth);
                let right = self.expr(columns, other, depth);
                sql!("({} {} {})", left, op, right)
            }
        }
    }

    /// `FROM` with its joins and `WHERE`, and the columns to choose from.
    fn source(&mut self) -> (Sql, Columns) {
        let (mut from, columns) = match self.rng.below(5) {
            0 | 1 => (Sql::same("t"), t_columns("")),
            2 => {
                let (inner, kinds) = self.rows(1);
                let columns = (0..).zip(kinds).map(|(i, kind)| (format!("q.c{i}"), kind));
                (sql!("({}) AS q", inner), columns.collect())
            }
            joins => {
                let mut from = Sql::same("t a");
                let mut columns = t_columns("a.");
                for alias in ["b", "c"].iter().take(joins - 2) {
                    let join = *self
                        .rng
                        .pick(&["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]);
                    let left = self.column(&columns, Kind::Int);
                    let left = left.unwrap_or_else(|| Sql::same("a.id"));
                    let right = *self.rng.pick(&["k", "k", "w"]);
                    let join = Sql::same(format!("{join} d {alias} ON"));
                    let right = Sql::same(format!("{alias}.{right}"));
                    from = sql!("{} {} {} = {}", from, join, left, right);
                    columns.extend(d_columns(&format!("{alias}.")));
                }
                (from, columns)
            }
        };
        if self.rng.chance(70) {
            from = sql!("{} WHERE {}", from, self.expr(&columns, Kind::Bool, 2));
        }
        (from, columns)
    }

    /// `ORDER BY` all columns, so that ties are equal rows, and perhaps `LIMIT` and `OFFSET`.
    fn order(&mut self, query: Sql, columns: usize) -> Sql {
        if self.rng.chance(50) {
            return query;
        }
        let keys: Vec<String> = (0..columns)
            .map(|i| format!("c{i}{}", if self.rng.chance(50) { " DESC" } else { "" }))
            .collect();
        let mut tail = format!("ORDER BY {}", keys.join(", "));
        if self.rng.chance(50) {
            tail += &format!(" LIMIT {}", self.rng.below(60));
        }
        if self.rng.chance(30) {
            tail += &format!(" OFFSET {}", self.rng.below(60));
        }
        sql!("{} {}", query, Sql::same(tail))
    }

    /// A query without aggregates, and the types of its columns `c0`, `c1` and so on.
    fn rows(&mut self, depth: usize) -> (Sql, Vec<Kind>) {
        let (from, columns) = if depth == 0 {
            self.source()
        } else {
            (Sql::same("t"), t_columns(""))
        };
        let kinds: Vec<Kind> = (0..1 + self.rng.below(4))
            .map(|_| *self.rng.pick(&KINDS))
            .collect();
        let mut select = Sql::same(if self.rng.chance(20) {
            "SELECT DISTINCT"
        } else {
            "SELECT"
        });
        for (i, kind) in kinds.iter().enumerate() {
            let name = Sql::same(format!("c{i}"));
            let comma = Sql::same(if i == 0 { "" } else { "," });
            let expr = self.expr(&columns, *kind, 2);
            select = sql!("{}{} {} AS {}", select, comma, expr, name);
        }
        let query = sql!("{} FROM {}", select, from);
        (self.order(query, kinds.len()), kinds)
    }

    fn aggregate(&mut self, columns: &Columns) -> Sql {
        let kind = *self.rng.pick(&[Kind::Int, Kind::Float]);
        let distinct = Sql::same(if self.rng.chance(25) { "DISTINCT " } else { "" });
        match self.rng.below(6) {
            0 => Sql::same("COUNT(*)"),
            1 => {
                let kind = *self.rng.pick(&KINDS);
                sql!("COUNT({}{})", distinct, self.expr(columns, kind, 1))
            }
            2 => sql!("SUM({}{})", distinct, self.expr(columns, kind, 1)),
            3 => sql!("AVG({}{})", distinct, self.expr(columns, kind, 1)),
            _ => {
                let func = Sql::same(self.rng.pick(&["MIN", "MAX"]));
                let kind = *self.rng.pick(&[Kind::Int, Kind::Float, Kind::Str]);
                sql!("{}({})", func, self.expr(columns, kind, 1))
            }
        }
    }

    fn grouped(&mut self) -> Sql {
        let (from, columns) = self.source();
        // A column or an operation on one: `GROUP BY 1` would mean the first column in DuckDB.
        let keys: Vec<Sql> = (0..self.rng.below(3))
            .map(|_| {
                let key = Sql::same(&self.rng.pick(&columns).0);
                if self.rng.chance(25) {
                    sql!("({} IS NULL)", key)
                } else {
                    key
                }
            })
            .collect();
        let mut items = keys.clone();
        for _ in 0..1 + self.rng.below(3) {
            items.push(self.aggregate(&columns));
        }

        let mut query = Sql::same("SELECT");
        for (i, item) in items.iter().enumerate() {
            let name = Sql::same(format!("c{i}"));
            let comma = Sql::same(if i == 0 { "" } else { "," });
            query = sql!("{}{} {} AS {}", query, comma, item, name);
        }
        query = sql!("{} FROM {}", query, from);
        for (i, key) in keys.iter().enumerate() {
            let before = Sql::same(if i == 0 { "GROUP BY" } else { "," });
            query = sql!("{} {} {}", query, before, key);
        }
        if self.rng.chance(30) {
            let least = Sql::same(self.rng.below(20));
            query = sql!("{} HAVING COUNT(*) > {}", query, least);
        }
        self.order(query, items.len())
    }

    fn query(&mut self) -> Sql {
        if self.rng.chance(40) {
            self.grouped()
        } else {
            self.rows(0).0
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Running and comparing

/// The rows of `batches`, with each type that DuckDB may choose widened to the one used here.
fn rows_of(batches: &[RecordBatch]) -> Result<Vec<Vec<Scalar>>> {
    let mut rows = Vec::new();
    for batch in batches {
        let mut columns = Vec::new();
        for column in batch.columns() {
            use DataType::{Decimal128, Float32, LargeUtf8, Timestamp, Utf8View};
            let to = match column.data_type() {
                dt if dt.is_integer() => DataType::Int64,
                Float32 | Decimal128(..) => DataType::Float64,
                LargeUtf8 | Utf8View => DataType::Utf8,
                Timestamp(..) => Timestamp(TimeUnit::Microsecond, None),
                other => other.clone(),
            };
            columns.push(cast(column, &to)?);
        }
        for row in 0..batch.num_rows() {
            let row: Result<_> = columns.iter().map(|c| extract_scalar(c, row)).collect();
            rows.push(row?);
        }
    }
    Ok(rows)
}

fn read_parquet(path: &Path) -> Result<Vec<Vec<Scalar>>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    rows_of(&reader.collect::<std::result::Result<Vec<_>, _>>()?)
}

/// Equal values of the same type. Floats may differ by rounding, as in an average.
fn same_value(a: &Scalar, b: &Scalar) -> bool {
    match (a, b) {
        (Scalar::Float64(a), Scalar::Float64(b)) => {
            a == b || (a.0 - b.0).abs() <= 1e-12 * a.0.abs().max(b.0.abs())
        }
        _ => a == b,
    }
}

/// Describes the first difference, if there is one.
fn difference(ours: &[Vec<Scalar>], duck: &[Vec<Scalar>], ordered: bool) -> Option<String> {
    let key = |row: &Vec<Scalar>| -> String {
        let mut key = String::new();
        for value in row {
            let _ = match value {
                Scalar::Float64(v) => write!(key, "{:.6e}|", v.canonical()),
                other => write!(key, "{other:?}|"),
            };
        }
        key
    };
    let sorted = |rows: &[Vec<Scalar>]| {
        let mut rows = rows.to_vec();
        if !ordered {
            rows.sort_by_cached_key(key);
        }
        rows
    };
    if ours.len() != duck.len() {
        return Some(format!("{} rows, DuckDB has {}", ours.len(), duck.len()));
    }
    let (ours, duck) = (sorted(ours), sorted(duck));
    let pairs = ours.iter().zip(&duck).enumerate();
    pairs
        .filter(|(_, (a, b))| {
            a.len() != b.len() || !a.iter().zip(*b).all(|(a, b)| same_value(a, b))
        })
        .map(|(i, (a, b))| format!("row {i} is {a:?}, in DuckDB {b:?}"))
        .next()
}

/// Runs `script` and returns what DuckDB wrote to stderr. A statement that fails does not stop
/// the ones after it.
fn run_duckdb(dir: &Path, script: &str) -> Result<String> {
    let program = std::env::var_os("CASCADE_DUCKDB").unwrap_or_else(|| "duckdb".into());
    // The user's own `.duckdbrc` must not change any settings.
    let no_settings = dir.join("empty.sql");
    File::create(&no_settings)?;
    let mut child = Command::new(&program)
        .arg("-batch")
        .arg("-init")
        .arg(&no_settings)
        .current_dir(dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(File::create(dir.join("stderr.txt"))?)
        .spawn()
        .map_err(|err| {
            CascadeError::QueryExec(format!(
                "cannot run {program:?}: {err}. Install the DuckDB command line program, or set \
                 CASCADE_DUCKDB to its path"
            ))
        })?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(script.as_bytes())?;
    }
    child.wait()?;
    Ok(String::from_utf8_lossy(&std::fs::read(dir.join("stderr.txt"))?).into_owned())
}

fn duckdb_setup() -> String {
    // Loaded once, rather than read again by every query.
    let mut script = DUCKDB_SETTINGS.to_string();
    for table in TABLES {
        script += &format!("CREATE TABLE {table} AS SELECT * FROM '{table}.parquet';\n");
    }
    script
}

/// Runs all `queries` in both engines and fails with the differences.
fn compare(queries: &[Sql]) -> Result<()> {
    let mut failures = Vec::new();
    std::thread::scope(|scope| {
        let parts: Vec<_> = queries
            .chunks(queries.len().div_ceil(THREADS).max(1))
            .map(|part| scope.spawn(|| differences(part)))
            .collect();
        for part in parts {
            let found = part
                .join()
                .map_err(|_| CascadeError::QueryExec("a query panicked".to_string()))?;
            failures.extend(found?);
        }
        Ok::<_, CascadeError>(())
    })?;
    assert!(
        failures.is_empty(),
        "{} of {} queries differ from DuckDB. The first ones:\n\n{}",
        failures.len(),
        queries.len(),
        failures[..failures.len().min(10)].join("\n\n")
    );
    Ok(())
}

/// Runs `queries` in both engines and describes each that differs.
fn differences(queries: &[Sql]) -> Result<Vec<String>> {
    let tmp = TempDir::new()?;
    let dir = tmp.path();
    write_tables(dir)?;

    let mut script = duckdb_setup();
    for (i, query) in queries.iter().enumerate() {
        script += &format!(
            "COPY ({}) TO 'out{i}.parquet' (FORMAT parquet);\n",
            query.duck
        );
    }
    run_duckdb(dir, &script)?;

    let mut catalog = Catalog::new();
    for table in TABLES {
        catalog.register_parquet_file(table, dir.join(format!("{table}.parquet")))?;
    }
    // Small batches make operators carry their state from one to the next.
    let engines = [2048, 7].map(|size| {
        (
            size,
            QueryEngine::new(catalog.clone()).with_batch_size(size),
        )
    });

    let mut failures = Vec::new();
    for (i, query) in queries.iter().enumerate() {
        let path = dir.join(format!("out{i}.parquet"));
        if !path.exists() {
            let error = run_duckdb(dir, &format!("{}{};\n", duckdb_setup(), query.duck))?;
            failures.push(format!("{}\n  DuckDB refuses it: {error}", query.duck));
            continue;
        }
        let duck = read_parquet(&path)?;
        // Only the outermost ORDER BY counts, and it is not inside parentheses.
        let ordered = query
            .ours
            .rsplit_once("ORDER BY")
            .is_some_and(|(_, rest)| !rest.contains(')'));
        for (size, engine) in &engines {
            let problem = match engine.execute_sql(&query.ours) {
                Ok(out) => difference(&rows_of(&out.batches)?, &duck, ordered),
                Err(err) => Some(format!("error: {err}")),
            };
            if let Some(problem) = problem {
                failures.push(format!("{}\n  batches of {size}: {problem}", query.ours));
                break;
            }
        }
    }
    Ok(failures)
}

/// The number in the environment variable `name`, or `default` if it is not set.
fn env_number<T: FromStr>(name: &str, default: T) -> Result<T> {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| CascadeError::QueryExec(format!("{name} is not a number: {value}"))),
        Err(_) => Ok(default),
    }
}

#[test]
#[ignore = "needs the DuckDB command line program"]
fn chosen_queries_match_duckdb() -> Result<()> {
    let mut queries: Vec<Sql> = SAME.iter().map(Sql::same).collect();
    queries.extend(DIFFERENT.iter().map(|(ours, duck)| Sql {
        ours: (*ours).to_string(),
        duck: (*duck).to_string(),
    }));
    compare(&queries)
}

#[test]
#[ignore = "needs the DuckDB command line program"]
fn generated_queries_match_duckdb() -> Result<()> {
    let seed = env_number("CASCADE_DUCKDB_SEED", 1)?;
    let count = env_number("CASCADE_DUCKDB_QUERIES", 500)?;
    println!("CASCADE_DUCKDB_SEED={seed} CASCADE_DUCKDB_QUERIES={count}");
    let mut generator = Generator { rng: Rng(seed) };
    let queries: Vec<Sql> = (0..count).map(|_| generator.query()).collect();
    compare(&queries)
}
