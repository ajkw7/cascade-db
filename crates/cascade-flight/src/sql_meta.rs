//! Flight SQL metadata batches, protobuf `Any` helpers, read-only SQL checks, and pattern matching.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Int32Array, Int64Array, StringArray, UInt32Array,
    UnionArray,
};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UnionFields, UnionMode};
use arrow::record_batch::RecordBatch;
use cascade_olap::{Catalog, QueryEngine};
use prost::Message;
use prost_types::Any;
use tonic::Status;

use crate::ipc::encode_schema_ipc;
use crate::proto::sql::{CommandGetDbSchemas, CommandGetTables, SqlInfo};

pub const CATALOG_NAME: &str = "cascade";
pub const SCHEMA_NAME: &str = "main";
pub const TABLE_TYPE_TABLE: &str = "TABLE";

pub const TYPE_URL_COMMAND_STATEMENT_QUERY: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery";
pub const TYPE_URL_TICKET_STATEMENT_QUERY: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.TicketStatementQuery";
pub const TYPE_URL_COMMAND_PREPARED_STATEMENT_QUERY: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.CommandPreparedStatementQuery";
pub const TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_REQUEST: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.ActionCreatePreparedStatementRequest";
pub const TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_RESULT: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.ActionCreatePreparedStatementResult";
pub const TYPE_URL_ACTION_CLOSE_PREPARED_STATEMENT_REQUEST: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.ActionClosePreparedStatementRequest";
pub const TYPE_URL_COMMAND_GET_CATALOGS: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.CommandGetCatalogs";
pub const TYPE_URL_COMMAND_GET_DB_SCHEMAS: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.CommandGetDbSchemas";
pub const TYPE_URL_COMMAND_GET_TABLES: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.CommandGetTables";
pub const TYPE_URL_COMMAND_GET_TABLE_TYPES: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.CommandGetTableTypes";
pub const TYPE_URL_COMMAND_GET_SQL_INFO: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.CommandGetSqlInfo";
pub const TYPE_URL_COMMAND_STATEMENT_UPDATE: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.CommandStatementUpdate";
pub const TYPE_URL_COMMAND_PREPARED_STATEMENT_UPDATE: &str =
    "type.googleapis.com/arrow.flight.protocol.sql.CommandPreparedStatementUpdate";

pub const READ_ONLY_MSG: &str = "Flight SQL server is read-only";

/// Boxed gRPC status result used internally to keep stack frames compact.
pub type RpcResult<T> = std::result::Result<T, Box<Status>>;

pub fn pack_any<M: Message>(type_url: &str, msg: &M) -> Vec<u8> {
    let any = Any {
        type_url: type_url.to_string(),
        value: msg.encode_to_vec(),
    };
    any.encode_to_vec()
}

pub fn decode_any(bytes: &[u8]) -> RpcResult<Any> {
    Any::decode(bytes).map_err(|e| {
        Box::new(Status::invalid_argument(format!(
            "invalid protobuf Any: {e}"
        )))
    })
}

pub fn unpack_any<M: Message + Default>(any: &Any) -> RpcResult<M> {
    M::decode(any.value.as_slice()).map_err(|e| {
        Box::new(Status::invalid_argument(format!(
            "invalid {} payload: {e}",
            any.type_url
        )))
    })
}

/// Rejects mutating or DDL SQL statements with `Status::permission_denied`.
pub fn check_read_only_sql(sql: &str) -> RpcResult<()> {
    let trimmed = strip_leading_sql_trivia(sql);
    let first_word: String = trimmed
        .chars()
        .take_while(|c| c.is_ascii_alphabetic() || *c == '_')
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if matches!(
        first_word.as_str(),
        "INSERT"
            | "UPDATE"
            | "DELETE"
            | "DROP"
            | "CREATE"
            | "ALTER"
            | "COPY"
            | "TRUNCATE"
            | "MERGE"
            | "REPLACE"
            | "GRANT"
            | "REVOKE"
    ) {
        return Err(Box::new(Status::permission_denied(READ_ONLY_MSG)));
    }
    Ok(())
}

fn strip_leading_sql_trivia(sql: &str) -> &str {
    let mut rest = sql;
    let max_steps = sql.len().saturating_add(1);
    for _ in 0..max_steps {
        let before = rest;
        rest = rest.trim_start();
        if let Some(after) = rest.strip_prefix("--") {
            rest = match after.find('\n') {
                Some(idx) => &after[idx + 1..],
                None => "",
            };
        } else if let Some(after) = rest.strip_prefix("/*") {
            rest = match after.find("*/") {
                Some(idx) => &after[idx + 2..],
                None => "",
            };
        }
        if rest.len() == before.len() {
            break;
        }
    }
    rest
}

/// Executes a read-only SQL query (or `EXPLAIN`) against `catalog`, returning schema + batches.
pub fn execute_query(catalog: &Catalog, sql: &str) -> RpcResult<(SchemaRef, Vec<RecordBatch>)> {
    check_read_only_sql(sql)?;
    let engine = QueryEngine::new(catalog.clone());
    let planned_schema = engine
        .plan_schema(sql)
        .map_err(|e| Box::new(Status::invalid_argument(e.to_string())))?;
    let output = engine
        .execute_sql(sql)
        .map_err(|e| Box::new(Status::invalid_argument(e.to_string())))?;
    if output.batches.is_empty()
        && let Some(plan_text) = output.explain_text
    {
        let batch = build_explain_batch(&plan_text)?;
        return Ok((batch.schema(), vec![batch]));
    }
    let schema = output
        .batches
        .first()
        .map_or(planned_schema, RecordBatch::schema);
    Ok((schema, output.batches))
}

/// Plans `sql` and returns its output schema without scanning table rows.
pub fn plan_query_schema(catalog: &Catalog, sql: &str) -> RpcResult<SchemaRef> {
    check_read_only_sql(sql)?;
    let engine = QueryEngine::new(catalog.clone());
    engine
        .plan_schema(sql)
        .map_err(|e| Box::new(Status::invalid_argument(e.to_string())))
}

pub fn explain_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("plan", DataType::Utf8, false)]))
}

pub fn build_explain_batch(plan_text: &str) -> RpcResult<RecordBatch> {
    let schema = explain_schema();
    let col: ArrayRef = Arc::new(StringArray::from(vec![plan_text]));
    RecordBatch::try_new(schema, vec![col]).map_err(|e| {
        Box::new(Status::internal(format!(
            "failed to build EXPLAIN batch: {e}"
        )))
    })
}

pub fn catalogs_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "catalog_name",
        DataType::Utf8,
        false,
    )]))
}

pub fn build_catalogs_batch() -> RpcResult<(SchemaRef, Vec<RecordBatch>)> {
    let schema = catalogs_schema();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec![CATALOG_NAME]))],
    )
    .map_err(|e| {
        Box::new(Status::internal(format!(
            "failed to build catalogs batch: {e}"
        )))
    })?;
    Ok((schema, vec![batch]))
}

pub fn db_schemas_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("catalog_name", DataType::Utf8, true),
        Field::new("db_schema_name", DataType::Utf8, false),
    ]))
}

pub fn build_db_schemas_batch(
    cmd: &CommandGetDbSchemas,
) -> RpcResult<(SchemaRef, Vec<RecordBatch>)> {
    let schema = db_schemas_schema();
    let catalog_matches = cmd
        .catalog
        .as_deref()
        .is_none_or(|c| c.is_empty() || c.eq_ignore_ascii_case(CATALOG_NAME));
    let schema_matches = cmd
        .db_schema_filter_pattern
        .as_deref()
        .is_none_or(|p| sql_like_match(SCHEMA_NAME, p));
    if !catalog_matches || !schema_matches {
        return Ok((schema, Vec::new()));
    }
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![Some(CATALOG_NAME)])),
            Arc::new(StringArray::from(vec![SCHEMA_NAME])),
        ],
    )
    .map_err(|e| {
        Box::new(Status::internal(format!(
            "failed to build db schemas batch: {e}"
        )))
    })?;
    Ok((schema, vec![batch]))
}

pub fn table_types_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "table_type",
        DataType::Utf8,
        false,
    )]))
}

pub fn build_table_types_batch() -> RpcResult<(SchemaRef, Vec<RecordBatch>)> {
    let schema = table_types_schema();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec![TABLE_TYPE_TABLE]))],
    )
    .map_err(|e| {
        Box::new(Status::internal(format!(
            "failed to build table types batch: {e}"
        )))
    })?;
    Ok((schema, vec![batch]))
}

pub fn tables_schema(include_schema: bool) -> SchemaRef {
    let mut fields = vec![
        Field::new("catalog_name", DataType::Utf8, true),
        Field::new("db_schema_name", DataType::Utf8, true),
        Field::new("table_name", DataType::Utf8, false),
        Field::new("table_type", DataType::Utf8, false),
    ];
    if include_schema {
        fields.push(Field::new("table_schema", DataType::Binary, false));
    }
    Arc::new(Schema::new(fields))
}

pub fn build_tables_batch(
    catalog: &Catalog,
    cmd: &CommandGetTables,
) -> RpcResult<(SchemaRef, Vec<RecordBatch>)> {
    let schema = tables_schema(cmd.include_schema);
    let catalog_ok = cmd
        .catalog
        .as_deref()
        .is_none_or(|c| c.is_empty() || c.eq_ignore_ascii_case(CATALOG_NAME));
    let db_schema_ok = cmd
        .db_schema_filter_pattern
        .as_deref()
        .is_none_or(|p| sql_like_match(SCHEMA_NAME, p));
    let type_ok = cmd.table_types.is_empty()
        || cmd
            .table_types
            .iter()
            .any(|t| t.eq_ignore_ascii_case(TABLE_TYPE_TABLE));
    if !catalog_ok || !db_schema_ok || !type_ok {
        return Ok((schema, Vec::new()));
    }

    let mut names = Vec::new();
    let mut schemas_ipc = Vec::new();
    for name in catalog.table_names() {
        if let Some(pat) = cmd.table_name_filter_pattern.as_deref()
            && !sql_like_match(&name, pat)
        {
            continue;
        }
        if cmd.include_schema {
            let source = catalog
                .get(&name)
                .ok_or_else(|| Box::new(Status::internal(format!("table '{name}' disappeared"))))?;
            let ipc = encode_schema_ipc(source.schema().as_ref()).map_err(|e| {
                Box::new(Status::internal(format!(
                    "failed to encode schema for '{name}': {e}"
                )))
            })?;
            schemas_ipc.push(ipc);
        }
        names.push(name);
    }
    if names.is_empty() {
        return Ok((schema, Vec::new()));
    }
    let n = names.len();
    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![Some(CATALOG_NAME); n])),
        Arc::new(StringArray::from(vec![Some(SCHEMA_NAME); n])),
        Arc::new(StringArray::from(names)),
        Arc::new(StringArray::from(vec![TABLE_TYPE_TABLE; n])),
    ];
    if cmd.include_schema {
        let refs: Vec<&[u8]> = schemas_ipc.iter().map(Vec::as_slice).collect();
        cols.push(Arc::new(BinaryArray::from(refs)));
    }
    let batch = RecordBatch::try_new(schema.clone(), cols).map_err(|e| {
        Box::new(Status::internal(format!(
            "failed to build tables batch: {e}"
        )))
    })?;
    Ok((schema, vec![batch]))
}

fn sql_info_union_fields() -> RpcResult<UnionFields> {
    let list_item = Arc::new(Field::new("item", DataType::Utf8, true));
    let map_val = Arc::new(Field::new(
        "value",
        DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
        true,
    ));
    let map_entries = Field::new(
        "entries",
        DataType::Struct(
            vec![
                Field::new("key", DataType::Int32, false),
                (*map_val).clone(),
            ]
            .into(),
        ),
        false,
    );
    UnionFields::try_new(
        vec![0, 1, 2, 3, 4, 5],
        vec![
            Field::new("string_value", DataType::Utf8, true),
            Field::new("bool_value", DataType::Boolean, true),
            Field::new("bigint_value", DataType::Int64, true),
            Field::new("int32_bitmask", DataType::Int32, true),
            Field::new("string_list", DataType::List(list_item), true),
            Field::new(
                "int32_to_int32_list_map",
                DataType::Map(Arc::new(map_entries), false),
                true,
            ),
        ],
    )
    .map_err(|e| {
        Box::new(Status::internal(format!(
            "failed to build SqlInfo union fields: {e}"
        )))
    })
}

pub fn sql_info_schema() -> RpcResult<SchemaRef> {
    let union_fields = sql_info_union_fields()?;
    Ok(Arc::new(Schema::new(vec![
        Field::new("info_name", DataType::UInt32, false),
        Field::new(
            "value",
            DataType::Union(union_fields, UnionMode::Dense),
            false,
        ),
    ])))
}

enum SqlInfoVal {
    Str(&'static str),
    Bool(bool),
}

pub fn build_sql_info_batch(requested: &[u32]) -> RpcResult<(SchemaRef, Vec<RecordBatch>)> {
    let schema = sql_info_schema()?;
    let union_fields = sql_info_union_fields()?;
    let entries = server_sql_info_entries();
    let mut info_names = Vec::new();
    let mut type_ids: Vec<i8> = Vec::new();
    let mut offsets: Vec<i32> = Vec::new();
    let mut strings: Vec<&str> = Vec::new();
    let mut bools: Vec<bool> = Vec::new();

    for (code, val) in entries {
        if !requested.is_empty() && !requested.contains(&code) {
            continue;
        }
        info_names.push(code);
        match val {
            SqlInfoVal::Str(s) => {
                type_ids.push(0);
                offsets.push(strings.len() as i32);
                strings.push(s);
            }
            SqlInfoVal::Bool(b) => {
                type_ids.push(1);
                offsets.push(bools.len() as i32);
                bools.push(b);
            }
        }
    }
    if info_names.is_empty() {
        return Ok((schema, Vec::new()));
    }
    let children = build_sql_info_children(strings, bools);
    let union_arr = UnionArray::try_new(
        union_fields,
        ScalarBuffer::from(type_ids),
        Some(ScalarBuffer::from(offsets)),
        children,
    )
    .map_err(|e| {
        Box::new(Status::internal(format!(
            "failed to build SqlInfo UnionArray: {e}"
        )))
    })?;

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(UInt32Array::from(info_names)), Arc::new(union_arr)],
    )
    .map_err(|e| {
        Box::new(Status::internal(format!(
            "failed to build SqlInfo batch: {e}"
        )))
    })?;
    Ok((schema, vec![batch]))
}

fn server_sql_info_entries() -> [(u32, SqlInfoVal); 6] {
    [
        (
            SqlInfo::FlightSqlServerName as u32,
            SqlInfoVal::Str("CascadeDB"),
        ),
        (
            SqlInfo::FlightSqlServerVersion as u32,
            SqlInfoVal::Str(env!("CARGO_PKG_VERSION")),
        ),
        (
            SqlInfo::FlightSqlServerArrowVersion as u32,
            SqlInfoVal::Str("60"),
        ),
        (
            SqlInfo::FlightSqlServerReadOnly as u32,
            SqlInfoVal::Bool(true),
        ),
        (SqlInfo::FlightSqlServerSql as u32, SqlInfoVal::Bool(true)),
        (
            SqlInfo::FlightSqlServerSubstrait as u32,
            SqlInfoVal::Bool(false),
        ),
    ]
}

fn build_sql_info_children(strings: Vec<&str>, bools: Vec<bool>) -> Vec<ArrayRef> {
    let list_type = DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)));
    let map_entries = Field::new(
        "entries",
        DataType::Struct(
            vec![
                Field::new("key", DataType::Int32, false),
                Field::new(
                    "value",
                    DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                    true,
                ),
            ]
            .into(),
        ),
        false,
    );
    let map_type = DataType::Map(Arc::new(map_entries), false);
    vec![
        Arc::new(StringArray::from(strings)),
        Arc::new(BooleanArray::from(bools)),
        Arc::new(Int64Array::from(Vec::<i64>::new())),
        Arc::new(Int32Array::from(Vec::<i32>::new())),
        arrow::array::new_empty_array(&list_type),
        arrow::array::new_empty_array(&map_type),
    ]
}

/// Iterative SQL `LIKE` pattern matcher (`%` any sequence, `_` single char, `\` escape).
pub fn sql_like_match(value: &str, pattern: &str) -> bool {
    let val: Vec<char> = value.chars().collect();
    let pat = parse_like_tokens(pattern);
    let (mut vi, mut pi) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_vi = 0usize;
    let max_iters = (val.len().saturating_add(1))
        .saturating_mul(pat.len().saturating_add(2))
        .saturating_add(4);

    for _ in 0..max_iters {
        if vi == val.len() {
            while pi < pat.len() && pat[pi] == LikeToken::AnySeq {
                pi += 1;
            }
            return pi == pat.len();
        }
        if pi < pat.len() {
            match pat[pi] {
                LikeToken::AnySeq => {
                    star_pi = Some(pi);
                    star_vi = vi;
                    pi += 1;
                    continue;
                }
                LikeToken::AnyChar => {
                    vi += 1;
                    pi += 1;
                    continue;
                }
                LikeToken::Literal(c) if c == val[vi] => {
                    vi += 1;
                    pi += 1;
                    continue;
                }
                LikeToken::Literal(_) => {}
            }
        }
        if let Some(sp) = star_pi {
            star_vi += 1;
            vi = star_vi;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    false
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LikeToken {
    AnySeq,
    AnyChar,
    Literal(char),
}

fn parse_like_tokens(pattern: &str) -> Vec<LikeToken> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut tokens = Vec::with_capacity(chars.len());
    let mut i = 0usize;
    while i < chars.len() {
        match chars[i] {
            '\\' if i + 1 < chars.len() => {
                tokens.push(LikeToken::Literal(chars[i + 1]));
                i += 2;
            }
            '%' => {
                if tokens.last() != Some(&LikeToken::AnySeq) {
                    tokens.push(LikeToken::AnySeq);
                }
                i += 1;
            }
            '_' => {
                tokens.push(LikeToken::AnyChar);
                i += 1;
            }
            c => {
                tokens.push(LikeToken::Literal(c));
                i += 1;
            }
        }
    }
    tokens
}
