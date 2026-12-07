//! Local analytical handlers shared by the HTTP and stdio MCP transports.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    ops::ControlFlow,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use duckdb::{AccessMode, Config, Connection, params};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlparser::{
    ast::{Expr, ObjectName, Query, SelectItem, SetExpr, Statement, VisitMut, VisitorMut},
    dialect::DuckDbDialect,
    parser::Parser,
};

use super::catalog::McpCatalog;
use crate::refusal::{RefusalEnvelope, RefusalResult};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type CallResult = std::result::Result<Value, Value>;

const MAX_CACHED_ROWS: usize = 10_000;
const MAX_CACHED_BYTES: usize = 4 * 1024 * 1024;
const MAX_CACHED_RESULTS: usize = 4;
const DEFAULT_STATEMENT_TIMEOUT_MS: u64 = 5_000;
const MAX_STATEMENT_TIMEOUT_MS: u64 = 30_000;
const INTERRUPT_RETRY_INTERVAL: Duration = Duration::from_millis(5);

#[derive(Clone)]
pub(super) struct DataTools(Arc<Mutex<State>>);

impl std::fmt::Debug for DataTools {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("DataTools").finish_non_exhaustive()
    }
}

impl PartialEq for DataTools {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bindings {
    handlers: BTreeMap<String, Handler>,
    #[serde(default)]
    database: Option<String>,
    #[serde(default = "default_rows")]
    default_rows: usize,
    #[serde(default = "max_rows")]
    max_rows: usize,
    #[serde(default = "byte_budget")]
    byte_budget: usize,
    #[serde(default = "default_statement_timeout_ms")]
    statement_timeout_ms: u64,
    description_max_chars: Option<usize>,
    #[serde(default)]
    result_labels: ResultLabels,
    #[serde(default)]
    catalog: BTreeMap<String, Metadata>,
}

#[derive(Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum ResultLabels {
    #[default]
    Native,
    Snowflake,
}

fn display_description(text: &str, limit: Option<usize>) -> &str {
    match limit.and_then(|limit| text.char_indices().nth(limit)) {
        Some((end, _)) => &text[..end],
        None => text,
    }
}

fn default_rows() -> usize {
    100
}

fn max_rows() -> usize {
    1000
}

fn byte_budget() -> usize {
    256 * 1024
}

fn default_statement_timeout_ms() -> u64 {
    DEFAULT_STATEMENT_TIMEOUT_MS
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    description: Option<String>,
    query_contract: Option<Value>,
    #[serde(default)]
    columns: BTreeMap<String, ColumnMetadata>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ColumnMetadata {
    description: Option<String>,
    tags: Option<Vec<String>>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Handler {
    RunQuery,
    ListTables,
    DescribeTable,
    SampleRows,
    FetchResult,
}

struct State {
    connection: Connection,
    bindings: Bindings,
    tables: Vec<Table>,
    results: VecDeque<(String, QueryResult)>,
}

struct Table {
    database: String,
    schema: String,
    name: String,
    metadata: Metadata,
}

impl Table {
    fn key(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }

    fn relation(&self) -> String {
        format!(
            "{}.{}.{}",
            identifier(&self.database),
            identifier(&self.schema),
            identifier(&self.name)
        )
    }
}

struct QueryResult {
    query: String,
    columns: Vec<String>,
    rows: Vec<Value>,
    fully_cached: bool,
}

impl DataTools {
    pub(super) fn open(path: &Path, file: &Path, catalog: &McpCatalog) -> RefusalResult<Self> {
        Self::load(path, file, catalog).map_err(|error| {
            Box::new(RefusalEnvelope::new(
                "E_MCP_DUCKDB",
                format!("Cannot start DuckDB data tools: {error}"),
                json!({"dataset": path, "data_handlers": file}),
                None,
            ))
        })
    }

    fn load(path: &Path, file: &Path, catalog: &McpCatalog) -> Result<Self> {
        let mut bindings: Bindings = serde_json::from_slice(&fs::read(file)?)?;
        if bindings.handlers.is_empty()
            || !(1..=MAX_CACHED_ROWS).contains(&bindings.max_rows)
            || !(1..=bindings.max_rows).contains(&bindings.default_rows)
            || !(1..=MAX_CACHED_BYTES).contains(&bindings.byte_budget)
        {
            return Err("invalid DuckDB handler bindings or result limits".into());
        }
        if !(1..=MAX_STATEMENT_TIMEOUT_MS).contains(&bindings.statement_timeout_ms) {
            return Err(format!(
                "statement_timeout_ms must be between 1 and {MAX_STATEMENT_TIMEOUT_MS}"
            )
            .into());
        }
        for name in bindings.handlers.keys() {
            if catalog.tool(name).is_none() {
                return Err(format!("DuckDB handler binds undeclared tool {name}").into());
            }
        }

        let connection = open_dataset(path)?;
        let mut tables = load_tables(&connection)?;
        let database: String =
            connection.query_row("SELECT current_database()", [], |row| row.get(0))?;
        bindings.database.get_or_insert(database);
        for (key, metadata) in std::mem::take(&mut bindings.catalog) {
            let table = tables
                .iter_mut()
                .find(|table| table.key().eq_ignore_ascii_case(&key))
                .ok_or_else(|| format!("catalog metadata names unknown table {key}"))?;
            let mut seen = std::collections::BTreeSet::new();
            for column in metadata.columns.keys() {
                if !seen.insert(column.to_ascii_lowercase()) {
                    return Err(format!(
                        "catalog metadata for {key} names column {column} twice, differing only by case"
                    )
                    .into());
                }
            }
            table.metadata = metadata;
        }
        Ok(Self(Arc::new(Mutex::new(State {
            connection,
            bindings,
            tables,
            results: VecDeque::new(),
        }))))
    }

    pub(super) fn handles(&self, name: &str) -> bool {
        self.0
            .lock()
            .expect("DuckDB state mutex poisoned")
            .bindings
            .handlers
            .contains_key(name)
    }

    pub(super) fn call(&self, name: &str, arguments: &Value) -> Option<Value> {
        let mut state = self.0.lock().expect("DuckDB state mutex poisoned");
        let handler = *state.bindings.handlers.get(name)?;
        let (payload, failed) = match state.call(handler, arguments) {
            Ok(value) => (value, false),
            Err(error) => (error, true),
        };
        Some(json!({
            "content": [{"type": "text", "text": payload.to_string()}],
            "structuredContent": payload,
            "isError": failed
        }))
    }
}

fn open_dataset(path: &Path) -> Result<Connection> {
    let config = Config::default()
        .with("autoinstall_known_extensions", "false")?
        .with("autoload_known_extensions", "false")?
        .with("allow_unsigned_extensions", "false")?
        .with("memory_limit", "512MB")?
        .with("temp_directory", "")?;
    if path.is_file() {
        return Ok(Connection::open_with_flags(
            path,
            config
                .access_mode(AccessMode::ReadOnly)?
                .with("enable_external_access", "false")?
                .with("lock_configuration", "true")?,
        )?);
    }

    let connection = Connection::open_in_memory_with_flags(config)?;
    let mut seen = BTreeSet::new();
    for schema_path in sorted_entries(path)? {
        if !fs::symlink_metadata(&schema_path)?.is_dir() {
            continue;
        }
        let schema = identifier(path_name(&schema_path)?);
        for file in sorted_entries(&schema_path)? {
            let reader = match file.extension().and_then(|value| value.to_str()) {
                Some("csv") => "read_csv_auto",
                Some("parquet") => "read_parquet",
                _ => continue,
            };
            if !fs::symlink_metadata(&file)?.is_file() {
                return Err(format!("expected a regular staged file: {}", file.display()).into());
            }
            let name = file
                .file_stem()
                .and_then(|value| value.to_str())
                .ok_or("invalid table filename")?;
            let qualified = format!("{schema}.{}", identifier(name));
            if !seen.insert(qualified.to_ascii_lowercase()) {
                return Err(format!("duplicate staged table {qualified}").into());
            }
            // Normal Windows paths avoid the '?' in canonicalize's verbatim prefix.
            let source = file.to_str().ok_or("staged path is not UTF-8")?;
            // DuckDB expands globs even with a LIST argument.
            if source.contains(['*', '?', '[', ']']) {
                return Err(format!("glob characters in staged path {source}").into());
            }
            connection.execute_batch(&format!(
                "CREATE SCHEMA IF NOT EXISTS {schema};
                 CREATE TABLE {qualified} AS SELECT * FROM {reader}('{}')",
                source.replace('\'', "''")
            ))?;
        }
    }
    if seen.is_empty() {
        return Err("no files found under <dataset>/<schema>/<table>.csv or .parquet".into());
    }
    connection
        .execute_batch("SET enable_external_access = false; SET lock_configuration = true")?;
    Ok(connection)
}

fn sorted_entries(path: &Path) -> Result<Vec<PathBuf>> {
    let mut entries = fs::read_dir(path)?
        .map(|entry| entry.map(|value| value.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    entries.sort();
    Ok(entries)
}

fn path_name(path: &Path) -> Result<&str> {
    path.file_name()
        .and_then(|part| part.to_str())
        .ok_or_else(|| format!("invalid schema directory {}", path.display()).into())
}

fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn load_tables(connection: &Connection) -> Result<Vec<Table>> {
    let mut statement = connection.prepare(
        "SELECT table_catalog, table_schema, table_name FROM information_schema.tables
         WHERE table_catalog = current_database() ORDER BY table_schema, table_name",
    )?;
    Ok(statement
        .query_map([], |row| {
            Ok(Table {
                database: row.get(0)?,
                schema: row.get(1)?,
                name: row.get(2)?,
                metadata: Metadata::default(),
            })
        })?
        .collect::<duckdb::Result<Vec<_>>>()?)
}

impl State {
    fn call(&mut self, handler: Handler, args: &Value) -> CallResult {
        match handler {
            Handler::RunQuery => {
                let sql = string_arg(args, "sql")?;
                let limit = self.limit(args)?;
                let query = normalize_query(
                    sql,
                    self.bindings.database.as_deref(),
                    self.bindings.result_labels,
                )?;
                if args.get("validate").and_then(Value::as_bool) == Some(true) {
                    return self.with_statement_timeout(|| {
                        self.connection
                            .query_row(&format!("EXPLAIN {query}"), [], |_| Ok(()))
                            .map_err(|cause| self.query_error(cause, sql))?;
                        Ok(json!({"ok": true, "query": sql, "compiled": true}))
                    });
                }
                self.run(sql, &query, limit)
            }
            Handler::ListTables => self.list_tables(args),
            Handler::DescribeTable => self.describe_table(self.table(string_arg(args, "table")?)?),
            Handler::SampleRows => {
                let table = self.table(string_arg(args, "table")?)?;
                let columns = projection(args)?;
                let select = columns.as_ref().map_or_else(
                    || "*".to_owned(),
                    |columns| {
                        columns
                            .iter()
                            .map(|column| identifier(column))
                            .collect::<Vec<_>>()
                            .join(", ")
                    },
                );
                let query = format!("SELECT {select} FROM {}", table.relation());
                self.run(&query, &query, self.limit(args)?)
            }
            Handler::FetchResult => self.fetch(args),
        }
    }

    fn limit(&self, args: &Value) -> std::result::Result<usize, Value> {
        let limit = number_arg(args, "limit", self.bindings.default_rows)?;
        if !(1..=self.bindings.max_rows).contains(&limit) {
            return Err(error(
                "invalid_limit",
                format!("limit must be between 1 and {}", self.bindings.max_rows),
            ));
        }
        Ok(limit)
    }

    fn table(&self, key: &str) -> std::result::Result<&Table, Value> {
        let uri = key
            .strip_prefix("snowflake://")
            .map(|rest| rest.replace('/', "."));
        let parts: Vec<_> = uri.as_deref().unwrap_or(key).split('.').collect();
        let mut matches = self.tables.iter().filter(|table| match parts.as_slice() {
            [name] => table.name.eq_ignore_ascii_case(name),
            [schema, name] => {
                table.schema.eq_ignore_ascii_case(schema) && table.name.eq_ignore_ascii_case(name)
            }
            [db, schema, name] => {
                self.database_matches(db)
                    && table.schema.eq_ignore_ascii_case(schema)
                    && table.name.eq_ignore_ascii_case(name)
            }
            _ => false,
        });
        match (matches.next(), matches.next()) {
            (Some(table), None) => Ok(table),
            (Some(_), Some(_)) => Err(error(
                "ambiguous_table",
                format!("qualify table {key} with its schema"),
            )),
            _ => Err(error("unknown_table", format!("unknown table {key}"))),
        }
    }

    fn database_matches(&self, database: &str) -> bool {
        self.bindings
            .database
            .as_deref()
            .is_some_and(|name| name.eq_ignore_ascii_case(database))
    }

    fn list_tables(&self, args: &Value) -> CallResult {
        let offset = number_arg(args, "offset", 0)?;
        let limit = self.limit(args)?;
        if let Some(database) = args.get("database").and_then(Value::as_str)
            && !self.database_matches(database)
        {
            return Err(error(
                "unknown_database",
                format!("unknown database {database}"),
            ));
        }
        let schema = args.get("schema").and_then(Value::as_str);
        // `match` is keywords, as on the live data server: split on whitespace
        // and commas, each word scored on its own (name equal 100, name prefix
        // 60, in name 40, in schema 20, in description 10), scores summed. A
        // table is listed when any word hits; a higher total lists first and
        // catalog order is kept within a total. One exact phrase ("new
        // issuance") returned nothing where live returns the tables.
        let needle = args
            .get("match")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_lowercase();
        let terms = needle
            .split(|c: char| c.is_whitespace() || c == ',')
            .filter(|term| !term.is_empty())
            .collect::<Vec<_>>();
        let mut matches = Vec::new();
        for table in &self.tables {
            if schema.is_some_and(|schema| !table.schema.eq_ignore_ascii_case(schema)) {
                continue;
            }
            if terms.is_empty() {
                matches.push((0u32, table));
                continue;
            }
            let name = table.name.to_lowercase();
            let table_schema = table.schema.to_lowercase();
            let description = table
                .metadata
                .description
                .as_ref()
                .map(|text| text.to_lowercase());
            let score = terms
                .iter()
                .map(|term| {
                    if name == *term {
                        100
                    } else if name.starts_with(term) {
                        60
                    } else if name.contains(term) {
                        40
                    } else if table_schema.contains(term) {
                        20
                    } else if description.as_ref().is_some_and(|text| text.contains(term)) {
                        10
                    } else {
                        0
                    }
                })
                .sum::<u32>();
            if score > 0 {
                matches.push((score, table));
            }
        }
        matches.sort_by_key(|(score, _)| std::cmp::Reverse(*score));
        let schemas = matches
            .iter()
            .map(|(_, table)| &table.schema)
            .collect::<BTreeSet<_>>();
        let mut tables = Vec::new();
        for (_, table) in matches.iter().skip(offset).take(limit) {
            let count: u64 = self
                .connection
                .query_row(
                    &format!("SELECT count(*) FROM {}", table.relation()),
                    [],
                    |row| row.get(0),
                )
                .map_err(sql_error)?;
            tables.push(json!({
                "database": self.bindings.database, "schema": table.schema, "table": table.name,
                "description": table.metadata.description.as_deref().map(|s| display_description(s, self.bindings.description_max_chars)), "row_count": count
            }));
        }
        let remaining = matches
            .len()
            .saturating_sub(offset.saturating_add(tables.len()));
        Ok(json!({
            "ok": true, "tables": tables, "schemas": schemas, "row_count": tables.len(),
            "rows_total": matches.len(), "complete": remaining == 0,
            "page": {"offset": offset, "limit": limit, "remaining": remaining}
        }))
    }

    fn describe_table(&self, table: &Table) -> CallResult {
        let mut statement = self
            .connection
            .prepare(
                "SELECT column_name, data_type, is_nullable, ordinal_position
             FROM information_schema.columns
             WHERE table_catalog = ? AND table_schema = ? AND table_name = ?
             ORDER BY ordinal_position",
            )
            .map_err(sql_error)?;
        let columns = statement.query_map(params![table.database, table.schema, table.name], |row| {
            let name: String = row.get(0)?;
            let mut column = json!({
                "COLUMN_NAME": name, "DATA_TYPE": row.get::<_, String>(1)?,
                "IS_NULLABLE": row.get::<_, String>(2)?, "ORDINAL_POSITION": row.get::<_, u64>(3)?
            });
            // Catalog keys match column names without regard to ASCII case,
            // as table keys do; `load` refuses keys that collide this way.
            let metadata = table
                .metadata
                .columns
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(&name));
            if let Some((_, metadata)) = metadata {
                if let Some(description) = &metadata.description {
                    column["description"] = json!(display_description(description, self.bindings.description_max_chars));
                }
                if let Some(tags) = &metadata.tags {
                    column["tags"] = json!(tags);
                }
            }
            Ok(column)
        }).map_err(sql_error)?.collect::<duckdb::Result<Vec<_>>>().map_err(sql_error)?;
        let mut result = json!({"ok": true, "database": self.bindings.database,
            "schema": table.schema, "table": table.name, "columns": columns});
        if let Some(description) = &table.metadata.description {
            result["description"] = json!(display_description(
                description,
                self.bindings.description_max_chars
            ));
        }
        if let Some(contract) = &table.metadata.query_contract {
            result["query_contract"] = contract.clone();
        }
        Ok(result)
    }

    fn run(&mut self, original: &str, query: &str, limit: usize) -> CallResult {
        let result = self.with_statement_timeout(|| self.query_result(original, query))?;
        if result.rows.is_empty() && !result.fully_cached {
            return Err(error(
                "byte_budget_exceeded",
                "a row exceeds the result cache byte budget",
            ));
        }
        let mut page = self.page(&result, 0, limit, None)?;
        if page["complete"] == false
            && page["row_count"].as_u64().unwrap_or_default() < result.rows.len() as u64
        {
            let handle = uuid::Uuid::new_v4().to_string();
            page["result_handle"] = json!(handle);
            if self.results.len() == MAX_CACHED_RESULTS {
                self.results.pop_front();
            }
            self.results.push_back((handle, result));
        }
        Ok(page)
    }

    fn with_statement_timeout<T>(
        &self,
        execute: impl FnOnce() -> std::result::Result<T, Value>,
    ) -> std::result::Result<T, Value> {
        let limit_ms = self.bindings.statement_timeout_ms;
        let deadline = Instant::now() + Duration::from_millis(limit_ms);
        let interrupt = self.connection.interrupt_handle();
        thread::scope(|scope| {
            let (done, completion) = mpsc::channel::<()>();
            thread::Builder::new()
                .spawn_scoped(scope, move || {
                    let mut wait = deadline.saturating_duration_since(Instant::now());
                    while let Err(mpsc::RecvTimeoutError::Timeout) = completion.recv_timeout(wait) {
                        interrupt.interrupt();
                        // DuckDB resets the interrupt flag when starting a new
                        // statement. The deadline can fall between DESCRIBE and SELECT.
                        wait = INTERRUPT_RETRY_INTERVAL;
                    }
                })
                .map_err(|cause| {
                    error(
                        "query_unavailable",
                        format!("cannot start DuckDB timeout: {cause}"),
                    )
                })?;
            let result = execute();
            let expired = Instant::now() >= deadline;
            drop(done);
            // The scoped thread joins before the caller releases the connection.
            if expired {
                let mut payload = error(
                    "query_timeout",
                    format!("DuckDB statement exceeded {limit_ms} ms"),
                );
                payload["statement_timeout_ms"] = json!(limit_ms);
                Err(payload)
            } else {
                result
            }
        })
    }

    fn query_result(&self, original: &str, query: &str) -> std::result::Result<QueryResult, Value> {
        // Native mode uses DuckDB's subquery labels, including its duplicate-name suffixes.
        // Inspect the original projection in Snowflake mode so a collision is visible.
        let describe = match self.bindings.result_labels {
            ResultLabels::Native => format!("DESCRIBE SELECT * FROM ({query}) AS twin_rows"),
            ResultLabels::Snowflake => format!("DESCRIBE {query}"),
        };
        let fields = self
            .connection
            .prepare(&describe)
            .and_then(|mut stmt| {
                stmt.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<duckdb::Result<Vec<_>>>()
            })
            .map_err(|cause| self.query_error(cause, original))?;
        if self.bindings.result_labels == ResultLabels::Snowflake {
            let mut seen = BTreeSet::new();
            if let Some((label, _)) = fields
                .iter()
                .find(|(label, _)| !seen.insert(label.to_ascii_uppercase()))
            {
                return Err(error(
                    "ambiguous_result_label",
                    format!("duplicate result label {label}; use distinct aliases"),
                ));
            }
        }
        self.collect(original, query, fields)
            .map_err(|cause| self.query_error(cause, original))
    }

    fn collect(
        &self,
        original: &str,
        query: &str,
        fields: Vec<(String, String)>,
    ) -> duckdb::Result<QueryResult> {
        // Wide decimals are strings on the wire so JSON consumers retain every digit.
        let wide_decimals = fields
            .iter()
            .filter_map(|(name, kind)| {
                let (width, _) = kind.strip_prefix("DECIMAL(")?.split_once(',')?;
                (width.parse::<u8>().ok()? > 15).then(|| {
                    let column = identifier(name);
                    format!("CAST({column} AS VARCHAR) AS {column}")
                })
            })
            .collect::<Vec<_>>();
        let select = if wide_decimals.is_empty() {
            "*".to_owned()
        } else {
            format!("* REPLACE ({})", wide_decimals.join(", "))
        };
        let mut row_alias = "twin_rows".to_owned();
        while fields
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case(&row_alias))
        {
            row_alias.push('_');
        }
        let columns = fields.into_iter().map(|(name, _)| name).collect();
        let mut statement = self.connection.prepare(&format!(
            "SELECT to_json({row_alias}) FROM
             (SELECT {select} FROM ({query}) AS twin_query LIMIT {}) AS {row_alias}",
            MAX_CACHED_ROWS + 1
        ))?;
        let mut query_rows = statement.query([])?;
        let mut rows = Vec::new();
        let mut bytes = 0;
        let mut fully_cached = true;
        while let Some(row) = query_rows.next()? {
            let text: String = row.get(0)?;
            if rows.len() == MAX_CACHED_ROWS || text.len() > MAX_CACHED_BYTES - bytes {
                fully_cached = false;
                break;
            }
            bytes += text.len();
            rows.push(serde_json::from_str(&text).map_err(|cause| {
                duckdb::Error::FromSqlConversionFailure(
                    0,
                    duckdb::types::Type::Text,
                    Box::new(cause),
                )
            })?);
        }
        Ok(QueryResult {
            query: original.to_owned(),
            columns,
            rows,
            fully_cached,
        })
    }

    fn fetch(&self, args: &Value) -> CallResult {
        let handle = args["result_handle"]
            .as_str()
            .or_else(|| args["result_handle"]["handle"].as_str())
            .ok_or_else(|| {
                error(
                    "invalid_arguments",
                    "result_handle must be a string or an object with a handle",
                )
            })?;
        let (_, result) = self
            .results
            .iter()
            .find(|(key, _)| key == handle)
            .ok_or_else(|| {
                error(
                    "unknown_result_handle",
                    "result handle is unknown or expired",
                )
            })?;
        let mut page = self.page(
            result,
            number_arg(args, "offset", 0)?,
            self.limit(args)?,
            projection(args)?,
        )?;
        page["result_handle"] = json!(handle);
        Ok(page)
    }

    fn page(
        &self,
        result: &QueryResult,
        offset: usize,
        limit: usize,
        projection: Option<Vec<String>>,
    ) -> CallResult {
        let columns = projection.as_ref().unwrap_or(&result.columns);
        for column in columns {
            if !result.columns.contains(column) {
                return Err(error(
                    "unknown_column",
                    format!("unknown result column {column}"),
                ));
            }
        }
        let mut bytes = 0;
        let mut rows = Vec::new();
        for row in result.rows.iter().skip(offset).take(limit) {
            let rendered = if projection.is_some() {
                Value::Object(
                    columns
                        .iter()
                        .map(|name| (name.clone(), row[name].clone()))
                        .collect(),
                )
            } else {
                row.clone()
            };
            let size = rendered.to_string().len() + 1;
            if size > self.bindings.byte_budget - bytes {
                if rows.is_empty() {
                    return Err(error(
                        "byte_budget_exceeded",
                        "a row exceeds the response byte budget",
                    ));
                }
                break;
            }
            bytes += size;
            rows.push(rendered);
        }
        let remaining = result
            .rows
            .len()
            .saturating_sub(offset.saturating_add(rows.len()));
        let complete = result.fully_cached && remaining == 0;
        // The live data server states where the next page starts: a page can hold fewer rows
        // than `limit` (the byte budget), and an empty page never repeats its own offset.
        let next_offset = (!rows.is_empty() && remaining > 0).then(|| offset + rows.len());
        let total_rows = result.fully_cached.then_some(result.rows.len());
        let mut payload = json!({
            "ok": true, "query": result.query, "columns": columns, "rows": rows,
            "row_count": rows.len(), "rows_total": total_rows,
            "complete": complete,
            "page": {"offset": offset, "limit": limit, "total_rows": total_rows,
                     "remaining": remaining, "next_offset": next_offset}
        });
        if !complete {
            payload["truncation"] = json!(if result.fully_cached {
                "page_limit"
            } else {
                "cache_limit"
            });
        }
        Ok(payload)
    }

    fn query_error(&self, cause: duckdb::Error, sql: &str) -> Value {
        let mut payload = sql_error(cause);
        if payload["error_kind"] == "unknown_column"
            && let Ok(relations) = query_relations(sql)
        {
            let candidates: Vec<_> = relations
                .iter()
                .filter_map(|relation| self.table(relation).ok())
                .collect();
            if let [table] = candidates.as_slice()
                && let Ok(description) = self.describe_table(table)
            {
                let columns = description["columns"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|column| column["COLUMN_NAME"].as_str())
                    .collect::<Vec<_>>();
                payload["hint"] = json!({"columns_of": table.key(), "nearest": columns});
            }
        }
        payload
    }
}

fn string_arg<'a>(args: &'a Value, name: &str) -> std::result::Result<&'a str, Value> {
    args.get(name)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .ok_or_else(|| {
            error(
                "invalid_arguments",
                format!("{name} must be a nonempty string"),
            )
        })
}

fn number_arg(args: &Value, name: &str, default: usize) -> std::result::Result<usize, Value> {
    args.get(name).map_or(Ok(default), |value| {
        value
            .as_u64()
            .and_then(|number| usize::try_from(number).ok())
            .ok_or_else(|| {
                error(
                    "invalid_arguments",
                    format!("{name} must be a nonnegative integer"),
                )
            })
    })
}

fn projection(args: &Value) -> std::result::Result<Option<Vec<String>>, Value> {
    args.get("columns")
        .map(|columns| {
            let columns = columns
                .as_array()
                .filter(|columns| !columns.is_empty())
                .ok_or_else(|| {
                    error(
                        "invalid_arguments",
                        "columns must be a nonempty string array",
                    )
                })?;
            columns
                .iter()
                .map(|column| {
                    column
                        .as_str()
                        .filter(|name| !name.is_empty())
                        .map(str::to_owned)
                        .ok_or_else(|| {
                            error("invalid_arguments", "column names must be nonempty strings")
                        })
                })
                .collect()
        })
        .transpose()
}

fn error(kind: &str, message: impl Into<String>) -> Value {
    json!({"ok": false, "error_kind": kind, "error": message.into()})
}

fn sql_error(cause: duckdb::Error) -> Value {
    let message = cause.to_string();
    let kind = if message.contains("referenced column") || message.contains("Referenced column") {
        "unknown_column"
    } else if message.contains("does not exist") && message.contains("Table") {
        "unknown_table"
    } else if message.contains("disabled") || message.contains("Permission Error") {
        "external_access_denied"
    } else {
        "query_error"
    };
    error(kind, message)
}

#[derive(Default)]
struct ReadQuery<'a> {
    database: Option<&'a str>,
    labels: ResultLabels,
    relations: BTreeSet<String>,
}

impl VisitorMut for ReadQuery<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if !read_body(&query.body) || !query.locks.is_empty() {
            return ControlFlow::Break(());
        }
        if self.labels == ResultLabels::Snowflake {
            snowflake_projection(&mut query.body);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, relation: &mut ObjectName) -> ControlFlow<()> {
        if relation.0.len() == 3
            && self
                .database
                .is_some_and(|database| relation.0[0].value.eq_ignore_ascii_case(database))
        {
            relation.0.remove(0);
        }
        self.relations.insert(
            relation
                .0
                .iter()
                .map(|part| part.value.as_str())
                .collect::<Vec<_>>()
                .join("."),
        );
        ControlFlow::Continue(())
    }
}

fn read_body(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(select) => select.into.is_none(),
        SetExpr::SetOperation { left, right, .. } => read_body(left) && read_body(right),
        SetExpr::Query(_) | SetExpr::Values(_) => true,
        _ => false,
    }
}

fn parse_read(sql: &str, visitor: &mut ReadQuery<'_>) -> std::result::Result<Statement, Value> {
    let mut statements = Parser::parse_sql(&DuckDbDialect {}, sql)
        .map_err(|cause| error("invalid_sql", cause.to_string()))?;
    if statements.len() > 1 {
        return Err(error(
            "multi_statement_not_allowed",
            "submit one SELECT statement",
        ));
    }
    let Some(mut statement @ Statement::Query(_)) = statements.pop() else {
        return Err(error(
            "write_not_allowed",
            "only SELECT queries are allowed",
        ));
    };
    if let Statement::Query(query) = &statement
        && matches!(*query.body, SetExpr::Values(_))
    {
        return Err(error("write_not_allowed", "submit a SELECT query"));
    }
    if statement.visit(visitor).is_break() {
        return Err(error(
            "write_not_allowed",
            "only read-only SELECT queries are allowed",
        ));
    }
    Ok(statement)
}

fn snowflake_projection(body: &mut SetExpr) {
    match body {
        SetExpr::Select(select) => {
            for item in &mut select.projection {
                let label = match item {
                    SelectItem::ExprWithAlias { alias, .. } => {
                        if alias.quote_style.is_none() {
                            alias.value.make_ascii_uppercase();
                        }
                        continue;
                    }
                    SelectItem::UnnamedExpr(Expr::Identifier(id)) => Some(id),
                    SelectItem::UnnamedExpr(Expr::CompoundIdentifier(ids)) => ids.last_mut(),
                    _ => None,
                };
                if let Some(id) = label {
                    let mut alias = id.clone();
                    if alias.quote_style.is_none() {
                        alias.value.make_ascii_uppercase();
                    }
                    if let SelectItem::UnnamedExpr(expr) = item {
                        *item = SelectItem::ExprWithAlias {
                            expr: expr.clone(),
                            alias,
                        };
                    }
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            snowflake_projection(left);
            snowflake_projection(right);
        }
        _ => {}
    }
}

fn normalize_query(
    sql: &str,
    database: Option<&str>,
    labels: ResultLabels,
) -> std::result::Result<String, Value> {
    let mut visitor = ReadQuery {
        database,
        labels,
        ..ReadQuery::default()
    };
    Ok(parse_read(sql, &mut visitor)?.to_string())
}

fn query_relations(sql: &str) -> std::result::Result<BTreeSet<String>, Value> {
    let mut visitor = ReadQuery::default();
    parse_read(sql, &mut visitor)?;
    Ok(visitor.relations)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stages_multiple_parquet_tables_and_opens_database_read_only() {
        let dir = tempfile::tempdir().unwrap();
        let staged = dir.path().join("staged");
        fs::create_dir_all(staged.join("loans")).unwrap();
        let database = dir.path().join("authoring.duckdb");
        {
            let writer = Connection::open(&database).unwrap();
            writer.execute_batch(
                "CREATE TABLE deals AS SELECT * FROM (VALUES (1, 'OH'), (2, 'NY')) t(id, region);
                 CREATE TABLE payments AS SELECT * FROM (VALUES (1, 20), (1, 15), (2, 50)) t(deal_id, amount);",
            ).unwrap();
            for table in ["deals", "payments"] {
                let path = staged.join(format!("loans/{table}.parquet"));
                writer
                    .execute_batch(&format!(
                        "COPY {table} TO '{}' (FORMAT PARQUET)",
                        path.to_str().unwrap().replace('\'', "''")
                    ))
                    .unwrap();
            }
        }

        let manifest = dir.path().join("manifest.json");
        fs::write(&manifest, r#"{"serverInfo":{"name":"parquet","version":"1"},"tools":[{"name":"sql","inputSchema":{"type":"object"}}]}"#).unwrap();
        let bindings = dir.path().join("bindings.json");
        fs::write(&bindings, r#"{"handlers":{"sql":"run_query"}}"#).unwrap();
        let mut catalog = super::super::catalog::load_mcp_catalog_from_manifest(&manifest).unwrap();
        catalog.data = Some(DataTools::open(&staged, &bindings, &catalog).unwrap());
        let response = super::super::dispatcher::dispatch(
            super::super::dispatcher::JsonRpcRequest {
                jsonrpc: "2.0".into(),
                method: "tools/call".into(),
                id: Some(json!(1)),
                params: Some(json!({"name": "sql", "arguments": {
                    "sql": "SELECT sum(amount) AS twin_rows, 9007199254740992.25::DECIMAL(25,2) AS precise FROM loans.deals JOIN loans.payments ON id = deal_id WHERE region = 'OH'"
                }})),
            },
            &catalog,
        ).unwrap();
        assert_eq!(
            response.result.unwrap()["structuredContent"]["rows"],
            json!([{"twin_rows": 35, "precise": "9007199254740992.25"}])
        );

        let readonly = open_dataset(&database).unwrap();
        assert!(readonly.execute_batch("DELETE FROM deals").is_err());
        let count: i64 = readonly
            .query_row("SELECT count(*) FROM deals", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2);
    }
}
