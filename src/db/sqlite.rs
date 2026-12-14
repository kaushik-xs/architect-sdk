//! SQLite dialect implementation.
//!
//! SQLite is dynamically typed — affinity rules apply. RETURNING supported from 3.35 (2021).
//! RLS and named enum types are not supported.

use super::dialect::Dialect;
use super::types::{CanonicalType, TypeCategory, TypeSupport};

pub struct SqliteDialect;

/// Target type for a SQLite `CAST(... AS <type>)` over a JSON-extracted value. The CAST gives
/// the expression numeric affinity, which forces the (text-bound) parameter to numeric so
/// comparisons and ORDER BY are numeric rather than lexical. Text-like types need no cast.
fn sqlite_cast(t: &CanonicalType) -> Option<&'static str> {
    match t {
        CanonicalType::SmallInt
        | CanonicalType::Int
        | CanonicalType::BigInt
        | CanonicalType::Serial
        | CanonicalType::BigSerial
        | CanonicalType::Boolean => Some("INTEGER"),
        CanonicalType::Real | CanonicalType::Double | CanonicalType::Decimal(_) => Some("REAL"),
        _ => None,
    }
}

impl Dialect for SqliteDialect {
    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn ddl_type(&self, t: &CanonicalType) -> String {
        match t {
            CanonicalType::Text
            | CanonicalType::Varchar(_)
            | CanonicalType::Char(_)
            | CanonicalType::Uuid     // stored as TEXT
            | CanonicalType::Asset => "TEXT".to_string(),

            CanonicalType::SmallInt | CanonicalType::Int | CanonicalType::BigInt => {
                "INTEGER".to_string()
            }
            // INTEGER PRIMARY KEY is auto-incrementing in SQLite.
            CanonicalType::Serial | CanonicalType::BigSerial => "INTEGER".to_string(),

            CanonicalType::Real | CanonicalType::Double => "REAL".to_string(),
            CanonicalType::Decimal(_) => "NUMERIC".to_string(),
            CanonicalType::Boolean => "INTEGER".to_string(), // 0 / 1
            CanonicalType::Json | CanonicalType::Jsonb => "TEXT".to_string(),
            CanonicalType::Timestamp | CanonicalType::TimestampNtz => "TEXT".to_string(),
            CanonicalType::Date => "TEXT".to_string(),
            CanonicalType::Time | CanonicalType::Timetz => "TEXT".to_string(),
            CanonicalType::Bytes => "BLOB".to_string(),
            CanonicalType::AssetArray | CanonicalType::Array(_) => "TEXT".to_string(),
            CanonicalType::Custom(s) => s.clone(),
        }
    }

    fn cast_name(&self, _t: &CanonicalType) -> Option<String> {
        None
    }

    fn type_category(&self, t: &CanonicalType) -> TypeCategory {
        super::types::type_category(t)
    }

    fn type_support(&self, t: &CanonicalType) -> TypeSupport {
        match t {
            CanonicalType::Jsonb => {
                TypeSupport::Degraded("TEXT", "JSONB not available on SQLite; using TEXT")
            }
            CanonicalType::Timetz => TypeSupport::Degraded(
                "TEXT",
                "SQLite has no TIME WITH TIME ZONE; storing as ISO-8601 TEXT",
            ),
            CanonicalType::Array(_) => TypeSupport::Degraded(
                "TEXT",
                "SQLite has no native array type; stored as JSON TEXT",
            ),
            CanonicalType::Asset => TypeSupport::Emulated("TEXT"),
            CanonicalType::AssetArray => TypeSupport::Emulated("TEXT"),
            _ => TypeSupport::Native(self.ddl_type(t).leak()),
        }
    }

    fn quote_ident(&self, s: &str) -> String {
        format!("\"{}\"", s.replace('"', "\"\""))
    }

    fn placeholder(&self, _n: usize) -> String {
        "?".to_string()
    }

    fn cast_expr(&self, placeholder: &str, _cast: &str) -> String {
        placeholder.to_string()
    }

    fn now_fn(&self) -> &'static str {
        // CURRENT_TIMESTAMP works as both a DDL column DEFAULT and inside DML expressions.
        // datetime('now') is a function call and is rejected by SQLite as a DEFAULT value.
        "CURRENT_TIMESTAMP"
    }

    fn uuid_default_expr(&self) -> &'static str {
        // Portable UUID v4 via SQLite's randomblob().
        "lower(hex(randomblob(4)))||'-'||lower(hex(randomblob(2)))||'-4'||\
         substr(lower(hex(randomblob(2))),2)||'-'||\
         substr('89ab',abs(random())%4+1,1)||\
         substr(lower(hex(randomblob(2))),2)||'-'||lower(hex(randomblob(6)))"
    }

    fn returning_clause(&self, cols: &str) -> String {
        format!("RETURNING {}", cols)
    }

    /// SQLite rejects `ADD COLUMN … STORED`, so an added generated column is VIRTUAL
    /// (computed on read); columns created with the table are STORED.
    fn generated_column_clause(&self, expression: &str, adding_column: bool) -> String {
        let kind = if adding_column { "VIRTUAL" } else { "STORED" };
        format!("GENERATED ALWAYS AS ({}) {}", expression, kind)
    }

    fn upsert_conflict(&self, conflict_cols: &[&str], set_pairs: &str) -> String {
        let cols = conflict_cols
            .iter()
            .map(|c| self.quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        format!("ON CONFLICT ({}) DO UPDATE SET {}", cols, set_pairs)
    }

    fn to_one_subquery(&self, col_exprs: &[String], from_clause: &str) -> String {
        let pairs = col_exprs
            .iter()
            .map(|c| format!("'{}', {}", c.trim_matches('"'), c))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "(SELECT json_object({}) FROM {} LIMIT 1)",
            pairs, from_clause
        )
    }

    fn to_many_subquery(&self, col_exprs: &[String], from_clause: &str) -> String {
        let pairs = col_exprs
            .iter()
            .map(|c| format!("'{}', {}", c.trim_matches('"'), c))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "(SELECT COALESCE(json_group_array(json_object({})), '[]') FROM {})",
            pairs, from_clause
        )
    }

    fn json_extract_text(&self, col: &str, key: &str) -> String {
        format!("{}->>'$.{}'", col, key.replace('\'', "''"))
    }

    fn json_extract_typed(&self, col: &str, key: &str, t: &CanonicalType) -> String {
        let base = self.json_extract_text(col, key);
        match sqlite_cast(t) {
            Some(cast) => format!("CAST({} AS {})", base, cast),
            None => base,
        }
    }

    fn case_insensitive_like(&self, col: &str, placeholder: &str) -> String {
        // SQLite LIKE is case-insensitive for ASCII by default.
        format!("{} LIKE {}", col, placeholder)
    }

    fn sys_json_type(&self) -> &'static str {
        "TEXT"
    }

    fn sys_timestamp_type(&self) -> &'static str {
        "TEXT"
    }

    fn sys_bigserial_type(&self) -> &'static str {
        "INTEGER"
    }

    fn sys_bytes_type(&self) -> &'static str {
        "BLOB"
    }

    fn audit_timestamp_type(&self) -> &'static str {
        "TEXT"
    }

    fn supports_schemas(&self) -> bool {
        false
    }

    fn create_view_sql(&self, qualified: &str, body: &str) -> String {
        // No CREATE OR REPLACE VIEW in SQLite; replacement is drop + create.
        format!("CREATE VIEW IF NOT EXISTS {} AS {}", qualified, body)
    }

    fn create_view_replaces(&self) -> bool {
        false
    }

    fn default_now_plus_hours(&self, _hours: u32) -> Option<String> {
        // SQLite has no constant-expression interval arithmetic; caller makes the column nullable.
        None
    }

    fn supports_rls(&self) -> bool {
        false
    }

    fn supports_named_enum_types(&self) -> bool {
        false
    }

    fn supports_index_include(&self) -> bool {
        false
    }

    fn set_tenant_session_sql(&self, _tenant_id: &str) -> Option<String> {
        None
    }

    // ── Idempotent DDL / introspection ────────────────────────────────────────

    fn is_duplicate_object_code(&self, _code: &str) -> bool {
        // SQLite reports every error as SQLITE_ERROR (code "1"); the executor falls back to
        // message matching ("duplicate column name", "already exists") for this dialect.
        false
    }

    fn introspect_columns_sql(&self, _schema: &str) -> String {
        // SQLite has no schemas — every table lives in the connected database file.
        "SELECT m.name, p.name, p.type, \
                CASE WHEN p.\"notnull\" = 0 THEN 'YES' ELSE 'NO' END, \
                CASE WHEN p.dflt_value IS NULL THEN 'NO' ELSE 'YES' END \
         FROM sqlite_master m JOIN pragma_table_info(m.name) p \
         WHERE m.type = 'table'"
            .to_string()
    }

    fn introspect_indexes_sql(&self, _schema: &str) -> Option<String> {
        Some("SELECT name FROM sqlite_master WHERE type = 'index' AND name IS NOT NULL".to_string())
    }

    fn add_unique_constraint_sql(
        &self,
        schema: &str,
        table: &str,
        name: &str,
        columns: &[String],
    ) -> String {
        // SQLite cannot ALTER TABLE … ADD CONSTRAINT; a unique index enforces the same rule.
        format!(
            "CREATE UNIQUE INDEX IF NOT EXISTS {}.{} ON {} ({})",
            self.quote_ident(schema),
            self.quote_ident(name),
            self.quote_ident(table),
            columns
                .iter()
                .map(|c| self.quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    fn drop_unique_constraint_sql(&self, schema: &str, _table: &str, name: &str) -> String {
        // Works for constraints the SDK added as unique indexes. One declared inline in
        // CREATE TABLE (`sqlite_autoindex_*`) cannot be dropped without rebuilding the table,
        // so that statement fails and the best-effort step becomes a warning.
        format!(
            "DROP INDEX IF EXISTS {}.{}",
            self.quote_ident(schema),
            self.quote_ident(name)
        )
    }

    fn introspect_unique_constraints_sql(&self, _schema: &str) -> Option<String> {
        // origin 'u' = UNIQUE in CREATE TABLE, 'c' = CREATE UNIQUE INDEX; 'pk' is excluded.
        Some(
            "SELECT m.name, il.name, group_concat(ii.name, ',') \
             FROM sqlite_master m \
             JOIN pragma_index_list(m.name) il \
             JOIN pragma_index_info(il.name) ii \
             WHERE m.type = 'table' AND il.\"unique\" = 1 AND il.origin IN ('u', 'c') \
             GROUP BY m.name, il.name"
                .to_string(),
        )
    }

    fn introspect_constraints_sql(&self, _schema: &str) -> Option<String> {
        // SQLite does not expose constraint names in a queryable catalog.
        None
    }
}
