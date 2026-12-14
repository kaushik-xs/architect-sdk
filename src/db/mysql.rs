//! MySQL dialect implementation.

use super::dialect::{escape_literal, table_pairs_literal, Dialect};
use super::types::{CanonicalType, TypeCategory, TypeSupport};

pub struct MySqlDialect;

/// Target type for a MySQL `CAST(... AS <type>)` over a JSON-extracted value.
/// Returns `None` for text-like types, which need no cast.
fn mysql_cast(t: &CanonicalType) -> Option<&'static str> {
    match t {
        CanonicalType::SmallInt
        | CanonicalType::Int
        | CanonicalType::BigInt
        | CanonicalType::Serial
        | CanonicalType::BigSerial
        | CanonicalType::Boolean => Some("SIGNED"),
        CanonicalType::Real | CanonicalType::Double | CanonicalType::Decimal(_) => {
            Some("DECIMAL(38, 10)")
        }
        CanonicalType::Date => Some("DATE"),
        CanonicalType::Timestamp | CanonicalType::TimestampNtz => Some("DATETIME"),
        CanonicalType::Time | CanonicalType::Timetz => Some("TIME"),
        _ => None,
    }
}

impl Dialect for MySqlDialect {
    fn name(&self) -> &'static str {
        "mysql"
    }

    fn ddl_type(&self, t: &CanonicalType) -> String {
        match t {
            CanonicalType::Text => "TEXT".to_string(),
            CanonicalType::Varchar(Some(n)) => format!("VARCHAR({})", n),
            CanonicalType::Varchar(None) => "TEXT".to_string(),
            CanonicalType::Char(Some(n)) => format!("CHAR({})", n),
            CanonicalType::Char(None) => "CHAR(1)".to_string(),
            CanonicalType::SmallInt => "SMALLINT".to_string(),
            CanonicalType::Int => "INT".to_string(),
            CanonicalType::BigInt => "BIGINT".to_string(),
            CanonicalType::Real => "FLOAT".to_string(),
            CanonicalType::Double => "DOUBLE".to_string(),
            CanonicalType::Decimal(Some((p, s))) => format!("DECIMAL({}, {})", p, s),
            CanonicalType::Decimal(None) => "DECIMAL".to_string(),
            CanonicalType::Boolean => "TINYINT(1)".to_string(),
            // UUID has no native MySQL type — store as CHAR(36).
            CanonicalType::Uuid => "CHAR(36)".to_string(),
            CanonicalType::Json | CanonicalType::Jsonb => "JSON".to_string(),
            CanonicalType::Timestamp | CanonicalType::TimestampNtz => "DATETIME(6)".to_string(),
            CanonicalType::Date => "DATE".to_string(),
            CanonicalType::Time => "TIME".to_string(),
            // MySQL TIME has no timezone.
            CanonicalType::Timetz => "TIME".to_string(),
            CanonicalType::Bytes => "BLOB".to_string(),
            CanonicalType::Serial => "INT AUTO_INCREMENT".to_string(),
            CanonicalType::BigSerial => "BIGINT AUTO_INCREMENT".to_string(),
            CanonicalType::Asset => "TEXT".to_string(),
            // Arrays stored as JSON.
            CanonicalType::AssetArray | CanonicalType::Array(_) => "JSON".to_string(),
            CanonicalType::Custom(s) => s.clone(),
        }
    }

    fn cast_name(&self, _t: &CanonicalType) -> Option<String> {
        // MySQL infers types from bound values — SQL casts not needed in param placeholders.
        None
    }

    fn type_category(&self, t: &CanonicalType) -> TypeCategory {
        super::types::type_category(t)
    }

    fn type_support(&self, t: &CanonicalType) -> TypeSupport {
        match t {
            CanonicalType::Jsonb => TypeSupport::Degraded(
                "JSON",
                "JSONB binary storage / GIN indexes unavailable on MySQL; using JSON",
            ),
            CanonicalType::Timetz => {
                TypeSupport::Degraded("TIME", "MySQL TIME does not store timezone offset")
            }
            CanonicalType::Array(_) => TypeSupport::Degraded(
                "JSON",
                "MySQL has no native array type; array stored as JSON",
            ),
            CanonicalType::Asset => TypeSupport::Emulated("TEXT"),
            CanonicalType::AssetArray => TypeSupport::Emulated("JSON"),
            _ => TypeSupport::Native(self.ddl_type(t).leak()),
        }
    }

    fn quote_ident(&self, s: &str) -> String {
        format!("`{}`", s.replace('`', "``"))
    }

    fn placeholder(&self, _n: usize) -> String {
        "?".to_string()
    }

    fn cast_expr(&self, placeholder: &str, _cast: &str) -> String {
        // MySQL binding handles types — no cast syntax needed in SQL.
        placeholder.to_string()
    }

    fn now_fn(&self) -> &'static str {
        "NOW(6)"
    }

    fn uuid_default_expr(&self) -> &'static str {
        "UUID()"
    }

    fn returning_clause(&self, _cols: &str) -> String {
        // MySQL does not support RETURNING. Callers re-query after mutation.
        String::new()
    }

    fn upsert_conflict(&self, _conflict_cols: &[&str], set_pairs: &str) -> String {
        format!("ON DUPLICATE KEY UPDATE {}", set_pairs)
    }

    fn alter_generated_expression_sql(
        &self,
        full_table: &str,
        _column: &str,
        _expression: &str,
        column_def: &str,
    ) -> Option<String> {
        Some(format!(
            "ALTER TABLE {} MODIFY COLUMN {}",
            full_table, column_def
        ))
    }

    /// MySQL keeps a STORED generated column's values when it becomes a regular column.
    fn drop_generated_expression_sql(
        &self,
        full_table: &str,
        _column: &str,
        column_def: &str,
    ) -> Option<String> {
        Some(format!(
            "ALTER TABLE {} MODIFY COLUMN {}",
            full_table, column_def
        ))
    }

    fn to_one_subquery(&self, col_exprs: &[String], from_clause: &str) -> String {
        let pairs = col_exprs
            .iter()
            .map(|c| format!("'{}', {}", c.trim_matches('`'), c))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "(SELECT JSON_OBJECT({}) FROM {} LIMIT 1)",
            pairs, from_clause
        )
    }

    fn to_many_subquery(&self, col_exprs: &[String], from_clause: &str) -> String {
        let pairs = col_exprs
            .iter()
            .map(|c| format!("'{}', {}", c.trim_matches('`'), c))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "(SELECT COALESCE(JSON_ARRAYAGG(JSON_OBJECT({})), JSON_ARRAY()) FROM {})",
            pairs, from_clause
        )
    }

    fn json_extract_text(&self, col: &str, key: &str) -> String {
        format!("{}->>'$.{}'", col, key.replace('\'', "''"))
    }

    fn json_extract_typed(&self, col: &str, key: &str, t: &CanonicalType) -> String {
        let base = self.json_extract_text(col, key);
        match mysql_cast(t) {
            Some(cast) => format!("CAST({} AS {})", base, cast),
            None => base,
        }
    }

    fn case_insensitive_like(&self, col: &str, placeholder: &str) -> String {
        format!("LOWER({}) LIKE LOWER({})", col, placeholder)
    }

    fn sys_json_type(&self) -> &'static str {
        "JSON"
    }

    fn sys_timestamp_type(&self) -> &'static str {
        "DATETIME(6)"
    }

    fn sys_bigserial_type(&self) -> &'static str {
        "BIGINT AUTO_INCREMENT"
    }

    fn sys_bytes_type(&self) -> &'static str {
        "BLOB"
    }

    fn audit_timestamp_type(&self) -> &'static str {
        "DATETIME(6)"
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

    fn set_tenant_session_sql(&self, tenant_id: &str) -> Option<String> {
        Some(format!(
            "SET @tenant_id = '{}'",
            tenant_id.replace('\'', "''")
        ))
    }

    // ── Idempotent DDL / introspection ────────────────────────────────────────

    fn is_duplicate_object_code(&self, code: &str) -> bool {
        // MySQL surfaces the SQLSTATE through sqlx; 42S01 table exists, 42S21 duplicate column,
        // 42000 covers duplicate key name (ER_DUP_KEYNAME).
        matches!(code, "42S01" | "42S21" | "1050" | "1060" | "1061")
    }

    fn introspect_columns_sql(&self, schema: &str) -> String {
        // MySQL has no schemas: the "schema" is the database name.
        format!(
            "SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, \
                    CASE WHEN COLUMN_DEFAULT IS NULL THEN 'NO' ELSE 'YES' END \
             FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{}'",
            escape_literal(schema)
        )
    }

    fn introspect_indexes_sql(&self, schema: &str) -> Option<String> {
        Some(format!(
            "SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = '{}'",
            escape_literal(schema)
        ))
    }

    fn introspect_constraints_sql(&self, schema: &str) -> Option<String> {
        Some(format!(
            "SELECT TABLE_NAME, CONSTRAINT_NAME FROM information_schema.TABLE_CONSTRAINTS \
             WHERE CONSTRAINT_SCHEMA = '{}'",
            escape_literal(schema)
        ))
    }

    fn drop_unique_constraint_sql(&self, schema: &str, table: &str, name: &str) -> String {
        // A MySQL unique constraint is a unique index; DROP INDEX works on every 8.x release
        // (DROP CONSTRAINT needs 8.0.19+). No IF EXISTS: a missing one fails the best-effort step.
        format!(
            "ALTER TABLE {}.{} DROP INDEX {}",
            self.quote_ident(schema),
            self.quote_ident(table),
            self.quote_ident(name)
        )
    }

    fn introspect_unique_constraints_sql(&self, schema: &str) -> Option<String> {
        // MySQL reports unique indexes as UNIQUE constraints too, so this also lists indexes
        // declared in `indexes` config; the planner guards against dropping those.
        Some(format!(
            "SELECT TABLE_NAME, INDEX_NAME, \
                    GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX SEPARATOR ',') \
             FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = '{}' AND NON_UNIQUE = 0 AND INDEX_NAME <> 'PRIMARY' \
             GROUP BY TABLE_NAME, INDEX_NAME",
            escape_literal(schema)
        ))
    }

    fn create_view_sql(&self, qualified: &str, body: &str) -> String {
        format!(
            "CREATE OR REPLACE SQL SECURITY INVOKER VIEW {} AS {}",
            qualified, body
        )
    }

    fn null_text_expr(&self) -> &'static str {
        "CAST(NULL AS CHAR)"
    }

    fn aggregate_text_expr(&self, expr: &str) -> String {
        format!("CAST({} AS CHAR)", expr)
    }

    fn id_counter_next_sql(&self, qualified: &str) -> Vec<String> {
        // No RETURNING: bump, then read back. The upsert holds the row lock until the
        // surrounding transaction ends, so the read sees this bump only.
        vec![
            format!(
                "INSERT INTO {} (\"tenant_id\", \"column_name\", \"counter_key\", \"last_value\") \
                 VALUES (?, ?, ?, 1) \
                 ON DUPLICATE KEY UPDATE \"last_value\" = \"last_value\" + 1",
                qualified
            ),
            format!(
                "SELECT \"last_value\" FROM {} \
                 WHERE \"tenant_id\" = ? AND \"column_name\" = ? AND \"counter_key\" = ?",
                qualified
            ),
        ]
    }

    fn dependent_views_sql(&self, tables: &[(String, String)]) -> Option<String> {
        // VIEW_TABLE_USAGE / VIEW_COLUMN_USAGE exist from MySQL 8.0.13. MySQL does not cascade
        // the drop; the views would be left invalid instead. Table-level rows (column '') catch
        // views that read no specific column (`count(*)`). Recursive so views reading a dependent
        // view are found too; each row names the package table and column at its root.
        let pairs = table_pairs_literal(tables);
        Some(format!(
            "WITH RECURSIVE reach (view_schema, view_name, root_schema, root_name, root_col) AS ( \
               SELECT VIEW_SCHEMA, VIEW_NAME, TABLE_SCHEMA, TABLE_NAME, CAST(COLUMN_NAME AS CHAR(64)) \
               FROM information_schema.VIEW_COLUMN_USAGE \
               WHERE (TABLE_SCHEMA, TABLE_NAME) IN ({pairs}) \
               UNION \
               SELECT VIEW_SCHEMA, VIEW_NAME, TABLE_SCHEMA, TABLE_NAME, '' \
               FROM information_schema.VIEW_TABLE_USAGE \
               WHERE (TABLE_SCHEMA, TABLE_NAME) IN ({pairs}) \
               UNION \
               SELECT u.VIEW_SCHEMA, u.VIEW_NAME, reach.root_schema, reach.root_name, reach.root_col \
               FROM reach JOIN information_schema.VIEW_TABLE_USAGE u \
                 ON u.TABLE_SCHEMA = reach.view_schema AND u.TABLE_NAME = reach.view_name \
             ) \
             SELECT DISTINCT view_schema, view_name, root_schema, root_name, root_col FROM reach"
        ))
    }
}
