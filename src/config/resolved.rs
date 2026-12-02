//! Resolved entity model: config validated and flattened for runtime use.

use crate::config::types::{
    AssetColumnConfig, EntityEventTrigger, McpEntityConfig, VersioningConfig,
};
use crate::config::ValidationRule;
use std::collections::{HashMap, HashSet};

/// Direction of a related-include: to_one (we have FK to them) or to_many (they have FK to us).
#[derive(Clone, Debug)]
pub enum IncludeDirection {
    ToOne,
    ToMany,
}

/// Spec for including a related entity in list/read responses. Name is the related entity's
/// path_segment (e.g. "orders", "users"), except for a self-referencing relationship, which is
/// exposed as "parent" / "children" (plus the path_segment as an alias for "parent").
#[derive(Clone, Debug)]
pub struct IncludeSpec {
    /// API name for the include (path_segment of the related entity, or parent/children).
    pub name: String,
    pub direction: IncludeDirection,
    /// Path segment of the related entity (for lookup in model).
    pub related_path_segment: String,
    /// Our column used in the join (our FK for to_one; our PK for to_many).
    pub our_key_column: String,
    /// Their column used in the join (their PK for to_one; their FK for to_many).
    pub their_key_column: String,
}

/// Primary key type for parsing path/body ids.
#[derive(Clone, Debug)]
pub enum PkType {
    Uuid,
    BigInt,
    Int,
    Text,
}

#[derive(Clone, Debug)]
pub struct ColumnInfo {
    pub name: String,
    pub pk_type: Option<PkType>,
    pub nullable: bool,
    /// Whether the column has a DB default (e.g. gen_random_uuid(), NOW()).
    pub has_default: bool,
    /// PostgreSQL type name for SQL casts (e.g. "timestamptz") when binding string values.
    pub pg_type: Option<String>,
    /// True when the column was declared with type "asset" or "asset[]".
    pub is_asset: bool,
    /// True when the column was declared with type "asset[]" (stores a JSONB array of paths).
    pub asset_is_array: bool,
    /// Storage config for asset columns (prefix template, compression).
    pub asset_config: Option<AssetColumnConfig>,
    /// True when the column is computed by the database (`generated` in config). Generated
    /// columns are returned on reads but never written by INSERT/UPDATE.
    pub generated: bool,
    /// Parsed `id_format` pattern: the server assigns the column on insert and never lets the
    /// client write it.
    pub id_format: Option<crate::id_format::IdPattern>,
}

#[derive(Clone, Debug)]
pub struct ResolvedEntity {
    pub table_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub path_segment: String,
    pub pk_columns: Vec<String>,
    pub pk_type: PkType,
    pub columns: Vec<ColumnInfo>,
    pub operations: Vec<String>,
    /// Column names to strip from all API responses (sensitive data).
    pub sensitive_columns: HashSet<String>,
    /// Available includes (related entities) for ?include= name1,name2. Built from relationships.
    pub includes: Vec<IncludeSpec>,
    pub validation: HashMap<String, ValidationRule>,
    /// Decision-hub event triggers. Empty when no events are configured.
    pub events: Vec<EntityEventTrigger>,
    /// Column whose null→non-null transition signals an archive (for on:"archive" triggers).
    pub archive_field: Option<String>,
    /// Package id this entity belongs to. Set via ResolvedModel::with_package_id().
    pub package_id: String,
    /// When true, a companion `{table}_audit` table exists and every write is journaled there.
    pub audit_log: bool,
    /// When true, this entity's table is shared across all RLS tenants: every tenant may read it,
    /// but only the Platform Admin tenant may write. Carried from `TableConfig.global`. Writes by
    /// non-admin tenants are rejected with 403 in handlers (and blocked by RLS at the DB level).
    pub global: bool,
    /// Natural-key column used to resolve `parentRef` in bulk create (e.g. `"location_id"`).
    pub parent_ref_column: Option<String>,
    /// Row-level versioning config, carried from TableConfig.
    pub versioning: Option<VersioningConfig>,
    /// MCP exposure config, carried from ApiEntityConfig. None when not set.
    pub mcp: Option<McpEntityConfig>,
    /// Names of JSON/JSONB columns flagged `extensible: true`. Each is a extensible-fields bag
    /// whose per-tenant field definitions live in the KV registry and whose keys are
    /// RSQL-filterable/sortable via the `<column>.<key>` syntax. Empty when none configured.
    pub extensible_columns: Vec<String>,
    /// When true, this entity reads a package view (`api_entities.entity_id` names a view):
    /// `table_id` is the view id and `table_name` the view name. Authrs checks it as
    /// `view:{view_id}` with action `get`, the same resource the refresh/status checks use.
    pub is_view: bool,
}

/// A query whose named params have been translated to positional placeholders and whose
/// validation rules/defaults are indexed by param name. Built from [`crate::config::types::QueryConfig`]
/// during `resolve()`. Queries produce no [`ResolvedEntity`] — they are data-plane only, looked up
/// by id when a run request arrives.
#[derive(Clone, Debug)]
pub struct ResolvedQuery {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    /// Package id this query belongs to. Set via ResolvedModel::with_package_id().
    pub package_id: String,
    /// SQL schemas the query references.
    pub schemas: Vec<String>,
    /// SQL with named params already translated to positional placeholders (`$1`, `$2`, …).
    pub sql: String,
    /// Param names in positional order (index 0 → `$1`). Repeated named params are deduplicated
    /// and share a single placeholder.
    pub param_order: Vec<String>,
    /// Validation rules per param name (reuses the entity ValidationRule engine).
    pub rules: HashMap<String, ValidationRule>,
    /// Default values per param name, applied when the param is absent from the request.
    pub defaults: HashMap<String, serde_json::Value>,
    /// Optional SQL cast per param name (e.g. "timestamptz").
    pub casts: HashMap<String, String>,
    /// Whether to EXPLAIN-validate the SQL at registration time.
    pub validate_on_register: bool,
    /// Per-query result-cache TTL override (seconds). `None` = use the global default TTL;
    /// `Some(0)` = never cache this query.
    pub cache_ttl_secs: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct ResolvedModel {
    pub entities: Vec<ResolvedEntity>,
    pub entity_by_path: HashMap<String, ResolvedEntity>,
    /// Queries available for execution, keyed by query id.
    pub queries: HashMap<String, ResolvedQuery>,
    /// The package's views, keyed by view id (refresh and status lookups).
    pub views: HashMap<String, ResolvedView>,
}

/// A package view as needed at run time: where it lives and, for a materialized view, the body
/// a refresh recomputes from.
#[derive(Clone, Debug)]
pub struct ResolvedView {
    pub id: String,
    pub name: String,
    pub schema_name: String,
    /// Package id this view belongs to. Set via ResolvedModel::with_package_id().
    pub package_id: String,
    pub materialized: bool,
    /// The view body for the active dialect, tenant tokens unexpanded.
    pub sql: String,
    /// Freshness target for stale refreshes (`refresh.max_age_secs`); `None` = on demand only.
    pub max_age_secs: Option<u64>,
}

impl ResolvedModel {
    pub fn entity_by_path(&self, path: &str) -> Option<&ResolvedEntity> {
        self.entity_by_path.get(path)
    }

    /// Look up a view by id.
    pub fn view(&self, id: &str) -> Option<&ResolvedView> {
        self.views.get(id)
    }

    /// Look up a query by id.
    pub fn query(&self, id: &str) -> Option<&ResolvedQuery> {
        self.queries.get(id)
    }

    /// Backfill `package_id` on all contained entities and queries. Call this after `resolve()`
    /// when the package id is known (e.g. from manifest.id or the route parameter).
    pub fn with_package_id(mut self, package_id: &str) -> Self {
        for e in &mut self.entities {
            e.package_id = package_id.to_string();
        }
        for e in self.entity_by_path.values_mut() {
            e.package_id = package_id.to_string();
        }
        for r in self.queries.values_mut() {
            r.package_id = package_id.to_string();
        }
        for v in self.views.values_mut() {
            v.package_id = package_id.to_string();
        }
        self
    }
}
