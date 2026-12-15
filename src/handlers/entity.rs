//! Entity CRUD handlers: create, read, update, delete, list, bulk.
//! Request bodies and query param keys are accepted in camelCase and converted to snake_case for DB; response row keys are converted to camelCase.

use crate::case::{
    hashmap_keys_to_snake_case, to_camel_case, to_snake_case, value_keys_to_camel_case,
};
use crate::config::{
    load_from_pool, resolve, IncludeDirection, PkType, ResolvedEntity, ResolvedModel,
};
use crate::error::{AppError, BulkFieldError};
use crate::events::spawn_events;
use crate::extensible_fields::{
    load_registry, validate_extensible_fields, ExtensibleRegistry, ValidateMode,
};
use crate::extractors::tenant::{ActAsTenant, TenantId};
use crate::extractors::user::UserId;
use crate::service::{CrudService, RequestValidator, TenantExecutor};
use crate::sql::{
    parse_group_query, parse_rsql, parse_sort, select_history_by_version, select_history_list,
    FilterNode, IncludeSelect,
};
use crate::state::AppState;
use crate::storage::{compress, resolve_prefix, validate_asset_field};
use crate::store::DEFAULT_PACKAGE_ID;
use crate::tenant::TenantStrategy;
use axum::{
    extract::{FromRequest, Path, Query, Request, State},
    Json,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

/// Remove sensitive column keys from a row object. No-op if sensitive_columns is empty.
pub(crate) fn strip_sensitive_columns(row: &mut Value, sensitive_columns: &HashSet<String>) {
    if sensitive_columns.is_empty() {
        return;
    }
    if let Value::Object(map) = row {
        map.retain(|k, _| !sensitive_columns.contains(k));
    }
}

fn parse_id(id_str: &str, pk_type: &PkType) -> Result<Value, AppError> {
    Ok(match pk_type {
        PkType::Uuid => {
            let u = uuid::Uuid::parse_str(id_str)
                .map_err(|_| AppError::BadRequest("invalid uuid".into()))?;
            Value::String(u.to_string())
        }
        PkType::BigInt | PkType::Int => {
            let n: i64 = id_str
                .parse()
                .map_err(|_| AppError::BadRequest("invalid id".into()))?;
            Value::Number(n.into())
        }
        PkType::Text => Value::String(id_str.to_string()),
    })
}

fn body_to_map(value: Value) -> Result<HashMap<String, Value>, AppError> {
    match value {
        Value::Object(m) => Ok(m.into_iter().collect()),
        _ => Err(AppError::BadRequest("body must be a JSON object".into())),
    }
}

/// Extract and parse ids for a bulk delete request. Accepts either a bare JSON array of ids
/// (`["a","b"]`) or an object with an `ids` array (`{"ids":["a","b"]}`). Each id is parsed
/// against the entity's pk type.
fn parse_bulk_delete_ids(body: Value, pk_type: &PkType) -> Result<Vec<Value>, AppError> {
    let raw = match body {
        Value::Array(arr) => arr,
        Value::Object(mut m) => match m.remove("ids") {
            Some(Value::Array(arr)) => arr,
            _ => {
                return Err(AppError::BadRequest(
                    "body must be a JSON array of ids or an object with an 'ids' array".into(),
                ))
            }
        },
        _ => {
            return Err(AppError::BadRequest(
                "body must be a JSON array of ids or an object with an 'ids' array".into(),
            ))
        }
    };
    let mut ids = Vec::with_capacity(raw.len());
    for v in raw {
        let id_str = match v {
            Value::String(s) => s,
            Value::Number(n) => n.to_string(),
            _ => {
                return Err(AppError::BadRequest(
                    "each id must be a string or number".into(),
                ))
            }
        };
        ids.push(parse_id(&id_str, pk_type)?);
    }
    Ok(ids)
}

/// Convert a vec of (row_index, AppError) from CrudService collecting methods into BulkFieldErrors.
/// Parses PostgreSQL error detail to extract the offending column name.
fn db_errors_to_bulk_field_errors(row_errors: Vec<(usize, AppError)>) -> Vec<BulkFieldError> {
    use crate::error::{db_error_field, db_error_message};
    row_errors
        .into_iter()
        .map(|(index, e)| {
            let raw_field = db_error_field(&e);
            let message = db_error_message(&e, raw_field.as_deref());
            let field = raw_field
                .map(|f| to_camel_case(&f))
                .unwrap_or_else(|| "unknown".to_string());
            BulkFieldError {
                index,
                field,
                message,
            }
        })
        .collect()
}

/// For entities with `parent_ref_column` set, resolves each row's `parent_id` UUID to the
/// natural-key value and injects it as `parent_ref` (snake_case, converted to camelCase later).
/// Rows with no `parent_id` are skipped. One batch SELECT covers all distinct parent UUIDs.
async fn enrich_with_parent_ref<'a>(
    executor: &mut crate::service::TenantExecutor<'a>,
    rows: &mut [Value],
    entity: &ResolvedEntity,
    ref_col: &str,
    schema_override: Option<&str>,
) -> Result<(), AppError> {
    let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let schema = schema_override.unwrap_or(&entity.schema_name);
    let table_q = format!("{}.{}", q(schema), q(&entity.table_name));
    let pk = &entity.pk_columns[0];

    // Collect distinct parent UUIDs present in the result set.
    let parent_ids: Vec<uuid::Uuid> = rows
        .iter()
        .filter_map(|row| {
            row.as_object()
                .and_then(|o| o.get("parent_id"))
                .and_then(|v| v.as_str())
                .and_then(|s| uuid::Uuid::parse_str(s).ok())
        })
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect();

    if parent_ids.is_empty() {
        return Ok(());
    }

    // Fetch id → natural_key for all parent rows in one query using portable IN (...).
    let d = executor.dialect;
    let phs: Vec<String> = (1..=parent_ids.len()).map(|i| d.placeholder(i)).collect();
    let select_sql = format!(
        "SELECT {pk_q}, {ref_q} FROM {table} WHERE {pk_q} IN ({placeholders})",
        pk_q = d.quote_ident(pk),
        ref_q = d.quote_ident(ref_col),
        table = table_q,
        placeholders = phs.join(", "),
    );
    let db_rows: Vec<(uuid::Uuid, String)> = {
        let mut qry = sqlx::query_as::<_, (uuid::Uuid, String)>(&select_sql);
        for id in &parent_ids {
            qry = qry.bind(*id);
        }
        match executor.executor {
            crate::service::TenantExecutorInner::Pool(pool) => qry.fetch_all(pool).await?,
            crate::service::TenantExecutorInner::Conn(ref mut conn) => {
                qry.fetch_all(&mut **conn).await?
            }
        }
    };
    let uuid_to_ref: HashMap<String, String> = db_rows
        .into_iter()
        .map(|(id, r)| (id.to_string(), r))
        .collect();

    // Inject parent_ref into each row.
    for row in rows.iter_mut() {
        let parent_id_str = row
            .as_object()
            .and_then(|o| o.get("parent_id"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        if let Some(pid) = parent_id_str {
            if let Some(ref_val) = uuid_to_ref.get(&pid) {
                if let Some(obj) = row.as_object_mut() {
                    obj.insert("parent_ref".to_string(), Value::String(ref_val.clone()));
                }
            }
        }
    }
    Ok(())
}

/// Strips `parent_ref` from each item (mutating in place) and returns a parallel vec of the
/// extracted natural-key strings. Indices with no `parent_ref` get `None`.
fn extract_parent_refs(items: &mut [HashMap<String, Value>]) -> Vec<Option<String>> {
    items
        .iter_mut()
        .map(|item| {
            item.remove("parent_ref").and_then(|v| match v {
                Value::String(s) => Some(s),
                _ => None,
            })
        })
        .collect()
}

/// After a successful bulk insert, resolve `parentRef` natural-key values to UUIDs, issue
/// UPDATE queries to write `parent_id`, and update `rows` in place.
///
/// Resolution order: same-batch parents first (looked up from `rows`), then pre-existing rows
/// already in the DB (fetched with a single SELECT … WHERE ref_col = ANY($1)).
async fn resolve_and_update_parent_refs<'a>(
    executor: &mut crate::service::TenantExecutor<'a>,
    rows: &mut [Value],
    parent_refs: &[Option<String>],
    entity: &ResolvedEntity,
    ref_col: &str,
    schema_override: Option<&str>,
) -> Result<(), AppError> {
    let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let schema = schema_override.unwrap_or(&entity.schema_name);
    let table_q = format!("{}.{}", q(schema), q(&entity.table_name));
    let pk = entity.pk_columns[0].clone();

    // Collect distinct ref values that need resolution.
    let needed: Vec<String> = parent_refs
        .iter()
        .filter_map(|o| o.clone())
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect();

    if needed.is_empty() {
        return Ok(());
    }

    // Build ref → uuid from same-batch rows first.
    let mut ref_to_uuid: HashMap<String, String> = HashMap::new();
    for row in rows.iter() {
        if let Some(obj) = row.as_object() {
            let ref_val = obj.get(ref_col).and_then(|v| v.as_str());
            let uuid_val = obj.get(&pk).and_then(|v| v.as_str());
            if let (Some(r), Some(u)) = (ref_val, uuid_val) {
                ref_to_uuid.insert(r.to_string(), u.to_string());
            }
        }
    }

    // Fetch any pre-existing parents not covered by the batch.
    let missing: Vec<&str> = needed
        .iter()
        .filter(|r| !ref_to_uuid.contains_key(*r))
        .map(|r| r.as_str())
        .collect();

    if !missing.is_empty() {
        // Cast pk to text in the SELECT so sqlx can decode it as String regardless of column type.
        let d = executor.dialect;
        let phs: Vec<String> = (1..=missing.len()).map(|i| d.placeholder(i)).collect();
        let select_sql = format!(
            "SELECT {pk_q}, {ref_q} FROM {table} WHERE {ref_q} IN ({placeholders})",
            pk_q = d.quote_ident(&pk),
            ref_q = d.quote_ident(ref_col),
            table = table_q,
            placeholders = phs.join(", "),
        );
        let db_rows: Vec<(String, String)> = {
            let mut qry = sqlx::query_as::<_, (String, String)>(&select_sql);
            for s in missing.iter() {
                qry = qry.bind(s.to_string());
            }
            match executor.executor {
                crate::service::TenantExecutorInner::Pool(pool) => qry.fetch_all(pool).await?,
                crate::service::TenantExecutorInner::Conn(ref mut conn) => {
                    qry.fetch_all(&mut **conn).await?
                }
            }
        };
        for (uuid, ref_val) in db_rows {
            ref_to_uuid.insert(ref_val, uuid);
        }
    }

    // Determine whether parent_id and the PK are uuid columns from the entity's column metadata.
    let pk_is_uuid = entity
        .columns
        .iter()
        .find(|c| c.name == pk)
        .map(|c| {
            c.pg_type.as_deref() == Some("uuid")
                || matches!(c.pk_type, Some(crate::config::PkType::Uuid))
        })
        .unwrap_or(true); // default: treat as uuid (all standard tables use uuid PKs)

    // Issue UPDATE parent_id for each row that had a parentRef, and patch in-memory row.
    let update_sql = format!(
        "UPDATE {table} SET {pid} = $1 WHERE {pk_q} = $2",
        table = table_q,
        pid = q("parent_id"),
        pk_q = q(&pk),
    );
    for (i, opt_ref) in parent_refs.iter().enumerate() {
        let Some(ref_val) = opt_ref else { continue };
        let Some(parent_uuid_str) = ref_to_uuid.get(ref_val) else {
            continue; // unresolvable ref — leave parent_id NULL
        };
        let row_uuid_str = rows[i]
            .as_object()
            .and_then(|o| o.get(&pk))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let Some(row_uuid_str) = row_uuid_str else {
            continue;
        };

        if pk_is_uuid {
            let parent_uuid = uuid::Uuid::parse_str(parent_uuid_str)
                .map_err(|_| AppError::BadRequest(format!("invalid uuid: {}", parent_uuid_str)))?;
            let row_uuid = uuid::Uuid::parse_str(&row_uuid_str)
                .map_err(|_| AppError::BadRequest(format!("invalid uuid: {}", row_uuid_str)))?;
            match executor.executor {
                crate::service::TenantExecutorInner::Pool(pool) => {
                    sqlx::query(&update_sql)
                        .bind(parent_uuid)
                        .bind(row_uuid)
                        .execute(pool)
                        .await?;
                }
                crate::service::TenantExecutorInner::Conn(ref mut conn) => {
                    sqlx::query(&update_sql)
                        .bind(parent_uuid)
                        .bind(row_uuid)
                        .execute(&mut **conn)
                        .await?;
                }
            }
        } else {
            match executor.executor {
                crate::service::TenantExecutorInner::Pool(pool) => {
                    sqlx::query(&update_sql)
                        .bind(parent_uuid_str)
                        .bind(&row_uuid_str)
                        .execute(pool)
                        .await?;
                }
                crate::service::TenantExecutorInner::Conn(ref mut conn) => {
                    sqlx::query(&update_sql)
                        .bind(parent_uuid_str)
                        .bind(&row_uuid_str)
                        .execute(&mut **conn)
                        .await?;
                }
            }
        }

        if let Some(obj) = rows[i].as_object_mut() {
            obj.insert(
                "parent_id".to_string(),
                Value::String(parent_uuid_str.clone()),
            );
        }
    }
    Ok(())
}

#[allow(dead_code)]
fn query_value_for_column(entity: &ResolvedEntity, col: &str, s: &str) -> Value {
    let col_info = entity.columns.iter().find(|c| c.name == col);
    let is_uuid = col_info
        .and_then(|c| c.pk_type.as_ref())
        .map(|t| matches!(t, PkType::Uuid))
        .unwrap_or(false)
        || col_info
            .and_then(|c| c.pg_type.as_deref())
            .map(|t| t.to_lowercase().contains("uuid"))
            .unwrap_or(false);
    let is_int = col_info
        .and_then(|c| c.pk_type.as_ref())
        .map(|t| matches!(t, PkType::BigInt | PkType::Int))
        .unwrap_or(false)
        || col_info
            .and_then(|c| c.pg_type.as_deref())
            .map(|t| {
                let l = t.to_lowercase();
                l.contains("int") || l.contains("serial")
            })
            .unwrap_or(false);
    let is_bool = col_info
        .and_then(|c| c.pg_type.as_deref())
        .map(|t| t.to_lowercase().starts_with("bool"))
        .unwrap_or(false);

    if is_uuid {
        if let Ok(u) = uuid::Uuid::parse_str(s) {
            return Value::String(u.to_string());
        }
    }
    if is_int {
        if let Ok(n) = s.parse::<i64>() {
            return Value::Number(n.into());
        }
    }
    if is_bool {
        if s.eq_ignore_ascii_case("true") {
            return Value::Bool(true);
        }
        if s.eq_ignore_ascii_case("false") {
            return Value::Bool(false);
        }
    }
    Value::String(s.to_string())
}

/// Collected file from a multipart upload field.
struct UploadedFile {
    field_name: String,
    filename: String,
    content_type: String,
    data: Vec<u8>,
}

/// Parse a multipart request into a text body map and a list of file fields.
///
/// Repeated text parts with the same field name are collected into a `Value::Array`
/// so that callers can send multiple existing paths for an `asset[]` column alongside
/// new file uploads under the same field name.
async fn parse_multipart(
    mut multipart: axum::extract::Multipart,
) -> Result<(HashMap<String, Value>, Vec<UploadedFile>), AppError> {
    // Accumulate all text values per field before converting to Value.
    let mut text_fields: HashMap<String, Vec<String>> = HashMap::new();
    let mut files: Vec<UploadedFile> = Vec::new();

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::BadRequest(e.to_string()))?
    {
        let field_name = field.name().unwrap_or("").to_string();
        let filename = field.file_name().map(|s| s.to_string());
        let content_type = field
            .content_type()
            .unwrap_or("application/octet-stream")
            .to_string();
        let data = field
            .bytes()
            .await
            .map_err(|e| AppError::BadRequest(e.to_string()))?
            .to_vec();

        if let Some(fname) = filename {
            files.push(UploadedFile {
                field_name,
                filename: fname,
                content_type,
                data,
            });
        } else {
            let text = String::from_utf8(data).map_err(|e| {
                AppError::BadRequest(format!("field '{}' is not valid UTF-8: {}", field_name, e))
            })?;
            text_fields.entry(field_name).or_default().push(text);
        }
    }

    // Convert: single value → Value::String, multiple values → Value::Array.
    let body = text_fields
        .into_iter()
        .map(|(k, mut vals)| {
            let v = if vals.len() == 1 {
                Value::String(vals.remove(0))
            } else {
                Value::Array(vals.into_iter().map(Value::String).collect())
            };
            (k, v)
        })
        .collect();

    Ok((body, files))
}

/// Return an error if the entity has asset/asset[] columns but no storage provider is configured.
/// Called at the top of every write handler so the error is immediate and descriptive.
fn require_storage_for_assets(state: &AppState, entity: &ResolvedEntity) -> Result<(), AppError> {
    if state.storage.is_none() {
        let asset_cols: Vec<&str> = entity
            .columns
            .iter()
            .filter(|c| c.is_asset)
            .map(|c| c.name.as_str())
            .collect();
        if !asset_cols.is_empty() {
            return Err(AppError::BadRequest(format!(
                "entity '{}' has asset column(s) [{}] but no storage provider is configured. \
                 Set the STORAGE_PROVIDER environment variable (s3 | azure | gcs | rustfs).",
                entity.path_segment,
                asset_cols.join(", ")
            )));
        }
    }
    Ok(())
}

/// Upload all file fields that correspond to asset columns, inserting paths into body.
/// For `asset[]` columns, multiple files with the same field name are collected into a JSON array.
async fn process_asset_uploads(
    state: &AppState,
    entity: &ResolvedEntity,
    tenant_id: &str,
    body: &mut HashMap<String, Value>,
    files: Vec<UploadedFile>,
) -> Result<(), AppError> {
    if files.is_empty() {
        return Ok(());
    }
    let storage = state.storage.as_ref().ok_or_else(|| {
        AppError::BadRequest("storage is not configured (set STORAGE_PROVIDER env var)".into())
    })?;

    // Group files by field name to support asset[] (multiple files per column).
    let mut groups: std::collections::BTreeMap<String, Vec<UploadedFile>> =
        std::collections::BTreeMap::new();
    for file in files {
        groups
            .entry(file.field_name.clone())
            .or_default()
            .push(file);
    }

    for (field_name, group) in groups {
        let col_name = to_snake_case(&field_name);
        let col = entity
            .columns
            .iter()
            .find(|c| c.name == col_name)
            .ok_or_else(|| AppError::BadRequest(format!("unknown field: {}", field_name)))?;

        if !col.is_asset {
            return Err(AppError::BadRequest(format!(
                "field '{}' is not an asset column",
                field_name
            )));
        }

        if col.asset_is_array {
            // Seed with any existing paths sent as text parts (Option B merge semantics):
            // clients re-send paths they want to keep; omitted paths are dropped.
            let mut paths: Vec<Value> = match body.get(&col_name) {
                Some(Value::Array(arr)) => arr.clone(),
                Some(Value::String(s)) if !s.is_empty() => vec![Value::String(s.clone())],
                _ => Vec::new(),
            };
            // Upload new files and append their paths.
            for file in group {
                if let Some(rule) = entity.validation.get(&col_name) {
                    validate_asset_field(
                        &col_name,
                        &file.filename,
                        &file.content_type,
                        file.data.len(),
                        rule,
                    )?;
                }
                let asset_cfg = col.asset_config.as_ref();
                let compression = asset_cfg
                    .and_then(|c| c.compression.as_deref())
                    .unwrap_or("none");
                let data = compress(file.data, compression)?;
                let prefix_template = asset_cfg
                    .and_then(|c| c.prefix.as_deref())
                    .unwrap_or("{entity}/{yyyy}/{mm}/{dd}");
                let prefix = resolve_prefix(prefix_template, tenant_id, &entity.table_name);
                let ext = std::path::Path::new(&file.filename)
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|e| format!(".{}", e))
                    .unwrap_or_default();
                let object_name = format!("{}/{}{}", prefix, uuid::Uuid::new_v4(), ext);
                storage
                    .upload(&object_name, data, &file.content_type)
                    .await?;
                paths.push(Value::String(object_name));
            }
            body.insert(col_name, Value::Array(paths));
        } else {
            // Single-file asset: take the first (and expected only) file.
            let file = group.into_iter().next().unwrap();
            if let Some(rule) = entity.validation.get(&col_name) {
                validate_asset_field(
                    &col_name,
                    &file.filename,
                    &file.content_type,
                    file.data.len(),
                    rule,
                )?;
            }
            let asset_cfg = col.asset_config.as_ref();
            let compression = asset_cfg
                .and_then(|c| c.compression.as_deref())
                .unwrap_or("none");
            let data = compress(file.data, compression)?;
            let prefix_template = asset_cfg
                .and_then(|c| c.prefix.as_deref())
                .unwrap_or("{entity}/{yyyy}/{mm}/{dd}");
            let prefix = resolve_prefix(prefix_template, tenant_id, &entity.table_name);
            let ext = std::path::Path::new(&file.filename)
                .extension()
                .and_then(|e| e.to_str())
                .map(|e| format!(".{}", e))
                .unwrap_or_default();
            let object_name = format!("{}/{}{}", prefix, uuid::Uuid::new_v4(), ext);
            storage
                .upload(&object_name, data, &file.content_type)
                .await?;
            body.insert(col_name, Value::String(object_name));
        }
    }
    Ok(())
}

/// Upload a single JSON value (Object or Array) to storage and return its path.
async fn upload_json_value(
    state: &AppState,
    entity: &ResolvedEntity,
    tenant_id: &str,
    col_name: &str,
    asset_cfg: Option<&crate::config::AssetColumnConfig>,
    val: &Value,
) -> Result<String, AppError> {
    let storage = state.storage.as_ref().ok_or_else(|| {
        AppError::BadRequest("storage is not configured (set STORAGE_PROVIDER env var)".into())
    })?;

    let data = serde_json::to_vec(val)
        .map_err(|e| AppError::BadRequest(format!("failed to serialize {}: {}", col_name, e)))?;

    // Validate size if rules exist.
    if let Some(rule) = entity.validation.get(col_name) {
        if let Some(max_mb) = rule.max_size_mb {
            let limit = (max_mb * 1024.0 * 1024.0) as usize;
            if data.len() > limit {
                return Err(AppError::Validation(format!(
                    "{}: JSON payload {} bytes exceeds maximum of {:.1} MB",
                    col_name,
                    data.len(),
                    max_mb
                )));
            }
        }
    }

    let compression = asset_cfg
        .and_then(|c| c.compression.as_deref())
        .unwrap_or("none");
    let data = compress(data, compression)?;

    let prefix_template = asset_cfg
        .and_then(|c| c.prefix.as_deref())
        .unwrap_or("{entity}/{yyyy}/{mm}/{dd}");
    let prefix = resolve_prefix(prefix_template, tenant_id, &entity.table_name);
    let object_name = format!("{}/{}.json", prefix, uuid::Uuid::new_v4());

    storage
        .upload(&object_name, data, "application/json")
        .await?;
    Ok(object_name)
}

/// For JSON create/update: detect asset columns whose value needs upload treatment.
///
/// `asset` columns:  Object/Array value → serialize to JSON, upload, replace with path string.
///                   Plain strings pass through unchanged (pre-existing path).
///
/// `asset[]` columns: Value::Array of elements is processed element-by-element:
///                    - String elements pass through unchanged (pre-existing paths).
///                    - Object/Array elements are serialized to JSON, uploaded, replaced with paths.
///                    A top-level Value::Array whose elements are already plain strings is a no-op.
async fn process_json_asset_fields(
    state: &AppState,
    entity: &ResolvedEntity,
    tenant_id: &str,
    body: &mut HashMap<String, Value>,
) -> Result<(), AppError> {
    let asset_cols: Vec<_> = entity.columns.iter().filter(|c| c.is_asset).collect();
    if asset_cols.is_empty() {
        return Ok(());
    }

    // Quick check: any asset column has a value that needs upload.
    let needs_upload = asset_cols.iter().any(|c| {
        match body.get(&c.name) {
            Some(Value::Object(_)) => true,
            Some(Value::Array(arr)) => {
                if c.asset_is_array {
                    // needs upload if any element is not a plain string
                    arr.iter().any(|el| !matches!(el, Value::String(_)))
                } else {
                    // single asset: an Array value means serialize-the-whole-thing
                    true
                }
            }
            _ => false,
        }
    });
    if !needs_upload {
        return Ok(());
    }

    for col in asset_cols {
        let asset_cfg = col.asset_config.as_ref();

        if col.asset_is_array {
            // Expect a JSON array of path strings or JSON objects/arrays to upload.
            let arr = match body.get(&col.name) {
                Some(Value::Array(a)) => a.clone(),
                Some(Value::Null) | None => continue,
                Some(other) => {
                    // Wrap a single value into an array for convenience.
                    vec![other.clone()]
                }
            };

            let mut paths: Vec<Value> = Vec::with_capacity(arr.len());
            for element in arr {
                match element {
                    Value::String(s) => {
                        // Pre-existing path — pass through.
                        paths.push(Value::String(s));
                    }
                    other @ Value::Object(_) | other @ Value::Array(_) => {
                        let path = upload_json_value(
                            state, entity, tenant_id, &col.name, asset_cfg, &other,
                        )
                        .await?;
                        paths.push(Value::String(path));
                    }
                    _ => {
                        // Null, number, bool — pass through as-is.
                        paths.push(element);
                    }
                }
            }
            body.insert(col.name.clone(), Value::Array(paths));
        } else {
            // Single-asset column.
            let val = match body.get(&col.name) {
                Some(v @ Value::Object(_)) | Some(v @ Value::Array(_)) => v.clone(),
                _ => continue,
            };
            let path =
                upload_json_value(state, entity, tenant_id, &col.name, asset_cfg, &val).await?;
            body.insert(col.name.clone(), Value::String(path));
        }
    }
    Ok(())
}

/// Replace asset column values in a row with presigned URLs for the columns listed in `sign_cols`.
/// `sign_cols` is None → sign all asset columns. Some(set) → sign only those columns.
/// For `asset[]` columns the stored value is a JSON array; each path string is presigned individually.
async fn sign_row_assets(
    state: &AppState,
    entity: &ResolvedEntity,
    row: &mut Value,
    sign_cols: &Option<HashSet<String>>,
    expires: u64,
) -> Result<(), AppError> {
    let storage = match &state.storage {
        Some(s) => s,
        None => return Ok(()),
    };
    if let Value::Object(map) = row {
        for col in &entity.columns {
            if !col.is_asset {
                continue;
            }
            let should_sign = sign_cols
                .as_ref()
                .map(|s| s.contains(&col.name))
                .unwrap_or(true);
            if !should_sign {
                continue;
            }
            let camel = crate::case::to_camel_case(&col.name);
            let key = if map.contains_key(&col.name) {
                col.name.as_str()
            } else {
                camel.as_str()
            };

            if col.asset_is_array {
                // asset[] — presign each path string in the array.
                if let Some(Value::Array(arr)) = map.get(key).cloned() {
                    let mut signed: Vec<Value> = Vec::with_capacity(arr.len());
                    for el in arr {
                        if let Value::String(path) = &el {
                            if path.is_empty() {
                                signed.push(el);
                            } else {
                                let result = storage.presign_url(path, expires).await?;
                                signed.push(Value::String(result.url));
                            }
                        } else {
                            signed.push(el);
                        }
                    }
                    map.insert(key.to_string(), Value::Array(signed));
                }
            } else {
                // Single asset — presign the path string.
                if let Some(Value::String(path)) = map.get(key).cloned() {
                    if path.is_empty() {
                        continue;
                    }
                    let result = storage.presign_url(&path, expires).await?;
                    map.insert(key.to_string(), Value::String(result.url));
                }
            }
        }
    }
    Ok(())
}

// ── Asset storage cleanup helpers ────────────────────────────────────────────

/// Extract all non-empty path strings stored in an asset or asset[] column of a DB row.
fn collect_row_asset_paths(row: &Value, col_name: &str) -> Vec<String> {
    match row.get(col_name) {
        Some(Value::String(s)) if !s.is_empty() => vec![s.clone()],
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| {
                if let Value::String(s) = v {
                    if !s.is_empty() {
                        Some(s.clone())
                    } else {
                        None
                    }
                } else {
                    None
                }
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Best-effort delete of asset files that were present in `old_row` but are absent from
/// `new_body` after a PATCH update. Only checks columns that appear in `new_body` (PATCH
/// partial-update semantics: columns not included in the body are not being changed).
/// Errors are logged as warnings — storage failures never abort the database write.
async fn delete_dropped_asset_paths(
    state: &AppState,
    entity: &ResolvedEntity,
    old_row: &Value,
    new_body: &HashMap<String, Value>,
) {
    let storage = match &state.storage {
        Some(s) => s,
        None => return,
    };

    let new_paths_for = |col_name: &str| -> HashSet<String> {
        match new_body.get(col_name) {
            Some(Value::String(s)) if !s.is_empty() => {
                let mut set = HashSet::new();
                set.insert(s.clone());
                set
            }
            Some(Value::Array(arr)) => arr
                .iter()
                .filter_map(|v| {
                    if let Value::String(s) = v {
                        Some(s.clone())
                    } else {
                        None
                    }
                })
                .collect(),
            _ => HashSet::new(),
        }
    };

    for col in &entity.columns {
        if !col.is_asset {
            continue;
        }
        // Skip columns not being updated in this PATCH (not in body → unchanged).
        if !new_body.contains_key(&col.name) {
            continue;
        }
        let old_paths = collect_row_asset_paths(old_row, &col.name);
        let new_paths = new_paths_for(&col.name);
        for path in old_paths {
            if !new_paths.contains(&path) {
                if let Err(e) = storage.delete(&path).await {
                    tracing::warn!(path = %path, error = %e, "failed to delete dropped asset from storage");
                }
            }
        }
    }
}

/// Best-effort delete of all asset files attached to a row, called when the DB record
/// itself is being deleted. Errors are logged as warnings.
async fn delete_all_asset_paths(state: &AppState, entity: &ResolvedEntity, row: &Value) {
    let storage = match &state.storage {
        Some(s) => s,
        None => return,
    };
    for col in &entity.columns {
        if !col.is_asset {
            continue;
        }
        for path in collect_row_asset_paths(row, &col.name) {
            if let Err(e) = storage.delete(&path).await {
                tracing::warn!(path = %path, error = %e, "failed to delete asset from storage on record delete");
            }
        }
    }
}

/// Resolve include names to (name, spec, related_entity). Call with model read lock held.
/// Resolve `?include=` names to (name, spec, related entity). Same-package includes are looked up
/// in the entity's own `includes`; when `xpkg` is supplied, names not found there fall back to the
/// cross-package index, which can join a related entity living in another package (both directions).
/// `xpkg` is `None` on write paths (graph create), which stay same-package only.
fn resolve_includes(
    model: &ResolvedModel,
    entity: &ResolvedEntity,
    include_names: &[String],
    xpkg: Option<&crate::config::CrossPackageIndex>,
) -> Result<Vec<(String, crate::config::IncludeSpec, ResolvedEntity)>, AppError> {
    let mut out = Vec::new();
    for name in include_names {
        // 1. Same-package include declared on this entity.
        if let Some(spec) = entity
            .includes
            .iter()
            .find(|i| i.name.as_str() == name.as_str())
            .cloned()
        {
            let related = model
                .entity_by_path(&spec.related_path_segment)
                .cloned()
                .ok_or_else(|| {
                    AppError::BadRequest(format!(
                        "related entity not found: {}",
                        spec.related_path_segment
                    ))
                })?;
            out.push((name.clone(), spec, related));
            continue;
        }
        // 2. Cross-package include (related entity lives in another package).
        if let Some((spec, related)) = xpkg.and_then(|idx| idx.get(&entity.table_id, name)) {
            out.push((name.clone(), spec.clone(), related.clone()));
            continue;
        }
        return Err(AppError::BadRequest(format!("unknown include: {}", name)));
    }
    Ok(out)
}

/// Resolved tenant context: pool (or pool to acquire from for RLS), schema override, and for RLS the tenant_id to set.
pub enum TenantContext {
    Pool {
        pool: crate::db::pool::Pool,
        schema_override: Option<String>,
        config_pool: crate::db::pool::Pool,
        package_cache_key: String,
    },
    Rls {
        tenant_id: String,
        pool: crate::db::pool::Pool,
        config_pool: crate::db::pool::Pool,
        package_cache_key: String,
    },
}

impl TenantContext {
    pub fn config_pool(&self) -> &crate::db::pool::Pool {
        match self {
            TenantContext::Pool { config_pool, .. } | TenantContext::Rls { config_pool, .. } => {
                config_pool
            }
        }
    }
    /// Pool used for DDL (migrations) and entity data. For schema/rls with database_url this is the tenant DB; otherwise architect DB.
    pub fn migration_pool(&self) -> &crate::db::pool::Pool {
        match self {
            TenantContext::Pool { pool, .. } | TenantContext::Rls { pool, .. } => pool,
        }
    }
    /// When set (schema strategy), create schemas/tables in this schema on the migration pool.
    pub fn schema_override(&self) -> Option<&str> {
        match self {
            TenantContext::Pool {
                schema_override, ..
            } => schema_override.as_deref(),
            TenantContext::Rls { .. } => None,
        }
    }
    pub fn package_cache_key(&self) -> &str {
        match self {
            TenantContext::Pool {
                package_cache_key, ..
            }
            | TenantContext::Rls {
                package_cache_key, ..
            } => package_cache_key,
        }
    }
    /// When RLS strategy: column name to set on INSERT (e.g. "tenant_id"). Used by migrations and CRUD.
    pub fn rls_tenant_column(&self) -> Option<&'static str> {
        match self {
            TenantContext::Rls { .. } => Some(crate::migration::RLS_TENANT_COLUMN),
            TenantContext::Pool { .. } => None,
        }
    }
    /// When RLS strategy: value to set for tenant_id on INSERT (the tenant id from X-Tenant-ID).
    pub fn rls_tenant_id(&self) -> Option<&str> {
        match self {
            TenantContext::Rls { tenant_id, .. } => Some(tenant_id),
            TenantContext::Pool { .. } => None,
        }
    }
}

/// Begin a transaction scoped to an RLS tenant, running `SET LOCAL app.tenant_id` inside it so
/// the setting actually takes effect (`SET LOCAL` is a no-op outside a transaction block). Returns
/// `None` for the pool/schema strategy. Callers that issue per-item `SAVEPOINT`s (bulk operations)
/// require this open transaction; the caller MUST `commit()` the returned transaction on success.
async fn begin_rls_tx(
    state: &AppState,
    ctx: &TenantContext,
) -> Result<Option<crate::db::pool::DbTransaction>, AppError> {
    match ctx {
        TenantContext::Rls {
            tenant_id, pool, ..
        } => {
            let mut tx = pool.begin().await?;
            if let Some(set_sql) = state.dialect.set_tenant_session_sql(tenant_id) {
                sqlx::query(&set_sql).execute(&mut *tx).await?;
            }
            Ok(Some(tx))
        }
        TenantContext::Pool { .. } => Ok(None),
    }
}

/// Resolve execution context from tenant id. X-Tenant-ID is required; returns 400 if missing, 404 if tenant unknown.
/// For package_id_opt: when None (default routes), package_cache_key is DEFAULT_PACKAGE_ID.
pub async fn resolve_tenant_context(
    state: &AppState,
    tenant_id_opt: Option<&str>,
    act_as_opt: Option<&str>,
    package_id_opt: Option<&str>,
) -> Result<TenantContext, AppError> {
    let tenant_id = tenant_id_opt
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::BadRequest("X-Tenant-ID header is required".into()))?;

    let package_id = package_id_opt.unwrap_or(DEFAULT_PACKAGE_ID);
    let package_cache_key = package_id.to_string();

    let entry = state
        .tenant_registry
        .get(tenant_id)
        .ok_or_else(|| AppError::NotFound(format!("tenant not found: {}", tenant_id)))?;

    // Platform-Admin impersonation: when X-Act-As-Tenant is set, run entirely AS the named tenant
    // (RLS strategy only). Only the Platform Admin may impersonate; the target must be a known RLS
    // tenant. When absent, the request runs as the caller.
    let (eff_id, eff_entry) = match act_as_opt.filter(|s| !s.is_empty()) {
        Some(target) => {
            if tenant_id != crate::tenant::platform_tenant_id() {
                return Err(AppError::Forbidden(
                    "X-Act-As-Tenant is restricted to the Platform Admin".into(),
                ));
            }
            let te = state.tenant_registry.get(target).ok_or_else(|| {
                AppError::NotFound(format!("act-as tenant not found: {}", target))
            })?;
            if !matches!(te.strategy, TenantStrategy::Rls) {
                return Err(AppError::BadRequest(
                    "X-Act-As-Tenant is only supported for RLS-strategy tenants".into(),
                ));
            }
            tracing::info!(admin = %tenant_id, acting_as = %target, "platform admin impersonating tenant");
            (target, te)
        }
        None => (tenant_id, entry),
    };

    // Architect schema and _sys_* config tables exist only in DATABASE_URL (from .env), always in the architect schema. Tenant DBs are used for app data/migrations only.
    let architect_pool = state.pool.clone();

    match &eff_entry.strategy {
        TenantStrategy::Database => {
            let database_url = eff_entry.database_url.as_deref().ok_or_else(|| {
                AppError::BadRequest(format!(
                    "tenant {}: strategy database requires database_url",
                    eff_id
                ))
            })?;
            let pool = get_or_create_tenant_pool(state, eff_id, database_url).await?;
            Ok(TenantContext::Pool {
                pool: pool.clone(),
                schema_override: None,
                config_pool: architect_pool,
                package_cache_key: format!("{}:{}", package_id, eff_id),
            })
        }
        TenantStrategy::Rls => {
            let pool = match eff_entry.database_url.as_deref() {
                Some(url) => get_or_create_tenant_pool(state, eff_id, url).await?,
                None => architect_pool.clone(),
            };
            Ok(TenantContext::Rls {
                tenant_id: eff_id.to_string(),
                pool,
                config_pool: architect_pool,
                package_cache_key,
            })
        }
    }
}

/// Authorize a write (create/update/delete/bulk) against a possibly-`global` entity.
///
/// Global tables are shared across all RLS tenants: readable by everyone, writable only by the
/// Platform Admin tenant (`tenant::platform_tenant_id`). The database enforces this via RLS
/// policies, but a non-admin write would surface there as an opaque RLS error (INSERT) or a silent
/// no-op / 404 (UPDATE/DELETE). This pre-check returns a clear 403 instead. No-op for non-global
/// entities. `tenant_id` is the caller's X-Tenant-ID (already validated as present upstream).
pub fn ensure_global_write_allowed(
    entity: &ResolvedEntity,
    tenant_id: Option<&str>,
) -> Result<(), AppError> {
    if !entity.global {
        return Ok(());
    }
    let caller = tenant_id.unwrap_or("");
    if caller != crate::tenant::platform_tenant_id() {
        return Err(AppError::Forbidden(format!(
            "entity '{}' is global (shared across tenants); only the Platform Admin may modify it",
            entity.path_segment
        )));
    }
    Ok(())
}

/// Get or create a pool for the given tenant_id and database_url. Config lives in architect DB; this pool is for app data when tenant uses a different DB.
pub async fn get_or_create_tenant_pool(
    state: &AppState,
    tenant_id: &str,
    database_url: &str,
) -> Result<crate::db::pool::Pool, AppError> {
    let existing = {
        let guard = state
            .tenant_pools
            .read()
            .map_err(|_| AppError::BadRequest("state lock".into()))?;
        guard.get(tenant_id).cloned()
    };
    if let Some(p) = existing {
        return Ok(p);
    }
    let new_pool = {
        #[cfg(feature = "postgres")]
        {
            sqlx::postgres::PgPoolOptions::new()
                .max_connections(5)
                .connect(database_url)
                .await?
        }
        #[cfg(feature = "mysql")]
        {
            sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(5)
                .connect(database_url)
                .await?
        }
        #[cfg(feature = "sqlite")]
        {
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(5)
                .connect(database_url)
                .await?
        }
        #[cfg(not(any(feature = "postgres", feature = "mysql", feature = "sqlite")))]
        {
            return Err(AppError::BadRequest(
                "no database dialect feature enabled".into(),
            ));
        }
    };
    {
        let mut guard = state
            .tenant_pools
            .write()
            .map_err(|_| AppError::BadRequest("state lock".into()))?;
        guard
            .entry(tenant_id.to_string())
            .or_insert_with(|| new_pool.clone());
    }
    Ok(new_pool)
}

/// Get resolved model for a package from cache, or load from config_pool and cache it under cache_key.
/// package_id is used for load_from_pool (config table package_id); cache_key is for the in-memory cache (e.g. "pkg" or "pkg:tenant_id").
pub(crate) async fn get_or_load_package_model(
    state: &AppState,
    config_pool: &crate::db::pool::Pool,
    cache_key: &str,
    package_id: &str,
) -> Result<ResolvedModel, AppError> {
    {
        let guard = state
            .package_models
            .read()
            .map_err(|_| AppError::BadRequest("state lock".into()))?;
        if let Some(m) = guard.get(cache_key) {
            return Ok(m.clone());
        }
    }
    let config = load_from_pool(config_pool, package_id)
        .await
        .map_err(AppError::Config)?;
    let model = resolve(&config)
        .map_err(AppError::Config)?
        .with_package_id(package_id);
    state
        .package_models
        .write()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .insert(cache_key.to_string(), model.clone());
    Ok(model)
}

/// Get the cross-package include index from cache, building it from all installed package configs
/// on first use (or after invalidation). The index is best-effort and cached in `AppState`;
/// it is invalidated (set to `None`) on model reload and package install/uninstall.
pub(crate) async fn get_or_build_cross_package_index(
    state: &AppState,
    config_pool: &crate::db::pool::Pool,
) -> Result<std::sync::Arc<crate::config::CrossPackageIndex>, AppError> {
    {
        let guard = state
            .cross_package_index
            .read()
            .map_err(|_| AppError::BadRequest("state lock".into()))?;
        if let Some(idx) = guard.as_ref() {
            return Ok(idx.clone());
        }
    }
    let idx = std::sync::Arc::new(crate::config::build_cross_package_index(config_pool).await);
    *state
        .cross_package_index
        .write()
        .map_err(|_| AppError::BadRequest("state lock".into()))? = Some(idx.clone());
    Ok(idx)
}

/// Drop the cached cross-package index so the next include request rebuilds it. Best-effort.
/// Call after any config change (model reload, package install/uninstall) that may alter
/// cross-package relationships. Must be called without holding the model lock — request paths take
/// the cross-package lock before the model lock, so the reverse order risks a deadlock.
pub(crate) fn invalidate_cross_package_index(state: &AppState) {
    if let Ok(mut guard) = state.cross_package_index.write() {
        *guard = None;
    }
}

/// Primary-key value of a row, rendered the way an RSQL `==` leaf expects it.
fn event_pk_value(raw_row: &Value, pk_column: &str) -> Option<String> {
    match raw_row.get(pk_column) {
        Some(Value::String(s)) => Some(s.clone()),
        Some(v) if !v.is_null() => Some(v.to_string()),
        _ => None,
    }
}

/// Re-point a batch's include context at one row of that batch. Bulk paths resolve the include set
/// once and swap the pk per row, instead of walking the model again for every row written.
fn event_include_ctx_for_row(
    base: Option<&crate::events::EventIncludeCtx>,
    raw_row: &Value,
) -> Option<crate::events::EventIncludeCtx> {
    let base = base?;
    Some(base.with_pk_value(event_pk_value(raw_row, &base.pk_column)?))
}

/// Build the context the decision-hub publish task needs to expand each trigger's `include` list.
///
/// Returns `None` — meaning "publish the flat row" — when no trigger on this entity requests
/// includes, when the entity has no single-column primary key, or when the row carries no usable
/// pk value. Resolution happens here (in-memory, plus the cached cross-package index); the SELECT
/// itself runs later inside the detached task.
///
/// `model` must be the model the entity itself came from: `Some(&model)` on the
/// `/api/v1/package/:package_id/...` routes, `None` on the unprefixed routes to use `state.model`.
/// Passing the wrong one resolves include names against a model that doesn't contain the related
/// entities, and every event silently degrades to the flat row.
pub(crate) async fn build_event_include_ctx(
    state: &AppState,
    ctx: &TenantContext,
    entity: &ResolvedEntity,
    raw_row: &Value,
    model: Option<&ResolvedModel>,
) -> Option<crate::events::EventIncludeCtx> {
    let mut names: Vec<String> = entity
        .events
        .iter()
        .flat_map(|t| t.include.iter().cloned())
        .collect();
    names.sort();
    names.dedup();
    if names.is_empty() {
        return None;
    }

    let [pk_column] = entity.pk_columns.as_slice() else {
        tracing::warn!(
            entity = %entity.path_segment,
            "event include needs a single-column primary key — publishing the flat row"
        );
        return None;
    };
    let pk_value = event_pk_value(raw_row, pk_column)?;

    let xpkg = get_or_build_cross_package_index(state, ctx.config_pool())
        .await
        .ok()?;
    let resolved = match model {
        Some(m) => resolve_includes(m, entity, &names, Some(&xpkg)),
        None => {
            let guard = state.model.read().ok()?;
            resolve_includes(&guard, entity, &names, Some(&xpkg))
        }
    };
    let resolved = match resolved {
        Ok(r) => r,
        Err(e) => {
            // Loud on purpose: the alternative is an event that looks fine but quietly lost its
            // related data.
            tracing::warn!(
                entity = %entity.path_segment,
                includes = ?names,
                error = %e,
                "event includes could not be resolved — publishing the flat row"
            );
            return None;
        }
    };

    Some(crate::events::EventIncludeCtx {
        pool: ctx.migration_pool().clone(),
        rls_tenant: ctx.rls_tenant_id().map(|s| s.to_string()),
        schema_override: ctx.schema_override().map(|s| s.to_string()),
        dialect: std::sync::Arc::clone(&state.dialect),
        entity: entity.clone(),
        resolved,
        pk_column: pk_column.clone(),
        pk_value,
    })
}

/// Post-process rows from single-query list_with_includes: parse JSON include columns if string, strip sensitive and camelCase nested objects.
pub(crate) fn post_process_include_columns(
    rows: &mut [Value],
    resolved_includes: &[(String, crate::config::IncludeSpec, ResolvedEntity)],
) {
    for row in rows.iter_mut() {
        if let Value::Object(map) = row {
            for (name, _spec, related) in resolved_includes {
                let Some(included) = map.get_mut(name) else {
                    continue;
                };
                if let Value::String(s) = included {
                    if let Ok(parsed) = serde_json::from_str::<Value>(s) {
                        *included = parsed;
                    }
                }
                match included {
                    Value::Array(arr) => {
                        for item in arr.iter_mut() {
                            if let Value::Object(_) = item {
                                strip_sensitive_columns(item, &related.sensitive_columns);
                                value_keys_to_camel_case(item);
                            }
                        }
                    }
                    Value::Object(_) => {
                        strip_sensitive_columns(included, &related.sensitive_columns);
                        value_keys_to_camel_case(included);
                    }
                    _ => {}
                }
            }
        }
    }
}

/// Key under which `?tree=` nests each node's children.
const TREE_CHILDREN_KEY: &str = "children";

/// Default page size in `?tree=` mode when no `limit` is given: the list maximum, so a tree is
/// not silently cut at the normal default of 100.
const TREE_DEFAULT_LIMIT: u32 = 1000;

/// `groupBy`/`agg` return aggregate rows, which have no primary key, related rows or asset
/// columns, so they do not combine with `include`, `tree` or `sign`.
fn reject_group_conflicts(
    include_names: &[String],
    tree: bool,
    sign: bool,
) -> Result<(), AppError> {
    let clash = if !include_names.is_empty() {
        Some("include")
    } else if tree {
        Some("tree")
    } else if sign {
        Some("sign")
    } else {
        None
    };
    match clash {
        Some(p) => Err(AppError::BadRequest(format!(
            "groupBy/agg cannot be combined with {}",
            p
        ))),
        None => Ok(()),
    }
}

/// Envelope for a grouped list: camelCase keys, `meta.count` = number of groups.
fn grouped_response(
    mut rows: Vec<Value>,
) -> (
    axum::http::StatusCode,
    Json<crate::response::SuccessMany<Value>>,
) {
    for row in &mut rows {
        value_keys_to_camel_case(row);
    }
    let count = rows.len() as u64;
    (
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessMany {
            data: rows,
            meta: crate::response::MetaCount { count },
        }),
    )
}

/// Validate `?tree=<parentColumn>` and return the camelCase `(pk, parent)` keys used to nest the
/// response rows. The parent column must be a non-PK, non-sensitive column of a single-PK entity,
/// no column may already be exposed as `children`, and `include=children` (the self-relationship's
/// to-many include) is rejected because the tree writes that key itself.
fn resolve_tree_param(
    entity: &ResolvedEntity,
    tree: &str,
    include_names: &[String],
) -> Result<(String, String), AppError> {
    let parent_col = to_snake_case(tree.trim());
    let [pk] = entity.pk_columns.as_slice() else {
        return Err(AppError::BadRequest(
            "tree requires an entity with a single-column primary key".into(),
        ));
    };
    if !entity.columns.iter().any(|c| c.name == parent_col) {
        return Err(AppError::BadRequest(format!(
            "tree: unknown column '{}'",
            tree.trim()
        )));
    }
    if &parent_col == pk {
        return Err(AppError::BadRequest(
            "tree: parent column cannot be the primary key".into(),
        ));
    }
    if entity.sensitive_columns.contains(&parent_col) || entity.sensitive_columns.contains(pk) {
        return Err(AppError::BadRequest(
            "tree: parent and primary key columns must not be sensitive".into(),
        ));
    }
    if entity
        .columns
        .iter()
        .any(|c| to_camel_case(&c.name) == TREE_CHILDREN_KEY)
    {
        return Err(AppError::BadRequest(format!(
            "tree: entity already has a '{}' column",
            TREE_CHILDREN_KEY
        )));
    }
    if include_names.iter().any(|n| n == TREE_CHILDREN_KEY) {
        return Err(AppError::BadRequest(format!(
            "tree already nests '{}'; drop include={}",
            TREE_CHILDREN_KEY, TREE_CHILDREN_KEY
        )));
    }
    Ok((to_camel_case(pk), to_camel_case(&parent_col)))
}

/// Nest flat rows into a forest by `parent_key` → `pk_key`, adding a `children` array to every node.
///
/// Rows whose parent is null, missing, or not in `rows` (e.g. filtered out or past the limit)
/// become roots, so a filtered list still yields a usable tree. Row order is kept among roots and
/// among siblings, so `sort=` applies per level. Cycles are broken at the first member in row
/// order, which becomes a root. Every input row appears exactly once in the output.
fn build_tree(rows: Vec<Value>, pk_key: &str, parent_key: &str) -> Vec<Value> {
    fn key_of(v: &Value) -> Option<String> {
        match v {
            Value::Null => None,
            Value::String(s) => Some(s.clone()),
            other => Some(other.to_string()),
        }
    }

    let n = rows.len();
    let mut index: HashMap<String, usize> = HashMap::with_capacity(n);
    for (i, row) in rows.iter().enumerate() {
        if let Some(k) = row.get(pk_key).and_then(key_of) {
            index.entry(k).or_insert(i);
        }
    }

    let mut children_of: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut roots: Vec<usize> = Vec::new();
    for (i, row) in rows.iter().enumerate() {
        let parent = row
            .get(parent_key)
            .and_then(key_of)
            .and_then(|k| index.get(&k).copied());
        match parent {
            Some(p) if p != i => children_of[p].push(i),
            _ => roots.push(i),
        }
    }

    // Pre-order traversal over a spanning forest: each node is placed once, so an edge back to an
    // already-placed node (a cycle) is dropped. Unreached nodes are cycle members; the first in
    // row order is promoted to a root.
    let mut placed = vec![false; n];
    let mut kept: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut preorder: Vec<usize> = Vec::with_capacity(n);
    let mut final_roots: Vec<usize> = Vec::new();
    let visit = |root: usize,
                 placed: &mut Vec<bool>,
                 kept: &mut Vec<Vec<usize>>,
                 preorder: &mut Vec<usize>| {
        placed[root] = true;
        let mut stack = vec![root];
        while let Some(node) = stack.pop() {
            preorder.push(node);
            for &c in children_of[node].iter().rev() {
                if !placed[c] {
                    placed[c] = true;
                    kept[node].push(c);
                    stack.push(c);
                }
            }
            kept[node].reverse();
        }
    };
    for &r in &roots {
        final_roots.push(r);
        visit(r, &mut placed, &mut kept, &mut preorder);
    }
    for i in 0..n {
        if !placed[i] {
            final_roots.push(i);
            visit(i, &mut placed, &mut kept, &mut preorder);
        }
    }

    // Children always follow their parent in pre-order, so building in reverse pre-order finishes
    // every child before its parent takes it.
    let mut slots: Vec<Option<Value>> = rows.into_iter().map(Some).collect();
    for &node in preorder.iter().rev() {
        let kids: Vec<Value> = kept[node].iter().filter_map(|&c| slots[c].take()).collect();
        if let Some(Value::Object(map)) = slots[node].as_mut() {
            map.insert(TREE_CHILDREN_KEY.to_string(), Value::Array(kids));
        }
    }
    final_roots
        .into_iter()
        .filter_map(|r| slots[r].take())
        .collect()
}

/// Attach related-entity data to rows. Modifies each row in place. resolved_includes from resolve_includes (so lock can be dropped before calling).
async fn attach_includes<'a>(
    executor: &mut TenantExecutor<'a>,
    schema_override: Option<&str>,
    _entity: &ResolvedEntity,
    rows: &mut [Value],
    resolved_includes: &[(String, crate::config::IncludeSpec, ResolvedEntity)],
    dialect: &dyn crate::db::Dialect,
) -> Result<(), AppError> {
    if resolved_includes.is_empty() || rows.is_empty() {
        return Ok(());
    }
    for (name, spec, related) in resolved_includes {
        match &spec.direction {
            IncludeDirection::ToOne => {
                let keys: Vec<Value> = rows
                    .iter()
                    .filter_map(|r| r.get(&spec.our_key_column).cloned())
                    .collect();
                let related_rows = CrudService::fetch_where_column_in(
                    executor,
                    related,
                    &spec.their_key_column,
                    &keys,
                    schema_override,
                    dialect,
                )
                .await?;
                let mut key_to_row: HashMap<String, Value> = HashMap::new();
                for mut r in related_rows {
                    let k = r
                        .get(&spec.their_key_column)
                        .cloned()
                        .map(|v| serde_json::to_string(&v).unwrap_or_default())
                        .unwrap_or_default();
                    key_to_row.entry(k).or_insert_with(|| {
                        strip_sensitive_columns(&mut r, &related.sensitive_columns);
                        value_keys_to_camel_case(&mut r);
                        r
                    });
                }
                for row in rows.iter_mut() {
                    if let Value::Object(ref mut map) = row {
                        let key_val = map
                            .get(&spec.our_key_column)
                            .cloned()
                            .unwrap_or(Value::Null);
                        let key = serde_json::to_string(&key_val).unwrap_or_default();
                        let included = key_to_row.get(&key).cloned().unwrap_or(Value::Null);
                        map.insert(name.clone(), included);
                    }
                }
            }
            IncludeDirection::ToMany => {
                let keys: Vec<Value> = rows
                    .iter()
                    .filter_map(|r| r.get(&spec.our_key_column).cloned())
                    .collect();
                let related_rows = CrudService::fetch_where_column_in(
                    executor,
                    related,
                    &spec.their_key_column,
                    &keys,
                    schema_override,
                    dialect,
                )
                .await?;
                let mut grouped: HashMap<String, Vec<Value>> = HashMap::new();
                for mut r in related_rows {
                    let k = r
                        .get(&spec.their_key_column)
                        .cloned()
                        .map(|v| serde_json::to_string(&v).unwrap_or_default())
                        .unwrap_or_default();
                    strip_sensitive_columns(&mut r, &related.sensitive_columns);
                    value_keys_to_camel_case(&mut r);
                    grouped.entry(k).or_default().push(r);
                }
                for row in rows.iter_mut() {
                    if let Value::Object(ref mut map) = row {
                        let key_val = map
                            .get(&spec.our_key_column)
                            .cloned()
                            .unwrap_or(Value::Null);
                        let key = serde_json::to_string(&key_val).unwrap_or_default();
                        let arr = grouped.get(&key).cloned().unwrap_or_default();
                        map.insert(name.clone(), Value::Array(arr));
                    }
                }
            }
        }
    }
    Ok(())
}

/// Collect unique include-name prefixes from dotted filter fields (e.g. "transport_unit" from "transport_unit.bay==x").
fn collect_dotted_prefixes(filter: Option<&FilterNode>) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(node) = filter {
        collect_dotted_prefixes_rec(node, &mut out);
    }
    out
}

fn collect_dotted_prefixes_rec(node: &FilterNode, out: &mut Vec<String>) {
    match node {
        FilterNode::And(children) | FilterNode::Or(children) => {
            for c in children {
                collect_dotted_prefixes_rec(c, out);
            }
        }
        FilterNode::Leaf { field, .. } => {
            if let Some(dot_pos) = field.find('.') {
                let prefix = field[..dot_pos].to_string();
                if !out.contains(&prefix) {
                    out.push(prefix);
                }
            }
        }
    }
}

/// Load the per-tenant extensible-fields registry for an entity, or `None` when the entity has no
/// extensible columns or no tenant is in scope. The registry lives in `_sys_kv_data` on the
/// config pool (`state.pool`), independent of the tenant's data pool.
pub async fn load_extensible_registry(
    state: &AppState,
    entity: &ResolvedEntity,
    tenant_id: Option<&str>,
) -> Result<Option<ExtensibleRegistry>, AppError> {
    if entity.extensible_columns.is_empty() {
        return Ok(None);
    }
    let tenant_id = match tenant_id.filter(|s| !s.is_empty()) {
        Some(t) => t,
        None => return Ok(None),
    };
    let key = (
        tenant_id.to_string(),
        entity.package_id.clone(),
        entity.path_segment.clone(),
    );

    // Read-through cache: serve a non-expired entry without touching the config DB.
    if let Ok(cache) = state.extensible_cache.read() {
        if let Some(entry) = cache.get(&key) {
            if entry.loaded_at.elapsed() < crate::extensible_fields::REGISTRY_CACHE_TTL {
                return Ok(Some(entry.registry.clone()));
            }
        }
    }

    let reg = load_registry(
        &state.pool,
        state.dialect.as_ref(),
        tenant_id,
        &entity.package_id,
        &entity.path_segment,
    )
    .await?;

    if let Ok(mut cache) = state.extensible_cache.write() {
        cache.insert(
            key,
            crate::extensible_fields::CachedRegistry {
                registry: reg.clone(),
                loaded_at: std::time::Instant::now(),
            },
        );
    }
    Ok(Some(reg))
}

/// Remove a tenant's cached registry so the next load reflects a just-written change.
pub fn evict_extensible_registry(
    state: &AppState,
    tenant_id: &str,
    package_id: &str,
    path_segment: &str,
) {
    if let Ok(mut cache) = state.extensible_cache.write() {
        cache.remove(&(
            tenant_id.to_string(),
            package_id.to_string(),
            path_segment.to_string(),
        ));
    }
}

pub async fn list(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path(path_segment): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };

    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;
    if !entity.operations.iter().any(|o| o == "read") {
        return Err(AppError::BadRequest("read not allowed".into()));
    }
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "get",
    )
    .await?;
    let mut limit: Option<u32> = None;
    let mut offset: Option<u32> = None;
    let mut include_names: Vec<String> = Vec::new();
    let mut filter_str: Option<String> = None;
    let mut sort_str: Option<String> = None;
    let mut sign_param: Option<String> = None;
    let mut sign_expires: u64 = 900;
    let mut tree_param: Option<String> = None;
    let mut group_by_param: Option<String> = None;
    let mut agg_param: Option<String> = None;

    for (k, v) in params {
        match k.as_str() {
            "limit" => limit = v.parse().ok(),
            "offset" => offset = v.parse().ok(),
            "include" => {
                include_names = v
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            }
            "q" => filter_str = Some(v),
            "sort" => sort_str = Some(v),
            "sign" => sign_param = Some(v),
            "sign_expires" => sign_expires = v.parse().unwrap_or(900),
            "tree" => tree_param = Some(v),
            "groupBy" | "group_by" => group_by_param = Some(v),
            "agg" => agg_param = Some(v),
            _ => {}
        }
    }
    let group = parse_group_query(
        &entity,
        group_by_param.as_deref(),
        agg_param.as_deref(),
        state.dialect.name() == "postgres",
    )?;
    if group.is_some() {
        reject_group_conflicts(&include_names, tree_param.is_some(), sign_param.is_some())?;
    }
    let tree_keys = tree_param
        .as_deref()
        .map(|t| resolve_tree_param(&entity, t, &include_names))
        .transpose()?;
    if tree_keys.is_some() && limit.is_none() {
        limit = Some(TREE_DEFAULT_LIMIT);
    }

    let filter: Option<FilterNode> = filter_str.as_deref().map(parse_rsql).transpose()?;
    let sort = sort_str.as_deref().map(parse_sort).unwrap_or_default();

    // Resolve which asset columns to sign (None = all, Some(set) = named subset).
    let sign_cols: Option<HashSet<String>> = sign_param.as_deref().and_then(|s| {
        if s == "true" {
            None // sign all asset columns
        } else {
            Some(s.split(',').map(|c| to_snake_case(c.trim())).collect())
        }
    });

    // All includes needed: explicit include= names + any prefixes from dotted filter fields.
    // Resolved once so the model lock is acquired only once.
    let filter_prefix_names = collect_dotted_prefixes(filter.as_ref());
    let all_include_names: Vec<String> = {
        let mut names = include_names.clone();
        for n in &filter_prefix_names {
            if !names.contains(n) {
                names.push(n.clone());
            }
        }
        names
    };
    let resolved_all: Vec<(String, crate::config::IncludeSpec, ResolvedEntity)> =
        if !all_include_names.is_empty() {
            // Build (or fetch cached) cross-package index before taking the model lock — it does
            // async DB work and the model guard is a std::sync::RwLock that must not be held across
            // an await.
            let xpkg = get_or_build_cross_package_index(&state, ctx.config_pool()).await?;
            let model = state
                .model
                .read()
                .map_err(|_| AppError::BadRequest("state lock".into()))?;
            resolve_includes(&model, &entity, &all_include_names, Some(&xpkg))?
        } else {
            Vec::new()
        };

    // filter_includes = all resolved (for EXISTS generation on dotted filters)
    let filter_include_selects: Vec<IncludeSelect> = resolved_all
        .iter()
        .map(|(name, spec, related)| IncludeSelect {
            name: name.as_str(),
            direction: spec.direction.clone(),
            related,
            our_key: spec.our_key_column.as_str(),
            their_key: spec.their_key_column.as_str(),
        })
        .collect();

    // data includes = only those explicitly requested via include= param (scalar subqueries)
    let resolved_data: Vec<_> = resolved_all
        .iter()
        .filter(|(name, _, _)| include_names.contains(name))
        .cloned()
        .collect();

    let ext_registry = load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await?;

    if let Some(group) = &group {
        let sort = group.resolve_sort(&sort)?;
        let rows = CrudService::list_grouped(
            &mut executor,
            &entity,
            group,
            filter.as_ref(),
            &sort,
            limit,
            offset,
            &filter_include_selects,
            schema_override,
            state.dialect.as_ref(),
            ext_registry.as_ref(),
        )
        .await?;
        return Ok(grouped_response(rows));
    }

    let mut rows = if include_names.is_empty() {
        CrudService::list(
            &mut executor,
            &entity,
            filter.as_ref(),
            &sort,
            limit,
            offset,
            &filter_include_selects,
            schema_override,
            state.dialect.as_ref(),
            ext_registry.as_ref(),
        )
        .await?
    } else {
        let data_include_selects: Vec<IncludeSelect> = resolved_data
            .iter()
            .map(|(name, spec, related)| IncludeSelect {
                name: name.as_str(),
                direction: spec.direction.clone(),
                related,
                our_key: spec.our_key_column.as_str(),
                their_key: spec.their_key_column.as_str(),
            })
            .collect();
        let mut rows = CrudService::list_with_includes(
            &mut executor,
            &entity,
            filter.as_ref(),
            &sort,
            limit,
            offset,
            data_include_selects.as_slice(),
            &filter_include_selects,
            schema_override,
            state.dialect.as_ref(),
            ext_registry.as_ref(),
        )
        .await?;
        post_process_include_columns(&mut rows, &resolved_data);
        rows
    };
    if let Some(ref ref_col) = entity.parent_ref_column.clone() {
        enrich_with_parent_ref(&mut executor, &mut rows, &entity, ref_col, schema_override).await?;
    }
    for row in &mut rows {
        strip_sensitive_columns(row, &entity.sensitive_columns);
        value_keys_to_camel_case(row);
    }

    // Presign asset columns when ?sign= is present.
    if sign_param.is_some() {
        for row in &mut rows {
            sign_row_assets(&state, &entity, row, &sign_cols, sign_expires).await?;
        }
    }

    // meta.count stays the number of rows fetched (every node), not the number of roots.
    let count = rows.len() as u64;
    if let Some((pk_key, parent_key)) = &tree_keys {
        rows = build_tree(rows, pk_key, parent_key);
    }
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessMany {
            data: rows,
            meta: crate::response::MetaCount { count },
        }),
    ))
}

pub async fn create(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path(path_segment): Path<String>,
    request: Request,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let tenant_id_str = tenant_id_opt.as_deref().unwrap_or("").to_string();
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "create") {
        return Err(AppError::BadRequest("create not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    require_storage_for_assets(&state, &entity)?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "post",
    )
    .await?;

    // Dispatch by Content-Type: multipart for file uploads, JSON for everything else.
    let is_multipart = request
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.contains("multipart/form-data"))
        .unwrap_or(false);

    let mut body;
    if is_multipart {
        let multipart = axum::extract::Multipart::from_request(request, &state)
            .await
            .map_err(|e| AppError::BadRequest(e.to_string()))?;
        let (text_fields, files) = parse_multipart(multipart).await?;
        body = hashmap_keys_to_snake_case(&text_fields);
        process_asset_uploads(&state, &entity, &tenant_id_str, &mut body, files).await?;
    } else {
        let Json(json_body) = Json::<Value>::from_request(request, &state)
            .await
            .map_err(|e| AppError::BadRequest(e.to_string()))?;
        body = hashmap_keys_to_snake_case(&body_to_map(json_body)?);
        process_json_asset_fields(&state, &entity, &tenant_id_str, &mut body).await?;
    }

    RequestValidator::normalize(&mut body, &entity.validation);
    RequestValidator::validate(&body, &entity.validation)?;
    if let Some(reg) = load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await? {
        validate_extensible_fields(&body, &entity, &reg, ValidateMode::Full)?;
    }
    let mut row = CrudService::create(
        &mut executor,
        &entity,
        &body,
        schema_override,
        ctx.rls_tenant_id(),
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;
    // Commit the RLS transaction before shaping the response / spawning events.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    let raw_row = row.clone();
    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);
    if let Some(client) = &state.event_client {
        let include_ctx = build_event_include_ctx(&state, &ctx, &entity, &raw_row, None).await;
        crate::events::spawn_events_with(
            std::sync::Arc::clone(client),
            &entity,
            "create",
            raw_row,
            row.clone(),
            tenant_id_str,
            None,
            include_ctx,
        );
    }
    Ok((
        axum::http::StatusCode::CREATED,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

/// Insert a parent row and its FK-children atomically in one transaction.
///
/// Body shape: `{ "data": { ...parent... }, "include": { "<name>": <child|children> } }`
/// where `<name>` is an include name (the related entity's `path_segment`, identical to the
/// `?include=` query param) and the value is either a single object (one child) or an array
/// (many). Each child's FK column is filled with the new parent's id automatically. Only
/// to-many includes (FK in the child table) are supported; to-one references must be passed
/// as an id inside `data`. Any failure rolls the whole transaction back.
pub async fn create_graph(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path(path_segment): Path<String>,
    Json(body): Json<Value>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let tenant_id_str = tenant_id_opt.as_deref().unwrap_or("").to_string();
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;

    // Resolve the parent entity and authorize.
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;
    if !entity.operations.iter().any(|o| o == "create_graph") {
        return Err(AppError::BadRequest("create_graph not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    require_storage_for_assets(&state, &entity)?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "post",
    )
    .await?;

    // Top-level body must be an object with "data" and an optional "include".
    let mut top = match body {
        Value::Object(m) => m,
        _ => {
            return Err(AppError::BadRequest(
                "body must be a JSON object with 'data' and optional 'include'".into(),
            ))
        }
    };
    let data_val = top
        .remove("data")
        .ok_or_else(|| AppError::BadRequest("missing 'data' object".into()))?;
    let include_val = top.remove("include");
    if let Some((k, _)) = top.into_iter().next() {
        return Err(AppError::BadRequest(format!(
            "unknown field '{}' (expected only 'data' and 'include')",
            k
        )));
    }

    // Validate the parent record (full semantics — all required fields enforced).
    let mut parent_body = hashmap_keys_to_snake_case(&body_to_map(data_val)?);
    process_json_asset_fields(&state, &entity, &tenant_id_str, &mut parent_body).await?;
    RequestValidator::normalize(&mut parent_body, &entity.validation);
    RequestValidator::validate(&parent_body, &entity.validation)?;
    if let Some(reg) = load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await? {
        validate_extensible_fields(&parent_body, &entity, &reg, ValidateMode::Full)?;
    }

    // Build and validate child groups. `singles[i]` records whether include i was sent as a
    // single object (so the response mirrors the request shape).
    let mut svc_children: Vec<crate::service::GraphChild> = Vec::new();
    let mut singles: Vec<bool> = Vec::new();
    if let Some(inc) = include_val {
        let inc_map = match inc {
            Value::Object(m) => m,
            _ => return Err(AppError::BadRequest("'include' must be an object".into())),
        };
        for (name, value) in inc_map {
            // Resolve the include name the same way the ?include= query param does.
            let (spec, child_entity) = {
                let model = state
                    .model
                    .read()
                    .map_err(|_| AppError::BadRequest("state lock".into()))?;
                let resolved =
                    resolve_includes(&model, &entity, std::slice::from_ref(&name), None)?;
                let (_, spec, child) = resolved.into_iter().next().unwrap();
                (spec, child)
            };
            // v1: only to-many (FK-in-child) relationships can be created inline.
            if !matches!(spec.direction, IncludeDirection::ToMany) {
                return Err(AppError::BadRequest(format!(
                    "include '{}' is a to-one reference; set its id in 'data' instead of nesting it",
                    name
                )));
            }
            if !child_entity.operations.iter().any(|o| o == "create") {
                return Err(AppError::BadRequest(format!(
                    "create not allowed on '{}'",
                    name
                )));
            }
            // Authorize the child entity independently — having `post` on the parent does not
            // grant the right to insert into a related table.
            crate::authrs::check_entity_permission_opt(
                &state.authrs_client,
                tenant_id_opt.as_deref(),
                user_id_opt.as_deref(),
                &child_entity,
                "post",
            )
            .await?;
            // Object => single child; array => many.
            let (raw_bodies, single) = match value {
                Value::Array(arr) => (arr, false),
                obj @ Value::Object(_) => (vec![obj], true),
                _ => {
                    return Err(AppError::BadRequest(format!(
                        "include '{}' must be an object or array",
                        name
                    )))
                }
            };
            // The FK column is managed by the relationship; validating it as required would
            // fail (we inject it only after the parent is inserted), so exclude it here.
            let mut child_validation = child_entity.validation.clone();
            child_validation.remove(&spec.their_key_column);
            let child_reg =
                load_extensible_registry(&state, &child_entity, tenant_id_opt.as_deref()).await?;
            let mut bodies = Vec::with_capacity(raw_bodies.len());
            for (idx, rb) in raw_bodies.into_iter().enumerate() {
                let mut cb = hashmap_keys_to_snake_case(&body_to_map(rb)?);
                if cb.contains_key(&spec.their_key_column) {
                    return Err(AppError::BadRequest(format!(
                        "include '{}'[{}]: field '{}' is set automatically from the parent and must be omitted",
                        name, idx, spec.their_key_column
                    )));
                }
                process_json_asset_fields(&state, &child_entity, &tenant_id_str, &mut cb).await?;
                RequestValidator::normalize(&mut cb, &child_validation);
                RequestValidator::validate(&cb, &child_validation)?;
                if let Some(ref reg) = child_reg {
                    validate_extensible_fields(&cb, &child_entity, reg, ValidateMode::Full)?;
                }
                bodies.push(cb);
            }
            svc_children.push((spec, child_entity, bodies));
            singles.push(single);
        }
    }

    // RLS strategy needs the SET LOCAL statement run inside the transaction; pool passes None.
    let set_local = match &ctx {
        TenantContext::Rls { tenant_id, .. } => state.dialect.set_tenant_session_sql(tenant_id),
        TenantContext::Pool { .. } => None,
    };

    let (mut parent_row, child_map) = CrudService::create_graph(
        ctx.migration_pool(),
        &entity,
        &parent_body,
        &svc_children,
        ctx.schema_override(),
        ctx.rls_tenant_id(),
        set_local.as_deref(),
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;

    // Fire create events for the parent and every child before reshaping the response.
    if let Some(client) = &state.event_client {
        let raw_parent = parent_row.clone();
        let mut api_parent = parent_row.clone();
        strip_sensitive_columns(&mut api_parent, &entity.sensitive_columns);
        value_keys_to_camel_case(&mut api_parent);
        let parent_ctx = build_event_include_ctx(&state, &ctx, &entity, &raw_parent, None).await;
        crate::events::spawn_events_with(
            std::sync::Arc::clone(client),
            &entity,
            "create",
            raw_parent,
            api_parent,
            tenant_id_str.clone(),
            None,
            parent_ctx,
        );
        for (spec, child_entity, _) in &svc_children {
            if let Some(rows) = child_map.get(&spec.name) {
                for raw_child in rows {
                    let mut api_child = raw_child.clone();
                    strip_sensitive_columns(&mut api_child, &child_entity.sensitive_columns);
                    value_keys_to_camel_case(&mut api_child);
                    // Per child row: cheap no-op unless the child entity's own triggers ask for
                    // includes, in which case each child needs its own pk to expand from.
                    let child_ctx =
                        build_event_include_ctx(&state, &ctx, child_entity, raw_child, None).await;
                    crate::events::spawn_events_with(
                        std::sync::Arc::clone(client),
                        child_entity,
                        "create",
                        raw_child.clone(),
                        api_child,
                        tenant_id_str.clone(),
                        None,
                        child_ctx,
                    );
                }
            }
        }
    }

    // Attach children (still snake_case) under their include name, stripping each child's own
    // sensitive columns first. Then strip the parent's sensitive columns and camelCase the whole
    // tree once — so the include key and nested keys are camelCased exactly like a GET response.
    if let Value::Object(parent_obj) = &mut parent_row {
        for ((spec, child_entity, _), single) in svc_children.iter().zip(singles.iter()) {
            let mut rows = child_map.get(&spec.name).cloned().unwrap_or_default();
            for r in &mut rows {
                strip_sensitive_columns(r, &child_entity.sensitive_columns);
            }
            let value = if *single {
                rows.into_iter().next().unwrap_or(Value::Null)
            } else {
                Value::Array(rows)
            };
            parent_obj.insert(spec.name.clone(), value);
        }
    }
    strip_sensitive_columns(&mut parent_row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut parent_row);

    Ok((
        axum::http::StatusCode::CREATED,
        Json(crate::response::SuccessOne {
            data: parent_row,
            meta: None,
        }),
    ))
}

pub async fn read(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((path_segment, id_str)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "read") {
        return Err(AppError::BadRequest("read not allowed".into()));
    }
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "get",
    )
    .await?;
    let id = parse_id(&id_str, &entity.pk_type)?;
    let mut row = CrudService::read(
        &mut executor,
        &entity,
        &id,
        schema_override,
        state.dialect.as_ref(),
    )
    .await?
    .ok_or_else(|| AppError::NotFound(id_str))?;
    let include_names: Vec<String> = params
        .get("include")
        .map(|s| {
            s.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    if !include_names.is_empty() {
        let xpkg = get_or_build_cross_package_index(&state, ctx.config_pool()).await?;
        let resolved = {
            let model = state
                .model
                .read()
                .map_err(|_| AppError::BadRequest("state lock".into()))?;
            resolve_includes(&model, &entity, &include_names, Some(&xpkg))?
        };
        let mut rows = [row];
        attach_includes(
            &mut executor,
            schema_override,
            &entity,
            &mut rows,
            &resolved,
            state.dialect.as_ref(),
        )
        .await?;
        row = rows[0].clone();
    }
    if let Some(ref ref_col) = entity.parent_ref_column.clone() {
        let mut rows = [row];
        enrich_with_parent_ref(&mut executor, &mut rows, &entity, ref_col, schema_override).await?;
        row = rows.into_iter().next().unwrap();
    }
    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);

    // Presign asset columns when ?sign= is present.
    let sign_param = params.get("sign").cloned();
    if sign_param.is_some() {
        let sign_expires: u64 = params
            .get("sign_expires")
            .and_then(|s| s.parse().ok())
            .unwrap_or(900);
        let sign_cols: Option<HashSet<String>> = sign_param.as_deref().and_then(|s| {
            if s == "true" {
                None
            } else {
                Some(s.split(',').map(|c| to_snake_case(c.trim())).collect())
            }
        });
        sign_row_assets(&state, &entity, &mut row, &sign_cols, sign_expires).await?;
    }

    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

pub async fn update(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((path_segment, id_str)): Path<(String, String)>,
    request: Request,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let tenant_id_str = tenant_id_opt.as_deref().unwrap_or("").to_string();
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "update") {
        return Err(AppError::BadRequest("update not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    require_storage_for_assets(&state, &entity)?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "patch",
    )
    .await?;
    let id = parse_id(&id_str, &entity.pk_type)?;

    let is_multipart = request
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.contains("multipart/form-data"))
        .unwrap_or(false);

    let mut body;
    if is_multipart {
        let multipart = axum::extract::Multipart::from_request(request, &state)
            .await
            .map_err(|e| AppError::BadRequest(e.to_string()))?;
        let (text_fields, files) = parse_multipart(multipart).await?;
        body = hashmap_keys_to_snake_case(&text_fields);
        process_asset_uploads(&state, &entity, &tenant_id_str, &mut body, files).await?;
    } else {
        let Json(json_body) = Json::<Value>::from_request(request, &state)
            .await
            .map_err(|e| AppError::BadRequest(e.to_string()))?;
        body = hashmap_keys_to_snake_case(&body_to_map(json_body)?);
        process_json_asset_fields(&state, &entity, &tenant_id_str, &mut body).await?;
    }

    RequestValidator::normalize(&mut body, &entity.validation);
    RequestValidator::validate_partial(&body, &entity.validation)?;
    if let Some(reg) = load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await? {
        validate_extensible_fields(&body, &entity, &reg, ValidateMode::Partial)?;
    }

    // Pre-fetch the current DB row when needed:
    //   • entity has asset columns + storage configured → hard-delete dropped files after update
    //   • update/archive event triggers → emit the `previous` snapshot in the event context and
    //     detect genuine `changed_to` field transitions
    let entity_has_assets = entity.columns.iter().any(|c| c.is_asset);
    let needs_pre_read = (entity_has_assets && state.storage.is_some())
        || (state.event_client.is_some()
            && entity
                .events
                .iter()
                .any(|e| e.on == "update" || e.on == "archive"));
    let pre_update_row = if needs_pre_read {
        CrudService::read(
            &mut executor,
            &entity,
            &id,
            schema_override,
            state.dialect.as_ref(),
        )
        .await?
    } else {
        None
    };

    let mut row = CrudService::update(
        &mut executor,
        &entity,
        &id,
        &body,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?
    .ok_or_else(|| AppError::NotFound(id_str))?;
    // Commit the RLS transaction before post-write asset cleanup / events.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }

    // Hard-delete any asset files dropped from storage after a successful DB write.
    if let Some(ref old_row) = pre_update_row {
        if entity_has_assets {
            delete_dropped_asset_paths(&state, &entity, old_row, &body).await;
        }
    }

    let raw_row = row.clone();
    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);
    if let Some(client) = &state.event_client {
        let include_ctx = build_event_include_ctx(&state, &ctx, &entity, &raw_row, None).await;
        crate::events::spawn_events_with(
            std::sync::Arc::clone(client),
            &entity,
            "update",
            raw_row,
            row.clone(),
            tenant_id_str,
            pre_update_row,
            include_ctx,
        );
    }
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

pub async fn delete(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((path_segment, id_str)): Path<(String, String)>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "delete") {
        return Err(AppError::BadRequest("delete not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "delete",
    )
    .await?;
    let id = parse_id(&id_str, &entity.pk_type)?;
    // Prefetch the full row before deletion for event triggers and asset storage cleanup.
    let entity_has_assets = entity.columns.iter().any(|c| c.is_asset);
    let pre_delete_row = if (state.event_client.is_some() && !entity.events.is_empty())
        || (entity_has_assets && state.storage.is_some())
    {
        CrudService::read(
            &mut executor,
            &entity,
            &id,
            schema_override,
            state.dialect.as_ref(),
        )
        .await?
    } else {
        None
    };
    CrudService::delete(
        &mut executor,
        &entity,
        &id,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;
    // Commit the RLS transaction before post-delete asset cleanup / events.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }

    // Hard-delete all asset files belonging to this record after a successful DB delete.
    if let Some(ref old_row) = pre_delete_row {
        if entity_has_assets {
            delete_all_asset_paths(&state, &entity, old_row).await;
        }
    }

    if let Some(client) = &state.event_client {
        let raw_row = pre_delete_row.unwrap_or_else(|| serde_json::json!({ "id": id_str }));
        let mut api_row = raw_row.clone();
        strip_sensitive_columns(&mut api_row, &entity.sensitive_columns);
        value_keys_to_camel_case(&mut api_row);
        spawn_events(
            std::sync::Arc::clone(client),
            &entity,
            "delete",
            raw_row,
            api_row,
            tenant_id_opt.as_deref().unwrap_or("").to_string(),
            None,
        );
    }
    Ok(axum::http::StatusCode::NO_CONTENT)
}

pub async fn bulk_create(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path(path_segment): Path<String>,
    Json(body): Json<Value>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    // RLS: open a transaction (with SET LOCAL inside) so per-item SAVEPOINTs work; committed below.
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;
    if !entity.operations.iter().any(|o| o == "bulk_create") {
        return Err(AppError::BadRequest("bulk_create not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    require_storage_for_assets(&state, &entity)?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "post",
    )
    .await?;
    let mut items: Vec<HashMap<String, Value>> = match body {
        Value::Array(arr) => {
            let mut out = Vec::new();
            for v in arr {
                out.push(hashmap_keys_to_snake_case(&body_to_map(v)?));
            }
            out
        }
        _ => return Err(AppError::BadRequest("body must be a JSON array".into())),
    };
    // Strip parentRef before validation so it doesn't trigger unknown-field errors.
    let parent_refs = if entity.parent_ref_column.is_some() {
        extract_parent_refs(&mut items)
    } else {
        vec![None; items.len()]
    };
    let mut all_errors: Vec<BulkFieldError> = Vec::new();
    for item in items.iter_mut() {
        RequestValidator::normalize(item, &entity.validation);
    }
    for (index, item) in items.iter().enumerate() {
        for (field, message) in RequestValidator::validate_collecting(item, &entity.validation) {
            all_errors.push(BulkFieldError {
                index,
                field: to_camel_case(&field),
                message,
            });
        }
    }
    // Per-item extensible-field validation (same Full semantics as the collecting validator above).
    if let Some(ref reg) =
        load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await?
    {
        for (index, item) in items.iter().enumerate() {
            if let Err(e) = validate_extensible_fields(item, &entity, reg, ValidateMode::Full) {
                all_errors.push(BulkFieldError {
                    index,
                    field: "extensibleFields".into(),
                    message: match e {
                        AppError::Validation(m) => m,
                        other => other.to_string(),
                    },
                });
            }
        }
    }
    if !all_errors.is_empty() {
        return Err(AppError::BulkValidation(all_errors));
    }
    let (mut rows, db_errs) = CrudService::bulk_create_collecting(
        &mut executor,
        &entity,
        &items,
        schema_override,
        ctx.rls_tenant_id(),
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;
    if !db_errs.is_empty() {
        return Err(AppError::BulkValidation(db_errors_to_bulk_field_errors(
            db_errs,
        )));
    }
    if let Some(ref ref_col) = entity.parent_ref_column.clone() {
        if parent_refs.iter().any(|r| r.is_some()) {
            resolve_and_update_parent_refs(
                &mut executor,
                &mut rows,
                &parent_refs,
                &entity,
                ref_col,
                schema_override,
            )
            .await?;
        }
    }
    // executor's borrow of rls_tx ends at its last use above (NLL); commit the RLS transaction.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    let raw_rows = rows.clone();
    for row in &mut rows {
        strip_sensitive_columns(row, &entity.sensitive_columns);
        value_keys_to_camel_case(row);
    }
    if let Some(client) = &state.event_client {
        let tid = tenant_id_opt.as_deref().unwrap_or("").to_string();
        // Includes are resolved once for the batch; each row then reuses that resolution
        // under its own primary key.
        let batch_ctx = match raw_rows.first() {
            Some(first) => build_event_include_ctx(&state, &ctx, &entity, first, None).await,
            None => None,
        };
        for (raw_row, api_row) in raw_rows.into_iter().zip(rows.iter().cloned()) {
            let row_ctx = event_include_ctx_for_row(batch_ctx.as_ref(), &raw_row);
            crate::events::spawn_events_with(
                std::sync::Arc::clone(client),
                &entity,
                "create",
                raw_row,
                api_row,
                tid.clone(),
                None,
                row_ctx,
            );
        }
    }
    let count = rows.len() as u64;
    Ok((
        axum::http::StatusCode::CREATED,
        Json(crate::response::SuccessMany {
            data: rows,
            meta: crate::response::MetaCount { count },
        }),
    ))
}

pub async fn bulk_update(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path(path_segment): Path<String>,
    Json(body): Json<Value>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    // RLS: open a transaction (with SET LOCAL inside) so per-item SAVEPOINTs work; committed below.
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;
    if !entity.operations.iter().any(|o| o == "bulk_update") {
        return Err(AppError::BadRequest("bulk_update not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    require_storage_for_assets(&state, &entity)?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "patch",
    )
    .await?;
    let mut items: Vec<HashMap<String, Value>> = match body {
        Value::Array(arr) => {
            let mut out = Vec::new();
            for v in arr {
                out.push(hashmap_keys_to_snake_case(&body_to_map(v)?));
            }
            out
        }
        _ => return Err(AppError::BadRequest("body must be a JSON array".into())),
    };
    let mut all_errors: Vec<BulkFieldError> = Vec::new();
    for item in items.iter_mut() {
        RequestValidator::normalize(item, &entity.validation);
    }
    for (index, item) in items.iter().enumerate() {
        for (field, message) in RequestValidator::validate_collecting(item, &entity.validation) {
            all_errors.push(BulkFieldError {
                index,
                field: to_camel_case(&field),
                message,
            });
        }
    }
    // Per-item extensible-field validation (same Full semantics as the collecting validator above).
    if let Some(ref reg) =
        load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await?
    {
        for (index, item) in items.iter().enumerate() {
            if let Err(e) = validate_extensible_fields(item, &entity, reg, ValidateMode::Full) {
                all_errors.push(BulkFieldError {
                    index,
                    field: "extensibleFields".into(),
                    message: match e {
                        AppError::Validation(m) => m,
                        other => other.to_string(),
                    },
                });
            }
        }
    }
    if !all_errors.is_empty() {
        return Err(AppError::BulkValidation(all_errors));
    }
    let (mut rows, db_errs) = CrudService::bulk_update_collecting(
        &mut executor,
        &entity,
        &items,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;
    if !db_errs.is_empty() {
        return Err(AppError::BulkValidation(db_errors_to_bulk_field_errors(
            db_errs,
        )));
    }
    // executor's borrow of rls_tx ends at its last use above (NLL); commit the RLS transaction.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    let raw_rows = rows.clone();
    for row in &mut rows {
        strip_sensitive_columns(row, &entity.sensitive_columns);
        value_keys_to_camel_case(row);
    }
    if let Some(client) = &state.event_client {
        let tid = tenant_id_opt.as_deref().unwrap_or("").to_string();
        // Includes are resolved once for the batch; each row then reuses that resolution
        // under its own primary key.
        let batch_ctx = match raw_rows.first() {
            Some(first) => build_event_include_ctx(&state, &ctx, &entity, first, None).await,
            None => None,
        };
        for (raw_row, api_row) in raw_rows.into_iter().zip(rows.iter().cloned()) {
            // bulk_update doesn't pre-fetch old rows; changed_to checks post-update value only.
            let row_ctx = event_include_ctx_for_row(batch_ctx.as_ref(), &raw_row);
            crate::events::spawn_events_with(
                std::sync::Arc::clone(client),
                &entity,
                "update",
                raw_row,
                api_row,
                tid.clone(),
                None,
                row_ctx,
            );
        }
    }
    let count = rows.len() as u64;
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessMany {
            data: rows,
            meta: crate::response::MetaCount { count },
        }),
    ))
}

pub async fn bulk_delete(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path(path_segment): Path<String>,
    Json(body): Json<Value>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    // RLS: open a transaction (with SET LOCAL inside) so per-item SAVEPOINTs work; committed below.
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;
    if !entity.operations.iter().any(|o| o == "bulk_delete") {
        return Err(AppError::BadRequest("bulk_delete not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "delete",
    )
    .await?;
    let ids = parse_bulk_delete_ids(body, &entity.pk_type)?;
    let (deleted_rows, db_errs) = CrudService::bulk_delete_collecting(
        &mut executor,
        &entity,
        &ids,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;
    if !db_errs.is_empty() {
        return Err(AppError::BulkValidation(db_errors_to_bulk_field_errors(
            db_errs,
        )));
    }
    // executor's borrow of rls_tx ends at its last use above (NLL); commit the RLS transaction.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    finish_bulk_delete(&state, &entity, deleted_rows, tenant_id_opt.as_deref()).await
}

/// Post-commit work shared by `bulk_delete` and `bulk_delete_package`: hard-delete asset files for
/// each removed row, fire `delete` events, and return the stripped/camelCased rows with a count.
async fn finish_bulk_delete(
    state: &AppState,
    entity: &ResolvedEntity,
    deleted_rows: Vec<Value>,
    tenant_id: Option<&str>,
) -> Result<
    (
        axum::http::StatusCode,
        Json<crate::response::SuccessMany<Value>>,
    ),
    AppError,
> {
    // Hard-delete all asset files belonging to each removed record (uses RETURNING * rows).
    let entity_has_assets = entity.columns.iter().any(|c| c.is_asset);
    if entity_has_assets {
        for raw_row in &deleted_rows {
            delete_all_asset_paths(state, entity, raw_row).await;
        }
    }
    if let Some(client) = &state.event_client {
        let tid = tenant_id.unwrap_or("").to_string();
        for raw_row in deleted_rows.iter().cloned() {
            let mut api_row = raw_row.clone();
            strip_sensitive_columns(&mut api_row, &entity.sensitive_columns);
            value_keys_to_camel_case(&mut api_row);
            spawn_events(
                std::sync::Arc::clone(client),
                entity,
                "delete",
                raw_row,
                api_row,
                tid.clone(),
                None,
            );
        }
    }
    let mut rows = deleted_rows;
    for row in &mut rows {
        strip_sensitive_columns(row, &entity.sensitive_columns);
        value_keys_to_camel_case(row);
    }
    let count = rows.len() as u64;
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessMany {
            data: rows,
            meta: crate::response::MetaCount { count },
        }),
    ))
}

// ---- Package-scoped handlers: /api/v1/package/:package_id/:path_segment ----

pub async fn list_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;
    if !entity.operations.iter().any(|o| o == "read") {
        return Err(AppError::BadRequest("read not allowed".into()));
    }
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "get",
    )
    .await?;
    let mut limit: Option<u32> = None;
    let mut offset: Option<u32> = None;
    let mut include_names: Vec<String> = Vec::new();
    let mut filter_str: Option<String> = None;
    let mut sort_str: Option<String> = None;
    let mut sign_param: Option<String> = None;
    let mut sign_expires: u64 = 900;
    let mut tree_param: Option<String> = None;
    let mut group_by_param: Option<String> = None;
    let mut agg_param: Option<String> = None;
    for (k, v) in params {
        match k.as_str() {
            "limit" => limit = v.parse().ok(),
            "offset" => offset = v.parse().ok(),
            "include" => {
                include_names = v
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            }
            "q" => filter_str = Some(v),
            "sort" => sort_str = Some(v),
            "sign" => sign_param = Some(v),
            "sign_expires" => sign_expires = v.parse().unwrap_or(900),
            "tree" => tree_param = Some(v),
            "groupBy" | "group_by" => group_by_param = Some(v),
            "agg" => agg_param = Some(v),
            _ => {}
        }
    }
    let group = parse_group_query(
        &entity,
        group_by_param.as_deref(),
        agg_param.as_deref(),
        state.dialect.name() == "postgres",
    )?;
    if group.is_some() {
        reject_group_conflicts(&include_names, tree_param.is_some(), sign_param.is_some())?;
    }
    let tree_keys = tree_param
        .as_deref()
        .map(|t| resolve_tree_param(&entity, t, &include_names))
        .transpose()?;
    if tree_keys.is_some() && limit.is_none() {
        limit = Some(TREE_DEFAULT_LIMIT);
    }
    let sign_cols: Option<HashSet<String>> = sign_param.as_deref().and_then(|s| {
        if s == "true" {
            None
        } else {
            Some(s.split(',').map(|c| to_snake_case(c.trim())).collect())
        }
    });
    let filter: Option<FilterNode> = filter_str.as_deref().map(parse_rsql).transpose()?;
    let sort = sort_str.as_deref().map(parse_sort).unwrap_or_default();

    let filter_prefix_names = collect_dotted_prefixes(filter.as_ref());
    let all_include_names: Vec<String> = {
        let mut names = include_names.clone();
        for n in &filter_prefix_names {
            if !names.contains(n) {
                names.push(n.clone());
            }
        }
        names
    };
    let resolved_all: Vec<(String, crate::config::IncludeSpec, ResolvedEntity)> =
        if !all_include_names.is_empty() {
            let xpkg = get_or_build_cross_package_index(&state, ctx.config_pool()).await?;
            resolve_includes(&model, &entity, &all_include_names, Some(&xpkg))?
        } else {
            Vec::new()
        };
    let filter_include_selects: Vec<IncludeSelect> = resolved_all
        .iter()
        .map(|(name, spec, related)| IncludeSelect {
            name: name.as_str(),
            direction: spec.direction.clone(),
            related,
            our_key: spec.our_key_column.as_str(),
            their_key: spec.their_key_column.as_str(),
        })
        .collect();
    let resolved_data: Vec<_> = resolved_all
        .iter()
        .filter(|(name, _, _)| include_names.contains(name))
        .cloned()
        .collect();

    let ext_registry = load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await?;

    if let Some(group) = &group {
        let sort = group.resolve_sort(&sort)?;
        let rows = CrudService::list_grouped(
            &mut executor,
            &entity,
            group,
            filter.as_ref(),
            &sort,
            limit,
            offset,
            &filter_include_selects,
            schema_override,
            state.dialect.as_ref(),
            ext_registry.as_ref(),
        )
        .await?;
        return Ok(grouped_response(rows));
    }

    let mut rows = if include_names.is_empty() {
        CrudService::list(
            &mut executor,
            &entity,
            filter.as_ref(),
            &sort,
            limit,
            offset,
            &filter_include_selects,
            schema_override,
            state.dialect.as_ref(),
            ext_registry.as_ref(),
        )
        .await?
    } else {
        let data_include_selects: Vec<IncludeSelect> = resolved_data
            .iter()
            .map(|(name, spec, related)| IncludeSelect {
                name: name.as_str(),
                direction: spec.direction.clone(),
                related,
                our_key: spec.our_key_column.as_str(),
                their_key: spec.their_key_column.as_str(),
            })
            .collect();
        let mut rows = CrudService::list_with_includes(
            &mut executor,
            &entity,
            filter.as_ref(),
            &sort,
            limit,
            offset,
            data_include_selects.as_slice(),
            &filter_include_selects,
            schema_override,
            state.dialect.as_ref(),
            ext_registry.as_ref(),
        )
        .await?;
        post_process_include_columns(&mut rows, &resolved_data);
        rows
    };
    if let Some(ref ref_col) = entity.parent_ref_column.clone() {
        enrich_with_parent_ref(&mut executor, &mut rows, &entity, ref_col, schema_override).await?;
    }
    for row in &mut rows {
        strip_sensitive_columns(row, &entity.sensitive_columns);
        value_keys_to_camel_case(row);
    }
    if sign_param.is_some() {
        for row in &mut rows {
            sign_row_assets(&state, &entity, row, &sign_cols, sign_expires).await?;
        }
    }
    // meta.count stays the number of rows fetched (every node), not the number of roots.
    let count = rows.len() as u64;
    if let Some((pk_key, parent_key)) = &tree_keys {
        rows = build_tree(rows, pk_key, parent_key);
    }
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessMany {
            data: rows,
            meta: crate::response::MetaCount { count },
        }),
    ))
}

pub async fn create_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment)): Path<(String, String)>,
    request: Request,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let tenant_id_str = tenant_id_opt.as_deref().unwrap_or("").to_string();
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "create") {
        return Err(AppError::BadRequest("create not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    require_storage_for_assets(&state, &entity)?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "post",
    )
    .await?;

    let is_multipart = request
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.contains("multipart/form-data"))
        .unwrap_or(false);

    let mut body;
    if is_multipart {
        let multipart = axum::extract::Multipart::from_request(request, &state)
            .await
            .map_err(|e| AppError::BadRequest(e.to_string()))?;
        let (text_fields, files) = parse_multipart(multipart).await?;
        body = hashmap_keys_to_snake_case(&text_fields);
        process_asset_uploads(&state, &entity, &tenant_id_str, &mut body, files).await?;
    } else {
        let Json(json_body) = Json::<Value>::from_request(request, &state)
            .await
            .map_err(|e| AppError::BadRequest(e.to_string()))?;
        body = hashmap_keys_to_snake_case(&body_to_map(json_body)?);
        process_json_asset_fields(&state, &entity, &tenant_id_str, &mut body).await?;
    }

    RequestValidator::normalize(&mut body, &entity.validation);
    RequestValidator::validate(&body, &entity.validation)?;
    if let Some(reg) = load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await? {
        validate_extensible_fields(&body, &entity, &reg, ValidateMode::Full)?;
    }
    let mut row = CrudService::create(
        &mut executor,
        &entity,
        &body,
        schema_override,
        ctx.rls_tenant_id(),
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;
    // Commit the RLS transaction before shaping the response / spawning events.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    let raw_row = row.clone();
    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);
    if let Some(client) = &state.event_client {
        let include_ctx =
            build_event_include_ctx(&state, &ctx, &entity, &raw_row, Some(&model)).await;
        crate::events::spawn_events_with(
            std::sync::Arc::clone(client),
            &entity,
            "create",
            raw_row,
            row.clone(),
            tenant_id_str,
            None,
            include_ctx,
        );
    }
    Ok((
        axum::http::StatusCode::CREATED,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

/// Package-scoped variant of [`create_graph`]: insert a parent row and its FK-children
/// atomically, resolving entities and includes against the given package's model. Same body
/// shape, same to-many-only restriction, and the same per-entity authorization — both the
/// parent and every child entity are independently authorized for `post`.
pub async fn create_graph_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let tenant_id_str = tenant_id_opt.as_deref().unwrap_or("").to_string();
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;

    // Resolve the parent entity (from the package model) and authorize.
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;
    if !entity.operations.iter().any(|o| o == "create_graph") {
        return Err(AppError::BadRequest("create_graph not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    require_storage_for_assets(&state, &entity)?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "post",
    )
    .await?;

    // Top-level body must be an object with "data" and an optional "include".
    let mut top = match body {
        Value::Object(m) => m,
        _ => {
            return Err(AppError::BadRequest(
                "body must be a JSON object with 'data' and optional 'include'".into(),
            ))
        }
    };
    let data_val = top
        .remove("data")
        .ok_or_else(|| AppError::BadRequest("missing 'data' object".into()))?;
    let include_val = top.remove("include");
    if let Some((k, _)) = top.into_iter().next() {
        return Err(AppError::BadRequest(format!(
            "unknown field '{}' (expected only 'data' and 'include')",
            k
        )));
    }

    // Validate the parent record (full semantics — all required fields enforced).
    let mut parent_body = hashmap_keys_to_snake_case(&body_to_map(data_val)?);
    process_json_asset_fields(&state, &entity, &tenant_id_str, &mut parent_body).await?;
    RequestValidator::normalize(&mut parent_body, &entity.validation);
    RequestValidator::validate(&parent_body, &entity.validation)?;
    if let Some(reg) = load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await? {
        validate_extensible_fields(&parent_body, &entity, &reg, ValidateMode::Full)?;
    }

    // Build and validate child groups. `singles[i]` records whether include i was sent as a
    // single object (so the response mirrors the request shape).
    let mut svc_children: Vec<crate::service::GraphChild> = Vec::new();
    let mut singles: Vec<bool> = Vec::new();
    if let Some(inc) = include_val {
        let inc_map = match inc {
            Value::Object(m) => m,
            _ => return Err(AppError::BadRequest("'include' must be an object".into())),
        };
        for (name, value) in inc_map {
            // Resolve the include name against the package model (same as ?include=).
            let (spec, child_entity) = {
                let resolved =
                    resolve_includes(&model, &entity, std::slice::from_ref(&name), None)?;
                let (_, spec, child) = resolved.into_iter().next().unwrap();
                (spec, child)
            };
            // v1: only to-many (FK-in-child) relationships can be created inline.
            if !matches!(spec.direction, IncludeDirection::ToMany) {
                return Err(AppError::BadRequest(format!(
                    "include '{}' is a to-one reference; set its id in 'data' instead of nesting it",
                    name
                )));
            }
            if !child_entity.operations.iter().any(|o| o == "create") {
                return Err(AppError::BadRequest(format!(
                    "create not allowed on '{}'",
                    name
                )));
            }
            // Authorize the child entity independently — having `post` on the parent does not
            // grant the right to insert into a related table.
            crate::authrs::check_entity_permission_opt(
                &state.authrs_client,
                tenant_id_opt.as_deref(),
                user_id_opt.as_deref(),
                &child_entity,
                "post",
            )
            .await?;
            // Object => single child; array => many.
            let (raw_bodies, single) = match value {
                Value::Array(arr) => (arr, false),
                obj @ Value::Object(_) => (vec![obj], true),
                _ => {
                    return Err(AppError::BadRequest(format!(
                        "include '{}' must be an object or array",
                        name
                    )))
                }
            };
            // The FK column is managed by the relationship; validating it as required would
            // fail (we inject it only after the parent is inserted), so exclude it here.
            let mut child_validation = child_entity.validation.clone();
            child_validation.remove(&spec.their_key_column);
            let child_reg =
                load_extensible_registry(&state, &child_entity, tenant_id_opt.as_deref()).await?;
            let mut bodies = Vec::with_capacity(raw_bodies.len());
            for (idx, rb) in raw_bodies.into_iter().enumerate() {
                let mut cb = hashmap_keys_to_snake_case(&body_to_map(rb)?);
                if cb.contains_key(&spec.their_key_column) {
                    return Err(AppError::BadRequest(format!(
                        "include '{}'[{}]: field '{}' is set automatically from the parent and must be omitted",
                        name, idx, spec.their_key_column
                    )));
                }
                process_json_asset_fields(&state, &child_entity, &tenant_id_str, &mut cb).await?;
                RequestValidator::normalize(&mut cb, &child_validation);
                RequestValidator::validate(&cb, &child_validation)?;
                if let Some(ref reg) = child_reg {
                    validate_extensible_fields(&cb, &child_entity, reg, ValidateMode::Full)?;
                }
                bodies.push(cb);
            }
            svc_children.push((spec, child_entity, bodies));
            singles.push(single);
        }
    }

    // RLS strategy needs the SET LOCAL statement run inside the transaction; pool passes None.
    let set_local = match &ctx {
        TenantContext::Rls { tenant_id, .. } => state.dialect.set_tenant_session_sql(tenant_id),
        TenantContext::Pool { .. } => None,
    };

    let (mut parent_row, child_map) = CrudService::create_graph(
        ctx.migration_pool(),
        &entity,
        &parent_body,
        &svc_children,
        ctx.schema_override(),
        ctx.rls_tenant_id(),
        set_local.as_deref(),
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;

    // Fire create events for the parent and every child before reshaping the response.
    if let Some(client) = &state.event_client {
        let raw_parent = parent_row.clone();
        let mut api_parent = parent_row.clone();
        strip_sensitive_columns(&mut api_parent, &entity.sensitive_columns);
        value_keys_to_camel_case(&mut api_parent);
        let parent_ctx =
            build_event_include_ctx(&state, &ctx, &entity, &raw_parent, Some(&model)).await;
        crate::events::spawn_events_with(
            std::sync::Arc::clone(client),
            &entity,
            "create",
            raw_parent,
            api_parent,
            tenant_id_str.clone(),
            None,
            parent_ctx,
        );
        for (spec, child_entity, _) in &svc_children {
            if let Some(rows) = child_map.get(&spec.name) {
                for raw_child in rows {
                    let mut api_child = raw_child.clone();
                    strip_sensitive_columns(&mut api_child, &child_entity.sensitive_columns);
                    value_keys_to_camel_case(&mut api_child);
                    // Per child row: cheap no-op unless the child entity's own triggers ask for
                    // includes, in which case each child needs its own pk to expand from.
                    let child_ctx = build_event_include_ctx(
                        &state,
                        &ctx,
                        child_entity,
                        raw_child,
                        Some(&model),
                    )
                    .await;
                    crate::events::spawn_events_with(
                        std::sync::Arc::clone(client),
                        child_entity,
                        "create",
                        raw_child.clone(),
                        api_child,
                        tenant_id_str.clone(),
                        None,
                        child_ctx,
                    );
                }
            }
        }
    }

    // Attach children (still snake_case) under their include name, stripping each child's own
    // sensitive columns first. Then strip the parent's sensitive columns and camelCase the whole
    // tree once — so the include key and nested keys are camelCased exactly like a GET response.
    if let Value::Object(parent_obj) = &mut parent_row {
        for ((spec, child_entity, _), single) in svc_children.iter().zip(singles.iter()) {
            let mut rows = child_map.get(&spec.name).cloned().unwrap_or_default();
            for r in &mut rows {
                strip_sensitive_columns(r, &child_entity.sensitive_columns);
            }
            let value = if *single {
                rows.into_iter().next().unwrap_or(Value::Null)
            } else {
                Value::Array(rows)
            };
            parent_obj.insert(spec.name.clone(), value);
        }
    }
    strip_sensitive_columns(&mut parent_row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut parent_row);

    Ok((
        axum::http::StatusCode::CREATED,
        Json(crate::response::SuccessOne {
            data: parent_row,
            meta: None,
        }),
    ))
}

pub async fn read_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment, id_str)): Path<(String, String, String)>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "read") {
        return Err(AppError::BadRequest("read not allowed".into()));
    }
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "get",
    )
    .await?;
    let id = parse_id(&id_str, &entity.pk_type)?;
    let mut row = CrudService::read(
        &mut executor,
        &entity,
        &id,
        schema_override,
        state.dialect.as_ref(),
    )
    .await?
    .ok_or_else(|| AppError::NotFound(id_str.clone()))?;
    let include_names: Vec<String> = params
        .get("include")
        .map(|s| {
            s.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    if !include_names.is_empty() {
        let xpkg = get_or_build_cross_package_index(&state, ctx.config_pool()).await?;
        let resolved = resolve_includes(&model, &entity, &include_names, Some(&xpkg))?;
        let mut rows = [row];
        attach_includes(
            &mut executor,
            schema_override,
            &entity,
            &mut rows,
            &resolved,
            state.dialect.as_ref(),
        )
        .await?;
        row = rows[0].clone();
    }
    if let Some(ref ref_col) = entity.parent_ref_column.clone() {
        let mut rows = [row];
        enrich_with_parent_ref(&mut executor, &mut rows, &entity, ref_col, schema_override).await?;
        row = rows.into_iter().next().unwrap();
    }
    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);

    let sign_param = params.get("sign").cloned();
    if sign_param.is_some() {
        let sign_expires: u64 = params
            .get("sign_expires")
            .and_then(|s| s.parse().ok())
            .unwrap_or(900);
        let sign_cols: Option<HashSet<String>> = sign_param.as_deref().and_then(|s| {
            if s == "true" {
                None
            } else {
                Some(s.split(',').map(|c| to_snake_case(c.trim())).collect())
            }
        });
        sign_row_assets(&state, &entity, &mut row, &sign_cols, sign_expires).await?;
    }

    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

pub async fn update_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment, id_str)): Path<(String, String, String)>,
    request: Request,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let tenant_id_str = tenant_id_opt.as_deref().unwrap_or("").to_string();
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "update") {
        return Err(AppError::BadRequest("update not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    require_storage_for_assets(&state, &entity)?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "patch",
    )
    .await?;
    let id = parse_id(&id_str, &entity.pk_type)?;

    let is_multipart = request
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.contains("multipart/form-data"))
        .unwrap_or(false);

    let mut body;
    if is_multipart {
        let multipart = axum::extract::Multipart::from_request(request, &state)
            .await
            .map_err(|e| AppError::BadRequest(e.to_string()))?;
        let (text_fields, files) = parse_multipart(multipart).await?;
        body = hashmap_keys_to_snake_case(&text_fields);
        process_asset_uploads(&state, &entity, &tenant_id_str, &mut body, files).await?;
    } else {
        let Json(json_body) = Json::<Value>::from_request(request, &state)
            .await
            .map_err(|e| AppError::BadRequest(e.to_string()))?;
        body = hashmap_keys_to_snake_case(&body_to_map(json_body)?);
        process_json_asset_fields(&state, &entity, &tenant_id_str, &mut body).await?;
    }

    RequestValidator::normalize(&mut body, &entity.validation);
    RequestValidator::validate_partial(&body, &entity.validation)?;
    if let Some(reg) = load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await? {
        validate_extensible_fields(&body, &entity, &reg, ValidateMode::Partial)?;
    }

    // Pre-read for asset hard-delete on PATCH, and to emit the `previous` snapshot / detect
    // `changed_to` transitions for update & archive event triggers.
    let entity_has_assets = entity.columns.iter().any(|c| c.is_asset);
    let needs_pre_read = (entity_has_assets && state.storage.is_some())
        || (state.event_client.is_some()
            && entity
                .events
                .iter()
                .any(|e| e.on == "update" || e.on == "archive"));
    let pre_update_row = if needs_pre_read {
        CrudService::read(
            &mut executor,
            &entity,
            &id,
            schema_override,
            state.dialect.as_ref(),
        )
        .await?
    } else {
        None
    };

    let mut row = CrudService::update(
        &mut executor,
        &entity,
        &id,
        &body,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?
    .ok_or_else(|| AppError::NotFound(id_str))?;
    // Commit the RLS transaction before post-write asset cleanup / events.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }

    // Hard-delete dropped asset files after a successful DB write.
    if let Some(ref old_row) = pre_update_row {
        if entity_has_assets {
            delete_dropped_asset_paths(&state, &entity, old_row, &body).await;
        }
    }

    let raw_row = row.clone();
    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);
    if let Some(client) = &state.event_client {
        let include_ctx =
            build_event_include_ctx(&state, &ctx, &entity, &raw_row, Some(&model)).await;
        crate::events::spawn_events_with(
            std::sync::Arc::clone(client),
            &entity,
            "update",
            raw_row,
            row.clone(),
            tenant_id_str,
            pre_update_row,
            include_ctx,
        );
    }
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

pub async fn delete_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment, id_str)): Path<(String, String, String)>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "delete") {
        return Err(AppError::BadRequest("delete not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "delete",
    )
    .await?;
    let id = parse_id(&id_str, &entity.pk_type)?;
    // Prefetch the full row before deletion for event triggers and asset storage cleanup.
    let entity_has_assets = entity.columns.iter().any(|c| c.is_asset);
    let pre_delete_row = if (state.event_client.is_some() && !entity.events.is_empty())
        || (entity_has_assets && state.storage.is_some())
    {
        CrudService::read(
            &mut executor,
            &entity,
            &id,
            schema_override,
            state.dialect.as_ref(),
        )
        .await?
    } else {
        None
    };
    CrudService::delete(
        &mut executor,
        &entity,
        &id,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;
    // Commit the RLS transaction before post-delete asset cleanup / events.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }

    // Hard-delete all asset files belonging to this record after a successful DB delete.
    if let Some(ref old_row) = pre_delete_row {
        if entity_has_assets {
            delete_all_asset_paths(&state, &entity, old_row).await;
        }
    }

    if let Some(client) = &state.event_client {
        let raw_row = pre_delete_row.unwrap_or_else(|| serde_json::json!({ "id": id_str }));
        let mut api_row = raw_row.clone();
        strip_sensitive_columns(&mut api_row, &entity.sensitive_columns);
        value_keys_to_camel_case(&mut api_row);
        spawn_events(
            std::sync::Arc::clone(client),
            &entity,
            "delete",
            raw_row,
            api_row,
            tenant_id_opt.as_deref().unwrap_or("").to_string(),
            None,
        );
    }
    Ok(axum::http::StatusCode::NO_CONTENT)
}

pub async fn bulk_create_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;
    // RLS: open a transaction (with SET LOCAL inside) so per-item SAVEPOINTs work; committed below.
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;
    if !entity.operations.iter().any(|o| o == "bulk_create") {
        return Err(AppError::BadRequest("bulk_create not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    require_storage_for_assets(&state, &entity)?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "post",
    )
    .await?;
    let mut items: Vec<HashMap<String, Value>> = match body {
        Value::Array(arr) => {
            let mut out = Vec::new();
            for v in arr {
                out.push(hashmap_keys_to_snake_case(&body_to_map(v)?));
            }
            out
        }
        _ => return Err(AppError::BadRequest("body must be a JSON array".into())),
    };
    let parent_refs = if entity.parent_ref_column.is_some() {
        extract_parent_refs(&mut items)
    } else {
        vec![None; items.len()]
    };
    let mut all_errors: Vec<BulkFieldError> = Vec::new();
    for item in items.iter_mut() {
        RequestValidator::normalize(item, &entity.validation);
    }
    for (index, item) in items.iter().enumerate() {
        for (field, message) in RequestValidator::validate_collecting(item, &entity.validation) {
            all_errors.push(BulkFieldError {
                index,
                field: to_camel_case(&field),
                message,
            });
        }
    }
    // Per-item extensible-field validation (same Full semantics as the collecting validator above).
    if let Some(ref reg) =
        load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await?
    {
        for (index, item) in items.iter().enumerate() {
            if let Err(e) = validate_extensible_fields(item, &entity, reg, ValidateMode::Full) {
                all_errors.push(BulkFieldError {
                    index,
                    field: "extensibleFields".into(),
                    message: match e {
                        AppError::Validation(m) => m,
                        other => other.to_string(),
                    },
                });
            }
        }
    }
    if !all_errors.is_empty() {
        return Err(AppError::BulkValidation(all_errors));
    }
    let (mut rows, db_errs) = CrudService::bulk_create_collecting(
        &mut executor,
        &entity,
        &items,
        schema_override,
        ctx.rls_tenant_id(),
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;
    if !db_errs.is_empty() {
        return Err(AppError::BulkValidation(db_errors_to_bulk_field_errors(
            db_errs,
        )));
    }
    if let Some(ref ref_col) = entity.parent_ref_column.clone() {
        if parent_refs.iter().any(|r| r.is_some()) {
            resolve_and_update_parent_refs(
                &mut executor,
                &mut rows,
                &parent_refs,
                &entity,
                ref_col,
                schema_override,
            )
            .await?;
        }
    }
    // executor's borrow of rls_tx ends at its last use above (NLL); commit the RLS transaction.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    let raw_rows = rows.clone();
    for row in &mut rows {
        strip_sensitive_columns(row, &entity.sensitive_columns);
        value_keys_to_camel_case(row);
    }
    let tid = tenant_id_opt.as_deref().unwrap_or("").to_string();
    if let Some(client) = &state.event_client {
        // Includes are resolved once for the batch; each row then reuses that resolution
        // under its own primary key.
        let batch_ctx = match raw_rows.first() {
            Some(first) => {
                build_event_include_ctx(&state, &ctx, &entity, first, Some(&model)).await
            }
            None => None,
        };
        for (raw_row, api_row) in raw_rows.into_iter().zip(rows.iter().cloned()) {
            let row_ctx = event_include_ctx_for_row(batch_ctx.as_ref(), &raw_row);
            crate::events::spawn_events_with(
                std::sync::Arc::clone(client),
                &entity,
                "create",
                raw_row,
                api_row,
                tid.clone(),
                None,
                row_ctx,
            );
        }
    }
    let count = rows.len() as u64;
    Ok((
        axum::http::StatusCode::CREATED,
        Json(crate::response::SuccessMany {
            data: rows,
            meta: crate::response::MetaCount { count },
        }),
    ))
}

pub async fn bulk_update_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;
    // RLS: open a transaction (with SET LOCAL inside) so per-item SAVEPOINTs work; committed below.
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;
    if !entity.operations.iter().any(|o| o == "bulk_update") {
        return Err(AppError::BadRequest("bulk_update not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    require_storage_for_assets(&state, &entity)?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "patch",
    )
    .await?;
    let mut items: Vec<HashMap<String, Value>> = match body {
        Value::Array(arr) => {
            let mut out = Vec::new();
            for v in arr {
                out.push(hashmap_keys_to_snake_case(&body_to_map(v)?));
            }
            out
        }
        _ => return Err(AppError::BadRequest("body must be a JSON array".into())),
    };
    let mut all_errors: Vec<BulkFieldError> = Vec::new();
    for item in items.iter_mut() {
        RequestValidator::normalize(item, &entity.validation);
    }
    for (index, item) in items.iter().enumerate() {
        for (field, message) in RequestValidator::validate_collecting(item, &entity.validation) {
            all_errors.push(BulkFieldError {
                index,
                field: to_camel_case(&field),
                message,
            });
        }
    }
    // Per-item extensible-field validation (same Full semantics as the collecting validator above).
    if let Some(ref reg) =
        load_extensible_registry(&state, &entity, tenant_id_opt.as_deref()).await?
    {
        for (index, item) in items.iter().enumerate() {
            if let Err(e) = validate_extensible_fields(item, &entity, reg, ValidateMode::Full) {
                all_errors.push(BulkFieldError {
                    index,
                    field: "extensibleFields".into(),
                    message: match e {
                        AppError::Validation(m) => m,
                        other => other.to_string(),
                    },
                });
            }
        }
    }
    if !all_errors.is_empty() {
        return Err(AppError::BulkValidation(all_errors));
    }
    let (raw_rows, db_errs) = CrudService::bulk_update_collecting(
        &mut executor,
        &entity,
        &items,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;
    if !db_errs.is_empty() {
        return Err(AppError::BulkValidation(db_errors_to_bulk_field_errors(
            db_errs,
        )));
    }
    // executor's borrow of rls_tx ends at its last use above (NLL); commit the RLS transaction.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    let mut rows = raw_rows.clone();
    for row in &mut rows {
        strip_sensitive_columns(row, &entity.sensitive_columns);
        value_keys_to_camel_case(row);
    }
    let tid = tenant_id_opt.as_deref().unwrap_or("").to_string();
    if let Some(client) = &state.event_client {
        // Includes are resolved once for the batch; each row then reuses that resolution
        // under its own primary key.
        let batch_ctx = match raw_rows.first() {
            Some(first) => {
                build_event_include_ctx(&state, &ctx, &entity, first, Some(&model)).await
            }
            None => None,
        };
        for (raw_row, api_row) in raw_rows.into_iter().zip(rows.iter().cloned()) {
            let row_ctx = event_include_ctx_for_row(batch_ctx.as_ref(), &raw_row);
            crate::events::spawn_events_with(
                std::sync::Arc::clone(client),
                &entity,
                "update",
                raw_row,
                api_row,
                tid.clone(),
                None,
                row_ctx,
            );
        }
    }
    let count = rows.len() as u64;
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessMany {
            data: rows,
            meta: crate::response::MetaCount { count },
        }),
    ))
}

pub async fn bulk_delete_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;
    // RLS: open a transaction (with SET LOCAL inside) so per-item SAVEPOINTs work; committed below.
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;
    if !entity.operations.iter().any(|o| o == "bulk_delete") {
        return Err(AppError::BadRequest("bulk_delete not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "delete",
    )
    .await?;
    let ids = parse_bulk_delete_ids(body, &entity.pk_type)?;
    let (deleted_rows, db_errs) = CrudService::bulk_delete_collecting(
        &mut executor,
        &entity,
        &ids,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?;
    if !db_errs.is_empty() {
        return Err(AppError::BulkValidation(db_errors_to_bulk_field_errors(
            db_errs,
        )));
    }
    // executor's borrow of rls_tx ends at its last use above (NLL); commit the RLS transaction.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    finish_bulk_delete(&state, &entity, deleted_rows, tenant_id_opt.as_deref()).await
}

/// Archive a single entity by id (default model).
/// POST /api/v1/:path_segment/:id/archive
/// Stamps archive_field with NOW(); returns 404 if not found or already archived.
/// Authrs action: archive{PascalCaseName} (dedicated permission, not reusing patch/delete).
pub async fn archive(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((path_segment, id_str)): Path<(String, String)>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let tenant_id_str = tenant_id_opt.as_deref().unwrap_or("").to_string();
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "archive") {
        return Err(AppError::BadRequest("archive not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    let archive_field = entity.archive_field.as_deref().ok_or_else(|| {
        AppError::BadRequest("archive_field is not configured for this entity".into())
    })?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "archive",
    )
    .await?;
    let id = parse_id(&id_str, &entity.pk_type)?;
    let mut row = CrudService::archive(
        &mut executor,
        &entity,
        archive_field,
        &id,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?
    .ok_or_else(|| AppError::NotFound(format!("{} not found or already archived", id_str)))?;
    // Commit the RLS transaction before shaping the response / spawning events.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    let raw_row = row.clone();
    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);
    if let Some(client) = &state.event_client {
        let include_ctx = build_event_include_ctx(&state, &ctx, &entity, &raw_row, None).await;
        crate::events::spawn_events_with(
            std::sync::Arc::clone(client),
            &entity,
            "archive",
            raw_row,
            row.clone(),
            tenant_id_str,
            None,
            include_ctx,
        );
    }
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

/// Unarchive a single entity by id (default model).
/// POST /api/v1/:path_segment/:id/unarchive
/// Clears archive_field (sets to NULL); returns 404 if not found or not currently archived.
/// Authrs action: unarchive{PascalCaseName} (dedicated permission, separate from archive).
pub async fn unarchive(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((path_segment, id_str)): Path<(String, String)>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let tenant_id_str = tenant_id_opt.as_deref().unwrap_or("").to_string();
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "unarchive") {
        return Err(AppError::BadRequest("unarchive not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    let archive_field = entity.archive_field.as_deref().ok_or_else(|| {
        AppError::BadRequest("archive_field is not configured for this entity".into())
    })?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "unarchive",
    )
    .await?;
    let id = parse_id(&id_str, &entity.pk_type)?;
    let mut row = CrudService::unarchive(
        &mut executor,
        &entity,
        archive_field,
        &id,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?
    .ok_or_else(|| AppError::NotFound(format!("{} not found or not currently archived", id_str)))?;
    // Commit the RLS transaction before shaping the response / spawning events.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    let raw_row = row.clone();
    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);
    if let Some(client) = &state.event_client {
        let include_ctx = build_event_include_ctx(&state, &ctx, &entity, &raw_row, None).await;
        crate::events::spawn_events_with(
            std::sync::Arc::clone(client),
            &entity,
            "unarchive",
            raw_row,
            row.clone(),
            tenant_id_str,
            None,
            include_ctx,
        );
    }
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

/// Unarchive a single entity by id (package-scoped model).
/// POST /api/v1/package/:package_id/:path_segment/:id/unarchive
pub async fn unarchive_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment, id_str)): Path<(String, String, String)>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let tenant_id_str = tenant_id_opt.as_deref().unwrap_or("").to_string();
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "unarchive") {
        return Err(AppError::BadRequest("unarchive not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    let archive_field = entity.archive_field.as_deref().ok_or_else(|| {
        AppError::BadRequest("archive_field is not configured for this entity".into())
    })?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "unarchive",
    )
    .await?;
    let id = parse_id(&id_str, &entity.pk_type)?;
    let mut row = CrudService::unarchive(
        &mut executor,
        &entity,
        archive_field,
        &id,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?
    .ok_or_else(|| AppError::NotFound(format!("{} not found or not currently archived", id_str)))?;
    // Commit the RLS transaction before shaping the response / spawning events.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    let raw_row = row.clone();
    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);
    if let Some(client) = &state.event_client {
        let include_ctx =
            build_event_include_ctx(&state, &ctx, &entity, &raw_row, Some(&model)).await;
        crate::events::spawn_events_with(
            std::sync::Arc::clone(client),
            &entity,
            "unarchive",
            raw_row,
            row.clone(),
            tenant_id_str,
            None,
            include_ctx,
        );
    }
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

/// Archive a single entity by id (package-scoped model).
/// POST /api/v1/package/:package_id/:path_segment/:id/archive
pub async fn archive_package(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((package_id, path_segment, id_str)): Path<(String, String, String)>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let tenant_id_str = tenant_id_opt.as_deref().unwrap_or("").to_string();
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        Some(&package_id),
    )
    .await?;
    let model = get_or_load_package_model(
        &state,
        ctx.config_pool(),
        ctx.package_cache_key(),
        &package_id,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = model
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment))?;
    if !entity.operations.iter().any(|o| o == "archive") {
        return Err(AppError::BadRequest("archive not allowed".into()));
    }
    ensure_global_write_allowed(&entity, ctx.rls_tenant_id())?;
    let archive_field = entity.archive_field.as_deref().ok_or_else(|| {
        AppError::BadRequest("archive_field is not configured for this entity".into())
    })?;
    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "archive",
    )
    .await?;
    let id = parse_id(&id_str, &entity.pk_type)?;
    let mut row = CrudService::archive(
        &mut executor,
        &entity,
        archive_field,
        &id,
        schema_override,
        user_id_opt.as_deref(),
        state.dialect.as_ref(),
    )
    .await?
    .ok_or_else(|| AppError::NotFound(format!("{} not found or already archived", id_str)))?;
    // Commit the RLS transaction before shaping the response / spawning events.
    if let Some(tx) = rls_tx.take() {
        tx.commit().await?;
    }
    let raw_row = row.clone();
    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);
    if let Some(client) = &state.event_client {
        let include_ctx =
            build_event_include_ctx(&state, &ctx, &entity, &raw_row, Some(&model)).await;
        crate::events::spawn_events_with(
            std::sync::Arc::clone(client),
            &entity,
            "archive",
            raw_row,
            row.clone(),
            tenant_id_str,
            None,
            include_ctx,
        );
    }
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

// ─── Row Versioning Handlers ──────────────────────────────────────────────────

/// `GET /:path_segment/:id/history` — list all historical versions of a row, newest first.
/// Returns 404 when the entity does not have versioning enabled.
pub async fn list_history(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((path_segment, id_str)): Path<(String, String)>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;

    if !entity.versioning.as_ref().is_some_and(|v| v.enabled) {
        return Err(AppError::NotFound(format!(
            "versioning is not enabled for '{}'",
            path_segment
        )));
    }

    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "get",
    )
    .await?;

    let id = parse_id(&id_str, &entity.pk_type)?;
    let q = select_history_list(&entity, schema_override, state.dialect.as_ref());
    let mut rows = crate::service::CrudService::query_history_many(
        &mut executor,
        &q.sql,
        std::slice::from_ref(&id),
    )
    .await?;

    for row in &mut rows {
        strip_sensitive_columns(row, &entity.sensitive_columns);
        value_keys_to_camel_case(row);
    }

    let count = rows.len();
    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessMany {
            data: rows,
            meta: crate::response::MetaCount {
                count: count as u64,
            },
        }),
    ))
}

/// `GET /:path_segment/:id/history/:version` — fetch a specific version of a row.
/// Returns 404 when the entity does not have versioning enabled, or when that version doesn't exist.
pub async fn read_history_version(
    State(state): State<AppState>,
    TenantId(tenant_id_opt): TenantId,
    ActAsTenant(act_as_opt): ActAsTenant,
    UserId(user_id_opt): UserId,
    Path((path_segment, id_str, version_str)): Path<(String, String, String)>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let version: i64 = version_str
        .parse()
        .map_err(|_| AppError::BadRequest("version must be an integer".into()))?;

    let ctx = resolve_tenant_context(
        &state,
        tenant_id_opt.as_deref(),
        act_as_opt.as_deref(),
        None,
    )
    .await?;
    let mut rls_tx = begin_rls_tx(&state, &ctx).await?;
    let (mut executor, schema_override) = match &ctx {
        TenantContext::Pool {
            pool,
            schema_override,
            ..
        } => (
            TenantExecutor::pool(pool, state.dialect.as_ref()),
            schema_override.as_deref(),
        ),
        TenantContext::Rls { .. } => (
            TenantExecutor::conn(&mut *rls_tx.as_mut().unwrap(), state.dialect.as_ref()),
            None,
        ),
    };
    let entity = state
        .model
        .read()
        .map_err(|_| AppError::BadRequest("state lock".into()))?
        .entity_by_path(&path_segment)
        .cloned()
        .ok_or_else(|| AppError::NotFound(path_segment.clone()))?;

    if !entity.versioning.as_ref().is_some_and(|v| v.enabled) {
        return Err(AppError::NotFound(format!(
            "versioning is not enabled for '{}'",
            path_segment
        )));
    }

    crate::authrs::check_entity_permission_opt(
        &state.authrs_client,
        tenant_id_opt.as_deref(),
        user_id_opt.as_deref(),
        &entity,
        "get",
    )
    .await?;

    let id = parse_id(&id_str, &entity.pk_type)?;
    let q = select_history_by_version(&entity, schema_override, state.dialect.as_ref());
    let mut row =
        crate::service::CrudService::query_history_one(&mut executor, &q.sql, &id, version)
            .await?
            .ok_or_else(|| {
                AppError::NotFound(format!("{} version {} not found", id_str, version))
            })?;

    strip_sensitive_columns(&mut row, &entity.sensitive_columns);
    value_keys_to_camel_case(&mut row);

    Ok((
        axum::http::StatusCode::OK,
        Json(crate::response::SuccessOne {
            data: row,
            meta: None,
        }),
    ))
}

#[cfg(test)]
mod global_write_tests {
    use super::*;
    use std::collections::{HashMap, HashSet};

    fn entity(path: &str, global: bool) -> ResolvedEntity {
        ResolvedEntity {
            table_id: "t".into(),
            schema_name: "s".into(),
            table_name: path.into(),
            path_segment: path.into(),
            pk_columns: vec!["id".into()],
            pk_type: PkType::Uuid,
            columns: vec![],
            operations: vec!["create".into(), "update".into(), "delete".into()],
            sensitive_columns: HashSet::new(),
            includes: vec![],
            validation: HashMap::new(),
            events: vec![],
            archive_field: None,
            package_id: "_default".into(),
            audit_log: false,
            global,
            parent_ref_column: None,
            versioning: None,
            mcp: None,
            extensible_columns: vec![],
            is_view: false,
        }
    }

    #[test]
    fn non_global_entity_allows_any_tenant() {
        let e = entity("notes", false);
        assert!(ensure_global_write_allowed(&e, Some("tenant-1")).is_ok());
        assert!(ensure_global_write_allowed(&e, None).is_ok());
    }

    #[test]
    fn global_entity_blocks_regular_tenant() {
        let e = entity("currencies", true);
        let err = ensure_global_write_allowed(&e, Some("tenant-1")).unwrap_err();
        assert!(
            matches!(err, AppError::Forbidden(_)),
            "expected 403, got {err:?}"
        );
        // Missing tenant is also forbidden (never equals the platform id).
        assert!(matches!(
            ensure_global_write_allowed(&e, None).unwrap_err(),
            AppError::Forbidden(_)
        ));
    }

    #[test]
    fn global_entity_allows_platform_admin() {
        let e = entity("currencies", true);
        let admin = crate::tenant::platform_tenant_id();
        assert!(ensure_global_write_allowed(&e, Some(&admin)).is_ok());
    }
}

#[cfg(test)]
mod event_include_tests {
    use super::*;
    use crate::config::resolved::{IncludeDirection, IncludeSpec};
    use std::collections::{HashMap, HashSet};

    fn entity(path: &str) -> ResolvedEntity {
        ResolvedEntity {
            table_id: format!("tbl_{path}"),
            schema_name: "s".into(),
            table_name: path.into(),
            path_segment: path.into(),
            pk_columns: vec!["id".into()],
            pk_type: PkType::Uuid,
            columns: vec![],
            operations: vec!["create".into()],
            sensitive_columns: HashSet::new(),
            includes: vec![],
            validation: HashMap::new(),
            events: vec![],
            archive_field: None,
            package_id: "_default".into(),
            audit_log: false,
            global: false,
            parent_ref_column: None,
            versioning: None,
            mcp: None,
            extensible_columns: vec![],
            is_view: false,
        }
    }

    fn ctx(pk_value: &str) -> crate::events::EventIncludeCtx {
        crate::events::EventIncludeCtx {
            pool: crate::db::pool::Pool::connect_lazy("sqlite::memory:").unwrap(),
            rls_tenant: None,
            schema_override: None,
            dialect: crate::db::active_dialect(),
            entity: entity("orders"),
            resolved: vec![(
                "order_items".into(),
                IncludeSpec {
                    name: "order_items".into(),
                    direction: IncludeDirection::ToMany,
                    related_path_segment: "order_items".into(),
                    our_key_column: "id".into(),
                    their_key_column: "order_id".into(),
                },
                entity("order_items"),
            )],
            pk_column: "id".into(),
            pk_value: pk_value.into(),
        }
    }

    #[test]
    fn pk_value_reads_strings_bare_and_numbers_rendered() {
        let row = serde_json::json!({ "id": "ord_1", "seq": 42, "gone": null });
        assert_eq!(event_pk_value(&row, "id").as_deref(), Some("ord_1"));
        assert_eq!(event_pk_value(&row, "seq").as_deref(), Some("42"));
        assert_eq!(event_pk_value(&row, "gone"), None);
        assert_eq!(event_pk_value(&row, "missing"), None);
    }

    #[tokio::test]
    async fn batch_ctx_is_repointed_per_row_keeping_its_resolution() {
        let base = ctx("ord_1");
        let row = serde_json::json!({ "id": "ord_9" });
        let per_row = event_include_ctx_for_row(Some(&base), &row).expect("row has a pk");
        assert_eq!(per_row.pk_value, "ord_9");
        assert_eq!(per_row.pk_column, "id");
        // The expensive part — the resolved include set — is carried over untouched.
        assert_eq!(per_row.resolved.len(), 1);
        assert_eq!(per_row.resolved[0].0, "order_items");
    }

    #[tokio::test]
    async fn batch_ctx_absent_or_row_without_pk_publishes_flat() {
        let base = ctx("ord_1");
        let no_pk = serde_json::json!({ "name": "x" });
        assert!(event_include_ctx_for_row(Some(&base), &no_pk).is_none());
        assert!(event_include_ctx_for_row(None, &serde_json::json!({ "id": "ord_9" })).is_none());
    }
}

#[cfg(test)]
mod tree_tests {
    use super::*;

    fn ids(v: &[Value]) -> Vec<String> {
        v.iter()
            .map(|n| n["id"].as_str().unwrap().to_string())
            .collect()
    }

    #[test]
    fn build_tree_nests_by_parent() {
        let rows = vec![
            serde_json::json!({ "id": "A", "name": "Plant", "parentId": null }),
            serde_json::json!({ "id": "B", "name": "Line 1", "parentId": "A" }),
            serde_json::json!({ "id": "C", "name": "Cell 1", "parentId": "B" }),
            serde_json::json!({ "id": "D", "name": "Line 2", "parentId": "A" }),
        ];
        let tree = build_tree(rows, "id", "parentId");
        assert_eq!(ids(&tree), vec!["A"]);
        let a_kids = tree[0]["children"].as_array().unwrap();
        assert_eq!(ids(a_kids), vec!["B", "D"]); // row order kept among siblings
        assert_eq!(ids(a_kids[0]["children"].as_array().unwrap()), vec!["C"]);
        assert_eq!(a_kids[1]["children"], serde_json::json!([]));
        assert_eq!(a_kids[0]["name"], "Line 1"); // other fields kept
    }

    #[test]
    fn build_tree_orphans_become_roots() {
        // Parent "Z" is not in the result (filtered out / past the limit).
        let rows = vec![
            serde_json::json!({ "id": "B", "parentId": "Z" }),
            serde_json::json!({ "id": "C", "parentId": "B" }),
            serde_json::json!({ "id": "E" }),
        ];
        let tree = build_tree(rows, "id", "parentId");
        assert_eq!(ids(&tree), vec!["B", "E"]);
        assert_eq!(ids(tree[0]["children"].as_array().unwrap()), vec!["C"]);
    }

    #[test]
    fn build_tree_child_before_parent_in_row_order() {
        let rows = vec![
            serde_json::json!({ "id": "B", "parentId": "A" }),
            serde_json::json!({ "id": "A", "parentId": null }),
        ];
        let tree = build_tree(rows, "id", "parentId");
        assert_eq!(ids(&tree), vec!["A"]);
        assert_eq!(ids(tree[0]["children"].as_array().unwrap()), vec!["B"]);
    }

    #[test]
    fn build_tree_integer_keys() {
        let rows = vec![
            serde_json::json!({ "id": 1, "parentId": null }),
            serde_json::json!({ "id": 2, "parentId": 1 }),
        ];
        let tree = build_tree(rows, "id", "parentId");
        assert_eq!(tree.len(), 1);
        assert_eq!(tree[0]["children"][0]["id"], 2);
    }

    #[test]
    fn build_tree_breaks_cycles_and_keeps_every_row() {
        let rows = vec![
            serde_json::json!({ "id": "S", "parentId": "S" }), // self-parent
            serde_json::json!({ "id": "X", "parentId": "Y" }),
            serde_json::json!({ "id": "Y", "parentId": "X" }),
        ];
        let tree = build_tree(rows, "id", "parentId");
        // S is a root (self-loop); X is the first cycle member in row order, so it becomes a root.
        assert_eq!(ids(&tree), vec!["S", "X"]);
        assert_eq!(tree[0]["children"], serde_json::json!([]));
        assert_eq!(ids(tree[1]["children"].as_array().unwrap()), vec!["Y"]);
        assert_eq!(tree[1]["children"][0]["children"], serde_json::json!([]));
    }

    #[test]
    fn build_tree_deep_chain_does_not_recurse() {
        let n = 20_000;
        let rows: Vec<Value> = (0..n)
            .map(|i| {
                let parent = if i == 0 {
                    Value::Null
                } else {
                    Value::String((i - 1).to_string())
                };
                serde_json::json!({ "id": i.to_string(), "parentId": parent })
            })
            .collect();
        let mut tree = build_tree(rows, "id", "parentId");
        assert_eq!(tree.len(), 1);
        // Walk iteratively, then drop iteratively too (deep serde_json drop would recurse).
        let mut depth = 0;
        let mut node = tree.pop().unwrap();
        loop {
            depth += 1;
            let next = node["children"].as_array_mut().unwrap().pop();
            match next {
                Some(c) => node = c,
                None => break,
            }
        }
        assert_eq!(depth, n);
    }
}
