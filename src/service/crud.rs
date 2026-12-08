//! Generic CRUD execution against PostgreSQL.

use crate::config::{IncludeSpec, ResolvedEntity};
use crate::db::pool::{Connection, DbRow, Pool};
use crate::db::Dialect;
use crate::error::AppError;
use crate::extensible_fields::ExtensibleRegistry;
use crate::sql::{
    archive, coerce_json_value_for_pg_array, delete, insert, insert_history_snapshot,
    prune_history, select_by_column_in, select_by_id, select_grouped, select_list,
    select_list_with_includes, unarchive, update, BindValue, FilterNode, GroupQuery, IncludeSelect,
    QueryBuf, SortSpec,
};
use serde_json::Value;
use std::collections::HashMap;

/// Execution target: either a pool (for database/schema strategy) or a single connection (for RLS, with SET LOCAL already applied).
pub enum TenantExecutorInner<'a> {
    Pool(&'a Pool),
    Conn(&'a mut Connection),
}

pub struct TenantExecutor<'a> {
    pub executor: TenantExecutorInner<'a>,
    pub dialect: &'a dyn crate::db::Dialect,
}

impl<'a> TenantExecutor<'a> {
    pub fn pool(pool: &'a Pool, dialect: &'a dyn crate::db::Dialect) -> Self {
        TenantExecutor {
            executor: TenantExecutorInner::Pool(pool),
            dialect,
        }
    }
    pub fn conn(conn: &'a mut Connection, dialect: &'a dyn crate::db::Dialect) -> Self {
        TenantExecutor {
            executor: TenantExecutorInner::Conn(conn),
            dialect,
        }
    }
}

/// A child group for [`CrudService::create_graph`]: the to-many include spec, the resolved
/// child entity, and the list of child bodies to insert under it.
pub type GraphChild = (IncludeSpec, ResolvedEntity, Vec<HashMap<String, Value>>);

/// Maximum number of items allowed in a single bulk create/update/delete request.
///
/// From env `ARCHITECT_BULK_LIMIT` (default 100). A missing, empty, unparseable, or
/// zero value falls back to the default.
pub fn bulk_limit() -> usize {
    const DEFAULT_BULK_LIMIT: usize = 100;
    std::env::var("ARCHITECT_BULK_LIMIT")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_BULK_LIMIT)
}

pub struct CrudService;

impl CrudService {
    /// List rows with optional RSQL filter and sort, limit (default 100, max 1000), offset (default 0).
    /// `filter_includes` supplies related-entity metadata for dotted-field EXISTS filters; pass `&[]` when unused.
    #[allow(clippy::too_many_arguments)]
    pub async fn list<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        filter: Option<&FilterNode>,
        sort: &[SortSpec],
        limit: Option<u32>,
        offset: Option<u32>,
        filter_includes: &[IncludeSelect<'_>],
        schema_override: Option<&str>,
        dialect: &dyn Dialect,
        registry: Option<&ExtensibleRegistry>,
    ) -> Result<Vec<Value>, AppError> {
        const DEFAULT_LIMIT: u32 = 100;
        let limit = limit.unwrap_or(DEFAULT_LIMIT).min(1000);
        let offset = offset.unwrap_or(0);
        let q = select_list(
            entity,
            filter,
            sort,
            Some(limit),
            Some(offset),
            filter_includes,
            schema_override,
            dialect,
            registry,
        )?;
        Self::query_many_exec(executor, &q.sql, &q.params).await
    }

    /// Grouped list (`?groupBy=` / `?agg=`): one row per group with its aggregates.
    /// `sort` must already be resolved by [`GroupQuery::resolve_sort`]. Same limit rules as
    /// [`Self::list`] (default 100, max 1000), applied to groups.
    #[allow(clippy::too_many_arguments)]
    pub async fn list_grouped<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        group: &GroupQuery,
        filter: Option<&FilterNode>,
        sort: &[SortSpec],
        limit: Option<u32>,
        offset: Option<u32>,
        filter_includes: &[IncludeSelect<'_>],
        schema_override: Option<&str>,
        dialect: &dyn Dialect,
        registry: Option<&ExtensibleRegistry>,
    ) -> Result<Vec<Value>, AppError> {
        const DEFAULT_LIMIT: u32 = 100;
        let limit = limit.unwrap_or(DEFAULT_LIMIT).min(1000);
        let offset = offset.unwrap_or(0);
        let q = select_grouped(
            entity,
            group,
            filter,
            sort,
            Some(limit),
            Some(offset),
            filter_includes,
            schema_override,
            dialect,
            registry,
        )?;
        let mut rows = Self::query_many_exec(executor, &q.sql, &q.params).await?;
        for row in &mut rows {
            crate::sql::aggregate::normalize_aggregate_numbers(row, group);
        }
        Ok(rows)
    }

    /// List rows with includes in a single query (scalar subqueries with json_agg/row_to_json). Returns rows with include keys already set (JSON).
    /// `includes` drives scalar subqueries for response data; `filter_includes` is the superset used for EXISTS generation.
    #[allow(clippy::too_many_arguments)]
    pub async fn list_with_includes<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        filter: Option<&FilterNode>,
        sort: &[SortSpec],
        limit: Option<u32>,
        offset: Option<u32>,
        includes: &[IncludeSelect<'_>],
        filter_includes: &[IncludeSelect<'_>],
        schema_override: Option<&str>,
        dialect: &dyn Dialect,
        registry: Option<&ExtensibleRegistry>,
    ) -> Result<Vec<Value>, AppError> {
        const DEFAULT_LIMIT: u32 = 100;
        let limit = limit.unwrap_or(DEFAULT_LIMIT).min(1000);
        let offset = offset.unwrap_or(0);
        let q = select_list_with_includes(
            entity,
            filter,
            sort,
            Some(limit),
            Some(offset),
            includes,
            filter_includes,
            schema_override,
            dialect,
            registry,
        )?;
        Self::query_many_exec(executor, &q.sql, &q.params).await
    }

    /// Fetch one row by primary key. Returns JSON object or None.
    pub async fn read<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        id: &Value,
        schema_override: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<Option<Value>, AppError> {
        let q = select_by_id(entity, schema_override, dialect);
        Self::query_one_exec(executor, &q.sql, std::slice::from_ref(id)).await
    }

    /// Fetch rows from entity where column IN (values). Used for batch-loading related rows.
    pub async fn fetch_where_column_in<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        column_name: &str,
        values: &[Value],
        schema_override: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<Vec<Value>, AppError> {
        if values.is_empty() {
            return Ok(Vec::new());
        }
        let q = select_by_column_in(entity, column_name, values, schema_override, dialect);
        Self::query_many_exec(executor, &q.sql, &q.params).await
    }

    /// Insert one row; body may include or omit PK (if has default). Returns created row.
    /// When rls_tenant_id is Some (RLS strategy), tenant_id column is set automatically.
    /// When caller_user_id is Some, created_by is set to that value.
    /// Formatted-ID (`id_format`) columns are assigned here, overriding any client value; their
    /// counter bump runs in the insert's transaction (one is opened when given a pool).
    pub async fn create<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        body: &HashMap<String, Value>,
        schema_override: Option<&str>,
        rls_tenant_id: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<Value, AppError> {
        let has_id_format = entity.columns.iter().any(|c| c.id_format.is_some());
        if let (true, TenantExecutorInner::Pool(pool)) = (has_id_format, &executor.executor) {
            let mut tx = pool.begin().await?;
            let row = Self::create_inner(
                &mut TenantExecutor::conn(&mut tx, dialect),
                entity,
                body,
                schema_override,
                rls_tenant_id,
                caller_user_id,
                dialect,
            )
            .await?;
            tx.commit().await?;
            return Ok(row);
        }
        Self::create_inner(
            executor,
            entity,
            body,
            schema_override,
            rls_tenant_id,
            caller_user_id,
            dialect,
        )
        .await
    }

    async fn create_inner<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        body: &HashMap<String, Value>,
        schema_override: Option<&str>,
        rls_tenant_id: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<Value, AppError> {
        let mut assigned: Option<HashMap<String, Value>> = None;
        let now = chrono::Utc::now();
        for c in &entity.columns {
            let Some(pattern) = &c.id_format else {
                continue;
            };
            // Column tokens read the client's body, never another server-assigned value.
            let pending = pattern.render(now, body).map_err(AppError::Validation)?;
            let seq = Self::next_id_counter(
                executor,
                entity,
                schema_override,
                rls_tenant_id,
                &c.name,
                &pending.counter_key(),
            )
            .await?;
            assigned
                .get_or_insert_with(|| body.clone())
                .insert(c.name.clone(), Value::String(pending.finish(seq)));
        }
        let body = assigned.as_ref().unwrap_or(body);

        let include_pk = body.contains_key(&entity.pk_columns[0]);
        let q = insert(
            entity,
            body,
            include_pk,
            schema_override,
            rls_tenant_id,
            caller_user_id,
            dialect,
        );
        let row = Self::execute_returning_one_exec(executor, &q)
            .await?
            .ok_or_else(|| AppError::Db(sqlx::Error::RowNotFound))?;
        if entity.audit_log {
            Self::insert_audit(
                executor,
                entity,
                "create",
                &row,
                None,
                caller_user_id,
                schema_override,
            )
            .await?;
        }
        Ok(row)
    }

    /// Insert a parent row and its FK-children atomically in a single transaction.
    ///
    /// `children` pairs each `ToMany` include spec with its resolved child entity and the
    /// list of child bodies to insert. For every child, the FK column (`spec.their_key_column`)
    /// is set to the parent's `spec.our_key_column` value before insertion. Any error rolls
    /// the whole transaction back, so no orphan parent or partial child set is ever committed.
    ///
    /// `set_local_sql` is the `SET LOCAL app.tenant_id = '...'` statement for RLS tenants; it is
    /// run inside the transaction so it scopes to these inserts. Pass `None` for pool strategy.
    ///
    /// Returns `(parent_row, child_rows_by_include_name)` as raw DB rows (snake_case keys,
    /// sensitive columns NOT stripped — the caller shapes the response).
    #[allow(clippy::too_many_arguments)]
    pub async fn create_graph(
        pool: &Pool,
        parent: &ResolvedEntity,
        parent_body: &HashMap<String, Value>,
        children: &[GraphChild],
        schema_override: Option<&str>,
        rls_tenant_id: Option<&str>,
        set_local_sql: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<(Value, HashMap<String, Vec<Value>>), AppError> {
        let mut tx = pool.begin().await?;
        // RLS: scope the tenant to THIS transaction (SET LOCAL only lasts the transaction).
        if let Some(sql) = set_local_sql {
            sqlx::query(sql).execute(&mut *tx).await?;
        }

        let parent_row;
        let mut child_rows: HashMap<String, Vec<Value>> = HashMap::new();
        {
            // A Transaction derefs to &mut Connection — the Conn executor variant handles it,
            // so every create() below runs on this same connection (one atomic transaction).
            let mut exec = TenantExecutor::conn(&mut tx, dialect);

            parent_row = Self::create(
                &mut exec,
                parent,
                parent_body,
                schema_override,
                rls_tenant_id,
                caller_user_id,
                dialect,
            )
            .await?;

            for (spec, child_entity, bodies) in children {
                // Value to copy from the new parent into each child's FK column.
                let fk_value = parent_row
                    .get(&spec.our_key_column)
                    .cloned()
                    .ok_or_else(|| {
                        AppError::BadRequest(format!(
                            "parent row is missing key column '{}' for include '{}'",
                            spec.our_key_column, spec.name
                        ))
                    })?;
                let mut rows = Vec::with_capacity(bodies.len());
                for body in bodies {
                    let mut child = body.clone();
                    child.insert(spec.their_key_column.clone(), fk_value.clone());
                    let row = Self::create(
                        &mut exec,
                        child_entity,
                        &child,
                        schema_override,
                        rls_tenant_id,
                        caller_user_id,
                        dialect,
                    )
                    .await?;
                    rows.push(row);
                }
                child_rows.insert(spec.name.clone(), rows);
            }
        } // exec dropped here, releasing the &mut borrow on tx

        tx.commit().await?; // nothing is durable until this line
        Ok((parent_row, child_rows))
    }

    /// Update one row by id. Returns updated row.
    /// When caller_user_id is Some, updated_by is set to that value.
    /// When entity has versioning enabled, a history snapshot is written atomically before the update.
    pub async fn update<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        id: &Value,
        body: &HashMap<String, Value>,
        schema_override: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<Option<Value>, AppError> {
        let versioning_enabled = entity.versioning.as_ref().is_some_and(|v| v.enabled);

        let pre_row = if entity.audit_log || versioning_enabled {
            let q = select_by_id(entity, schema_override, dialect);
            Self::query_one_exec(executor, &q.sql, std::slice::from_ref(id)).await?
        } else {
            None
        };

        let result = if versioning_enabled {
            // Write snapshot + update in a single transaction.
            let snap_q = insert_history_snapshot(entity, "update", schema_override, dialect);
            let upd_q = update(entity, id, body, schema_override, caller_user_id, dialect);
            let keep = entity.versioning.as_ref().and_then(|v| v.keep_versions);
            let prune_q = keep.map(|_| prune_history(entity, schema_override, dialect));
            Self::run_versioned_update(executor, id, snap_q, upd_q, prune_q, keep).await?
        } else {
            let q = update(entity, id, body, schema_override, caller_user_id, dialect);
            Self::execute_returning_one_exec(executor, &q).await?
        };

        if entity.audit_log {
            if let Some(ref post_row) = result {
                Self::insert_audit(
                    executor,
                    entity,
                    "update",
                    post_row,
                    pre_row.as_ref(),
                    caller_user_id,
                    schema_override,
                )
                .await?;
            }
        }
        Ok(result)
    }

    /// Delete one row by id. Returns deleted row or None.
    /// When caller_user_id is Some, audit_by is set on the audit record.
    /// When entity has versioning enabled, a history snapshot is written atomically before the delete.
    pub async fn delete<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        id: &Value,
        schema_override: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<Option<Value>, AppError> {
        let versioning_enabled = entity.versioning.as_ref().is_some_and(|v| v.enabled);

        let result = if versioning_enabled {
            let snap_q = insert_history_snapshot(entity, "delete", schema_override, dialect);
            let del_q = delete(entity, schema_override, dialect);
            Self::run_versioned_delete(executor, id, snap_q, del_q).await?
        } else {
            let q = delete(entity, schema_override, dialect);
            Self::execute_returning_one_with_params_exec(executor, &q.sql, std::slice::from_ref(id))
                .await?
        };

        if entity.audit_log {
            if let Some(ref deleted_row) = result {
                Self::insert_audit(
                    executor,
                    entity,
                    "delete",
                    deleted_row,
                    None,
                    caller_user_id,
                    schema_override,
                )
                .await?;
            }
        }
        Ok(result)
    }

    /// Archive one row by id: stamps archive_field with NOW() if it is currently NULL.
    /// Returns the updated row, or None if the record was not found or already archived.
    /// When audit_log is enabled, records an `"archive"` audit entry for the resulting row.
    /// When caller_user_id is Some, audit_by is set on the audit record, and updated_by is
    /// stamped on the row itself (when the entity has an updated_by column). updated_at is
    /// always stamped when the entity has that column.
    pub async fn archive<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        archive_field: &str,
        id: &Value,
        schema_override: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<Option<Value>, AppError> {
        let q = archive(
            entity,
            archive_field,
            id,
            caller_user_id,
            schema_override,
            dialect,
        );
        let result = Self::execute_returning_one_exec(executor, &q).await?;
        if entity.audit_log {
            if let Some(ref row) = result {
                Self::insert_audit(
                    executor,
                    entity,
                    "archive",
                    row,
                    None,
                    caller_user_id,
                    schema_override,
                )
                .await?;
            }
        }
        Ok(result)
    }

    /// Unarchive one row by id: clears archive_field (sets to NULL) if it is currently NOT NULL.
    /// Returns the updated row, or None if the record was not found or not archived.
    /// When audit_log is enabled, records an `"unarchive"` audit entry for the resulting row.
    /// When caller_user_id is Some, audit_by is set on the audit record, and updated_by is
    /// stamped on the row itself (when the entity has an updated_by column). updated_at is
    /// always stamped when the entity has that column.
    pub async fn unarchive<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        archive_field: &str,
        id: &Value,
        schema_override: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<Option<Value>, AppError> {
        let q = unarchive(
            entity,
            archive_field,
            id,
            caller_user_id,
            schema_override,
            dialect,
        );
        let result = Self::execute_returning_one_exec(executor, &q).await?;
        if entity.audit_log {
            if let Some(ref row) = result {
                Self::insert_audit(
                    executor,
                    entity,
                    "unarchive",
                    row,
                    None,
                    caller_user_id,
                    schema_override,
                )
                .await?;
            }
        }
        Ok(result)
    }

    /// Bulk create in a transaction (when using pool) or on the same connection (when using conn). Returns vec of created rows.
    /// When rls_tenant_id is Some (RLS strategy), tenant_id column is set automatically on each row.
    /// When caller_user_id is Some, created_by is set on each row.
    /// Each row is created via [`Self::create`] on the shared transaction/connection, so audit_log
    /// rows are honored exactly as for single creates.
    pub async fn bulk_create<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        items: &[HashMap<String, Value>],
        schema_override: Option<&str>,
        rls_tenant_id: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<Vec<Value>, AppError> {
        let bulk_limit = bulk_limit();
        if items.len() > bulk_limit {
            return Err(AppError::BadRequest(format!(
                "bulk create limited to {} items",
                bulk_limit
            )));
        }
        let mut out = Vec::with_capacity(items.len());
        match executor.executor {
            TenantExecutorInner::Pool(pool) => {
                let mut tx = pool.begin().await?;
                for body in items {
                    let mut ex = TenantExecutor::conn(&mut tx, dialect);
                    let row = Self::create(
                        &mut ex,
                        entity,
                        body,
                        schema_override,
                        rls_tenant_id,
                        caller_user_id,
                        dialect,
                    )
                    .await?;
                    out.push(row);
                }
                tx.commit().await?;
            }
            TenantExecutorInner::Conn(ref mut conn) => {
                for body in items {
                    let mut ex = TenantExecutor::conn(conn, dialect);
                    let row = Self::create(
                        &mut ex,
                        entity,
                        body,
                        schema_override,
                        rls_tenant_id,
                        caller_user_id,
                        dialect,
                    )
                    .await?;
                    out.push(row);
                }
            }
        }
        Ok(out)
    }

    /// Like `bulk_create` but uses savepoints to isolate per-row DB errors.
    /// Returns `(successful_rows, row_errors)`. If any errors occur the transaction is
    /// rolled back and successful_rows will be empty — call site decides how to surface errors.
    /// Each row is created via [`Self::create`] on the shared transaction/connection, so audit_log
    /// rows are honored exactly as for single creates (and roll back with their row on error).
    pub async fn bulk_create_collecting<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        items: &[HashMap<String, Value>],
        schema_override: Option<&str>,
        rls_tenant_id: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<(Vec<Value>, Vec<(usize, AppError)>), AppError> {
        let bulk_limit = bulk_limit();
        if items.len() > bulk_limit {
            return Err(AppError::BadRequest(format!(
                "bulk create limited to {} items",
                bulk_limit
            )));
        }
        let mut out = Vec::with_capacity(items.len());
        let mut row_errors: Vec<(usize, AppError)> = Vec::new();
        match executor.executor {
            TenantExecutorInner::Pool(pool) => {
                let mut tx = pool.begin().await?;
                for (idx, body) in items.iter().enumerate() {
                    let sp = format!("sp_{}", idx);
                    sqlx::query(&format!("SAVEPOINT {}", sp))
                        .execute(&mut *tx)
                        .await?;
                    let mut ex = TenantExecutor::conn(&mut tx, dialect);
                    match Self::create(
                        &mut ex,
                        entity,
                        body,
                        schema_override,
                        rls_tenant_id,
                        caller_user_id,
                        dialect,
                    )
                    .await
                    {
                        Ok(row) => {
                            sqlx::query(&format!("RELEASE SAVEPOINT {}", sp))
                                .execute(&mut *tx)
                                .await?;
                            out.push(row);
                        }
                        Err(e) => {
                            sqlx::query(&format!("ROLLBACK TO SAVEPOINT {}", sp))
                                .execute(&mut *tx)
                                .await?;
                            row_errors.push((idx, e));
                        }
                    }
                }
                if row_errors.is_empty() {
                    tx.commit().await?;
                } else {
                    tx.rollback().await?;
                    out.clear();
                }
            }
            TenantExecutorInner::Conn(ref mut conn) => {
                for (idx, body) in items.iter().enumerate() {
                    let sp = format!("sp_{}", idx);
                    sqlx::query(&format!("SAVEPOINT {}", sp))
                        .execute(&mut **conn)
                        .await?;
                    let mut ex = TenantExecutor::conn(conn, dialect);
                    match Self::create(
                        &mut ex,
                        entity,
                        body,
                        schema_override,
                        rls_tenant_id,
                        caller_user_id,
                        dialect,
                    )
                    .await
                    {
                        Ok(row) => {
                            sqlx::query(&format!("RELEASE SAVEPOINT {}", sp))
                                .execute(&mut **conn)
                                .await?;
                            out.push(row);
                        }
                        Err(e) => {
                            sqlx::query(&format!("ROLLBACK TO SAVEPOINT {}", sp))
                                .execute(&mut **conn)
                                .await?;
                            row_errors.push((idx, e));
                        }
                    }
                }
                if !row_errors.is_empty() {
                    out.clear();
                }
            }
        }
        Ok((out, row_errors))
    }

    /// Bulk update in a transaction (when using pool) or on the same connection (when using conn). Each item must have id. Returns vec of updated rows.
    /// When caller_user_id is Some, updated_by is set on each row.
    /// Each row is updated via [`Self::update`] on the shared transaction/connection, so audit_log
    /// rows and versioning snapshots are honored exactly as for single updates.
    pub async fn bulk_update<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        items: &[HashMap<String, Value>],
        schema_override: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<Vec<Value>, AppError> {
        let bulk_limit = bulk_limit();
        if items.len() > bulk_limit {
            return Err(AppError::BadRequest(format!(
                "bulk update limited to {} items",
                bulk_limit
            )));
        }
        let pk = &entity.pk_columns[0];
        let mut out = Vec::with_capacity(items.len());
        match executor.executor {
            TenantExecutorInner::Pool(pool) => {
                let mut tx = pool.begin().await?;
                for body in items {
                    let id = body.get(pk).ok_or_else(|| {
                        AppError::Validation(format!("each item must have '{}'", pk))
                    })?;
                    let mut body_without_pk = body.clone();
                    body_without_pk.remove(pk);
                    let mut ex = TenantExecutor::conn(&mut tx, dialect);
                    if let Some(row) = Self::update(
                        &mut ex,
                        entity,
                        id,
                        &body_without_pk,
                        schema_override,
                        caller_user_id,
                        dialect,
                    )
                    .await?
                    {
                        out.push(row);
                    }
                }
                tx.commit().await?;
            }
            TenantExecutorInner::Conn(ref mut conn) => {
                for body in items {
                    let id = body.get(pk).ok_or_else(|| {
                        AppError::Validation(format!("each item must have '{}'", pk))
                    })?;
                    let mut body_without_pk = body.clone();
                    body_without_pk.remove(pk);
                    let mut ex = TenantExecutor::conn(conn, dialect);
                    if let Some(row) = Self::update(
                        &mut ex,
                        entity,
                        id,
                        &body_without_pk,
                        schema_override,
                        caller_user_id,
                        dialect,
                    )
                    .await?
                    {
                        out.push(row);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Like `bulk_update` but uses savepoints to isolate per-row DB errors.
    /// Missing pk on an item is recorded as a row error rather than aborting early.
    /// Returns `(successful_rows, row_errors)`. If any errors occur the transaction is
    /// rolled back and successful_rows will be empty.
    /// Each row is updated via [`Self::update`] on the shared transaction/connection, so audit_log
    /// rows and versioning snapshots are honored exactly as for single updates (and roll back with
    /// their row on error).
    pub async fn bulk_update_collecting<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        items: &[HashMap<String, Value>],
        schema_override: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<(Vec<Value>, Vec<(usize, AppError)>), AppError> {
        let bulk_limit = bulk_limit();
        if items.len() > bulk_limit {
            return Err(AppError::BadRequest(format!(
                "bulk update limited to {} items",
                bulk_limit
            )));
        }
        let pk = entity.pk_columns[0].clone();
        let mut out = Vec::with_capacity(items.len());
        let mut row_errors: Vec<(usize, AppError)> = Vec::new();
        match executor.executor {
            TenantExecutorInner::Pool(pool) => {
                let mut tx = pool.begin().await?;
                for (idx, body) in items.iter().enumerate() {
                    let id = match body.get(&pk) {
                        Some(id) => id.clone(),
                        None => {
                            row_errors.push((
                                idx,
                                AppError::Validation(format!("each item must have '{}'", pk)),
                            ));
                            continue;
                        }
                    };
                    let sp = format!("sp_{}", idx);
                    sqlx::query(&format!("SAVEPOINT {}", sp))
                        .execute(&mut *tx)
                        .await?;
                    let mut body_without_pk = body.clone();
                    body_without_pk.remove(&pk);
                    let mut ex = TenantExecutor::conn(&mut tx, dialect);
                    match Self::update(
                        &mut ex,
                        entity,
                        &id,
                        &body_without_pk,
                        schema_override,
                        caller_user_id,
                        dialect,
                    )
                    .await
                    {
                        Ok(Some(row)) => {
                            sqlx::query(&format!("RELEASE SAVEPOINT {}", sp))
                                .execute(&mut *tx)
                                .await?;
                            out.push(row);
                        }
                        Ok(None) => {
                            sqlx::query(&format!("RELEASE SAVEPOINT {}", sp))
                                .execute(&mut *tx)
                                .await?;
                        }
                        Err(e) => {
                            sqlx::query(&format!("ROLLBACK TO SAVEPOINT {}", sp))
                                .execute(&mut *tx)
                                .await?;
                            row_errors.push((idx, e));
                        }
                    }
                }
                if row_errors.is_empty() {
                    tx.commit().await?;
                } else {
                    tx.rollback().await?;
                    out.clear();
                }
            }
            TenantExecutorInner::Conn(ref mut conn) => {
                for (idx, body) in items.iter().enumerate() {
                    let id = match body.get(&pk) {
                        Some(id) => id.clone(),
                        None => {
                            row_errors.push((
                                idx,
                                AppError::Validation(format!("each item must have '{}'", pk)),
                            ));
                            continue;
                        }
                    };
                    let sp = format!("sp_{}", idx);
                    sqlx::query(&format!("SAVEPOINT {}", sp))
                        .execute(&mut **conn)
                        .await?;
                    let mut body_without_pk = body.clone();
                    body_without_pk.remove(&pk);
                    let mut ex = TenantExecutor::conn(conn, dialect);
                    match Self::update(
                        &mut ex,
                        entity,
                        &id,
                        &body_without_pk,
                        schema_override,
                        caller_user_id,
                        dialect,
                    )
                    .await
                    {
                        Ok(Some(row)) => {
                            sqlx::query(&format!("RELEASE SAVEPOINT {}", sp))
                                .execute(&mut **conn)
                                .await?;
                            out.push(row);
                        }
                        Ok(None) => {
                            sqlx::query(&format!("RELEASE SAVEPOINT {}", sp))
                                .execute(&mut **conn)
                                .await?;
                        }
                        Err(e) => {
                            sqlx::query(&format!("ROLLBACK TO SAVEPOINT {}", sp))
                                .execute(&mut **conn)
                                .await?;
                            row_errors.push((idx, e));
                        }
                    }
                }
                if !row_errors.is_empty() {
                    out.clear();
                }
            }
        }
        Ok((out, row_errors))
    }

    /// Bulk delete by id with per-row savepoint isolation, mirroring `bulk_update_collecting`.
    /// Each id is deleted via [`Self::delete`] on the shared transaction/connection, so versioning
    /// snapshots and audit rows are honored exactly as for single deletes. Ids that do not exist are
    /// skipped silently (no row and no error), matching single-delete semantics.
    /// Returns `(deleted_rows, row_errors)`. If any error occurs the transaction is rolled back and
    /// deleted_rows is cleared (all-or-nothing).
    pub async fn bulk_delete_collecting<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        ids: &[Value],
        schema_override: Option<&str>,
        caller_user_id: Option<&str>,
        dialect: &dyn Dialect,
    ) -> Result<(Vec<Value>, Vec<(usize, AppError)>), AppError> {
        let bulk_limit = bulk_limit();
        if ids.len() > bulk_limit {
            return Err(AppError::BadRequest(format!(
                "bulk delete limited to {} items",
                bulk_limit
            )));
        }
        let mut out = Vec::with_capacity(ids.len());
        let mut row_errors: Vec<(usize, AppError)> = Vec::new();
        match executor.executor {
            TenantExecutorInner::Pool(pool) => {
                let mut tx = pool.begin().await?;
                for (idx, id) in ids.iter().enumerate() {
                    let sp = format!("sp_{}", idx);
                    sqlx::query(&format!("SAVEPOINT {}", sp))
                        .execute(&mut *tx)
                        .await?;
                    // Delete on the shared tx connection (Conn executor) so it participates in this
                    // transaction rather than autocommitting per row.
                    let mut ex = TenantExecutor::conn(&mut tx, dialect);
                    let res = Self::delete(
                        &mut ex,
                        entity,
                        id,
                        schema_override,
                        caller_user_id,
                        dialect,
                    )
                    .await;
                    match res {
                        Ok(Some(row)) => {
                            sqlx::query(&format!("RELEASE SAVEPOINT {}", sp))
                                .execute(&mut *tx)
                                .await?;
                            out.push(row);
                        }
                        Ok(None) => {
                            sqlx::query(&format!("RELEASE SAVEPOINT {}", sp))
                                .execute(&mut *tx)
                                .await?;
                        }
                        Err(e) => {
                            sqlx::query(&format!("ROLLBACK TO SAVEPOINT {}", sp))
                                .execute(&mut *tx)
                                .await?;
                            row_errors.push((idx, e));
                        }
                    }
                }
                if row_errors.is_empty() {
                    tx.commit().await?;
                } else {
                    tx.rollback().await?;
                    out.clear();
                }
            }
            TenantExecutorInner::Conn(ref mut conn) => {
                for (idx, id) in ids.iter().enumerate() {
                    let sp = format!("sp_{}", idx);
                    sqlx::query(&format!("SAVEPOINT {}", sp))
                        .execute(&mut **conn)
                        .await?;
                    let mut ex = TenantExecutor::conn(conn, dialect);
                    let res = Self::delete(
                        &mut ex,
                        entity,
                        id,
                        schema_override,
                        caller_user_id,
                        dialect,
                    )
                    .await;
                    match res {
                        Ok(Some(row)) => {
                            sqlx::query(&format!("RELEASE SAVEPOINT {}", sp))
                                .execute(&mut **conn)
                                .await?;
                            out.push(row);
                        }
                        Ok(None) => {
                            sqlx::query(&format!("RELEASE SAVEPOINT {}", sp))
                                .execute(&mut **conn)
                                .await?;
                        }
                        Err(e) => {
                            sqlx::query(&format!("ROLLBACK TO SAVEPOINT {}", sp))
                                .execute(&mut **conn)
                                .await?;
                            row_errors.push((idx, e));
                        }
                    }
                }
                if !row_errors.is_empty() {
                    out.clear();
                }
            }
        }
        Ok((out, row_errors))
    }

    /// Execute a history SELECT that returns multiple rows (used by list_history handler).
    /// Binds: params[0] = pk value.
    pub async fn query_history_many<'a>(
        executor: &mut TenantExecutor<'a>,
        sql: &str,
        params: &[Value],
    ) -> Result<Vec<Value>, AppError> {
        Self::query_many_exec(executor, sql, params).await
    }

    /// Execute a history SELECT that returns one row (used by read_history_version handler).
    /// Binds: $1 = pk value, $2 = version (i64).
    pub async fn query_history_one<'a>(
        executor: &mut TenantExecutor<'a>,
        sql: &str,
        id: &Value,
        version: i64,
    ) -> Result<Option<Value>, AppError> {
        tracing::debug!(sql = %sql, "history query");
        let mut query = sqlx::query(sql);
        query = query.bind(Self::to_sqlx_param(id));
        query = query.bind(version);
        let row = match executor.executor {
            TenantExecutorInner::Pool(pool) => query.fetch_optional(pool).await?,
            TenantExecutorInner::Conn(ref mut conn) => query.fetch_optional(&mut **conn).await?,
        };
        Ok(row.map(|r| row_to_json(&r)))
    }

    async fn query_one_exec<'a>(
        executor: &mut TenantExecutor<'a>,
        sql: &str,
        params: &[Value],
    ) -> Result<Option<Value>, AppError> {
        tracing::debug!(sql = %sql, params = ?params, "query");
        let bind = Self::to_sqlx_param(&params[0]);
        let row = match executor.executor {
            TenantExecutorInner::Pool(pool) => {
                sqlx::query(sql).bind(bind).fetch_optional(pool).await?
            }
            TenantExecutorInner::Conn(ref mut conn) => {
                sqlx::query(sql)
                    .bind(bind)
                    .fetch_optional(&mut **conn)
                    .await?
            }
        };
        Ok(row.map(|r| row_to_json(&r)))
    }

    /// Execute an arbitrary read-only query with positional params, returning rows as JSON.
    ///
    /// Used by the queries feature. The caller is responsible for opening a read-only, sandboxed
    /// transaction (SET TRANSACTION READ ONLY + statement_timeout, and RLS `app.tenant_id`) and
    /// passing a `TenantExecutor::conn` bound to it; this method only binds params and serializes
    /// rows via the same `row_to_json` used for entity CRUD.
    pub async fn run_readonly_query<'a>(
        executor: &mut TenantExecutor<'a>,
        sql: &str,
        params: &[Value],
    ) -> Result<Vec<Value>, AppError> {
        Self::query_many_exec(executor, sql, params).await
    }

    async fn query_many_exec<'a>(
        executor: &mut TenantExecutor<'a>,
        sql: &str,
        params: &[Value],
    ) -> Result<Vec<Value>, AppError> {
        tracing::debug!(sql = %sql, params = ?params, "query");
        let mut query = sqlx::query(sql);
        for p in params {
            query = query.bind(Self::to_sqlx_param(p));
        }
        let rows = match executor.executor {
            TenantExecutorInner::Pool(pool) => query.fetch_all(pool).await?,
            TenantExecutorInner::Conn(ref mut conn) => query.fetch_all(&mut **conn).await?,
        };
        Ok(rows.iter().map(row_to_json).collect())
    }

    /// Bump the `{table}_id_counters` row for (tenant, column, counter key) and return its new
    /// value. Must run inside the insert's transaction so a failed insert gives the number back.
    async fn next_id_counter<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        schema_override: Option<&str>,
        rls_tenant_id: Option<&str>,
        column: &str,
        counter_key: &str,
    ) -> Result<i64, AppError> {
        let schema = schema_override.unwrap_or(&entity.schema_name);
        let counters = format!(
            "\"{}\".\"{}\"",
            schema.replace('"', "\"\""),
            crate::id_format::id_counter_table_name(&entity.table_name).replace('"', "\"\"")
        );
        // Database-strategy tenants own their database; RLS tenants share the counter table.
        let tenant = rls_tenant_id.unwrap_or("");
        let statements = executor.dialect.id_counter_next_sql(&counters);
        let (last, rest) = statements
            .split_last()
            .expect("id_counter_next_sql returns at least one statement");
        for sql in rest {
            tracing::debug!(sql = %sql, "query");
            let q = sqlx::query(sql).bind(tenant).bind(column).bind(counter_key);
            match executor.executor {
                TenantExecutorInner::Pool(pool) => q.execute(pool).await?,
                TenantExecutorInner::Conn(ref mut conn) => q.execute(&mut **conn).await?,
            };
        }
        tracing::debug!(sql = %last, "query");
        let q = sqlx::query_scalar::<_, i64>(last)
            .bind(tenant)
            .bind(column)
            .bind(counter_key);
        let value = match executor.executor {
            TenantExecutorInner::Pool(pool) => q.fetch_one(pool).await?,
            TenantExecutorInner::Conn(ref mut conn) => q.fetch_one(&mut **conn).await?,
        };
        Ok(value)
    }

    async fn execute_returning_one_exec<'a>(
        executor: &mut TenantExecutor<'a>,
        q: &QueryBuf,
    ) -> Result<Option<Value>, AppError> {
        tracing::debug!(sql = %q.sql, params = ?q.params, "query");
        let mut query = sqlx::query(&q.sql);
        for p in &q.params {
            query = query.bind(Self::to_sqlx_param(p));
        }
        let row = match executor.executor {
            TenantExecutorInner::Pool(pool) => query.fetch_optional(pool).await?,
            TenantExecutorInner::Conn(ref mut conn) => query.fetch_optional(&mut **conn).await?,
        };
        Ok(row.map(|r| row_to_json(&r)))
    }

    async fn execute_returning_one_with_params_exec<'a>(
        executor: &mut TenantExecutor<'a>,
        sql: &str,
        params: &[Value],
    ) -> Result<Option<Value>, AppError> {
        tracing::debug!(sql = %sql, params = ?params, "query");
        let mut query = sqlx::query(sql);
        for p in params {
            query = query.bind(Self::to_sqlx_param(p));
        }
        let row = match executor.executor {
            TenantExecutorInner::Pool(pool) => query.fetch_optional(pool).await?,
            TenantExecutorInner::Conn(ref mut conn) => query.fetch_optional(&mut **conn).await?,
        };
        Ok(row.map(|r| row_to_json(&r)))
    }

    fn to_sqlx_param(v: &Value) -> BindValue {
        BindValue::from_json(v).unwrap_or(BindValue::Null)
    }

    /// Snapshot + UPDATE in one transaction (versioning path for update).
    async fn run_versioned_update<'a>(
        executor: &mut TenantExecutor<'a>,
        id: &Value,
        snap_q: QueryBuf,
        upd_q: QueryBuf,
        prune_q: Option<QueryBuf>,
        keep_versions: Option<i64>,
    ) -> Result<Option<Value>, AppError> {
        match executor.executor {
            TenantExecutorInner::Pool(pool) => {
                let mut tx = pool.begin().await?;
                // Snapshot (INSERT INTO _history SELECT ...)
                let mut snap = sqlx::query(&snap_q.sql);
                snap = snap.bind(Self::to_sqlx_param(&snap_q.params[0])); // operation
                snap = snap.bind(Self::to_sqlx_param(id)); // pk
                snap.execute(&mut *tx).await?;
                // Update
                let mut upd = sqlx::query(&upd_q.sql);
                for p in &upd_q.params {
                    upd = upd.bind(Self::to_sqlx_param(p));
                }
                let row = upd.fetch_optional(&mut *tx).await?.map(|r| row_to_json(&r));
                // Prune
                if let (Some(pq), Some(kv)) = (prune_q, keep_versions) {
                    let mut pr = sqlx::query(&pq.sql);
                    pr = pr.bind(Self::to_sqlx_param(id));
                    pr = pr.bind(kv);
                    pr.execute(&mut *tx).await?;
                }
                tx.commit().await?;
                Ok(row)
            }
            TenantExecutorInner::Conn(ref mut conn) => {
                // On an RLS connection we can't open a nested transaction; use SAVEPOINT.
                sqlx::query("SAVEPOINT sp_versioned_update")
                    .execute(&mut **conn)
                    .await?;
                let snap_res = async {
                    let mut snap = sqlx::query(&snap_q.sql);
                    snap = snap.bind(Self::to_sqlx_param(&snap_q.params[0]));
                    snap = snap.bind(Self::to_sqlx_param(id));
                    snap.execute(&mut **conn).await?;
                    let mut upd = sqlx::query(&upd_q.sql);
                    for p in &upd_q.params {
                        upd = upd.bind(Self::to_sqlx_param(p));
                    }
                    let row = upd
                        .fetch_optional(&mut **conn)
                        .await?
                        .map(|r| row_to_json(&r));
                    if let (Some(pq), Some(kv)) = (prune_q, keep_versions) {
                        let mut pr = sqlx::query(&pq.sql);
                        pr = pr.bind(Self::to_sqlx_param(id));
                        pr = pr.bind(kv);
                        pr.execute(&mut **conn).await?;
                    }
                    Ok::<_, sqlx::Error>(row)
                }
                .await;
                match snap_res {
                    Ok(row) => {
                        sqlx::query("RELEASE SAVEPOINT sp_versioned_update")
                            .execute(&mut **conn)
                            .await?;
                        Ok(row)
                    }
                    Err(e) => {
                        sqlx::query("ROLLBACK TO SAVEPOINT sp_versioned_update")
                            .execute(&mut **conn)
                            .await?;
                        Err(AppError::Db(e))
                    }
                }
            }
        }
    }

    /// Snapshot + DELETE in one transaction (versioning path for delete).
    async fn run_versioned_delete<'a>(
        executor: &mut TenantExecutor<'a>,
        id: &Value,
        snap_q: QueryBuf,
        del_q: QueryBuf,
    ) -> Result<Option<Value>, AppError> {
        match executor.executor {
            TenantExecutorInner::Pool(pool) => {
                let mut tx = pool.begin().await?;
                let mut snap = sqlx::query(&snap_q.sql);
                snap = snap.bind(Self::to_sqlx_param(&snap_q.params[0])); // operation
                snap = snap.bind(Self::to_sqlx_param(id)); // pk
                snap.execute(&mut *tx).await?;
                let mut del = sqlx::query(&del_q.sql);
                del = del.bind(Self::to_sqlx_param(id));
                let row = del.fetch_optional(&mut *tx).await?.map(|r| row_to_json(&r));
                tx.commit().await?;
                Ok(row)
            }
            TenantExecutorInner::Conn(ref mut conn) => {
                sqlx::query("SAVEPOINT sp_versioned_delete")
                    .execute(&mut **conn)
                    .await?;
                let snap_res = async {
                    let mut snap = sqlx::query(&snap_q.sql);
                    snap = snap.bind(Self::to_sqlx_param(&snap_q.params[0]));
                    snap = snap.bind(Self::to_sqlx_param(id));
                    snap.execute(&mut **conn).await?;
                    let mut del = sqlx::query(&del_q.sql);
                    del = del.bind(Self::to_sqlx_param(id));
                    let row = del
                        .fetch_optional(&mut **conn)
                        .await?
                        .map(|r| row_to_json(&r));
                    Ok::<_, sqlx::Error>(row)
                }
                .await;
                match snap_res {
                    Ok(row) => {
                        sqlx::query("RELEASE SAVEPOINT sp_versioned_delete")
                            .execute(&mut **conn)
                            .await?;
                        Ok(row)
                    }
                    Err(e) => {
                        sqlx::query("ROLLBACK TO SAVEPOINT sp_versioned_delete")
                            .execute(&mut **conn)
                            .await?;
                        Err(AppError::Db(e))
                    }
                }
            }
        }
    }

    async fn insert_audit<'a>(
        executor: &mut TenantExecutor<'a>,
        entity: &ResolvedEntity,
        action: &str,
        row: &Value,
        pre_row: Option<&Value>,
        audit_by: Option<&str>,
        schema_override: Option<&str>,
    ) -> Result<(), AppError> {
        let schema = schema_override.unwrap_or(&entity.schema_name);
        let audit_table = format!(
            "\"{}\".\"{}\"",
            schema.replace('"', "\"\""),
            format!("{}_audit", entity.table_name).replace('"', "\"\"")
        );

        let changed = if action == "update" {
            pre_row.map(|pre| compute_changed_fields(pre, row, entity))
        } else {
            None
        };

        let mut col_names: Vec<String> = vec![
            "\"audit_action\"".to_string(),
            "\"audit_by\"".to_string(),
            "\"changed_fields\"".to_string(),
        ];
        let mut placeholders: Vec<String> = Vec::new();
        let mut params: Vec<Value> = Vec::new();

        params.push(Value::String(action.to_string()));
        placeholders.push(format!("${}", params.len()));

        params.push(
            audit_by
                .map(|s| Value::String(s.to_string()))
                .unwrap_or(Value::Null),
        );
        placeholders.push(format!("${}", params.len()));

        params.push(changed.unwrap_or(Value::Null));
        placeholders.push(format!("${}::jsonb", params.len()));

        let row_obj = row.as_object();
        for col in &entity.columns {
            let raw = row_obj
                .and_then(|o| o.get(&col.name))
                .cloned()
                .unwrap_or(Value::Null);
            let val = coerce_json_value_for_pg_array(raw, col.pg_type.as_deref());
            let param_num = params.len() + 1;
            let ph = col
                .pg_type
                .as_deref()
                .map(|t| format!("${}::{}", param_num, t))
                .unwrap_or_else(|| format!("${}", param_num));
            col_names.push(format!("\"{}\"", col.name));
            placeholders.push(ph);
            params.push(val);
        }

        let sql = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            audit_table,
            col_names.join(", "),
            placeholders.join(", ")
        );
        tracing::debug!(sql = %sql, "audit insert");

        let mut query = sqlx::query(&sql);
        for p in &params {
            query = query.bind(Self::to_sqlx_param(p));
        }
        match executor.executor {
            TenantExecutorInner::Pool(pool) => {
                query.execute(pool).await?;
            }
            TenantExecutorInner::Conn(ref mut conn) => {
                query.execute(&mut **conn).await?;
            }
        }
        Ok(())
    }
}

fn compute_changed_fields(pre: &Value, post: &Value, entity: &ResolvedEntity) -> Value {
    let pre_obj = match pre.as_object() {
        Some(o) => o,
        None => return Value::Null,
    };
    let post_obj = match post.as_object() {
        Some(o) => o,
        None => return Value::Null,
    };
    let mut changes = serde_json::Map::new();
    for col in &entity.columns {
        let pre_val = pre_obj.get(&col.name).unwrap_or(&Value::Null);
        let post_val = post_obj.get(&col.name).unwrap_or(&Value::Null);
        if pre_val != post_val {
            let mut diff = serde_json::Map::new();
            diff.insert("old".to_string(), pre_val.clone());
            diff.insert("new".to_string(), post_val.clone());
            changes.insert(col.name.clone(), Value::Object(diff));
        }
    }
    Value::Object(changes)
}

fn row_to_json(row: &DbRow) -> Value {
    use sqlx::Column;
    use sqlx::Row;
    let mut map = serde_json::Map::new();
    for col in row.columns() {
        let name = col.name();
        let v = cell_to_value(row, name);
        map.insert(name.to_string(), v);
    }
    Value::Object(map)
}

fn cell_to_value(row: &DbRow, name: &str) -> Value {
    use sqlx::Row;
    if let Ok(Some(n)) = row.try_get::<Option<i16>, _>(name) {
        return Value::Number(n.into());
    }
    if let Ok(Some(n)) = row.try_get::<Option<i32>, _>(name) {
        return Value::Number(n.into());
    }
    if let Ok(Some(n)) = row.try_get::<Option<i64>, _>(name) {
        return Value::Number(n.into());
    }
    if let Ok(Some(n)) = row.try_get::<Option<f32>, _>(name) {
        if let Some(n) = serde_json::Number::from_f64(n as f64) {
            return Value::Number(n);
        }
    }
    if let Ok(Some(n)) = row.try_get::<Option<f64>, _>(name) {
        if let Some(n) = serde_json::Number::from_f64(n) {
            return Value::Number(n);
        }
    }
    if let Ok(Some(b)) = row.try_get::<Option<bool>, _>(name) {
        return Value::Bool(b);
    }
    #[cfg(feature = "postgres")]
    if let Ok(Some(vec)) = row.try_get::<Option<Vec<String>>, _>(name) {
        return Value::Array(vec.into_iter().map(Value::String).collect());
    }
    #[cfg(feature = "postgres")]
    if let Ok(Some(vec)) = row.try_get::<Option<Vec<uuid::Uuid>>, _>(name) {
        return Value::Array(
            vec.into_iter()
                .map(|u| Value::String(u.to_string()))
                .collect(),
        );
    }
    #[cfg(feature = "postgres")]
    if let Ok(Some(vec)) = row.try_get::<Option<Vec<i64>>, _>(name) {
        return Value::Array(vec.into_iter().map(|n| Value::Number(n.into())).collect());
    }
    if let Ok(Some(u)) = row.try_get::<Option<uuid::Uuid>, _>(name) {
        return Value::String(u.to_string());
    }
    if let Ok(Some(d)) = row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>(name) {
        return Value::String(d.to_rfc3339());
    }
    if let Ok(Some(d)) = row.try_get::<Option<chrono::NaiveDateTime>, _>(name) {
        return Value::String(d.format("%Y-%m-%dT%H:%M:%S%.f").to_string());
    }
    if let Ok(Some(d)) = row.try_get::<Option<chrono::NaiveDate>, _>(name) {
        return Value::String(d.format("%Y-%m-%d").to_string());
    }
    if let Ok(Some(s)) = row.try_get::<Option<String>, _>(name) {
        // Numeric columns are selected as ::text; parse so we return a JSON number not string
        if let Ok(n) = s.trim().parse::<f64>() {
            if let Some(num) = serde_json::Number::from_f64(n) {
                return Value::Number(num);
            }
        }
        return Value::String(s);
    }
    if let Ok(Some(j)) = row.try_get::<Option<serde_json::Value>, _>(name) {
        return j;
    }
    Value::Null
}
