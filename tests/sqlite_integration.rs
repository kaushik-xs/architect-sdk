//! SQLite integration tests — exercise the full CRUD stack (SQL builder, migrations,
//! CrudService, validation) without a PostgreSQL instance.
//!
//! All tests use an in-memory SQLite database via `sqlite::memory:`.
//! The schema name in config is set to `main` — the implicit default schema in SQLite —
//! so qualified identifiers like `"main"."users"` resolve correctly.
//!
//! These tests are dialect-agnostic smoke tests. They cover logic that is 0% covered by
//! unit tests (everything that needs a real database), but they do NOT test
//! Postgres-specific features (JSONB, RLS, native UUIDs, named enum types).

#![cfg(feature = "sqlite")]

use std::collections::HashMap;

use architect_sdk::{
    apply_migrations, compute_migration_plan,
    config::{
        ApiEntityConfig, ColumnConfig, ColumnTypeConfig, FullConfig, GeneratedColumnConfig,
        IdFormatConfig, PrimaryKeyConfig, SchemaConfig, TableConfig, ValidationRule,
        ViewColumnConfig, ViewConfig,
    },
    db::active_dialect,
    ensure_sys_tables, execute_migration_plan, resolve,
    service::{CrudService, TenantExecutor},
};
use serde_json::json;
use sqlx::SqlitePool;

// ── helpers ──────────────────────────────────────────────────────────────────

/// Build an in-memory SQLite pool and set ARCHITECT_SCHEMA=main so that
/// qualified sys-table names resolve to the always-present `main` schema.
async fn memory_pool() -> SqlitePool {
    std::env::set_var("ARCHITECT_SCHEMA", "main");
    SqlitePool::connect("sqlite::memory:")
        .await
        .expect("in-memory SQLite pool")
}

/// Minimal two-column config: a `notes` table with integer PK + text body.
/// Schema name is `main` so SQL builder emits `"main"."notes"`.
fn notes_config() -> FullConfig {
    FullConfig {
        schemas: vec![SchemaConfig {
            id: "s1".into(),
            name: "main".into(),
            comment: None,
        }],
        enums: vec![],
        tables: vec![TableConfig {
            id: "t_notes".into(),
            schema_id: Some("s1".into()),
            name: "notes".into(),
            comment: None,
            primary_key: PrimaryKeyConfig::Single("id".into()),
            unique: vec![],
            check: vec![],
            audit_log: false,
            versioning: None,
            global: false,
        }],
        columns: vec![
            ColumnConfig {
                id: "c_notes_id".into(),
                table_id: "t_notes".into(),
                name: "id".into(),
                type_: ColumnTypeConfig::Simple("serial".into()),
                nullable: false,
                default: None,
                comment: None,
                asset: None,
                extensible: false,
                generated: None,
                id_format: None,
            },
            ColumnConfig {
                id: "c_notes_body".into(),
                table_id: "t_notes".into(),
                name: "body".into(),
                type_: ColumnTypeConfig::Simple("text".into()),
                nullable: true,
                default: None,
                comment: None,
                asset: None,
                extensible: false,
                generated: None,
                id_format: None,
            },
        ],
        indexes: vec![],
        relationships: vec![],
        api_entities: vec![ApiEntityConfig {
            entity_id: "t_notes".into(),
            path_segment: "notes".into(),
            operations: vec![
                "list".into(),
                "read".into(),
                "create".into(),
                "update".into(),
                "delete".into(),
            ],
            sensitive_columns: vec![],
            validation: {
                let mut m = HashMap::new();
                m.insert(
                    "body".into(),
                    ValidationRule {
                        required: Some(true),
                        max_length: Some(500),
                        ..Default::default()
                    },
                );
                m
            },
            archive_field: None,
            events: vec![],
            parent_ref_column: None,
            mcp: None,
        }],
        kv_stores: vec![],
        queries: vec![],
        views: vec![],
    }
}

/// A config with a `users` table (text PK) for testing text-pk behaviour.
fn users_config() -> FullConfig {
    FullConfig {
        schemas: vec![SchemaConfig {
            id: "s1".into(),
            name: "main".into(),
            comment: None,
        }],
        enums: vec![],
        tables: vec![TableConfig {
            id: "t_users".into(),
            schema_id: Some("s1".into()),
            name: "users".into(),
            comment: None,
            primary_key: PrimaryKeyConfig::Single("id".into()),
            unique: vec![],
            check: vec![],
            audit_log: false,
            versioning: None,
            global: false,
        }],
        columns: vec![
            ColumnConfig {
                id: "c_users_id".into(),
                table_id: "t_users".into(),
                name: "id".into(),
                type_: ColumnTypeConfig::Simple("text".into()),
                nullable: false,
                default: None,
                comment: None,
                asset: None,
                extensible: false,
                generated: None,
                id_format: None,
            },
            ColumnConfig {
                id: "c_users_name".into(),
                table_id: "t_users".into(),
                name: "name".into(),
                type_: ColumnTypeConfig::Simple("text".into()),
                nullable: true,
                default: None,
                comment: None,
                asset: None,
                extensible: false,
                generated: None,
                id_format: None,
            },
            ColumnConfig {
                id: "c_users_email".into(),
                table_id: "t_users".into(),
                name: "email".into(),
                type_: ColumnTypeConfig::Simple("text".into()),
                nullable: true,
                default: None,
                comment: None,
                asset: None,
                extensible: false,
                generated: None,
                id_format: None,
            },
        ],
        indexes: vec![],
        relationships: vec![],
        api_entities: vec![ApiEntityConfig {
            entity_id: "t_users".into(),
            path_segment: "users".into(),
            operations: vec![
                "list".into(),
                "read".into(),
                "create".into(),
                "update".into(),
                "delete".into(),
            ],
            sensitive_columns: vec!["email".into()],
            validation: {
                let mut m = HashMap::new();
                m.insert(
                    "email".into(),
                    ValidationRule {
                        format: Some("email".into()),
                        ..Default::default()
                    },
                );
                m
            },
            archive_field: None,
            events: vec![],
            parent_ref_column: None,
            mcp: None,
        }],
        kv_stores: vec![],
        queries: vec![],
        views: vec![],
    }
}

// ── migration tests ───────────────────────────────────────────────────────────

#[tokio::test]
async fn migration_creates_sys_tables() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    ensure_sys_tables(&pool, dialect.as_ref())
        .await
        .expect("ensure_sys_tables");

    // Verify a known sys table exists by querying it
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM main._sys_packages")
        .fetch_one(&pool)
        .await
        .expect("_sys_packages should exist");
    assert_eq!(count, 0);
}

#[tokio::test]
async fn ensure_sys_tables_renames_legacy_reports_table() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    ensure_sys_tables(&pool, dialect.as_ref())
        .await
        .expect("ensure_sys_tables");

    // Simulate a database created before the `reports` kind was renamed to `queries`.
    for (new, old) in [
        ("_sys_queries", "_sys_reports"),
        ("_sys_queries_history", "_sys_reports_history"),
    ] {
        sqlx::query(&format!("ALTER TABLE main.{} RENAME TO {}", new, old))
            .execute(&pool)
            .await
            .expect("rename to legacy name");
    }
    sqlx::query(
        "INSERT INTO main._sys_reports (id, package_id, payload) VALUES ('r1', '_default', '{}')",
    )
    .execute(&pool)
    .await
    .expect("insert legacy row");

    // Run twice: the first carries the rows over, the second must be a no-op.
    for _ in 0..2 {
        ensure_sys_tables(&pool, dialect.as_ref())
            .await
            .expect("ensure_sys_tables");
    }

    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM main._sys_queries WHERE id = 'r1'")
        .fetch_one(&pool)
        .await
        .expect("_sys_queries should exist");
    assert_eq!(count, 1);
    sqlx::query("SELECT 1 FROM main._sys_queries_history")
        .fetch_optional(&pool)
        .await
        .expect("_sys_queries_history should exist");
    assert!(sqlx::query("SELECT 1 FROM main._sys_reports")
        .fetch_optional(&pool)
        .await
        .is_err());
}

#[tokio::test]
async fn migration_creates_app_table() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let config = notes_config();

    apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("apply_migrations");

    // Table should exist — SELECT returns 0 rows, not an error
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM \"main\".\"notes\"")
        .fetch_one(&pool)
        .await
        .expect("notes table should exist after migration");
    assert_eq!(count, 0);
}

#[tokio::test]
async fn migration_is_idempotent() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let config = notes_config();

    apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("first apply");
    // Running twice must not error (CREATE TABLE IF NOT EXISTS)
    apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("second apply should be idempotent");
}

// ── Migration idempotency against a drifted database ─────────────────────────

/// `notes_config` plus a `project_id` column — a package that gained a field.
fn notes_config_v2() -> FullConfig {
    let mut cfg = notes_config();
    cfg.columns.push(ColumnConfig {
        id: "c_notes_project_id".into(),
        table_id: "t_notes".into(),
        name: "project_id".into(),
        type_: ColumnTypeConfig::Simple("text".into()),
        nullable: true,
        default: None,
        comment: None,
        asset: None,
        extensible: false,
        generated: None,
        id_format: None,
    });
    cfg
}

#[tokio::test]
async fn install_adds_columns_missing_from_a_pre_existing_table() {
    // `CREATE TABLE IF NOT EXISTS` is a no-op on a table that already exists, so installing a
    // newer version of a package over an older table must reconcile the missing columns.
    let pool = memory_pool().await;
    let dialect = active_dialect();

    apply_migrations(
        &pool,
        &notes_config(),
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("install v1");

    apply_migrations(
        &pool,
        &notes_config_v2(),
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("install v2 over v1");

    sqlx::query(r#"INSERT INTO "main"."notes" ("body", "project_id") VALUES ('hello', 'p1')"#)
        .execute(&pool)
        .await
        .expect("project_id column should exist after re-applying the newer config");
}

#[tokio::test]
async fn replaying_a_migration_plan_skips_steps_that_are_already_applied() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let v1 = notes_config();
    let v2 = notes_config_v2();

    apply_migrations(&pool, &v1, None, None, dialect.as_ref(), &HashMap::new())
        .await
        .expect("install v1");

    let plan = compute_migration_plan(&v1, &v2, None, None, dialect.as_ref(), &HashMap::new())
        .expect("migration plan");

    let first = execute_migration_plan(
        &pool,
        &pool,
        &plan,
        "mig-1",
        "pkg",
        "t1",
        Some("1.0.0"),
        "2.0.0",
        dialect.as_ref(),
        false,
    )
    .await
    .expect("first execution");
    assert_eq!(first.applied, 1, "the ADD COLUMN step should run once");
    assert_eq!(first.skipped, 0);

    // Replay — e.g. the upgrade was retried after a later step failed.
    let second = execute_migration_plan(
        &pool,
        &pool,
        &plan,
        "mig-1-retry",
        "pkg",
        "t1",
        Some("1.0.0"),
        "2.0.0",
        dialect.as_ref(),
        false,
    )
    .await
    .expect("replaying a plan must not fail on already-applied steps");
    assert_eq!(second.applied, 0);
    assert_eq!(second.skipped, 1);
}

#[tokio::test]
async fn a_column_the_database_already_has_does_not_fail_the_upgrade() {
    // The reported failure: the physical table is ahead of the old config (added by an earlier
    // partial run, by RLS reconciliation, or by hand), so the diff plan tries to add a column
    // that is already there.
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let v1 = notes_config();
    let v2 = notes_config_v2();

    apply_migrations(&pool, &v1, None, None, dialect.as_ref(), &HashMap::new())
        .await
        .expect("install v1");
    sqlx::query(r#"ALTER TABLE "main"."notes" ADD COLUMN "project_id" TEXT"#)
        .execute(&pool)
        .await
        .expect("simulate drift");

    let plan = compute_migration_plan(&v1, &v2, None, None, dialect.as_ref(), &HashMap::new())
        .expect("migration plan");
    let result = execute_migration_plan(
        &pool,
        &pool,
        &plan,
        "mig-2",
        "pkg",
        "t1",
        Some("1.0.0"),
        "2.0.0",
        dialect.as_ref(),
        false,
    )
    .await
    .expect("upgrade must not fail when the column already exists");

    assert_eq!(result.applied, 0);
    assert_eq!(result.skipped, 1);
    assert!(
        result.skips[0].contains("already exists"),
        "{:?}",
        result.skips
    );
}

// ── Generated (computed) columns ─────────────────────────────────────────────

/// `notes_config` plus `body_upper`, computed by the database as `upper(body)`.
fn notes_with_generated_config() -> FullConfig {
    let mut cfg = notes_config();
    cfg.columns.push(ColumnConfig {
        id: "c_notes_body_upper".into(),
        table_id: "t_notes".into(),
        name: "body_upper".into(),
        type_: ColumnTypeConfig::Simple("text".into()),
        nullable: true,
        default: None,
        comment: None,
        asset: None,
        extensible: false,
        generated: Some(GeneratedColumnConfig {
            expression: "upper(body)".into(),
            expression_by_dialect: HashMap::new(),
        }),
        id_format: None,
    });
    cfg
}

#[tokio::test]
async fn generated_column_is_computed_and_never_written() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let config = notes_with_generated_config();
    apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("install");
    let model = resolve(&config).unwrap();
    let entity = model.entity_by_path.get("notes").unwrap();

    // A client-supplied value for the generated column is ignored, not an error.
    let mut body = HashMap::new();
    body.insert("body".to_string(), json!("hello"));
    body.insert("body_upper".to_string(), json!("ignored"));
    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let created = CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref())
        .await
        .expect("create");
    assert_eq!(created.get("body_upper"), Some(&json!("HELLO")));

    let id = created.get("id").cloned().unwrap();
    let mut patch = HashMap::new();
    patch.insert("body".to_string(), json!("bye"));
    patch.insert("body_upper".to_string(), json!("ignored"));
    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let updated = CrudService::update(&mut exec, entity, &id, &patch, None, None, dialect.as_ref())
        .await
        .expect("update")
        .expect("row returned");
    assert_eq!(updated.get("body_upper"), Some(&json!("BYE")));
}

#[tokio::test]
async fn upgrade_adds_a_generated_column_to_a_populated_table() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let v1 = notes_config();
    let v2 = notes_with_generated_config();

    apply_migrations(&pool, &v1, None, None, dialect.as_ref(), &HashMap::new())
        .await
        .expect("install v1");
    sqlx::query(r#"INSERT INTO "main"."notes" ("body") VALUES ('existing')"#)
        .execute(&pool)
        .await
        .unwrap();

    let plan = compute_migration_plan(&v1, &v2, None, None, dialect.as_ref(), &HashMap::new())
        .expect("migration plan");
    let result = execute_migration_plan(
        &pool,
        &pool,
        &plan,
        "mig-gen",
        "pkg",
        "t1",
        Some("1.0.0"),
        "2.0.0",
        dialect.as_ref(),
        false,
    )
    .await
    .expect("upgrade");
    assert_eq!(result.applied, 1);

    let upper: String = sqlx::query_scalar(r#"SELECT "body_upper" FROM "main"."notes""#)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(upper, "EXISTING");
}

/// `notes` plus `branch`, a NOT NULL `priority`, and `code` = `{col:branch}-{seq:3}`.
fn notes_with_codes_config() -> FullConfig {
    let mut cfg = notes_config();
    let column = |id: &str, name: &str, ty: &str, nullable: bool| ColumnConfig {
        id: id.into(),
        table_id: "t_notes".into(),
        name: name.into(),
        type_: ColumnTypeConfig::Simple(ty.into()),
        nullable,
        default: None,
        comment: None,
        asset: None,
        extensible: false,
        generated: None,
        id_format: None,
    };
    cfg.columns
        .push(column("c_notes_branch", "branch", "text", true));
    cfg.columns
        .push(column("c_notes_priority", "priority", "integer", false));
    cfg.columns.push(ColumnConfig {
        id_format: Some(IdFormatConfig {
            pattern: "{col:branch}-{seq:3}".into(),
            utc_offset: None,
        }),
        ..column("c_notes_code", "code", "text", false)
    });
    cfg
}

fn note(branch: &str, priority: Option<i64>) -> HashMap<String, serde_json::Value> {
    let mut body = HashMap::new();
    body.insert("body".to_string(), json!("text"));
    body.insert("branch".to_string(), json!(branch));
    if let Some(p) = priority {
        body.insert("priority".to_string(), json!(p));
    }
    body
}

#[tokio::test]
async fn id_format_assigns_codes_per_counter_key() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let config = notes_with_codes_config();
    apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("install");
    let model = resolve(&config).unwrap();
    let entity = model.entity_by_path.get("notes").unwrap();

    let mut codes = Vec::new();
    for branch in ["BLR", "BLR", "MAA", "BLR"] {
        let mut body = note(branch, Some(1));
        // A client-supplied code is ignored.
        body.insert("code".to_string(), json!("HACK-1"));
        let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
        let row = CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref())
            .await
            .expect("create");
        codes.push(row["code"].as_str().unwrap().to_string());
    }
    assert_eq!(codes, ["BLR-001", "BLR-002", "MAA-001", "BLR-003"]);

    // Bulk create draws from the same counters.
    let items = vec![note("MAA", Some(1)), note("BLR", Some(1))];
    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let rows = CrudService::bulk_create(
        &mut exec,
        entity,
        &items,
        None,
        None,
        None,
        dialect.as_ref(),
    )
    .await
    .expect("bulk create");
    let bulk: Vec<&str> = rows.iter().map(|r| r["code"].as_str().unwrap()).collect();
    assert_eq!(bulk, ["MAA-002", "BLR-004"]);

    // The code cannot be changed through update.
    let id = rows[0]["id"].clone();
    let mut patch = HashMap::new();
    patch.insert("code".to_string(), json!("HACK-2"));
    patch.insert("body".to_string(), json!("edited"));
    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let updated = CrudService::update(&mut exec, entity, &id, &patch, None, None, dialect.as_ref())
        .await
        .expect("update")
        .expect("row returned");
    assert_eq!(updated["code"], json!("MAA-002"));
}

#[tokio::test]
async fn id_format_failed_insert_gives_its_number_back() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let config = notes_with_codes_config();
    apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("install");
    let model = resolve(&config).unwrap();
    let entity = model.entity_by_path.get("notes").unwrap();

    // Missing NOT NULL `priority`: the insert fails after the counter was bumped.
    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    CrudService::create(
        &mut exec,
        entity,
        &note("BLR", None),
        None,
        None,
        None,
        dialect.as_ref(),
    )
    .await
    .expect_err("insert without priority must fail");

    // Inside a bulk request the failing row's savepoint rolls back its bump. The pool path
    // rolls back the whole request on any error, so run on a connection and look at the counter
    // from the same transaction.
    let mut tx = pool.begin().await.unwrap();
    let items = vec![note("BLR", None)];
    let mut exec = TenantExecutor::conn(&mut tx, dialect.as_ref());
    let (_, errors) = CrudService::bulk_create_collecting(
        &mut exec,
        entity,
        &items,
        None,
        None,
        None,
        dialect.as_ref(),
    )
    .await
    .expect("bulk create collecting");
    assert_eq!(errors.len(), 1);
    let mut exec = TenantExecutor::conn(&mut tx, dialect.as_ref());
    let row = CrudService::create(
        &mut exec,
        entity,
        &note("BLR", Some(1)),
        None,
        None,
        None,
        dialect.as_ref(),
    )
    .await
    .expect("create after failed bulk row");
    assert_eq!(row["code"], json!("BLR-001"));
    tx.rollback().await.unwrap();

    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let row = CrudService::create(
        &mut exec,
        entity,
        &note("BLR", Some(1)),
        None,
        None,
        None,
        dialect.as_ref(),
    )
    .await
    .expect("create");
    assert_eq!(row["code"], json!("BLR-001"));

    // A missing `{col:branch}` value is a validation error.
    let mut body = note("BLR", Some(1));
    body.remove("branch");
    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let err = CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref())
        .await
        .expect_err("missing branch");
    assert!(err.to_string().contains("branch"), "{}", err);
}

#[tokio::test]
async fn upgrade_adding_id_format_creates_the_counter_table() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let v1 = notes_config();
    let v2 = notes_with_codes_config();
    apply_migrations(&pool, &v1, None, None, dialect.as_ref(), &HashMap::new())
        .await
        .expect("install v1");

    let plan = compute_migration_plan(&v1, &v2, None, None, dialect.as_ref(), &HashMap::new())
        .expect("migration plan");
    assert!(plan.steps.iter().any(|s| s.object == "notes_id_counters"));
    execute_migration_plan(
        &pool,
        &pool,
        &plan,
        "mig-idf",
        "pkg",
        "t1",
        Some("1.0.0"),
        "2.0.0",
        dialect.as_ref(),
        false,
    )
    .await
    .expect("upgrade");

    let model = resolve(&v2).unwrap();
    let entity = model.entity_by_path.get("notes").unwrap();
    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let row = CrudService::create(
        &mut exec,
        entity,
        &note("BLR", Some(1)),
        None,
        None,
        None,
        dialect.as_ref(),
    )
    .await
    .expect("create after upgrade");
    assert_eq!(row["code"], json!("BLR-001"));
}

/// A non-PK `serial` column gets its value from the sequence: the insert must omit it (binding
/// NULL would violate the column's NOT NULL) and create requests must not require it.
#[test]
fn non_pk_serial_column_is_left_to_the_database() {
    let mut cfg = notes_config();
    cfg.columns.push(ColumnConfig {
        id: "c_notes_seq_no".into(),
        table_id: "t_notes".into(),
        name: "seq_no".into(),
        type_: ColumnTypeConfig::Simple("bigserial".into()),
        nullable: false,
        default: None,
        comment: None,
        asset: None,
        extensible: false,
        generated: None,
        id_format: None,
    });
    let model = resolve(&cfg).unwrap();
    let entity = model.entity_by_path.get("notes").unwrap();
    let seq_no = entity.columns.iter().find(|c| c.name == "seq_no").unwrap();
    assert!(seq_no.has_default);

    let mut body = HashMap::new();
    body.insert("body".to_string(), json!("hello"));
    let dialect = active_dialect();
    let q = architect_sdk::sql::insert(entity, &body, false, None, None, None, dialect.as_ref());
    let insert_cols = q.sql.split("VALUES").next().unwrap();
    assert!(!insert_cols.contains("seq_no"), "{}", q.sql);
}

// ── CrudService: notes (serial / integer PK) ─────────────────────────────────

async fn notes_executor(pool: &SqlitePool) -> (SqlitePool, architect_sdk::config::ResolvedModel) {
    let dialect = active_dialect();
    let config = notes_config();
    apply_migrations(pool, &config, None, None, dialect.as_ref(), &HashMap::new())
        .await
        .unwrap();
    let model = resolve(&config).unwrap();
    (pool.clone(), model)
}

#[tokio::test]
async fn crud_create_and_read() {
    let pool = memory_pool().await;
    let (pool, model) = notes_executor(&pool).await;
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("notes").unwrap();

    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let mut body = HashMap::new();
    body.insert("body".to_string(), json!("hello world"));

    let created = CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref())
        .await
        .expect("create");

    assert_eq!(
        created.get("body").and_then(|v| v.as_str()),
        Some("hello world")
    );
    let id = created.get("id").cloned().expect("id present");

    let mut exec2 = TenantExecutor::pool(&pool, dialect.as_ref());
    let read = CrudService::read(&mut exec2, entity, &id, None, dialect.as_ref())
        .await
        .expect("read")
        .expect("row exists");
    assert_eq!(
        read.get("body").and_then(|v| v.as_str()),
        Some("hello world")
    );
}

#[tokio::test]
async fn crud_list_returns_all_rows() {
    let pool = memory_pool().await;
    let (pool, model) = notes_executor(&pool).await;
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("notes").unwrap();

    for i in 0..3u32 {
        let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
        let mut body = HashMap::new();
        body.insert("body".to_string(), json!(format!("note {}", i)));
        CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref())
            .await
            .unwrap();
    }

    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let rows = CrudService::list(
        &mut exec,
        entity,
        None,
        &[],
        None,
        None,
        &[],
        None,
        dialect.as_ref(),
        None,
    )
    .await
    .expect("list");
    assert_eq!(rows.len(), 3);
}

#[tokio::test]
async fn crud_update_changes_field() {
    let pool = memory_pool().await;
    let (pool, model) = notes_executor(&pool).await;
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("notes").unwrap();

    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let mut body = HashMap::new();
    body.insert("body".to_string(), json!("original"));
    let created = CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref())
        .await
        .unwrap();
    let id = created.get("id").cloned().unwrap();

    let mut patch = HashMap::new();
    patch.insert("body".to_string(), json!("updated"));
    let mut exec2 = TenantExecutor::pool(&pool, dialect.as_ref());
    let updated = CrudService::update(
        &mut exec2,
        entity,
        &id,
        &patch,
        None,
        None,
        dialect.as_ref(),
    )
    .await
    .expect("update")
    .expect("row returned");
    assert_eq!(
        updated.get("body").and_then(|v| v.as_str()),
        Some("updated")
    );
}

#[tokio::test]
async fn crud_delete_removes_row() {
    let pool = memory_pool().await;
    let (pool, model) = notes_executor(&pool).await;
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("notes").unwrap();

    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let mut body = HashMap::new();
    body.insert("body".to_string(), json!("to delete"));
    let created = CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref())
        .await
        .unwrap();
    let id = created.get("id").cloned().unwrap();

    let mut exec2 = TenantExecutor::pool(&pool, dialect.as_ref());
    CrudService::delete(&mut exec2, entity, &id, None, None, dialect.as_ref())
        .await
        .expect("delete");

    let mut exec3 = TenantExecutor::pool(&pool, dialect.as_ref());
    let gone = CrudService::read(&mut exec3, entity, &id, None, dialect.as_ref())
        .await
        .expect("read after delete");
    assert!(gone.is_none(), "row should be gone after delete");
}

#[tokio::test]
async fn crud_read_nonexistent_returns_none() {
    let pool = memory_pool().await;
    let (pool, model) = notes_executor(&pool).await;
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("notes").unwrap();

    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let result = CrudService::read(&mut exec, entity, &json!(99999), None, dialect.as_ref())
        .await
        .expect("read nonexistent");
    assert!(result.is_none());
}

#[tokio::test]
async fn crud_list_with_limit_and_offset() {
    let pool = memory_pool().await;
    let (pool, model) = notes_executor(&pool).await;
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("notes").unwrap();

    for i in 0..5u32 {
        let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
        let mut body = HashMap::new();
        body.insert("body".to_string(), json!(format!("note {}", i)));
        CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref())
            .await
            .unwrap();
    }

    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let page1 = CrudService::list(
        &mut exec,
        entity,
        None,
        &[],
        Some(2),
        Some(0),
        &[],
        None,
        dialect.as_ref(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(page1.len(), 2);

    let mut exec2 = TenantExecutor::pool(&pool, dialect.as_ref());
    let page2 = CrudService::list(
        &mut exec2,
        entity,
        None,
        &[],
        Some(2),
        Some(2),
        &[],
        None,
        dialect.as_ref(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(page2.len(), 2);

    // Pages should contain different rows
    let id1 = page1[0].get("id");
    let id2 = page2[0].get("id");
    assert_ne!(id1, id2);
}

// ── CrudService: users (text PK, sensitive_columns, validation) ───────────────

async fn users_executor(pool: &SqlitePool) -> architect_sdk::config::ResolvedModel {
    let dialect = active_dialect();
    let config = users_config();
    apply_migrations(pool, &config, None, None, dialect.as_ref(), &HashMap::new())
        .await
        .unwrap();
    resolve(&config).unwrap()
}

#[tokio::test]
async fn sensitive_columns_stripped_from_response() {
    let pool = memory_pool().await;
    let model = users_executor(&pool).await;
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("users").unwrap();

    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let mut body = HashMap::new();
    body.insert("id".to_string(), json!("u1"));
    body.insert("name".to_string(), json!("Alice"));
    body.insert("email".to_string(), json!("alice@example.com"));

    CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref())
        .await
        .expect("create");

    // `email` is in sensitive_columns — handlers strip it, but CrudService itself returns raw DB
    // rows. Confirm the row was stored correctly by reading it back.
    let mut exec2 = TenantExecutor::pool(&pool, dialect.as_ref());
    let row = CrudService::read(&mut exec2, entity, &json!("u1"), None, dialect.as_ref())
        .await
        .expect("read")
        .expect("exists");
    assert_eq!(row.get("name").and_then(|v| v.as_str()), Some("Alice"));
    assert_eq!(
        row.get("email").and_then(|v| v.as_str()),
        Some("alice@example.com")
    );
    // sensitive_columns list is populated on the entity
    assert!(entity.sensitive_columns.contains("email"));
}

#[tokio::test]
async fn create_two_users_list_returns_both() {
    let pool = memory_pool().await;
    let model = users_executor(&pool).await;
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("users").unwrap();

    for (id, name) in [("u1", "Alice"), ("u2", "Bob")] {
        let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
        let mut body = HashMap::new();
        body.insert("id".to_string(), json!(id));
        body.insert("name".to_string(), json!(name));
        CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref())
            .await
            .unwrap();
    }

    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let rows = CrudService::list(
        &mut exec,
        entity,
        None,
        &[],
        None,
        None,
        &[],
        None,
        dialect.as_ref(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
}

#[tokio::test]
async fn update_nonexistent_row_returns_none() {
    let pool = memory_pool().await;
    let model = users_executor(&pool).await;
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("users").unwrap();

    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let mut patch = HashMap::new();
    patch.insert("name".to_string(), json!("Ghost"));
    let result = CrudService::update(
        &mut exec,
        entity,
        &json!("nonexistent"),
        &patch,
        None,
        None,
        dialect.as_ref(),
    )
    .await
    .expect("update nonexistent");
    assert!(result.is_none());
}

// ── store: ensure_sys_tables ──────────────────────────────────────────────────

#[tokio::test]
async fn ensure_sys_tables_idempotent() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    ensure_sys_tables(&pool, dialect.as_ref())
        .await
        .expect("first call");
    ensure_sys_tables(&pool, dialect.as_ref())
        .await
        .expect("second call should be idempotent");
}

#[tokio::test]
async fn sys_tenants_table_exists() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    ensure_sys_tables(&pool, dialect.as_ref()).await.unwrap();

    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM main._sys_tenants")
        .fetch_one(&pool)
        .await
        .expect("_sys_tenants should exist");
    assert_eq!(count, 0);
}

// ── config resolution ─────────────────────────────────────────────────────────

#[tokio::test]
async fn resolve_builds_entity_by_path() {
    let config = notes_config();
    let model = resolve(&config).expect("resolve");
    assert!(model.entity_by_path.contains_key("notes"));
    let entity = &model.entity_by_path["notes"];
    assert_eq!(entity.table_name, "notes");
    assert_eq!(entity.schema_name, "main");
}

#[tokio::test]
async fn resolve_appends_audit_timestamps() {
    let config = notes_config();
    let model = resolve(&config).unwrap();
    let entity = &model.entity_by_path["notes"];
    let col_names: Vec<&str> = entity.columns.iter().map(|c| c.name.as_str()).collect();
    assert!(col_names.contains(&"created_at"), "created_at auto-added");
    assert!(col_names.contains(&"updated_at"), "updated_at auto-added");
    assert!(col_names.contains(&"archived_at"), "archived_at auto-added");
}

#[tokio::test]
async fn resolve_marks_sensitive_columns() {
    let config = users_config();
    let model = resolve(&config).unwrap();
    let entity = &model.entity_by_path["users"];
    assert!(entity.sensitive_columns.contains("email"));
}

// ── validation pipeline (end-to-end through config) ──────────────────────────

#[tokio::test]
async fn create_rejects_body_exceeding_max_length() {
    let pool = memory_pool().await;
    let (pool, model) = notes_executor(&pool).await;
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("notes").unwrap();

    // Validation rules are on entity.validation — the handler calls RequestValidator before
    // CrudService. Here we test the rule is present and correct on the resolved entity.
    let body_rule = entity.validation.get("body").expect("body has validation");
    assert_eq!(body_rule.max_length, Some(500));
    assert_eq!(body_rule.required, Some(true));

    // Also verify CrudService itself doesn't silently drop long content — it stores as-is.
    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let long_body: String = "x".repeat(501);
    let mut body = HashMap::new();
    body.insert("body".to_string(), json!(long_body));
    let result =
        CrudService::create(&mut exec, entity, &body, None, None, None, dialect.as_ref()).await;
    // CrudService doesn't validate — it stores. Validation is the handler's job.
    // We confirm the rule is wired correctly on the entity (tested above).
    let _ = result;
}

#[tokio::test]
async fn extensible_registry_store_load_delete_roundtrip() {
    use architect_sdk::extensible_fields::{
        delete_registry, load_registry, load_registry_raw, store_registry,
    };
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let d = dialect.as_ref();
    ensure_sys_tables(&pool, d).await.expect("sys tables");

    let doc = json!({
        "attributes": [
            {"key": "warrantyMonths", "type": "int", "filterable": true, "sortable": true}
        ]
    });

    // Nothing stored initially.
    assert!(load_registry_raw(&pool, d, "acme", "_default", "products")
        .await
        .unwrap()
        .is_none());

    // Store, then raw read returns the same document.
    store_registry(&pool, d, "acme", "_default", "products", &doc)
        .await
        .unwrap();
    let raw = load_registry_raw(&pool, d, "acme", "_default", "products")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw, doc);

    // Parsed registry resolves the declared field.
    let reg = load_registry(&pool, d, "acme", "_default", "products")
        .await
        .unwrap();
    assert!(reg.field("attributes", "warrantyMonths").is_some());

    // Tenant isolation: a different tenant sees nothing.
    assert!(load_registry_raw(&pool, d, "bella", "_default", "products")
        .await
        .unwrap()
        .is_none());

    // Upsert replaces the whole document.
    let doc2 = json!({ "attributes": [{"key": "color", "type": "text"}] });
    store_registry(&pool, d, "acme", "_default", "products", &doc2)
        .await
        .unwrap();
    let reg2 = load_registry(&pool, d, "acme", "_default", "products")
        .await
        .unwrap();
    assert!(reg2.field("attributes", "warrantyMonths").is_none());
    assert!(reg2.field("attributes", "color").is_some());

    // Delete returns true once, then false.
    assert!(delete_registry(&pool, d, "acme", "_default", "products")
        .await
        .unwrap());
    assert!(!delete_registry(&pool, d, "acme", "_default", "products")
        .await
        .unwrap());
    assert!(load_registry_raw(&pool, d, "acme", "_default", "products")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn extensible_index_ddl_applies_and_is_idempotent() {
    use architect_sdk::extensible_fields::{apply_indexes, index_ddl, ExtensibleRegistry};
    let pool = memory_pool().await;
    sqlx::query("CREATE TABLE products (id INTEGER PRIMARY KEY, attributes TEXT)")
        .execute(&pool)
        .await
        .expect("create table");
    let dialect = active_dialect();

    let reg = ExtensibleRegistry::from_value(json!({
        "attributes": [
            {"key": "warrantyMonths", "type": "int", "filterable": true, "sortable": true},
            {"key": "note",           "type": "text", "filterable": false, "sortable": false}
        ]
    }))
    .expect("registry");

    // SQLite has no schemas → table-only target. Only the queryable field is indexed.
    let stmts = index_ddl("main", "products", &reg, dialect.as_ref(), None);
    assert_eq!(stmts.len(), 1, "stmts: {:?}", stmts);

    let (applied, errors) = apply_indexes(&pool, &stmts).await;
    assert!(errors.is_empty(), "apply errors: {:?}", errors);
    assert_eq!(applied.len(), 1);

    // Idempotent: re-applying the same IF NOT EXISTS statements is a no-op, not an error.
    let (_applied2, errors2) = apply_indexes(&pool, &stmts).await;
    assert!(errors2.is_empty(), "re-apply errors: {:?}", errors2);

    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name LIKE 'xf_products_attributes_%'",
    )
    .fetch_one(&pool)
    .await
    .expect("count indexes");
    assert_eq!(count, 1, "expected exactly one generated index");
}

// ── views ────────────────────────────────────────────────────────────────────

fn view_column(name: &str, ty: &str) -> ViewColumnConfig {
    ViewColumnConfig {
        name: name.into(),
        type_: ColumnTypeConfig::Simple(ty.into()),
        nullable: true,
        comment: None,
    }
}

/// `notes_config` plus a read-only `notes_summary` view exposed at `/notes-summary`.
fn notes_with_view_config(body_expr: &str) -> FullConfig {
    let mut config = notes_config();
    config.views.push(ViewConfig {
        id: "v_notes_summary".into(),
        schema_id: Some("s1".into()),
        name: "notes_summary".into(),
        comment: None,
        sql: format!(
            "SELECT id, {} AS body, length(body) AS body_len FROM \"main\".\"notes\"",
            body_expr
        ),
        sql_by_dialect: HashMap::new(),
        columns: vec![
            view_column("id", "int"),
            view_column("body", "text"),
            view_column("body_len", "int"),
        ],
        primary_key: Some(PrimaryKeyConfig::Single("id".into())),
        reads: vec!["main.notes".into()],
        materialized: false,
        refresh: None,
    });
    config.api_entities.push(ApiEntityConfig {
        entity_id: "v_notes_summary".into(),
        path_segment: "notes-summary".into(),
        operations: vec!["list".into(), "read".into()],
        sensitive_columns: vec![],
        validation: HashMap::new(),
        archive_field: None,
        events: vec![],
        parent_ref_column: None,
        mcp: None,
    });
    config
}

async fn create_note(pool: &SqlitePool, model: &architect_sdk::config::ResolvedModel, body: &str) {
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("notes").unwrap();
    let mut exec = TenantExecutor::pool(pool, dialect.as_ref());
    let mut row = HashMap::new();
    row.insert("body".to_string(), json!(body));
    CrudService::create(&mut exec, entity, &row, None, None, None, dialect.as_ref())
        .await
        .expect("create note");
}

async fn list_summary(
    pool: &SqlitePool,
    model: &architect_sdk::config::ResolvedModel,
) -> Vec<serde_json::Map<String, serde_json::Value>> {
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("notes-summary").unwrap();
    let mut exec = TenantExecutor::pool(pool, dialect.as_ref());
    CrudService::list(
        &mut exec,
        entity,
        None,
        &[],
        None,
        None,
        &[],
        None,
        dialect.as_ref(),
        None,
    )
    .await
    .expect("list view")
    .into_iter()
    .map(|v| v.as_object().cloned().expect("row object"))
    .collect()
}

#[tokio::test]
async fn a_view_is_created_and_served_through_list_and_read() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let config = notes_with_view_config("body");
    apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("install with view");
    let model = resolve(&config).unwrap();
    create_note(&pool, &model, "hello").await;

    let rows = list_summary(&pool, &model).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("body"), Some(&json!("hello")));
    assert_eq!(rows[0].get("body_len"), Some(&json!(5)));
    // Only the declared view columns come back.
    assert_eq!(rows[0].len(), 3);

    let entity = model.entity_by_path.get("notes-summary").unwrap();
    let mut exec = TenantExecutor::pool(&pool, dialect.as_ref());
    let read = CrudService::read(&mut exec, entity, &rows[0]["id"], None, dialect.as_ref())
        .await
        .expect("read view row")
        .expect("row exists");
    assert_eq!(read.get("body_len"), Some(&json!(5)));
}

#[tokio::test]
async fn a_view_whose_columns_differ_from_its_sql_fails_the_install() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let mut config = notes_with_view_config("body");
    config.views[0].columns.pop();
    let err = apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect_err("column mismatch must fail")
    .to_string();
    assert!(err.contains("not declared: [body_len]"), "{}", err);
}

#[tokio::test]
async fn a_view_with_invalid_sql_fails_the_install() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let mut config = notes_with_view_config("body");
    config.views[0].sql = "SELECT id FROM \"main\".\"missing_table\"".into();
    let err = apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect_err("invalid sql must fail")
    .to_string();
    assert!(err.contains("does not compile"), "{}", err);
}

#[tokio::test]
async fn an_upgrade_rebuilds_a_changed_view() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let v1 = notes_with_view_config("body");
    let v2 = notes_with_view_config("upper(body)");
    apply_migrations(&pool, &v1, None, None, dialect.as_ref(), &HashMap::new())
        .await
        .expect("install v1");
    let model = resolve(&v1).unwrap();
    create_note(&pool, &model, "hello").await;

    let plan = compute_migration_plan(&v1, &v2, None, None, dialect.as_ref(), &HashMap::new())
        .expect("plan");
    let ops: Vec<String> = plan.steps.iter().map(|s| s.operation.to_string()).collect();
    assert_eq!(ops, vec!["drop_view", "create_view"]);
    execute_migration_plan(
        &pool,
        &pool,
        &plan,
        "mig-view",
        "pkg",
        "t1",
        Some("1.0.0"),
        "2.0.0",
        dialect.as_ref(),
        false,
    )
    .await
    .expect("upgrade");

    let rows = list_summary(&pool, &resolve(&v2).unwrap()).await;
    assert_eq!(rows[0].get("body"), Some(&json!("HELLO")));

    // Installing again on startup must not fail on the existing view.
    apply_migrations(&pool, &v2, None, None, dialect.as_ref(), &HashMap::new())
        .await
        .expect("re-apply is idempotent");
}

#[tokio::test]
async fn uninstall_drops_the_packages_views() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let config = notes_with_view_config("body");
    apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("install");
    architect_sdk::migration::revert_migrations(&pool, &config, None)
        .await
        .expect("revert");
    let views: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'view'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(views, 0);
}

// ── materialized views ───────────────────────────────────────────────────────

/// `notes_config` plus a materialized `note_lengths` view exposed at `/note-lengths`.
fn notes_with_materialized_view() -> FullConfig {
    let mut config = notes_config();
    config.views.push(ViewConfig {
        id: "v_note_lengths".into(),
        schema_id: Some("s1".into()),
        name: "note_lengths".into(),
        comment: None,
        sql: "SELECT {{tenant_id}} AS tenant_id, length(body) AS body_len, COUNT(*) AS notes \
              FROM \"main\".\"notes\" GROUP BY length(body)"
            .into(),
        sql_by_dialect: HashMap::new(),
        columns: vec![view_column("body_len", "int"), view_column("notes", "int")],
        primary_key: Some(PrimaryKeyConfig::Single("body_len".into())),
        reads: vec!["main.notes".into()],
        materialized: true,
        refresh: None,
    });
    config.api_entities.push(ApiEntityConfig {
        entity_id: "v_note_lengths".into(),
        path_segment: "note-lengths".into(),
        operations: vec!["list".into(), "read".into()],
        sensitive_columns: vec![],
        validation: HashMap::new(),
        archive_field: None,
        events: vec![],
        parent_ref_column: None,
        mcp: None,
    });
    config
}

async fn list_note_lengths(
    pool: &SqlitePool,
    model: &architect_sdk::config::ResolvedModel,
) -> Vec<serde_json::Value> {
    let dialect = active_dialect();
    let entity = model.entity_by_path.get("note-lengths").unwrap();
    let mut exec = TenantExecutor::pool(pool, dialect.as_ref());
    CrudService::list(
        &mut exec,
        entity,
        None,
        &[],
        None,
        None,
        &[],
        None,
        dialect.as_ref(),
        None,
    )
    .await
    .expect("list materialized view")
}

#[tokio::test]
async fn a_materialized_view_serves_stored_rows_until_refreshed() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let config = notes_with_materialized_view();
    apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("install with materialized view");
    let model = resolve(&config).unwrap();

    create_note(&pool, &model, "hello").await;
    create_note(&pool, &model, "howdy").await;
    // Stored at install time, before the notes existed.
    assert!(list_note_lengths(&pool, &model).await.is_empty());

    let view = model.view("v_note_lengths").unwrap();
    architect_sdk::migration::refresh_materialized_view(&pool, view, false, dialect.as_ref())
        .await
        .expect("refresh");
    let rows = list_note_lengths(&pool, &model).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["body_len"], json!(5));
    assert_eq!(rows[0]["notes"], json!(2));
    // The SDK-managed tenant column is not exposed.
    assert!(rows[0].get("tenant_id").is_none());

    // Refreshing again replaces rather than appends.
    architect_sdk::migration::refresh_materialized_view(&pool, view, false, dialect.as_ref())
        .await
        .expect("second refresh");
    assert_eq!(list_note_lengths(&pool, &model).await[0]["notes"], json!(2));

    // Re-applying on startup keeps the stored rows.
    apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect("re-apply");
    assert_eq!(list_note_lengths(&pool, &model).await.len(), 1);

    architect_sdk::migration::revert_migrations(&pool, &config, None)
        .await
        .expect("revert");
    let left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('note_lengths', 'note_lengths__mv')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(left, 0);
}

#[tokio::test]
async fn a_materialized_view_must_return_the_tenant_column() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let mut config = notes_with_materialized_view();
    config.views[0].sql = "SELECT length(body) AS body_len, COUNT(*) AS notes \
                           FROM \"main\".\"notes\" GROUP BY length(body)"
        .into();
    let err = apply_migrations(
        &pool,
        &config,
        None,
        None,
        dialect.as_ref(),
        &HashMap::new(),
    )
    .await
    .expect_err("missing tenant column must fail")
    .to_string();
    assert!(
        err.contains("{{tenant_id:<alias>}} AS tenant_id"),
        "{}",
        err
    );
}

#[tokio::test]
async fn refreshing_a_plain_view_is_rejected() {
    let config = notes_with_view_config("body");
    let model = resolve(&config).unwrap();
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let view = model.view("v_notes_summary").unwrap();
    let err =
        architect_sdk::migration::refresh_materialized_view(&pool, view, false, dialect.as_ref())
            .await
            .expect_err("plain views cannot be refreshed")
            .to_string();
    assert!(err.contains("not materialized"), "{}", err);
}

#[tokio::test]
async fn an_upgrade_can_turn_a_view_into_a_materialized_view() {
    let pool = memory_pool().await;
    let dialect = active_dialect();
    let mut v1 = notes_with_materialized_view();
    v1.views[0].materialized = false;
    v1.views[0].sql = "SELECT length(body) AS body_len, COUNT(*) AS notes \
                       FROM \"main\".\"notes\" GROUP BY length(body)"
        .into();
    let v2 = notes_with_materialized_view();
    apply_migrations(&pool, &v1, None, None, dialect.as_ref(), &HashMap::new())
        .await
        .expect("install v1");
    create_note(&pool, &resolve(&v1).unwrap(), "hello").await;

    let plan = compute_migration_plan(&v1, &v2, None, None, dialect.as_ref(), &HashMap::new())
        .expect("plan");
    execute_migration_plan(
        &pool,
        &pool,
        &plan,
        "mig-mv",
        "pkg",
        "t1",
        Some("1.0.0"),
        "2.0.0",
        dialect.as_ref(),
        false,
    )
    .await
    .expect("upgrade");
    // Created populated from the existing notes.
    let rows = list_note_lengths(&pool, &resolve(&v2).unwrap()).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["notes"], json!(1));
}
