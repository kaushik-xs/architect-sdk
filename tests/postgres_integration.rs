//! PostgreSQL end-to-end tests: drive the real axum router (package install/upgrade/uninstall
//! over multipart, entity CRUD over HTTP) against throwaway databases, for a Database-strategy
//! tenant and two shared-DB RLS tenants.
//!
//! Opt-in: set `ARCHITECT_PG_TEST_URL` to any database URL on a server where the user may
//! `CREATE DATABASE`, then run
//! `cargo test --no-default-features --features postgres --test postgres_integration`.
//! Without it the tests return immediately. Databases are named `architect_e2e_<pid>_*`; leftovers
//! from failed runs are dropped at the start of the next run.

#![cfg(feature = "postgres")]

use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, RwLock};

use architect_sdk::{
    config_routes, ensure_sys_tables, entity_routes, load_from_pool, load_registry_from_pool,
    resolve, AppState, DEFAULT_PACKAGE_ID,
};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use chrono::Datelike;
use serde_json::{json, Value};
use sqlx::PgPool;
use tower::ServiceExt;

const DB_PREFIX: &str = "architect_e2e_";

/// `url` with its database name replaced by `db`.
fn with_db(url: &str, db: &str) -> String {
    let (base, query) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };
    let base = &base[..base.rfind('/').expect("database URL has a path")];
    match query {
        Some(q) => format!("{}/{}?{}", base, db, q),
        None => format!("{}/{}", base, db),
    }
}

/// Throwaway databases for one test run, dropped by [`Dbs::drop_all`].
struct Dbs {
    admin: PgPool,
    url: String,
    names: Vec<String>,
}

impl Dbs {
    async fn new(url: &str) -> Self {
        let admin = PgPool::connect(&with_db(url, "postgres"))
            .await
            .expect("connect to the postgres maintenance database");
        // Leftovers from runs that failed before cleaning up.
        let stale: Vec<String> =
            sqlx::query_scalar("SELECT datname FROM pg_database WHERE datname LIKE $1")
                .bind(format!("{}%", DB_PREFIX))
                .fetch_all(&admin)
                .await
                .unwrap();
        for db in stale {
            let _ = sqlx::query(&format!("DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)", db))
                .execute(&admin)
                .await;
        }
        Dbs {
            admin,
            url: url.to_string(),
            names: Vec::new(),
        }
    }

    async fn create(&mut self, suffix: &str) -> String {
        let name = format!("{}{}_{}", DB_PREFIX, std::process::id(), suffix);
        sqlx::query(&format!("CREATE DATABASE \"{}\"", name))
            .execute(&self.admin)
            .await
            .unwrap();
        self.names.push(name.clone());
        with_db(&self.url, &name)
    }

    async fn drop_all(self) {
        for name in &self.names {
            sqlx::query(&format!(
                "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
                name
            ))
            .execute(&self.admin)
            .await
            .unwrap();
        }
    }
}

// ── package fixtures ─────────────────────────────────────────────────────────

fn column(id: &str, name: &str, ty: &str, nullable: bool) -> Value {
    json!({ "id": id, "table_id": "tbl_invoices", "name": name, "type": ty, "nullable": nullable })
}

/// `invoices` package. v1: uuid PK, `branch`, NOT NULL `amount`, non-PK `bigserial` `seq_no`.
/// v2 adds `invoice_no` = `{col:branch}-{YYYY}-{seq:4}`.
fn package_zip(version: &str, with_id_format: bool) -> Vec<u8> {
    let mut columns = vec![
        json!({ "id": "col_inv_id", "table_id": "tbl_invoices", "name": "id", "type": "uuid",
                "nullable": false, "default": { "expression": "gen_random_uuid()" } }),
        column("col_inv_branch", "branch", "text", true),
        column("col_inv_amount", "amount", "integer", false),
        column("col_inv_seq_no", "seq_no", "bigserial", false),
    ];
    if with_id_format {
        let mut c = column("col_inv_no", "invoice_no", "text", true);
        c["id_format"] = json!({ "pattern": "{col:branch}-{YYYY}-{seq:4}" });
        columns.push(c);
    }
    let files = [
        (
            "manifest.json",
            json!({ "id": "idf", "name": "Invoices", "version": version, "schema": "idf" }),
        ),
        (
            "tables.json",
            json!([{ "id": "tbl_invoices", "name": "invoices", "primary_key": "id",
                     "unique": [], "check": [] }]),
        ),
        ("columns.json", Value::Array(columns)),
        (
            "api_entities.json",
            json!([{ "entity_id": "tbl_invoices", "path_segment": "invoices",
                     "operations": ["list", "read", "create", "update", "delete",
                                    "bulk_create", "bulk_update", "bulk_delete"],
                     "sensitive_columns": [], "validation": {} }]),
        ),
    ];
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, body) in files {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(body.to_string().as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

// ── HTTP helpers ─────────────────────────────────────────────────────────────

async fn send(app: &Router, req: Request<Body>) -> (StatusCode, Value) {
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, body)
}

async fn json_req(
    app: &Router,
    method: &str,
    path: &str,
    tenant: &str,
    body: Value,
) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("X-Tenant-ID", tenant)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    send(app, req).await
}

async fn install(app: &Router, zip: Vec<u8>) -> (StatusCode, Value) {
    let boundary = "architect-e2e-boundary";
    let mut body = format!(
        "--{b}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"idf.zip\"\r\n\
         Content-Type: application/zip\r\n\r\n",
        b = boundary
    )
    .into_bytes();
    body.extend_from_slice(&zip);
    body.extend_from_slice(format!("\r\n--{}--\r\n", boundary).as_bytes());
    let req = Request::builder()
        .method("POST")
        .uri("/api/v1/config/package")
        .header("X-Tenant-ID", "t_db")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={}", boundary),
        )
        .body(Body::from(body))
        .unwrap();
    send(app, req).await
}

async fn create_invoice(app: &Router, tenant: &str, body: Value) -> (StatusCode, Value) {
    json_req(app, "POST", "/api/v1/package/idf/invoices", tenant, body).await
}

/// `invoiceNo` of a successful create.
async fn invoice_no(app: &Router, tenant: &str, branch: &str) -> String {
    let (status, body) =
        create_invoice(app, tenant, json!({ "branch": branch, "amount": 1 })).await;
    assert_eq!(status, StatusCode::CREATED, "{}", body);
    body["data"]["invoiceNo"].as_str().unwrap().to_string()
}

async fn table_exists(pool: &PgPool, table: &str) -> bool {
    sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("idf.{}", table))
        .fetch_one(pool)
        .await
        .unwrap()
}

fn router(state: AppState) -> Router {
    Router::new()
        .nest("/api/v1", config_routes(state.clone()))
        .nest("/api/v1", entity_routes(state))
}

// ── the test ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn id_format_end_to_end_over_http() {
    let Ok(url) = std::env::var("ARCHITECT_PG_TEST_URL") else {
        eprintln!("ARCHITECT_PG_TEST_URL not set; skipping Postgres end-to-end test");
        return;
    };
    let mut dbs = Dbs::new(&url).await;
    let central_url = dbs.create("central").await;
    let tenant_url = dbs.create("tenant").await;

    let central = PgPool::connect(&central_url).await.unwrap();
    let dialect = architect_sdk::db::active_dialect();
    ensure_sys_tables(&central, dialect.as_ref()).await.unwrap();
    sqlx::query(
        "INSERT INTO architect._sys_tenants (id, strategy, database_url) VALUES \
         ('t_db', 'database', $1), ('t_rls_a', 'rls', NULL), ('t_rls_b', 'rls', NULL)",
    )
    .bind(&tenant_url)
    .execute(&central)
    .await
    .unwrap();
    let registry = load_registry_from_pool(&central).await.unwrap();
    let config = load_from_pool(&central, DEFAULT_PACKAGE_ID).await.unwrap();
    let model = resolve(&config).unwrap();
    let state = AppState {
        pool: central.clone(),
        model: Arc::new(RwLock::new(model)),
        package_models: Arc::new(RwLock::new(HashMap::new())),
        tenant_pools: Arc::new(RwLock::new(HashMap::new())),
        tenant_registry: Arc::new(registry),
        storage: None,
        event_client: None,
        authrs_client: None,
        dialect,
        extensible_cache: Default::default(),
        cross_package_index: Arc::new(RwLock::new(None)),
    };
    let app = router(state.clone());
    let tenant_db = PgPool::connect(&tenant_url).await.unwrap();

    // ── v1: no id_format; non-PK bigserial is filled by its sequence ─────────
    let (status, body) = install(&app, package_zip("1.0.0", false)).await;
    assert!(status.is_success(), "install v1: {}", body);
    for tenant in ["t_db", "t_rls_a"] {
        let (status, body) =
            create_invoice(&app, tenant, json!({ "branch": "OLD", "amount": 1 })).await;
        assert_eq!(status, StatusCode::CREATED, "{}: {}", tenant, body);
        assert!(body["data"]["seqNo"].as_i64().is_some(), "{}", body);
    }
    assert!(!table_exists(&central, "invoices_id_counters").await);

    // ── v2 upgrade adds invoice_no: counter table on every DDL target ────────
    let (status, body) = install(&app, package_zip("2.0.0", true)).await;
    assert!(status.is_success(), "install v2: {}", body);
    assert!(table_exists(&central, "invoices_id_counters").await);
    assert!(table_exists(&tenant_db, "invoices_id_counters").await);

    let year = chrono::Utc::now().year();
    let code = |branch: &str, n: u32| format!("{}-{}-{:04}", branch, year, n);

    // Database tenant: per-branch counters; a client-sent value is ignored.
    let (status, body) = create_invoice(
        &app,
        "t_db",
        json!({ "branch": "BLR", "amount": 5, "invoiceNo": "HACK-1" }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{}", body);
    assert_eq!(body["data"]["invoiceNo"], json!(code("BLR", 1)));
    let first_id = body["data"]["id"].as_str().unwrap().to_string();
    assert_eq!(invoice_no(&app, "t_db", "BLR").await, code("BLR", 2));
    assert_eq!(invoice_no(&app, "t_db", "MAA").await, code("MAA", 1));

    // RLS tenants share the table but not the counters, and don't see the Database tenant's.
    assert_eq!(invoice_no(&app, "t_rls_a", "BLR").await, code("BLR", 1));
    assert_eq!(invoice_no(&app, "t_rls_b", "BLR").await, code("BLR", 1));
    assert_eq!(invoice_no(&app, "t_rls_a", "BLR").await, code("BLR", 2));
    let rls_tenants: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT tenant_id FROM idf.invoices_id_counters ORDER BY tenant_id",
    )
    .fetch_all(&central)
    .await
    .unwrap();
    assert_eq!(rls_tenants, ["t_rls_a", "t_rls_b"]);
    let db_tenant_keys: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT tenant_id FROM idf.invoices_id_counters")
            .fetch_all(&tenant_db)
            .await
            .unwrap();
    assert_eq!(db_tenant_keys, [""]);

    // A failed insert (NOT NULL amount missing) gives its number back, on both strategies.
    for tenant in ["t_db", "t_rls_a"] {
        let (status, body) = create_invoice(&app, tenant, json!({ "branch": "GAP" })).await;
        assert!(!status.is_success(), "{}: {}", tenant, body);
        assert_eq!(invoice_no(&app, tenant, "GAP").await, code("GAP", 1));
    }

    // A missing {col:branch} value is a 422.
    let (status, body) = create_invoice(&app, "t_db", json!({ "amount": 1 })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{}", body);

    // The value cannot be changed through PATCH.
    let (status, body) = json_req(
        &app,
        "PATCH",
        &format!("/api/v1/package/idf/invoices/{}", first_id),
        "t_db",
        json!({ "invoiceNo": "HACK-2", "amount": 6 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", body);
    assert_eq!(body["data"]["invoiceNo"], json!(code("BLR", 1)));
    assert_eq!(body["data"]["amount"], json!(6));

    // Bulk create, on both strategies; a failing item rolls the whole request back, numbers too.
    for tenant in ["t_db", "t_rls_b"] {
        let (status, body) = json_req(
            &app,
            "POST",
            "/api/v1/package/idf/invoices/bulk",
            tenant,
            json!([{ "branch": "BLK", "amount": 1 }, { "branch": "BLK" }]),
        )
        .await;
        assert!(!status.is_success(), "{}: {}", tenant, body);
        let (status, body) = json_req(
            &app,
            "POST",
            "/api/v1/package/idf/invoices/bulk",
            tenant,
            json!([{ "branch": "BLK", "amount": 1 }, { "branch": "BLK", "amount": 2 }]),
        )
        .await;
        assert!(status.is_success(), "{}: {}", tenant, body);
        let codes: Vec<&str> = body["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["invoiceNo"].as_str().unwrap())
            .collect();
        assert_eq!(codes, [code("BLK", 1), code("BLK", 2)], "{}", tenant);
    }

    // Concurrent creates: every number handed out exactly once, no gaps.
    for tenant in ["t_db", "t_rls_a"] {
        let tasks: Vec<_> = (0..25)
            .map(|_| {
                let app = app.clone();
                let tenant = tenant.to_string();
                tokio::spawn(async move { invoice_no(&app, &tenant, "PAR").await })
            })
            .collect();
        let mut codes = Vec::new();
        for t in tasks {
            codes.push(t.await.unwrap());
        }
        codes.sort();
        let expected: Vec<String> = (1..=25).map(|n| code("PAR", n)).collect();
        assert_eq!(codes, expected, "{}", tenant);
    }

    // ── grouped lists (?groupBy= / ?agg=) on both strategies ─────────────────
    let get = |path: String, tenant: &'static str| {
        let app = app.clone();
        async move {
            let req = Request::builder()
                .method("GET")
                .uri(path)
                .header("X-Tenant-ID", tenant)
                .body(Body::empty())
                .unwrap();
            send(&app, req).await
        }
    };
    let base = "/api/v1/package/idf/invoices";
    let (status, body) = get(
        format!(
            "{}?groupBy=branch&agg=count,sum:amount,max:amount&sort=-count,branch",
            base
        ),
        "t_db",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", body);
    assert_eq!(
        body,
        json!({ "data": [
            { "branch": "PAR", "count": 25, "sumAmount": 25, "maxAmount": 1 },
            { "branch": "BLK", "count": 2, "sumAmount": 3, "maxAmount": 2 },
            { "branch": "BLR", "count": 2, "sumAmount": 7, "maxAmount": 6 },
            { "branch": "GAP", "count": 1, "sumAmount": 1, "maxAmount": 1 },
            { "branch": "MAA", "count": 1, "sumAmount": 1, "maxAmount": 1 },
            { "branch": "OLD", "count": 1, "sumAmount": 1, "maxAmount": 1 },
        ], "meta": { "count": 6 } })
    );
    // q filters rows before grouping; limit applies to groups.
    let (status, body) = get(format!("{}?groupBy=branch&q=amount=gt=1", base), "t_db").await;
    assert_eq!(status, StatusCode::OK, "{}", body);
    assert_eq!(
        body["data"],
        json!([{ "branch": "BLK", "count": 1 }, { "branch": "BLR", "count": 1 }])
    );
    let (_, body) = get(format!("{}?groupBy=branch&limit=2&offset=1", base), "t_db").await;
    assert_eq!(
        body["data"],
        json!([{ "branch": "BLR", "count": 2 }, { "branch": "GAP", "count": 1 }])
    );
    // RLS path: agg without groupBy is one whole-table row over exactly the rows a plain list
    // sees. (A superuser test role bypasses RLS policies, so isolation itself isn't asserted.)
    let (status, list) = get(format!("{}?limit=1000", base), "t_rls_a").await;
    assert_eq!(status, StatusCode::OK, "{}", list);
    let rows = list["data"].as_array().unwrap();
    let total: i64 = rows.iter().map(|r| r["amount"].as_i64().unwrap()).sum();
    let (status, body) = get(format!("{}?agg=count,sum:amount", base), "t_rls_a").await;
    assert_eq!(status, StatusCode::OK, "{}", body);
    assert_eq!(
        body["data"],
        json!([{ "count": rows.len(), "sumAmount": total }])
    );
    // AVG of whole numbers that averages to a whole number comes back as an integer.
    let (_, body) = get(
        format!("{}?groupBy=branch&agg=avg:amount&q=branch==PAR", base),
        "t_rls_a",
    )
    .await;
    assert_eq!(body["data"], json!([{ "branch": "PAR", "avgAmount": 1 }]));
    // Bad requests.
    for query in [
        "groupBy=nope",
        "groupBy=branch&include=x",
        "groupBy=branch&tree=branch",
        "groupBy=branch&sort=amount",
        "agg=sum:branch",
        "agg=median:amount",
    ] {
        let (status, body) = get(format!("{}?{}", base, query), "t_db").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{}: {}", query, body);
    }

    // ── uninstall reverts every tenant database ──────────────────────────────
    // Sent as the Database tenant, it must still clean the shared RLS database (and vice versa).
    let req = Request::builder()
        .method("DELETE")
        .uri("/api/v1/config/package/idf")
        .header("X-Tenant-ID", "t_db")
        .body(Body::empty())
        .unwrap();
    let (status, body) = send(&app, req).await;
    assert!(status.is_success(), "uninstall: {}", body);
    let mut targets: Vec<&str> = body["data"]["tenant_migrations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["target"].as_str().unwrap())
        .collect();
    targets.sort();
    assert_eq!(targets, ["central_rls_db", "t_db"], "{}", body);
    for pool in [&central, &tenant_db] {
        assert!(!table_exists(pool, "invoices").await);
        assert!(!table_exists(pool, "invoices_id_counters").await);
    }
    let packages: i64 = sqlx::query_scalar("SELECT count(*) FROM architect._sys_packages")
        .fetch_one(&central)
        .await
        .unwrap();
    assert_eq!(packages, 0);
    let (status, body) =
        create_invoice(&app, "t_rls_a", json!({ "branch": "X", "amount": 1 })).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{}", body);

    // Reinstall works after uninstall, and counters start over.
    let (status, body) = install(&app, package_zip("2.0.0", true)).await;
    assert!(status.is_success(), "reinstall: {}", body);
    assert_eq!(invoice_no(&app, "t_db", "BLR").await, code("BLR", 1));
    assert_eq!(invoice_no(&app, "t_rls_a", "BLR").await, code("BLR", 1));

    // One unreachable tenant database blocks the uninstall before anything is dropped.
    sqlx::query(
        "INSERT INTO architect._sys_tenants (id, strategy, database_url) VALUES ('t_bad', 'database', $1)",
    )
    .bind(with_db(&url, "architect_e2e_does_not_exist"))
    .execute(&central)
    .await
    .unwrap();
    let broken = router(AppState {
        tenant_registry: Arc::new(load_registry_from_pool(&central).await.unwrap()),
        tenant_pools: Arc::new(RwLock::new(HashMap::new())),
        ..state
    });
    let req = Request::builder()
        .method("DELETE")
        .uri("/api/v1/config/package/idf")
        .header("X-Tenant-ID", "t_db")
        .body(Body::empty())
        .unwrap();
    let (status, body) = send(&broken, req).await;
    assert!(!status.is_success(), "{}", body);
    assert!(body.to_string().contains("t_bad"), "{}", body);
    for pool in [&central, &tenant_db] {
        assert!(table_exists(pool, "invoices").await);
        assert!(table_exists(pool, "invoices_id_counters").await);
    }
    drop(broken);

    central.close().await;
    tenant_db.close().await;
    // Tenant pools inside AppState are dropped with the router; FORCE handles any stragglers.
    drop(app);
    dbs.drop_all().await;
}
