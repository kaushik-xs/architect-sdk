//! `foundry-rs` — configuration-driven REST backend library for Rust with PostgreSQL.
//!
//! Define your schemas, tables, columns, and API entities in JSON. Get a fully working,
//! production-grade REST API with multi-tenancy, validation, and OpenAPI docs — no
//! entity-specific business logic required.
//!
//! # Quick Start
//!
//! Add to your `Cargo.toml`:
//! ```toml
//! [dependencies]
//! foundry-rs = "0.1"
//! ```
//!
//! See the [repository](https://github.com/kaushik-xs/architect-sdk) for full examples.

#[cfg(feature = "mcp")]
pub mod mcp;

pub mod authrs;
pub mod case;
pub mod config;
pub mod db;
pub mod error;
pub mod events;
pub mod extensible_fields;
pub mod extractors;
pub mod handlers;
pub mod id_format;
pub mod middleware;
pub mod migration;
pub mod openapi;
pub mod response;
pub mod routes;
pub mod service;
pub mod sql;
pub mod state;
pub mod storage;
pub mod store;
pub mod tenant;

pub use config::{
    load_from_pool, resolve, FullConfig, ResolvedEntity, ResolvedModel, ResolvedQuery,
};
pub use db::{introspect, DbSnapshot};
pub use error::{AppError, ConfigError};
pub use middleware::{
    current_trace_id, outbound_traceparent, trace_id_layer, TraceId, TRACEPARENT_HEADER,
};
pub use migration::{
    apply_migrations, compute_migration_plan, execute_migration_plan, reconcile_step,
    MigrationOperation, MigrationPlan, MigrationRisk, MigrationSafety, MigrationStep,
    MigrationSummary, StepDecision,
};
pub use response::{error_body, success_many, success_one};
pub use routes::{
    common_routes, common_routes_with_ready, config_routes, entity_routes, query_routes,
};
pub use service::{CrudService, TenantExecutor};
pub use state::AppState;
pub use storage::{init_storage_provider, StorageProvider};
pub use store::{create_pool, ensure_database_exists, ensure_sys_tables, DEFAULT_PACKAGE_ID};
pub use tenant::{load_registry_from_pool, TenantEntry, TenantRegistry, TenantStrategy};
