//! Authrs permission-check client. Active only when AUTHRS_URL and SERVICE_NAME env vars are set.
//!
//! Before each entity operation the handler calls `check_entity_permission_opt()`, which
//! posts to authrs `/admin/permissions/check` and returns Unauthorized if the user lacks the action.
//!
//! Resource format: `service:{SERVICE_NAME}/package:{package_id}/table:{table_name}`
//! Action format:   `{httpVerb}{PascalCaseTableName}` e.g. `getMaterials`, `postMaterials`
//!
//! Entities over a package view are checked as `service:{SERVICE_NAME}/package:{package_id}/view:{view_id}`
//! with the plain verb (`get`) — the same resource the view refresh/status checks use.

use crate::case::to_camel_case;
use crate::config::{ResolvedEntity, ResolvedQuery};
use crate::error::AppError;
use serde::Deserialize;
use std::sync::Arc;

pub struct AuthrsClient {
    base_url: String,
    service_name: String,
    client: reqwest::Client,
}

#[derive(Deserialize)]
struct CheckResponse {
    allowed: Option<bool>,
}

impl AuthrsClient {
    pub fn from_env() -> Option<Arc<Self>> {
        let base_url = std::env::var("AUTHRS_URL").ok()?;
        let service_name = std::env::var("SERVICE_NAME").ok()?;
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .ok()?;
        tracing::info!(url = %base_url, service = %service_name, "authrs permission checks enabled");
        Some(Arc::new(Self {
            base_url,
            service_name,
            client,
        }))
    }

    async fn check(
        &self,
        tenant_id: &str,
        user_id: &str,
        resource: &str,
        action: &str,
    ) -> Result<bool, AppError> {
        let url = format!("{}/admin/permissions/check", self.base_url);
        let body = serde_json::json!({
            "userId": user_id,
            "resource": resource,
            "action": action,
        });
        let mut request = self
            .client
            .post(&url)
            .header("X-Tenant-ID", tenant_id)
            .json(&body);
        // Continue the current request's trace downstream (W3C traceparent), if any.
        if let Some(tp) = crate::middleware::outbound_traceparent() {
            request = request.header(crate::middleware::TRACEPARENT_HEADER, tp);
        }
        let resp = request.send().await.map_err(|e| {
            tracing::error!(error = %e, "authrs request failed");
            AppError::Unauthorized(format!("permission service unavailable: {}", e))
        })?;

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            tracing::error!(status, "authrs returned non-success status");
            return Err(AppError::Unauthorized(format!(
                "permission check failed with status {}",
                status
            )));
        }

        let check_resp: CheckResponse = resp.json().await.map_err(|e| {
            tracing::error!(error = %e, "authrs response parse failed");
            AppError::Unauthorized(format!("permission check response invalid: {}", e))
        })?;

        Ok(check_resp.allowed.unwrap_or(false))
    }
}

fn pascal_case(s: &str) -> String {
    let camel = to_camel_case(s);
    let mut chars = camel.chars();
    match chars.next() {
        None => String::new(),
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
    }
}

/// Resource path and action name authrs checks for an entity operation.
fn entity_permission_target(
    service_name: &str,
    entity: &ResolvedEntity,
    http_verb: &str,
) -> (String, String) {
    if entity.is_view {
        // View entities share the `view:{view_id}` resource with refresh/status; the resource
        // type already names the view, so the action is the bare verb.
        return (
            format!(
                "service:{}/package:{}/view:{}",
                service_name, entity.package_id, entity.table_id
            ),
            http_verb.to_string(),
        );
    }
    (
        format!(
            "service:{}/package:{}/table:{}",
            service_name, entity.package_id, entity.table_name
        ),
        format!("{}{}", http_verb, pascal_case(&entity.table_name)),
    )
}

/// Check entity permission against authrs. No-op when authrs is not configured (client_opt is None).
///
/// Requires `X-User-ID` header when authrs is configured; returns Unauthorized if missing.
/// Returns Unauthorized when the user lacks the required action on the derived resource.
pub async fn check_entity_permission_opt(
    client_opt: &Option<Arc<AuthrsClient>>,
    tenant_id: Option<&str>,
    user_id: Option<&str>,
    entity: &ResolvedEntity,
    http_verb: &str,
) -> Result<(), AppError> {
    let client = match client_opt {
        Some(c) => c,
        None => return Ok(()),
    };

    let user_id =
        user_id.ok_or_else(|| AppError::Unauthorized("X-User-ID header is required".into()))?;
    let tenant_id = tenant_id.unwrap_or("");

    let (resource, action) = entity_permission_target(&client.service_name, entity, http_verb);

    tracing::debug!(
        user_id = %user_id,
        resource = %resource,
        action = %action,
        "checking authrs permission"
    );

    let allowed = client.check(tenant_id, user_id, &resource, &action).await?;

    if allowed {
        tracing::info!(
            user_id = %user_id,
            tenant_id = %tenant_id,
            resource = %resource,
            action = %action,
            "permission granted"
        );
    } else {
        tracing::warn!(
            user_id = %user_id,
            tenant_id = %tenant_id,
            resource = %resource,
            action = %action,
            "permission denied"
        );
        return Err(AppError::Unauthorized(format!(
            "action '{}' not permitted on '{}'",
            action, resource
        )));
    }

    Ok(())
}

/// Check query permission against authrs. No-op when authrs is not configured (client_opt is None).
///
/// Mirrors [`check_entity_permission_opt`] for the queries feature. Requires `X-User-ID` when
/// authrs is configured.
///
/// Resource format: `service:{SERVICE_NAME}/package:{package_id}/query:{query_id}`
/// Action format:   `{action}` (e.g. `run`).
pub async fn check_query_permission_opt(
    client_opt: &Option<Arc<AuthrsClient>>,
    tenant_id: Option<&str>,
    user_id: Option<&str>,
    query: &ResolvedQuery,
    action: &str,
) -> Result<(), AppError> {
    check_package_resource_permission_opt(
        client_opt,
        tenant_id,
        user_id,
        &query.package_id,
        "query",
        &query.id,
        action,
    )
    .await
}

/// Check view permission against authrs. No-op when authrs is not configured.
///
/// Resource format: `service:{SERVICE_NAME}/package:{package_id}/view:{view_id}`
/// Action format:   `{action}` (`get` for status, `refresh`). Reading a view entity also checks
/// `get` on this resource (see [`check_entity_permission_opt`]).
pub async fn check_view_permission_opt(
    client_opt: &Option<Arc<AuthrsClient>>,
    tenant_id: Option<&str>,
    user_id: Option<&str>,
    view: &crate::config::ResolvedView,
    action: &str,
) -> Result<(), AppError> {
    check_package_resource_permission_opt(
        client_opt,
        tenant_id,
        user_id,
        &view.package_id,
        "view",
        &view.id,
        action,
    )
    .await
}

/// Shared check for `service:{SERVICE_NAME}/package:{package_id}/{kind}:{id}` resources.
async fn check_package_resource_permission_opt(
    client_opt: &Option<Arc<AuthrsClient>>,
    tenant_id: Option<&str>,
    user_id: Option<&str>,
    package_id: &str,
    kind: &str,
    id: &str,
    action: &str,
) -> Result<(), AppError> {
    let client = match client_opt {
        Some(c) => c,
        None => return Ok(()),
    };

    let user_id =
        user_id.ok_or_else(|| AppError::Unauthorized("X-User-ID header is required".into()))?;
    let tenant_id = tenant_id.unwrap_or("");

    let resource = format!(
        "service:{}/package:{}/{}:{}",
        client.service_name, package_id, kind, id
    );

    tracing::debug!(
        user_id = %user_id,
        resource = %resource,
        action = %action,
        "checking authrs {} permission", kind
    );

    let allowed = client.check(tenant_id, user_id, &resource, action).await?;

    if allowed {
        tracing::info!(
            user_id = %user_id,
            tenant_id = %tenant_id,
            resource = %resource,
            action = %action,
            "{} permission granted", kind
        );
    } else {
        tracing::warn!(
            user_id = %user_id,
            tenant_id = %tenant_id,
            resource = %resource,
            action = %action,
            "{} permission denied", kind
        );
        return Err(AppError::Unauthorized(format!(
            "action '{}' not permitted on '{}'",
            action, resource
        )));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PkType;
    use std::collections::{HashMap, HashSet};

    fn entity(table_id: &str, table_name: &str, is_view: bool) -> ResolvedEntity {
        ResolvedEntity {
            table_id: table_id.into(),
            schema_name: "analytics".into(),
            table_name: table_name.into(),
            path_segment: table_name.into(),
            pk_columns: vec!["id".into()],
            pk_type: PkType::Uuid,
            columns: vec![],
            operations: vec!["list".into(), "read".into()],
            sensitive_columns: HashSet::new(),
            includes: vec![],
            validation: HashMap::new(),
            events: vec![],
            archive_field: None,
            package_id: "siemens_analytics".into(),
            audit_log: false,
            global: false,
            parent_ref_column: None,
            versioning: None,
            mcp: None,
            extensible_columns: vec![],
            is_view,
        }
    }

    #[test]
    fn table_entity_checks_table_resource_with_pascal_action() {
        let e = entity("t_orders", "bom_items", false);
        assert_eq!(
            entity_permission_target("core", &e, "get"),
            (
                "service:core/package:siemens_analytics/table:bom_items".to_string(),
                "getBomItems".to_string()
            )
        );
    }

    #[test]
    fn view_entity_checks_view_resource_by_id_with_plain_verb() {
        let e = entity("project_journey", "v_project_journey_dashboard", true);
        assert_eq!(
            entity_permission_target("core", &e, "get"),
            (
                "service:core/package:siemens_analytics/view:project_journey".to_string(),
                "get".to_string()
            )
        );
    }
}
