//! `?groupBy=` / `?agg=` on list endpoints: parse and validate a grouped (aggregate) list request.
//!
//! - `groupBy=status,customerId` — columns to group by (camelCase or snake_case).
//! - `agg=count,count:email,sum:total,avg:total,min:createdAt,max:createdAt` — aggregates.
//!   Defaults to `count` when `groupBy` is given without `agg`; `agg` alone (no `groupBy`)
//!   aggregates the whole (filtered) table into one row.
//!
//! Every name is checked against the entity's config, so only configured identifiers reach SQL.
//! Result keys: group columns keep their name; aggregates are `count` for `count` and
//! `<fn>_<column>` otherwise (camelCased in the response: `sumTotal`, `countEmail`).

use crate::case::to_snake_case;
use crate::config::{ColumnInfo, ResolvedEntity};
use crate::db::{type_category_from_cast, TypeCategory};
use crate::error::AppError;
use crate::sql::rsql::SortSpec;
use std::collections::HashSet;

/// Most aggregates one request may ask for.
pub const MAX_AGGREGATES: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFn {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

impl AggFn {
    fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "count" => Some(AggFn::Count),
            "sum" => Some(AggFn::Sum),
            "avg" => Some(AggFn::Avg),
            "min" => Some(AggFn::Min),
            "max" => Some(AggFn::Max),
            _ => None,
        }
    }

    pub fn sql_name(self) -> &'static str {
        match self {
            AggFn::Count => "COUNT",
            AggFn::Sum => "SUM",
            AggFn::Avg => "AVG",
            AggFn::Min => "MIN",
            AggFn::Max => "MAX",
        }
    }

    fn key(self) -> &'static str {
        match self {
            AggFn::Count => "count",
            AggFn::Sum => "sum",
            AggFn::Avg => "avg",
            AggFn::Min => "min",
            AggFn::Max => "max",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggSpec {
    pub func: AggFn,
    /// `None` only for `COUNT(*)`.
    pub column: Option<String>,
    /// Result column name (snake_case).
    pub alias: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupQuery {
    /// Group-by columns (snake_case, validated).
    pub group_by: Vec<String>,
    pub aggregates: Vec<AggSpec>,
}

impl GroupQuery {
    /// Validate `sort` fields against the grouped result: each must be a group column or an
    /// aggregate alias (camelCase accepted). Returns specs with snake_case field names.
    pub fn resolve_sort(&self, sort: &[SortSpec]) -> Result<Vec<SortSpec>, AppError> {
        sort.iter()
            .map(|s| {
                let field = to_snake_case(s.field.trim());
                let known = self.group_by.contains(&field)
                    || self.aggregates.iter().any(|a| a.alias == field);
                if !known {
                    return Err(AppError::BadRequest(format!(
                        "sort: '{}' is not a groupBy column or aggregate",
                        s.field
                    )));
                }
                Ok(SortSpec {
                    field,
                    desc: s.desc,
                })
            })
            .collect()
    }
}

/// Category of a column's type; `None` when unknown (no cast name outside Postgres).
fn column_category(c: &ColumnInfo, untyped_is_text: bool) -> Option<TypeCategory> {
    match c.pg_type.as_deref() {
        Some(t) if t.ends_with("[]") => Some(TypeCategory::Other),
        Some(t) => Some(type_category_from_cast(t)),
        // Postgres gives every non-text type a cast name, so no cast name means text.
        None if untyped_is_text => Some(TypeCategory::Text),
        None => None,
    }
}

fn is_array(c: &ColumnInfo) -> bool {
    c.pg_type.as_deref().is_some_and(|t| t.ends_with("[]"))
}

fn lookup_column<'a>(
    entity: &'a ResolvedEntity,
    raw: &str,
    param: &str,
) -> Result<&'a ColumnInfo, AppError> {
    let name = to_snake_case(raw.trim());
    let col = entity
        .columns
        .iter()
        .find(|c| c.name == name)
        .ok_or_else(|| AppError::BadRequest(format!("{}: unknown column '{}'", param, raw)))?;
    if entity.sensitive_columns.contains(&col.name) {
        return Err(AppError::BadRequest(format!(
            "{}: column '{}' is not available",
            param, raw
        )));
    }
    Ok(col)
}

fn split_list(s: &str) -> impl Iterator<Item = &str> {
    s.split(',').map(str::trim).filter(|p| !p.is_empty())
}

/// Parse `groupBy` / `agg`. Returns `Ok(None)` when neither is present (an ordinary list).
///
/// `untyped_is_text`: a column without a cast name (`pg_type: None`) is text. True on Postgres,
/// which names a cast for every other type; elsewhere such a column's type is unknown and the
/// database is left to reject an aggregate it cannot compute.
pub fn parse_group_query(
    entity: &ResolvedEntity,
    group_by: Option<&str>,
    agg: Option<&str>,
    untyped_is_text: bool,
) -> Result<Option<GroupQuery>, AppError> {
    if group_by.is_none() && agg.is_none() {
        return Ok(None);
    }

    let mut groups: Vec<String> = Vec::new();
    for raw in group_by.map(split_list).into_iter().flatten() {
        let col = lookup_column(entity, raw, "groupBy")?;
        let cat = column_category(col, untyped_is_text);
        if is_array(col) || matches!(cat, Some(TypeCategory::Json) | Some(TypeCategory::Bytes)) {
            return Err(AppError::BadRequest(format!(
                "groupBy: column '{}' cannot be grouped",
                raw
            )));
        }
        if groups.contains(&col.name) {
            return Err(AppError::BadRequest(format!(
                "groupBy: column '{}' listed twice",
                raw
            )));
        }
        groups.push(col.name.clone());
    }
    if group_by.is_some() && groups.is_empty() {
        return Err(AppError::BadRequest("groupBy: no columns given".into()));
    }

    let mut aggregates: Vec<AggSpec> = Vec::new();
    for raw in agg.map(split_list).into_iter().flatten() {
        let (fn_str, col_str) = match raw.split_once(':') {
            Some((f, c)) => (f.trim(), Some(c.trim())),
            None => (raw, None),
        };
        let func = AggFn::parse(fn_str).ok_or_else(|| {
            AppError::BadRequest(format!(
                "agg: unknown function '{}' (use count, sum, avg, min, max)",
                fn_str
            ))
        })?;
        let spec = match col_str {
            None | Some("") if func == AggFn::Count => AggSpec {
                func,
                column: None,
                alias: "count".into(),
            },
            None | Some("") => {
                return Err(AppError::BadRequest(format!(
                    "agg: '{}' needs a column, e.g. {}:amount",
                    fn_str,
                    func.key()
                )))
            }
            Some(c) => {
                let col = lookup_column(entity, c, "agg")?;
                let cat = column_category(col, untyped_is_text);
                let ok = match func {
                    AggFn::Count => true,
                    AggFn::Sum | AggFn::Avg => {
                        !is_array(col)
                            && matches!(
                                cat,
                                None | Some(TypeCategory::Int) | Some(TypeCategory::Float)
                            )
                    }
                    AggFn::Min | AggFn::Max => {
                        !is_array(col)
                            && !matches!(
                                cat,
                                Some(TypeCategory::Bool)
                                    | Some(TypeCategory::Uuid)
                                    | Some(TypeCategory::Json)
                                    | Some(TypeCategory::Bytes)
                            )
                    }
                };
                if !ok {
                    return Err(AppError::BadRequest(format!(
                        "agg: {} is not supported on column '{}'",
                        func.key(),
                        c
                    )));
                }
                AggSpec {
                    func,
                    column: Some(col.name.clone()),
                    alias: format!("{}_{}", func.key(), col.name),
                }
            }
        };
        if aggregates.iter().any(|a| a.alias == spec.alias) {
            continue; // same aggregate asked twice
        }
        aggregates.push(spec);
    }
    if agg.is_some() && aggregates.is_empty() {
        return Err(AppError::BadRequest("agg: no aggregates given".into()));
    }
    if aggregates.is_empty() {
        aggregates.push(AggSpec {
            func: AggFn::Count,
            column: None,
            alias: "count".into(),
        });
    }
    if aggregates.len() > MAX_AGGREGATES {
        return Err(AppError::BadRequest(format!(
            "agg: at most {} aggregates per request",
            MAX_AGGREGATES
        )));
    }

    // Result keys must be unique once camelCased (a group column literally named `count`, …).
    let mut keys: HashSet<String> = HashSet::new();
    for k in groups
        .iter()
        .chain(aggregates.iter().map(|a| &a.alias))
        .map(|k| crate::case::to_camel_case(k))
    {
        if !keys.insert(k.clone()) {
            return Err(AppError::BadRequest(format!(
                "groupBy/agg: result key '{}' would appear twice",
                k
            )));
        }
    }

    Ok(Some(GroupQuery {
        group_by: groups,
        aggregates,
    }))
}

/// Aggregates read back as text (`SUM`, `AVG`, …) decode to JSON floats, so `SUM` of an integer
/// column would come out as `12.0`. Turn whole numbers that fit exactly back into integers.
pub fn normalize_aggregate_numbers(row: &mut serde_json::Value, group: &GroupQuery) {
    const MAX_EXACT: f64 = 9_007_199_254_740_992.0; // 2^53
    let Some(obj) = row.as_object_mut() else {
        return;
    };
    for a in &group.aggregates {
        let Some(v) = obj.get_mut(&a.alias) else {
            continue;
        };
        if let Some(f) = v.as_f64().filter(|_| v.is_f64()) {
            if f.fract() == 0.0 && f.abs() <= MAX_EXACT {
                *v = serde_json::Value::from(f as i64);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PkType;
    use std::collections::HashMap;

    fn col(name: &str, pg_type: Option<&str>) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            pk_type: None,
            nullable: true,
            has_default: false,
            pg_type: pg_type.map(str::to_owned),
            is_asset: false,
            asset_is_array: false,
            asset_config: None,
            generated: false,
            id_format: None,
        }
    }

    fn orders() -> ResolvedEntity {
        ResolvedEntity {
            table_id: "orders".into(),
            schema_name: "shop".into(),
            table_name: "orders".into(),
            path_segment: "orders".into(),
            pk_columns: vec!["id".into()],
            pk_type: PkType::Uuid,
            columns: vec![
                col("id", Some("uuid")),
                col("status", Some("shop.order_status")),
                col("customer_id", Some("uuid")),
                col("total", Some("numeric")),
                col("qty", Some("integer")),
                col("note", None),
                col("meta", Some("jsonb")),
                col("secret", None),
                col("created_at", Some("timestamptz")),
                col("paid", Some("boolean")),
            ],
            operations: vec!["read".into()],
            sensitive_columns: ["secret".to_string()].into_iter().collect(),
            includes: vec![],
            validation: HashMap::new(),
            events: vec![],
            archive_field: None,
            package_id: String::new(),
            audit_log: false,
            global: false,
            parent_ref_column: None,
            versioning: None,
            mcp: None,
            extensible_columns: vec![],
            is_view: false,
        }
    }

    fn parse(g: Option<&str>, a: Option<&str>) -> Result<Option<GroupQuery>, AppError> {
        parse_group_query(&orders(), g, a, true)
    }

    #[test]
    fn whole_aggregate_numbers_become_integers() {
        let g = parse(Some("status"), Some("sum:qty,avg:total"))
            .unwrap()
            .unwrap();
        let mut row =
            serde_json::json!({ "status": "a", "count": 3, "sum_qty": 12.0, "avg_total": 2.5 });
        normalize_aggregate_numbers(&mut row, &g);
        assert_eq!(row["sum_qty"], serde_json::json!(12));
        assert!(row["sum_qty"].is_i64());
        assert_eq!(row["avg_total"], serde_json::json!(2.5));
    }

    #[test]
    fn none_when_absent() {
        assert_eq!(parse(None, None).unwrap(), None);
    }

    #[test]
    fn group_defaults_to_count() {
        let g = parse(Some("status, customerId"), None).unwrap().unwrap();
        assert_eq!(g.group_by, vec!["status", "customer_id"]);
        assert_eq!(g.aggregates.len(), 1);
        assert_eq!(g.aggregates[0].alias, "count");
        assert_eq!(g.aggregates[0].column, None);
    }

    #[test]
    fn aggregates_parse_and_dedupe() {
        let g = parse(
            Some("status"),
            Some("count,SUM:total,avg:qty,min:createdAt,max:created_at,count:note,sum:total"),
        )
        .unwrap()
        .unwrap();
        let aliases: Vec<_> = g.aggregates.iter().map(|a| a.alias.as_str()).collect();
        assert_eq!(
            aliases,
            vec![
                "count",
                "sum_total",
                "avg_qty",
                "min_created_at",
                "max_created_at",
                "count_note"
            ]
        );
    }

    #[test]
    fn agg_without_group_is_whole_table() {
        let g = parse(None, Some("sum:total")).unwrap().unwrap();
        assert!(g.group_by.is_empty());
        assert_eq!(g.aggregates[0].alias, "sum_total");
    }

    #[test]
    fn rejects_bad_input() {
        for (g, a) in [
            (Some("nope"), None),
            (Some("secret"), None),
            (Some("meta"), None),
            (Some("status,status"), None),
            (Some(""), None),
            (None, Some("")),
            (None, Some("median:total")),
            (None, Some("sum")),
            (None, Some("sum:note")),
            (None, Some("avg:created_at")),
            (None, Some("max:paid")),
            (None, Some("min:id")),
            (None, Some("count:secret")),
        ] {
            assert!(parse(g, a).is_err(), "expected error for {:?} {:?}", g, a);
        }
    }

    #[test]
    fn rejects_duplicate_result_keys() {
        let mut e = orders();
        e.columns.push(col("count", Some("integer")));
        assert!(parse_group_query(&e, Some("count"), None, true).is_err());
    }

    #[test]
    fn sort_must_name_group_or_aggregate() {
        let g = parse(Some("status"), Some("sum:total")).unwrap().unwrap();
        let s = g
            .resolve_sort(&crate::sql::parse_sort("-sumTotal,status"))
            .unwrap();
        assert_eq!(s[0].field, "sum_total");
        assert!(s[0].desc);
        assert!(g.resolve_sort(&crate::sql::parse_sort("total")).is_err());
    }
}
