//! Physical index work the directives need. `ddl`'s own index builder is
//! private and works on a whole table, so the btree form is restated here and
//! must stay the same SQL as `ddl::create_indexes`.

use crate::ddl::{pg_col, pg_index_name, pg_table};
use crate::error::RtDbError;
use crate::query::{FilterExpr, compile_filter_literal};
use crate::schema::{IndexDef, TableDef};

use super::plan::filter_expr_references_field;

/// The btree indexes of `table` whose partial predicate reads one of `fields`.
pub(super) fn indexes_reading<'a>(table: &'a TableDef, fields: &[&str]) -> Vec<&'a IndexDef> {
    let reads = |pred: &FilterExpr| {
        fields
            .iter()
            .any(|field| filter_expr_references_field(pred, field))
    };
    table
        .indexes
        .iter()
        .filter(|ix| !ix.search && ix.vector.is_none() && ix.r#where.as_ref().is_some_and(reads))
        .collect()
}

pub(super) async fn drop_btree_index(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_logical: &str,
    index_name: &str,
) -> Result<(), RtDbError> {
    let index_ident = pg_index_name("i", table_logical, index_name);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP INDEX IF EXISTS \"{pg_schema_name}\".\"{index_ident}\""
    )))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Creates one btree index of `table`, the definition its predicate is typed
/// against.
pub(super) async fn create_btree_index(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_logical: &str,
    table: &TableDef,
    index: &IndexDef,
) -> Result<(), RtDbError> {
    let table_ident = pg_table(table_logical);
    let index_ident = pg_index_name("i", table_logical, &index.name);
    let mut cols = index
        .fields
        .iter()
        .map(|field| format!("\"{}\"", pg_col(field)))
        .collect::<Vec<_>>()
        .join(", ");
    let mut where_sql = match &index.r#where {
        Some(pred) => format!(" WHERE {}", compile_filter_literal(pred, table)?),
        None => String::new(),
    };
    if index.unique && table.soft_delete {
        if where_sql.is_empty() {
            where_sql = " WHERE \"deleted_at\" IS NULL".to_string();
        } else {
            where_sql.push_str(" AND \"deleted_at\" IS NULL");
        }
    }
    let unique_kw = if index.unique { "UNIQUE " } else { "" };
    if !index.unique {
        cols.push_str(", \"created_at\"");
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE {unique_kw}INDEX \"{index_ident}\" ON \"{pg_schema_name}\".\"{table_ident}\" ({cols}){where_sql}"
    )))
    .execute(&mut **tx)
    .await
    .map_err(|e| RtDbError::from_create_index(e, &index.name))?;
    Ok(())
}
