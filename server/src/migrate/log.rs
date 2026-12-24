//! Change-log bookkeeping for a migration. The committer arm's tap `WriteSet`
//! carries no document ids, because an empty `docs` is what makes `fan_out`
//! re-run whole tables, so the change-log rows are tracked here instead.

use std::collections::BTreeMap;

use crate::change_log::{LogRow, insert_rewritten, insert_rows};
use crate::ddl::pg_table;
use crate::error::RtDbError;
use crate::schema::{SchemaDef, TableDef};
use crate::txn::OpKind;

/// Ids per statement. No statement here carries a document body.
const CHUNK: usize = 1_000;

/// The live rows a migration rewrote or dropped, with the owner each had
/// before the first directive that touched it.
#[derive(Default, Debug)]
pub(crate) struct MigrationLog {
    /// `(current table, id)` to the previous owner.
    touched: BTreeMap<(String, String), Option<String>>,
    dropped: Vec<LogRow>,
    /// Current table name to its name before the batch, for renamed tables.
    renamed: BTreeMap<String, String>,
}

impl MigrationLog {
    /// Records the owners of `ids`. Must run before the directive changes the
    /// rows, with `def` as the table stood at that point. Soft-deleted rows are
    /// left out: they are already gone for a feed consumer, and logging their
    /// body would bring them back.
    pub(super) async fn capture(
        &mut self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        schema_name: &str,
        table: &str,
        def: &TableDef,
        ids: &[String],
    ) -> Result<(), RtDbError> {
        let live = if def.soft_delete {
            " AND \"deleted_at\" IS NULL"
        } else {
            ""
        };
        let sql = format!(
            "SELECT id, doc->>$1::text FROM \"{schema_name}\".\"{}\" WHERE id = ANY($2){live}",
            pg_table(table)
        );
        for chunk in ids.chunks(CHUNK) {
            let rows: Vec<(String, Option<String>)> =
                sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(def.owner_field.as_deref())
                    .bind(chunk)
                    .fetch_all(&mut **tx)
                    .await?;
            for (id, owner) in rows {
                self.touched.entry((table.to_string(), id)).or_insert(owner);
            }
        }
        Ok(())
    }

    pub(super) fn rename_table(&mut self, from: &str, to: &str) {
        let original = self
            .renamed
            .remove(from)
            .unwrap_or_else(|| from.to_string());
        self.renamed.insert(to.to_string(), original);
        for (id, owner) in self.take_table(from) {
            self.touched.insert((to.to_string(), id), owner);
        }
    }

    /// Turns every captured row of `table` into a delete, under the name the
    /// table had before the batch: the only one a consumer knows.
    pub(super) fn drop_table(&mut self, table: &str) {
        let original = self
            .renamed
            .remove(table)
            .unwrap_or_else(|| table.to_string());
        for (id, pre_owner) in self.take_table(table) {
            self.dropped.push(LogRow {
                table: original.clone(),
                id,
                kind: OpKind::Delete,
                doc: None,
                pre_owner,
            });
        }
    }

    fn take_table(&mut self, table: &str) -> Vec<(String, Option<String>)> {
        let mut taken = Vec::new();
        self.touched.retain(|(name, id), owner| {
            let keep = name != table;
            if !keep {
                taken.push((id.clone(), owner.take()));
            }
            keep
        });
        taken
    }

    /// Appends the rows on the migration's open transaction, after its last
    /// directive: post-images are copied from the final tables. Deletes go
    /// first, since a later rename can reuse a dropped table's name.
    pub(crate) async fn append(
        mut self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        schema_name: &str,
        derived: &SchemaDef,
    ) -> Result<(), RtDbError> {
        while !self.dropped.is_empty() {
            let rest = self.dropped.split_off(self.dropped.len().min(CHUNK));
            let rows = std::mem::replace(&mut self.dropped, rest);
            insert_rows(tx, schema_name, rows).await?;
        }
        let mut by_table: BTreeMap<String, Vec<(String, Option<String>)>> = BTreeMap::new();
        for ((table, id), owner) in self.touched {
            by_table.entry(table).or_default().push((id, owner));
        }
        for (table, rows) in by_table {
            let owner_field = derived
                .tables
                .get(&table)
                .and_then(|def| def.owner_field.as_deref());
            for chunk in rows.chunks(CHUNK) {
                insert_rewritten(tx, schema_name, &table, owner_field, chunk).await?;
            }
        }
        Ok(())
    }
}
