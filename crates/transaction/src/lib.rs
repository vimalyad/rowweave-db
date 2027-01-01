//! Local transaction context with row-level atomicity.
//! Transactions are local-only — no distributed coordination.
//!
//! Guarantees:
//! - Local transaction atomicity: all ops commit or none do
//! - In-memory staging only, no persistence or crash recovery
//! - No distributed ACID, no global serializable isolation

use core::error::{CrdtError, CrdtResult};
use core::types::{Row, RowId, TableId, Tombstone};

#[derive(Debug, Clone)]
pub enum WriteOp {
    Upsert {
        table_id: TableId,
        row: Row,
    },
    Delete {
        table_id: TableId,
        row_id: RowId,
        tombstone: Tombstone,
    },
}

/// Buffered write transaction. Applied atomically on commit.
#[derive(Debug, Default)]
pub struct Transaction {
    ops: Vec<WriteOp>,
    committed: bool,
}

impl Transaction {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn buffer_upsert(&mut self, table_id: impl Into<TableId>, row: Row) {
        self.ops.push(WriteOp::Upsert {
            table_id: table_id.into(),
            row,
        });
    }

    pub fn buffer_delete(
        &mut self,
        table_id: impl Into<TableId>,
        row_id: impl Into<RowId>,
        tombstone: Tombstone,
    ) {
        self.ops.push(WriteOp::Delete {
            table_id: table_id.into(),
            row_id: row_id.into(),
            tombstone,
        });
    }

    /// Consume and return all ops for application to storage.
    pub fn commit(mut self) -> Vec<WriteOp> {
        self.committed = true;
        self.ops
    }

    /// Discard all buffered ops.
    pub fn rollback(self) {
        // Drop ops — nothing applied to storage yet
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn op_count(&self) -> usize {
        self.ops.len()
    }
}

/// Apply a committed transaction's ops to a storage engine + tombstone store.
pub fn apply_transaction(
    ops: Vec<WriteOp>,
    storage: &mut storage::StorageEngine,
    tombstones: &mut crdt::TombstoneStore,
) -> CrdtResult<()> {
    // The standalone transaction API stages both stores together. SQL statement
    // execution has its own path. Existing tables are required for this API.
    if ops.is_empty() {
        return Ok(());
    }
    let mut rows = storage.clone();
    let mut deletes = tombstones.clone();
    for op in ops {
        let table = match &op {
            WriteOp::Upsert { table_id, .. } | WriteOp::Delete { table_id, .. } => table_id,
        };
        if !rows.table_exists(table) {
            return Err(CrdtError::TableNotFound(table.clone()));
        }
        match op {
            WriteOp::Upsert { table_id, row } => {
                if deletes.contains(&table_id, &row.id) || row.deleted {
                    return Err(CrdtError::StorageError(
                        "cannot upsert a deleted row".into(),
                    ));
                }
                rows.upsert_row(&table_id, row)?;
            }
            WriteOp::Delete {
                table_id,
                row_id,
                tombstone,
            } => {
                if tombstone.table_id != table_id || tombstone.row_id != row_id {
                    return Err(CrdtError::StorageError("tombstone key mismatch".into()));
                }
                let mut row = rows
                    .get_row(&table_id, &row_id)
                    .cloned()
                    .ok_or(CrdtError::RowNotFound(row_id))?;
                if row
                    .delete_version
                    .as_ref()
                    .is_some_and(|v| *v > tombstone.version)
                {
                    continue;
                }
                row.deleted = true;
                row.delete_version = Some(tombstone.version.clone());
                rows.upsert_row(&table_id, row)?;
                deletes.insert(tombstone);
            }
        }
    }
    *storage = rows;
    *tombstones = deletes;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::types::{Cell, Value, Version};
    use crdt::TombstoneStore;
    use storage::StorageEngine;

    fn make_row(id: &str) -> Row {
        let mut row = Row::new(id);
        row.cells.insert(
            "x".to_string(),
            Cell::new(Value::Integer(1), Version::new(1, "A".to_string())),
        );
        row
    }

    #[test]
    fn commit_applies_upsert() {
        let mut storage = StorageEngine::new();
        storage.create_table("t");
        let mut ts = TombstoneStore::new();

        let mut txn = Transaction::new();
        txn.buffer_upsert("t", make_row("r1"));
        let ops = txn.commit();
        apply_transaction(ops, &mut storage, &mut ts).unwrap();

        assert!(storage.get_visible_row("t", "r1").is_some());
    }

    fn tombstone() -> Tombstone {
        Tombstone {
            table_id: "t".into(),
            row_id: "r1".into(),
            version: Version::new(2, "A"),
        }
    }

    #[test]
    fn failure_after_delete_leaves_both_stores_unchanged() {
        let mut storage = StorageEngine::new();
        storage.create_table("t");
        storage.upsert_row("t", make_row("r1")).unwrap();
        let mut ts = TombstoneStore::new();
        let mut txn = Transaction::new();
        txn.buffer_delete("t", "r1", tombstone());
        txn.buffer_upsert("missing", make_row("r2"));
        assert!(matches!(
            apply_transaction(txn.commit(), &mut storage, &mut ts),
            Err(CrdtError::TableNotFound(_))
        ));
        assert!(storage.get_visible_row("t", "r1").is_some());
        assert!(!storage.table_exists("missing"));
        assert!(!ts.contains("t", "r1"));
    }

    #[test]
    fn delete_sees_prior_upsert_and_hides_row_on_commit() {
        let mut storage = StorageEngine::new();
        storage.create_table("t");
        let mut ts = TombstoneStore::new();
        let mut txn = Transaction::new();
        txn.buffer_upsert("t", make_row("r1"));
        txn.buffer_delete("t", "r1", tombstone());
        apply_transaction(txn.commit(), &mut storage, &mut ts).unwrap();
        assert!(storage.get_visible_row("t", "r1").is_none());
        assert_eq!(
            storage.get_row("t", "r1").unwrap().delete_version,
            Some(tombstone().version)
        );
        assert!(ts.contains("t", "r1"));
    }

    #[test]
    fn rollback_discards_ops() {
        let mut storage = StorageEngine::new();
        storage.create_table("t");
        let _ts = TombstoneStore::new();

        let mut txn = Transaction::new();
        txn.buffer_upsert("t", make_row("r1"));
        txn.rollback(); // discard

        // Nothing was applied
        assert!(storage.get_visible_row("t", "r1").is_none());
    }

    #[test]
    fn transaction_is_empty_initially() {
        let txn = Transaction::new();
        assert!(txn.is_empty());
    }
}
