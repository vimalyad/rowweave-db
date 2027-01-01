//! Engine host: manages multiple peer replicas.
//! Implements the benchmark adapter API via in-memory CRDT engine.

use core::types::Value;
use hashing::SnapshotHasher;
use index::IndexManager;
use replication::ReplicaState;
use sql::{is_effective_unique_winner, reconcile_constraints, SqlExecutor};
use std::collections::BTreeMap;
use sync::{apply_delta, extract_delta};

pub struct EngineHost {
    peers: BTreeMap<String, (ReplicaState, IndexManager)>,
    executor: SqlExecutor,
}

impl EngineHost {
    pub fn new() -> Self {
        Self {
            peers: BTreeMap::new(),
            executor: SqlExecutor::new(),
        }
    }

    pub fn open_peer(&mut self, peer_id: &str) {
        if !self.peers.contains_key(peer_id) {
            self.peers.insert(
                peer_id.to_string(),
                (ReplicaState::new(peer_id), IndexManager::new()),
            );
        }
    }

    pub fn apply_schema(&mut self, peer_id: &str, stmts: &[String]) -> Result<(), String> {
        let (replica, indexes) = self
            .peers
            .get_mut(peer_id)
            .ok_or_else(|| format!("peer {peer_id} not found"))?;

        for stmt in stmts {
            self.executor
                .execute(replica, indexes, stmt, &[])
                .map_err(|e| format!("schema error in '{stmt}': {e}"))?;
        }
        Ok(())
    }

    pub fn execute(
        &mut self,
        peer_id: &str,
        sql_stmt: &str,
        params: &[serde_json::Value],
    ) -> Result<serde_json::Value, String> {
        let (replica, indexes) = self
            .peers
            .get_mut(peer_id)
            .ok_or_else(|| format!("peer {peer_id} not found"))?;

        let rust_params: Vec<Value> = params.iter().map(json_to_value).collect();

        let result = self
            .executor
            .execute(replica, indexes, sql_stmt, &rust_params)
            .map_err(|e| format!("execute error: {e}"))?;

        // Return rows as JSON array of objects
        if result.rows.is_empty() && result.columns.is_empty() {
            return Ok(serde_json::Value::Null);
        }

        let rows: Vec<serde_json::Value> = result
            .rows
            .iter()
            .map(|row| {
                let mut obj = serde_json::Map::new();
                for (col, val) in result.columns.iter().zip(row.iter()) {
                    obj.insert(col.clone(), value_to_json(val));
                }
                serde_json::Value::Object(obj)
            })
            .collect();

        Ok(serde_json::Value::Array(rows))
    }

    pub fn sync(&mut self, peer_a_id: &str, peer_b_id: &str) -> Result<(), String> {
        // Extract deltas without borrowing both peers mutably
        let delta_for_b = {
            let (a, _) = self
                .peers
                .get(peer_a_id)
                .ok_or_else(|| format!("peer {peer_a_id} not found"))?;
            let (b, _) = self
                .peers
                .get(peer_b_id)
                .ok_or_else(|| format!("peer {peer_b_id} not found"))?;
            extract_delta(a, &b.frontier)
        };
        let delta_for_a = {
            let (b, _) = self.peers.get(peer_b_id).unwrap();
            let (a, _) = self.peers.get(peer_a_id).unwrap();
            extract_delta(b, &a.frontier)
        };

        for (peer_id, delta) in [(peer_b_id, delta_for_b), (peer_a_id, delta_for_a)] {
            let (replica, indexes) = self.peers.get_mut(peer_id).unwrap();
            let changed = delta
                .rows
                .iter()
                .map(|r| r.table_id.clone())
                .chain(delta.tombstones.iter().map(|t| t.table_id.clone()))
                .collect();
            apply_delta(replica, &delta).map_err(|e| e.to_string())?;
            reconcile_constraints(replica, indexes, changed);
        }

        Ok(())
    }

    pub fn snapshot_hash(&self, peer_id: &str) -> Result<String, String> {
        let (replica, _) = self
            .peers
            .get(peer_id)
            .ok_or_else(|| format!("peer {peer_id} not found"))?;

        let tables: BTreeMap<String, BTreeMap<String, core::types::Row>> = replica
            .storage
            .table_names()
            .into_iter()
            .filter_map(|name| {
                replica
                    .storage
                    .snapshot_table(&name)
                    .map(|t| (name, t.clone()))
            })
            .collect();

        let tombstones: Vec<_> = replica.tombstones.all().cloned().collect();
        let claims: Vec<_> = replica.uniqueness.all_claims().cloned().collect();

        SnapshotHasher::full_hash(&tables, &tombstones, &claims).map_err(|e| e.to_string())
    }

    pub fn snapshot_state(&self, peer_id: &str) -> Result<serde_json::Value, String> {
        let (replica, _) = self
            .peers
            .get(peer_id)
            .ok_or_else(|| format!("peer {peer_id} not found"))?;

        let mut result = serde_json::Map::new();

        // Tables sorted by name (BTreeMap order guarantees this)
        for table_name in replica.storage.table_names() {
            let schema = replica.schemas.get(&table_name).cloned();

            let unique_cols: Vec<String> = schema
                .as_ref()
                .map(|s| s.unique_columns().iter().map(|c| c.name.clone()).collect())
                .unwrap_or_default();

            let composite_constraints: Vec<core::types::UniqueConstraintDef> = schema
                .as_ref()
                .map(|s| s.composite_unique_constraints().to_vec())
                .unwrap_or_default();

            // Rows sorted by PK (BTreeMap row store order guarantees this)
            let rows: Vec<serde_json::Value> = replica
                .storage
                .visible_rows(&table_name)
                .filter(|row| {
                    // Single-column uniqueness filter (all value types, including Integer)
                    for col in &unique_cols {
                        if let Some(cell) = row.cells.get(col) {
                            if cell.value != core::types::Value::Null {
                                let val_str = cell.value.to_string();
                                if !is_effective_unique_winner(
                                    &replica.uniqueness,
                                    &replica.storage,
                                    &table_name,
                                    col,
                                    &val_str,
                                    &row.id,
                                ) {
                                    return false;
                                }
                            }
                        }
                    }
                    // Composite unique constraint filter
                    for constraint in &composite_constraints {
                        if let Some(val_key) = constraint.value_key_from_cells(&row.cells) {
                            if !is_effective_unique_winner(
                                &replica.uniqueness,
                                &replica.storage,
                                &table_name,
                                &constraint.constraint_key(),
                                &val_key,
                                &row.id,
                            ) {
                                return false;
                            }
                        }
                    }
                    true
                })
                .map(|row| {
                    let mut obj = serde_json::Map::new();
                    // Columns sorted lexicographically (BTreeMap cell order)
                    for (col, cell) in &row.cells {
                        obj.insert(col.clone(), value_to_json(&cell.value));
                    }
                    serde_json::Value::Object(obj)
                })
                .collect();
            result.insert(table_name, serde_json::Value::Array(rows));
        }

        Ok(serde_json::Value::Object(result))
    }

    pub fn close(&mut self) {
        self.peers.clear();
    }
}

fn value_to_json(v: &Value) -> serde_json::Value {
    match v {
        Value::Null => serde_json::Value::Null,
        Value::Integer(n) => serde_json::Value::Number((*n).into()),
        Value::Text(s) => serde_json::Value::String(s.clone()),
        Value::Blob(b) => serde_json::Value::String(hex::encode(b)),
    }
}

fn json_to_value(v: &serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Integer(i)
            } else {
                Value::Text(n.to_string())
            }
        }
        serde_json::Value::String(s) => Value::Text(s.clone()),
        serde_json::Value::Bool(b) => Value::Integer(if *b { 1 } else { 0 }),
        other => Value::Text(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cascade_converges_with_concurrent_descendants_and_repeated_sync() {
        for order in [
            [("a", "b"), ("b", "c"), ("c", "a")],
            [("c", "b"), ("a", "c"), ("b", "a")],
        ] {
            let mut host = EngineHost::new();
            let schema = [
                "CREATE TABLE roots (id TEXT PRIMARY KEY)".into(),
                "CREATE TABLE branches (id TEXT PRIMARY KEY, parent TEXT REFERENCES roots(id) ON DELETE CASCADE)".into(),
                "CREATE TABLE leaves (id TEXT PRIMARY KEY, branch TEXT REFERENCES branches(id) ON DELETE CASCADE)".into(),
                "CREATE INDEX by_branch ON leaves(branch)".into(),
                "CREATE TABLE notes (id TEXT PRIMARY KEY, parent TEXT REFERENCES roots(id))".into(),
            ];
            for peer in ["a", "b", "c"] {
                host.open_peer(peer);
                host.apply_schema(peer, &schema).unwrap();
            }
            for stmt in [
                "INSERT INTO roots (id) VALUES ('gone')",
                "INSERT INTO roots (id) VALUES ('safe')",
                "INSERT INTO branches (id, parent) VALUES ('b1','gone')",
                "INSERT INTO branches (id, parent) VALUES ('b2','safe')",
                "INSERT INTO leaves (id, branch) VALUES ('old','b1')",
                "INSERT INTO leaves (id, branch) VALUES ('kept','b2')",
            ] {
                host.execute("a", stmt, &[]).unwrap();
            }
            host.sync("a", "b").unwrap();
            host.sync("a", "c").unwrap();
            host.execute("c", "DELETE FROM roots WHERE id = 'gone'", &[])
                .unwrap();
            assert_eq!(
                host.peers["c"]
                    .1
                    .get_index("leaves", "by_branch")
                    .unwrap()
                    .entry_count(),
                1
            );
            // Unrelated writes advance b's clock beyond the remote deletion.
            for stmt in [
                "INSERT INTO notes (id, parent) VALUES ('note','gone')",
                "INSERT INTO branches (id, parent) VALUES ('new','gone')",
                "INSERT INTO leaves (id, branch) VALUES ('late','new')",
            ] {
                host.execute("b", stmt, &[]).unwrap();
            }
            for _ in 0..3 {
                for (a, b) in order {
                    host.sync(a, b).unwrap();
                }
            }
            for peer in ["a", "b", "c"] {
                let state = host.snapshot_state(peer).unwrap();
                assert_eq!(
                    state,
                    serde_json::json!({
                        "roots":[{"id":"safe"}],
                        "branches":[{"id":"b2","parent":"safe"}],
                        "leaves":[{"id":"kept","branch":"b2"}],
                        "notes":[{"id":"note","parent":"gone"}]
                    })
                );
                assert_eq!(
                    host.peers[peer]
                        .1
                        .get_index("leaves", "by_branch")
                        .unwrap()
                        .all_row_ids(),
                    ["kept"]
                );
                assert_eq!(
                    host.snapshot_hash(peer).unwrap(),
                    host.snapshot_hash("a").unwrap()
                );
            }
        }
    }
}
