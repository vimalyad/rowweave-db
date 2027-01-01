# RowWeave · CRDT relational database

RowWeave is a multi-writer, in-memory relational database prototype. Each peer writes locally, syncs by exchanging CRDT deltas, and converges without a coordinator. The SQL surface is intentionally SQLite-like, while the storage layer keeps CRDT metadata for cell-level merge, tombstones, uniqueness claims, and FK policy enforcement.

## Replication checks

Results from the bundled P-01 harness with default seeds and 1,500 operations per long-run seed. These scores measure correctness on these workloads.

| Area | Result |
|---|---|
| Core benchmark axes | `1.00 / 1.00` |
| L3 stretch axes | `1.00 / 1.00` |
| Final weighted score | `1.00 / 1.00` |

Both the reference and multi-level schemas declare `ON DELETE CASCADE`. The runner therefore uses `--fk-policy cascade`. A parent deletion wins over a concurrent child insert that still points to that parent, even across several levels. A foreign key without a delete action retains the child by default. See [the architecture notes](ARCHITECTURE.md) for details.

The adapter retains the binary name `anvil` and the module path `adapters.anvil` for compatibility with existing scripts.

---

## Quick Start

Prerequisites:

- Rust toolchain from `rust-toolchain.toml`
- Python 3.10+

Linux/macOS:

```bash
git clone https://github.com/vimalyad/rowweave-db
cd rowweave-db

cargo build --release -p adapter
cd bench-harness/bench-p01-crdt
python3 run.py --adapter adapters.anvil:Engine --fk-policy cascade --out l3_report.json
```

Windows PowerShell:

```powershell
git clone https://github.com/vimalyad/rowweave-db
cd rowweave-db

cargo build --release -p adapter
cd bench-harness\bench-p01-crdt
python run.py --adapter adapters.anvil:Engine --fk-policy cascade --out l3_report.json
```

The adapter automatically looks for `target/release/anvil` on Linux/macOS and `target\release\anvil.exe` on Windows.

---

## Run Checks

From the repository root:

```bash
cargo fmt --check
cargo test --workspace
cargo build --release -p adapter
```

Full L3 benchmark:

```bash
cd bench-harness/bench-p01-crdt
python3 run.py --adapter adapters.anvil:Engine --fk-policy cascade --out l3_report.json
```

Fast smoke benchmark:

```bash
cd bench-harness/bench-p01-crdt
python3 run.py --adapter adapters.anvil:Engine --fk-policy cascade --long-run-ops 50 --out smoke_report.json
```

Docker:

```bash
docker build -t rowweave-db .
docker run --rm rowweave-db
```

---

## Measure sync latency and throughput

From the repository root, run the same workload on a quiet machine for each revision.

```sh
cargo build --locked --release -p adapter
python3 scripts/benchmark_sync.py --sizes 100 1000 --samples 100 --warmup 10
```

Each size populates two indexed tables with that many rows apiece. For each workload, two fresh peers perform an initial sync and ten warm-up syncs. The script measures either repeated no-op syncs or one changed row per sync. The second table stays untouched. It checks final row counts, revision and matching peer hashes.

Each JSON line reports the binary profile, median and nearest-rank p95 latency in microseconds, and sequential syncs per second from total timed duration. Timing includes Python IPC and the Rust engine. It excludes setup, SQL updates, verification and network transport. Use the same binary profile for comparisons. The adapter prefers a release binary when one exists.

---

## Run Your Own Testcases

Use the Python adapter from a script:

```python
from adapter.adapter import Engine

e = Engine()
try:
    for peer in ["A", "B"]:
        e.open_peer(peer)
        e.apply_schema(peer, [
            "CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT NOT NULL UNIQUE, name TEXT)",
        ])

    e.execute("A", "INSERT INTO users (id, email, name) VALUES ('u1', 'a@x.com', 'Alice')")
    e.execute("B", "INSERT INTO users (id, email, name) VALUES ('u2', 'b@x.com', 'Bob')")
    e.sync("A", "B")

    assert e.snapshot_hash("A") == e.snapshot_hash("B")
    print(e.snapshot_state("A"))
finally:
    e.close()
```

Run it after building:

```bash
cargo build --release -p adapter
python3 your_test.py
```

See [EXAMPLES.md](EXAMPLES.md) for more scenarios.

---

## What It Supports

| Capability | Implementation |
|---|---|
| DDL | `CREATE TABLE`, `CREATE INDEX`, primary keys, `UNIQUE`, `NOT NULL`, defaults, FK declarations |
| DML | `INSERT`, `UPDATE`, `DELETE`, `SELECT ... WHERE ... ORDER BY ... LIMIT` |
| Merge unit | Per-cell LWW registers with Lamport versions |
| Deletes | Delete-wins rows with tombstone metadata |
| Sync | Frontier-based delta extraction and idempotent apply |
| Uniqueness | Schema-driven claim registry for single-column and composite unique constraints |
| FK policy | Deferred merge-time handling for tombstone, cascade, and orphan semantics |
| Hashing | BLAKE3 over semantic state for deterministic convergence checks |
| Adapter | JSON-lines subprocess bridge used by the Python benchmark harness |

---

## Architecture Summary

```
Python benchmark / custom tests
        |
        | newline-delimited JSON
        v
target/release/anvil
        |
        v
EngineHost
  - peer id -> ReplicaState
  - SQL executor
  - sync/apply_delta
  - post-merge integrity enforcement
        |
        v
ReplicaState
  - StorageEngine
  - SchemaStore
  - Lamport clock + frontier
  - TombstoneStore
  - UniquenessRegistry
```

More detail is in [ARCHITECTURE.md](ARCHITECTURE.md).

---

## Crate Map

| Crate | Responsibility |
|---|---|
| `core` | Shared types: rows, cells, versions, tombstones, schema, sync deltas |
| `crdt` | Lamport clock, merge rules, tombstones, uniqueness registry |
| `storage` | Deterministic in-memory row and schema storage |
| `replication` | Per-peer replica state |
| `sync` | Delta extraction and apply |
| `sql` | SQL parsing/execution over CRDT state |
| `index` | Deterministic secondary indexes |
| `hashing` | BLAKE3 snapshot hashing |
| `adapter` | `anvil` JSON-RPC subprocess binary |
| `benchmark` | Rust-side validation tests |

---

## License

MIT - see [LICENSE](LICENSE).
