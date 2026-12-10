# Incremental lakehouse

A batch is staged before it is published. That separation lets ingestion resume after a partial write without exposing half-updated analytical tables.

The publish transaction advances source offsets, selects current rows, maintains derived views, records quarantine, and moves the batch checkpoint together. A failed publish leaves the staged input available for retry. Readers keep seeing the previous committed snapshot.

## Quick start

```sh
python -m pip install -e .
python -m incremental_lakehouse demo --config contracts/experiment.json --output artifacts/publish.json
```

The same path is available through the Python API:

```python
from incremental_lakehouse.contracts import Event
from incremental_lakehouse.warehouse import Warehouse

warehouse = Warehouse("warehouse.sqlite")
change = Event("orders_source", "p0", 0, "orders", "order_1", "upsert", 100, 1,
               {"id": "order_1", "entity": "alice", "amount_cents": 250, "status": "paid"})
warehouse.stage("batch-1", [change])
warehouse.publish("batch-1")
print(warehouse.snapshot())
```

`stage` stores the immutable payload and durable chunk cursor. `recover(batch_id)` finishes incomplete staging and publishes. Reusing a batch ID with different content fails. Replaying an already published batch with the same content returns the stored report.

```mermaid
flowchart LR
    C[CDC envelopes] --> S[Durable chunk staging]
    S --> P[Atomic publish]
    V[Schema contracts] --> P
    P --> O[Offsets and winner rows]
    P --> Q[Quality quarantine]
    O --> D[Old and new key contributions]
    D --> A[Incremental filters and grouped aggregates]
    A --> L[Content generation and lineage]
    R[Independent full rebuild] --> X[Snapshot comparison]
    L --> X
```

## How changes are applied

Offsets are contiguous per source/partition. An exact replay is ignored; a conflicting payload at the same offset or a gap rejects the batch. Cursor progress is separate from row version: a late valid event can consume an offset while leaving the winning row unchanged.

Winner ordering is `(event_time, source, partition, offset)`. Deletes keep tombstones, so an older backfill cannot bring a deleted key back. This ordering is a declared conflict policy, and a source that needs a different one has to change the contract explicitly.

Row and quality errors go to quarantine and still consume their offset. Unknown tables and incompatible schema changes abort publication. Schema evolution allows new fields that are nullable or have a default, relaxed nullability, and integer-to-float widening. Each source row is validated against the schema version it declares, then normalized to the current schema.

Derived filters and grouped sum/count models work from each changed key's old and new row, after coalescing repeated changes to that key within the batch. Group transfers, refunds, and deletes subtract the old contribution and add the new one. If a view's rows do not change, it keeps its content generation and does not invalidate its descendants. The [CDC and view rules](design/cdc-and-view-rules.md) cover rational accumulation, schema checks, lineage, and complexity.

## Evaluation

```sh
python -m incremental_lakehouse evaluate --config contracts/experiment.json --output artifacts/evaluation.json
python -m unittest discover -s tests -v
```

The [seed-17 run](fixtures/evaluation.json) consumes 120 unique events in 12 published batches. It passes 53/53 invariant checks, quarantines seven events, and ignores 11 exact duplicates and 26 older valid versions. Every batch is compared with an independent full-history rebuild. The run checks correctness on a controlled workload; it does not measure throughput.

```text
contracts/experiment.json                 workload seed
src/incremental_lakehouse/contracts.py     CDC and schema definitions
src/incremental_lakehouse/warehouse.py     staging, publication, and deltas
src/incremental_lakehouse/oracle.py        independent rebuild
fixtures/                                executed snapshots and reports
design/                                  publication and recovery notes
maintenance/check_publish.py             release checks
```

[Publication flow](design/publish-path.md), [recovery cases](design/recovery-cases.md), and [change-stream runs](design/change-stream-runs.md) describe the boundaries the tests exercise. Batches, retained offsets/keys, schema changes, and DAG nodes have explicit caps. SQLite serializes writers, and external source acknowledgements are not part of its transaction. The project does not include a distributed scheduler, object-store connector, retention service, or remote source.
