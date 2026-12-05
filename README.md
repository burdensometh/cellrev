# CellRev

CellRev is a small embedded column store that keeps immutable base segments and records row-level corrections as typed delta vectors. A catalog pins an immutable manifest, scans overlay its ordered vectors, deletes remain dominant, and compaction publishes a replacement segment without changing the stable row IDs of surviving rows.

The repository is deliberately self-contained. It uses only the Rust standard library and persists every product state in native binary files with checksums:

- `.crs`: native v2 or real legacy v1 column segment;
- `.crd`: sparse per-row, per-column update and delete vector;
- `.crm`: immutable catalog manifest;
- `CURRENT`: checksummed pointer to the active manifest.

## Build and run

```bash
cargo test
cargo run -- demo /tmp/cellrev-demo
cargo run -- scan /tmp/cellrev-demo balance ge 100
cargo run -- verify /tmp/cellrev-demo
cargo run -- compact /tmp/cellrev-demo
cargo run -- inspect /tmp/cellrev-demo
```

`demo` writes a four-row segment, appends one correction vector and one delete vector, then reopens the catalog through the production readers. `scan` accepts `eq`, `ne`, `lt`, `le`, `gt`, or `ge`; `eq null` and `ne null` map to explicit null predicates. Output is newline-delimited JSON so values, stable row IDs, revisions, and pruning metrics can be compared directly.

## Semantics

A base row ID is stable within a segment lineage. Delta generations are strictly increasing and carry the base schema fingerprint. A delete at a visible generation dominates updates in that and all later visible generations. One scan uses one pinned manifest even if a newer manifest is published concurrently.

Page zone maps are exact derived metadata. Predicate pruning is conservative: when a base page cannot match, CellRev still interprets every visible delta touching that page before skipping it. The verifier also contains a separate row-by-row interpreter for differential comparison. Compaction materializes a pinned view, syncs and reopens the replacement, then atomically swaps the manifest. Old manifests and their files remain readable until an explicit retention policy is introduced.

The legacy command writes the actual v1 row-major format used by the compatibility reader:

```bash
cargo run -- legacy /tmp/cellrev-v1.crs
```

The verifier distinguishes row-bearing corruption from a damaged statistics section when producing a repair plan. It never proposes reconstructing cell payloads from statistics.

## Projected subscriptions

The `subscription` module turns the committed delta log into a durable,
multi-subscriber change stream. Each subscriber owns an independent state file
under `subscriptions/<id>.crsub` (magic `CRSB`, checksummed) that pins a column
projection and a confirmed cursor.

```bash
cellrev subscribe create <dir> <id> <column>...
cellrev subscribe poll   <dir> <id> [max-events]
cellrev subscribe ack    <dir> <id> <generation> <sequence>
cellrev subscribe resync <dir> <id>
cellrev subscribe list   <dir>
```

Delivery rules:

- events follow strictly increasing committed generations; within a generation
  rows are ordered by stable row id and assigned per-subscriber, per-generation
  sequence numbers;
- each projected cell is one of three explicit states: a set (an assigned
  value, including explicit `NULL`, with its previous value), `unchanged` when
  the generation touched the row but not that column, or a row-level delete
  (delete dominates and carries no cells; an update after delete is never
  delivered);
- the same confirmed cursor always replays the same event order because every
  poll re-pins the catalog and recomputes events deterministically — there is no
  in-memory log;
- subscribers confirm independently, so one subscriber's acknowledgement cannot
  skip or move another;
- compaction never replays a consumed vector as an update. When a subscriber's
  cursor falls behind the manifest `compacted_through` watermark, `poll` returns
  a `ResyncRequired` instruction carrying the full projected snapshot at the
  current revision, the first missing generation, the first still-retained
  generation, and an explicit resume cursor; applying the snapshot and calling
  `resync` moves the cursor exactly to the watermark and streaming continues
  from retained generations.


