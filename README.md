# CellRev

CellRev is a small embedded column store that keeps immutable base segments and records row-level corrections as typed delta vectors. A catalog pins an immutable manifest, scans overlay its ordered vectors, deletes remain dominant, and compaction publishes a replacement segment without changing the stable row IDs of surviving rows.

The repository is deliberately self-contained. It uses only the Rust standard library and persists every product state in native binary files with checksums:

- `.crs`: native v2, streaming v3, or real legacy v1 column segment;
- `.crd`: sparse per-row, per-column update and delete vector;
- `.crm`: immutable catalog manifest;
- `CURRENT`: checksummed pointer to the active manifest.

## Build and run

```bash
cargo test
cargo run -- demo /tmp/cellrev-demo
cargo run -- scan /tmp/cellrev-demo balance ge 100
cargo run -- verify /tmp/cellrev-demo
cargo run -- compact /tmp/cellrev-demo [memory-budget-bytes]
cargo run -- recover /tmp/cellrev-demo
cargo run -- abandon /tmp/cellrev-demo
cargo run -- inspect /tmp/cellrev-demo
```

`demo` writes a four-row segment, appends one correction vector and one delete vector, then reopens the catalog through the production readers. `scan` accepts `eq`, `ne`, `lt`, `le`, `gt`, or `ge`; `eq null` and `ne null` map to explicit null predicates. Output is newline-delimited JSON so values, stable row IDs, revisions, and pruning metrics can be compared directly.

## Semantics

A base row ID is stable within a segment lineage. Delta generations are strictly increasing and carry the base schema fingerprint. A delete at a visible generation dominates updates in that and all later visible generations. One scan uses one pinned manifest even if a newer manifest is published concurrently.

Page zone maps are exact derived metadata. Predicate pruning is conservative: when a base page cannot match, CellRev still interprets every visible delta touching that page before skipping it. The verifier also contains a separate row-by-row interpreter for differential comparison. Compaction materializes a pinned view, syncs and reopens the replacement, then atomically swaps the manifest. Old manifests and their files remain readable until an explicit retention policy is introduced.

## Streaming compaction

Compaction never materializes the whole pinned view. The streaming writer emits native v3 segments: a sequence of independently checksummed page frames followed by a frame-index footer and a fixed-size completion trailer. Rows are pulled from the pinned view in stable row-id order and applied through the same delta semantics as a scan (a visible delete still dominates every later update). A `MemoryBudget` bounds the retained buffered row state; before admitting a row would cross the budget, the current batch is flushed to disk and its charges are released, so peak retained memory stays within the budget regardless of row count or row width. Flush points therefore depend only on row order, the page size and the budget, and per-batch dictionaries are canonical, which keeps encoding deterministic for a fixed configuration.

A v3 file without a valid completion trailer is, by definition, not a segment: `Segment::open` and the inspector reject it with an explicit incomplete-segment error, so a half-written page can never be treated as a finished segment. All in-flight artifacts live under `<catalog>/.staging/<token>/` (`segment.partial` plus a checksummed `marker.crm` describing the intended target, pinned revision and watermark). The replacement is renamed to its final path and only then is the manifest swapped. `recover` publishes a complete staged replacement when the pinned revision is still current and otherwise discards it; `abandon` removes every staging artifact without publishing. A pinned view taken before compaction keeps reading the original segment file throughout.

The legacy command writes the actual v1 row-major format used by the compatibility reader:

```bash
cargo run -- legacy /tmp/cellrev-v1.crs
```

The verifier distinguishes row-bearing corruption from a damaged statistics section when producing a repair plan. It never proposes reconstructing cell payloads from statistics.

