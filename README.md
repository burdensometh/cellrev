# CellRev

CellRev is a small embedded column store that keeps immutable base segments and records row-level corrections as typed delta vectors. A catalog pins an immutable manifest, scans overlay its ordered vectors, deletes remain dominant, and compaction publishes a replacement segment without changing the stable row IDs of surviving rows.

The repository is deliberately self-contained. It uses only the Rust standard library and persists every product state in native binary files with checksums:

- `.crs`: native v2 or real legacy v1 column segment;
- `.crd`: sparse per-row, per-column update and delete vector;
- `.cpi`: checksummed page-level delta summary derived from those vectors;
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

Page zone maps are exact derived metadata. Predicate pruning is conservative, and the delta overlay is summarised per page: every visible generation folds its final update values, null counts, and delete set into a persistent page summary (`.cpi`). When a base page cannot match, CellRev tests the summary's merged bounds directly and can skip the page without interpreting any delta row; only live touched rows whose column bounds still admit the predicate are materialised. A summary records the exact vector generation/content signature it was built from, so appending a generation replays it incrementally onto the affected pages only; a missing, corrupt, stale, or unknown-version summary is rebuilt from the vectors rather than trusted. The verifier contains a separate row-by-row interpreter and a `compare_pruned_scan` differential check, so any summary-driven skip must return exactly the rows the slow interpreter would. Compaction materializes a pinned view, syncs and reopens the replacement, then atomically swaps the manifest. Old manifests and their files remain readable until an explicit retention policy is introduced.

The legacy command writes the actual v1 row-major format used by the compatibility reader:

```bash
cargo run -- legacy /tmp/cellrev-v1.crs
```

The verifier distinguishes row-bearing corruption from a damaged statistics section when producing a repair plan. It never proposes reconstructing cell payloads from statistics.

