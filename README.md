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
cargo run -- repair /tmp/cellrev-demo
cargo run -- compact /tmp/cellrev-demo
cargo run -- inspect /tmp/cellrev-demo
```

`demo` writes a four-row segment, appends one correction vector and one delete vector, then reopens the catalog through the production readers. `scan` accepts `eq`, `ne`, `lt`, `le`, `gt`, or `ge`; `eq null` and `ne null` map to explicit null predicates. Output is newline-delimited JSON so values, stable row IDs, revisions, and pruning metrics can be compared directly.

`repair <path>` recovers a segment whose **statistics section** is damaged while its metadata and row payloads are intact. The path is auto-detected: a catalog directory (contains `CURRENT`) uses the catalog-safe flow; a bare `.crs` file is repaired in place through a temp-sibling plus atomic rename. `verify <catalog-dir> --repair` runs the same recovery after printing the report. `repair --dry-run` performs the full validation and reports the would-be artifact without writing.

## Semantics

A base row ID is stable within a segment lineage. Delta generations are strictly increasing and carry the base schema fingerprint. A delete at a visible generation dominates updates in that and all later visible generations. One scan uses one pinned manifest even if a newer manifest is published concurrently.

Page zone maps are exact derived metadata. Predicate pruning is conservative: when a base page cannot match, CellRev still interprets every visible delta touching that page before skipping it. The verifier also contains a separate row-by-row interpreter for differential comparison. Compaction materializes a pinned view, syncs and reopens the replacement, then atomically swaps the manifest. Old manifests and their files remain readable until an explicit retention policy is introduced.

The legacy command writes the actual v1 row-major format used by the compatibility reader:

```bash
cargo run -- legacy /tmp/cellrev-v1.crs
```

The verifier distinguishes row-bearing corruption from a damaged statistics section when producing a repair plan. It never proposes reconstructing cell payloads from statistics.

## Statistics repair

Page zone maps are derived metadata: the repair gate (`cellrev::repair::Repairer`) parses the native v2 envelope, requires valid checksums for the `metadata` and `rows` sections, and decodes both through the production decoders — schema fingerprint, column types, nullability, dictionary canonicality, strictly increasing row IDs, and per-value schema validation all pass before any statistics are recomputed. Page stats are then rebuilt from the verified rows with the same `build_page_stats` logic used by `SegmentBuilder` and encoded with the production stats writer. The damaged `stats` bytes are never decoded into data and zone boundaries are never used to infer payloads: any row or schema validation failure rejects the repair with an error and leaves every file untouched.

The repaired envelope splices the verified metadata and rows bytes verbatim and replaces only the stats descriptor/payload, so the output is deterministic (a stats-only corruption of a CellRev-written file restores byte-identical content) and repeated runs converge to a healthy no-op with identical bytes.

Commit semantics depend on the scope:

- **Standalone segment file** — the rebuilt envelope is written to a durable `.repair.tmp` sibling and atomically renamed over the target. Until that rename the original corrupt file remains on disk and `verify`/`plan_segment_repair` can still judge it as a rebuildable statistics issue.
- **Catalog directory** — the segment pinned by the current manifest is never modified. A new deterministic segment (`<stem>.stats-repaired-r<new-revision>.crs`) is written inside the catalog, round-trip reopened, and a new manifest revision (same segment id, schema fingerprint, vector references, and compaction watermark) switches `CURRENT` to it. The previous manifest and its segment file remain in place for already-pinned views and retained history. The manifest/CURRENT commit is idempotent: a repeat run after an interruption reuses a matching staged segment or manifest instead of duplicating or conflicting.

After commit the repair reopens through the production reader, cross-checks the optimized scanner against the independent row interpreter, and runs the full catalog verifier.

