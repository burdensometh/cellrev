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

## Upgrading a legacy v1 base

A catalog whose base segment is the real row-major v1 format can be migrated
in place. The upgrade materializes the pinned legacy view once, stages a native
v2 replacement that carries exact page statistics and the same stable row IDs,
then publishes a manifest whose `compacted_through` watermark suppresses the
delta vectors that were already materialized. This is an interruptible,
resumable procedure:

```bash
cargo run -- legacy-demo /tmp/cellrev-legacy   # build a legacy catalog fixture
cargo run -- upgrade-plan /tmp/cellrev-legacy  # shows Pending/Staged/Published
cargo run -- upgrade /tmp/cellrev-legacy       # migrate, then verify
cargo run -- rollback /tmp/cellrev-legacy      # restore the original CURRENT
```

- Old readers pinned on the legacy manifest keep reading the legacy base; only
the `CURRENT` swap changes what new readers see.
- Every retry reuses the same deterministic replacement path, so an interrupted
run can never produce two valid replacements. A staged replacement is
re-materialized from the legacy source, never from another replacement, so
vectors are not applied twice.
- An upgrade that was interrupted before the `CURRENT` swap leaves the catalog
on the old revision; the replacement and/or staged manifest are reused on retry.
- `rollback` rewrites `CURRENT` to the unmodified parent manifest (byte-identical
  to the original pointer), restoring the legacy base for new readers.
- Before publication the upgrade proves the optimized scanner equals the
  independent slow interpreter and, after publication, compares the before/after
  snapshots value-for-value across every visible predicate. `verify` remains
  the post-condition check.

The verifier distinguishes row-bearing corruption from a damaged statistics section when producing a repair plan. It never proposes reconstructing cell payloads from statistics.

