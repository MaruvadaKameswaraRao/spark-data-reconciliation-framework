# Architecture

The framework compares two independently produced datasets during migration or dual-running.

1. Load source datasets.
   - Legacy/mainframe side is read as Parquet.
   - Target/document side is read as JSON, JSONL, or Mongo shell-style export.
2. Apply column aliases from configuration.
3. Canonicalize both sides into a common schema.
4. Build a deterministic join key from configured business fields.
5. Build a SHA-256 value hash from configured comparison fields.
6. Classify records as matched, mismatched, legacy-only, target-only, or dropped duplicates.
7. Write JSON outputs plus a reconciliation stats dataset.

## Performance considerations

- Configurable Spark shuffle partitions.
- Repartitioning by comparison key before joins.
- Hash-based comparison to reduce expensive row-by-row diff logic.
- Drop duplicate `key + hash` combinations before matching.
- Memory-and-disk persistence for reused intermediate frames.
- Small-output coalescing to avoid many tiny files.
