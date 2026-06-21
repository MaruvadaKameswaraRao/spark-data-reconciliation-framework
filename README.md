# Spark Data Reconciliation Framework

Config-driven PySpark framework for validating data migrations and dual-running systems. It compares records from a legacy platform and a target platform, normalizes business fields, applies configurable join keys, generates value hashes, and produces reconciliation outputs.

This project is based on a real enterprise data migration pattern, but all sample data and configuration are synthetic.

## Why this project matters

During legacy-to-cloud migration, teams must prove that the new platform produces equivalent results without relying on manual record checks. This framework automates that validation process and is designed for large-scale batch comparisons.

## Features

- Config-driven join keys and comparison fields
- Column alias mapping for different source systems
- Mainframe-style and document-style canonicalization
- Case number, date, amount, name, address, and flag normalization
- SHA-256 value hashing for scalable equality checks
- Matched, mismatched, legacy-only, target-only, and dropped-duplicate outputs
- Reconciliation statistics for auditability
- JSON, JSONL, and Mongo shell-style export handling
- Local smoke-test workflow using synthetic sample data

## Repository structure

```text
spark-data-reconciliation-framework/
├── src/spark_recon/compare.py
├── config/
│   ├── comparison_config.example.json
│   └── rtl_comparison_config.example.json
├── examples/
│   ├── generate_legacy_parquet.py
│   └── input/target_docdb.jsonl
├── tests/
├── docs/architecture.md
├── Makefile
└── README.md
```

## Quick start

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Generate synthetic legacy parquet data:

```bash
spark-submit examples/generate_legacy_parquet.py examples/input/legacy_mainframe.parquet
```

Run reconciliation:

```bash
spark-submit src/spark_recon/compare.py \
  --expin examples/input/legacy_mainframe.parquet \
  --docdb examples/input/target_docdb.jsonl \
  --out examples/output \
  --job-tag local-smoke \
  --config config/rtl_comparison_config.example.json \
  --shuffle-partitions 4 \
  --out-partitions 2 \
  --json-format jsonl
```

Or run the complete smoke test:

```bash
make smoke
```

## Output folders

The job writes results under:

```text
examples/output/<job-tag>/
```

Outputs include:

- `matched/` - records with same key and same value hash
- `mismatched/` - records with same key but different values
- `expin_only/` - records only present in the legacy side
- `docdb_only/` - records only present in the target side
- `expin_dropped/` - duplicate legacy-side records not selected for pairing
- `docdb_dropped/` - duplicate target-side records not selected for pairing
- `stats/` - reconciliation summary metrics

## Example configuration

```json
{
  "join_key": ["case_num", "sup_ref", "dob"],
  "compare_fields": ["soft_del", "insolv", "amount", "case_num_norm_cmp", "sup_ref", "dob"]
}
```

## Performance considerations

- Repartition by comparison key before joins.
- Hash comparison fields instead of repeatedly comparing wide rows.
- Drop exact duplicate records before matching.
- Persist frequently reused intermediate DataFrames with memory-and-disk storage.
- Tune `--shuffle-partitions` and `--out-partitions` by data volume.
- Use compact comparison fields to avoid unnecessary shuffle payload.

## Resume positioning

This project demonstrates:

- PySpark data engineering
- Data migration validation
- Data quality automation
- Config-driven framework design
- Cloud modernization support patterns
- Large-scale reconciliation architecture
