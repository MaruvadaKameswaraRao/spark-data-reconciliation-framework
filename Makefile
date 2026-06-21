.PHONY: install test lint smoke

install:
	python -m pip install -r requirements.txt

test:
	pytest -q

lint:
	ruff check src tests

smoke:
	spark-submit examples/generate_legacy_parquet.py examples/input/legacy_mainframe.parquet
	spark-submit src/spark_recon/compare.py \
		--expin examples/input/legacy_mainframe.parquet \
		--docdb examples/input/target_docdb.jsonl \
		--out examples/output \
		--job-tag local-smoke \
		--config config/rtl_comparison_config.example.json \
		--shuffle-partitions 4 \
		--out-partitions 2 \
		--json-format jsonl
