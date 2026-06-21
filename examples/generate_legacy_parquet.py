"""Generate small synthetic legacy parquet input for local smoke tests.

Run:
    spark-submit examples/generate_legacy_parquet.py examples/input/legacy_mainframe.parquet
"""
from __future__ import annotations

import sys
from pyspark.sql import SparkSession


def main() -> None:
    out = sys.argv[1] if len(sys.argv) > 1 else "examples/input/legacy_mainframe.parquet"
    spark = SparkSession.builder.appName("generate-legacy-parquet").getOrCreate()
    rows = [
        {
            "legacy_case_id": "ABC-123",
            "legacy_image_ref": "12345678",  # normalized by framework to 123459678
            "legacy_dob": "1980-01-01",
            "legacy_soft_delete": "0",
            "legacy_insolvency": "N",
            "legacy_insurance": "I",
            "PI_AMOUNT": "100.00",
        },
        {
            "legacy_case_id": "ABC-124",
            "legacy_image_ref": "12345679",
            "legacy_dob": "1981-02-02",
            "legacy_soft_delete": "0",
            "legacy_insolvency": "Y",
            "legacy_insurance": "N",
            "PI_AMOUNT": "255.00",
        },
        {
            "legacy_case_id": "ABC-999",
            "legacy_image_ref": "99999666",
            "legacy_dob": "1985-05-05",
            "legacy_soft_delete": "0",
            "legacy_insolvency": "N",
            "legacy_insurance": "N",
            "PI_AMOUNT": "999.00",
        },
    ]
    spark.createDataFrame(rows).write.mode("overwrite").parquet(out)
    spark.stop()


if __name__ == "__main__":
    main()
