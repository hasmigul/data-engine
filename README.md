# BS Data Engine - PySpark ETL

## Overview
End-to-end PySpark ETL project demonstrating handling of Business System (BS) changes:
- Schema evolution
- Business rule/versioning
- Data validation & quarantine
- Partitioned writes (parquet/hive)
- Configuration-driven transforms
- Unit tests and CI pipeline (GitHub Actions)

## Structure
See repository structure in project root.

## Quickstart (local)
1. Install dependencies:
   ```
   pip install -r requirements.txt
   ```
2. Run locally (will use sample CSV under `data/`):
   ```
   python -m src.main conf/env.yaml
   ```
3. Run tests:
   ```
   pytest -q
   ```

## Notes
- This is designed for Spark 3.x. For local development you can use `pyspark` in pip which provides a lightweight Spark.
- For production, run via `spark-submit` or convert to Databricks job.
