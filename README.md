# Azure Databricks Banking Data Platform

Project workspace for the synthetic banking data engineering project.

## Folder guide

- `data/generated/` — generated CSV datasets (customers, accounts, transactions, loans, branches).
- `data/sample/` — small, safe sample datasets for documentation or testing.
- `scripts/` — Python scripts such as `generate_banking_data.py`, `validate_banking_data.py`, and `02_bronze_ingestion.py`.
- `notebooks/` — PySpark / Delta Lake notebooks.
- `adf/pipelines/` — Azure Data Factory pipeline exports and notes.
- `sql/` — table definitions and analytical SQL.
- `tests/` — data quality and incremental-load tests.
- `docs/` — architecture, data dictionary, pipeline notes, and screenshots.

## Current next step

Copy your five generated CSV files into `data/generated/`.

Create or paste the Bronze ingestion script as:
`scripts/02_bronze_ingestion.py`

Do not put Azure access keys, passwords, or other secrets in this folder or commit them to GitHub.
