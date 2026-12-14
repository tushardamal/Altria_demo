# SAP Product Master Databricks POC

## Files and order
1. Run `01_setup_demo.sql` in Databricks SQL (creates and resets synthetic source data).
2. Upload `sap_ingestion_config.yml`, `02_ingest.py`, and `03_silver_gold.py` to a Databricks Workspace folder. Update `CONFIG_PATH` in both Python files if different.
3. Ensure PyYAML and `delta-spark` / Databricks Delta APIs are available on compute.
4. Run `02_ingest.py` then `03_silver_gold.py` on UC-enabled compute with permissions to read `mfg_catalog` and write `project_catalog`.
5. Run `04_test_changes.sql`, then rerun the two Python notebooks. Inspect audit and SCD2 history.

## Design
- MARA key: `(MANDT, MATNR)`, MAKT key: `(MANDT, MATNR, SPRAS)`.
- The MARA LAEDA watermark is recorded for monitoring, but this demo scans and compares all rows to catch same-day changes; it is NOT a scalable CDC solution.
- MAKT uses a full-snapshot primary-key and SHA-256 row hash comparison.
- Bronze contains latest observed rows, not an append-only raw event log.
- Silver stores SCD Type 2 history for observed changes; source deletions are not propagated.
- Gold is a current-state material dimension, one row per `(MANDT, MATNR)` when English descriptions are unique.
- This POC is not transactionally atomic across Bronze, Silver, Gold and control writes. Schedule ingestion before transformation, retry failed tasks, and reconcile after failures.
- This YAML declares security intent only. It does not create service principals, apply workspace bindings, or grant Unity Catalog permissions. For a one-workspace demo, test table SELECT grants; real read-only workspace binding requires separate bound workspace(s) sharing a metastore.
- No actual SAP data or credentials are included.
