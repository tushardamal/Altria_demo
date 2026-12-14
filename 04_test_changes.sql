-- Run after the first ingestion + silver/gold processing.
-- Demonstrates same-day MARA update and MAKT text update.
UPDATE mfg_catalog.sap.mara SET MTART = 'FERT', LAEDA = DATE '2026-12-01'
WHERE MANDT = '100' AND MATNR = '10001';
UPDATE mfg_catalog.sap.makt SET MAKTX = 'Updated Finished Product', MAKTG = 'UPDATED FINISHED PRODUCT'
WHERE MANDT = '100' AND MATNR = '10002' AND SPRAS = 'E';
INSERT INTO mfg_catalog.sap.mara VALUES
('100','10004','FERT','004','EA',DATE '2026-12-02',DATE '2026-12-02');
INSERT INTO mfg_catalog.sap.makt VALUES
('100','10004','E','New Product','NEW PRODUCT');
-- Re-run 02_ingest.py then 03_silver_gold.py, then verify:
SELECT * FROM project_catalog.control.ingestion_audit ORDER BY started_at DESC;
SELECT * FROM project_catalog.control.ingestion_control;
SELECT * FROM project_catalog.silver.mara WHERE MATNR = '10001' ORDER BY valid_from;
SELECT * FROM project_catalog.silver.makt WHERE MATNR = '10002' ORDER BY valid_from;
SELECT * FROM project_catalog.gold.dim_product ORDER BY MATNR;
