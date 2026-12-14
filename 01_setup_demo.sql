-- Execute in Databricks SQL with CREATE CATALOG / CREATE SCHEMA privileges.
CREATE CATALOG IF NOT EXISTS mfg_catalog;
CREATE CATALOG IF NOT EXISTS project_catalog;
CREATE SCHEMA IF NOT EXISTS mfg_catalog.sap;
CREATE SCHEMA IF NOT EXISTS project_catalog.bronze;
CREATE SCHEMA IF NOT EXISTS project_catalog.silver;
CREATE SCHEMA IF NOT EXISTS project_catalog.gold;
CREATE SCHEMA IF NOT EXISTS project_catalog.control;
CREATE TABLE IF NOT EXISTS mfg_catalog.sap.mara (
 MANDT STRING, MATNR STRING, MTART STRING, MATKL STRING, MEINS STRING, ERSDA DATE, LAEDA DATE
) USING DELTA;
CREATE TABLE IF NOT EXISTS mfg_catalog.sap.makt (
 MANDT STRING, MATNR STRING, SPRAS STRING, MAKTX STRING, MAKTG STRING
) USING DELTA;
-- Re-running demo setup resets only these synthetic source tables.
TRUNCATE TABLE mfg_catalog.sap.mara;
TRUNCATE TABLE mfg_catalog.sap.makt;
INSERT INTO mfg_catalog.sap.mara VALUES
('100','10001','ROH','001','KG',DATE '2026-12-01',DATE '2026-12-01'),
('100','10002','FERT','002','EA',DATE '2026-12-01',DATE '2026-12-01'),
('100','10003','HALB','003','KG',DATE '2026-12-01',DATE '2026-12-01');
INSERT INTO mfg_catalog.sap.makt VALUES
('100','10001','E','Raw Material','RAW MATERIAL'),
('100','10002','E','Finished Product','FINISHED PRODUCT'),
('100','10003','E','Semi Finished Product','SEMI FINISHED PRODUCT');
SELECT * FROM mfg_catalog.sap.mara;
SELECT * FROM mfg_catalog.sap.makt;
