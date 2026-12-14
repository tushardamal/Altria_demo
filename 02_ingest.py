# Databricks notebook source
# Upload config to a Workspace file path and set CONFIG_PATH below.
import uuid
import yaml
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

CONFIG_PATH = '/Workspace/Shared/sap_product_master_poc/sap_ingestion_config.yml'
with open(CONFIG_PATH, encoding='utf-8') as f:
    cfg = yaml.safe_load(f)
source = cfg['source']; target = cfg['target']
src = lambda table: f"{source['catalog']}.{source['schema']}.{table}"
bronze = lambda table: f"{target['catalog']}.{target['bronze_schema']}.{table}"
control = lambda table: f"{target['catalog']}.{target['control_schema']}.{table}"

spark.sql(f'''CREATE TABLE IF NOT EXISTS {control('ingestion_control')} (
 table_name STRING, last_watermark DATE, last_success_at TIMESTAMP, last_run_id STRING
) USING DELTA''')
spark.sql(f'''CREATE TABLE IF NOT EXISTS {control('ingestion_audit')} (
 run_id STRING, table_name STRING, status STRING, source_rows BIGINT,
 changed_rows BIGINT, message STRING, started_at TIMESTAMP, ended_at TIMESTAMP
) USING DELTA''')

def fingerprint(df, cols):
    # Canonical JSON of named columns avoids ambiguous concatenation/null boundaries.
    return df.withColumn('record_hash', F.sha2(F.to_json(F.struct(*[
        F.col(c).alias(c) for c in sorted(cols)
    ]), options={'ignoreNullFields': 'false'}), 256))

def ingest(spec):
    name = spec['name']; keys = spec['keys']; table = bronze(spec['bronze'])
    run_id = str(uuid.uuid4()); started = datetime.now(timezone.utc)
    source_rows = 0; changed_rows = 0
    try:
        raw = spark.table(src(name))
        source_rows = raw.count()
        if raw.groupBy(*keys).count().filter('count > 1').limit(1).count():
            raise ValueError(f'{name}: duplicate composite keys in source')
        if raw.filter(' OR '.join(f'{k} IS NULL' for k in keys)).limit(1).count():
            raise ValueError(f'{name}: null source keys')
        business_cols = raw.columns
        hashed = fingerprint(raw, business_cols)
        # Watermark alone is not sufficient for same-day changes. Full comparison
        # is intentional for this small demo; scale using CDC/CDF in production.
        if not spark.catalog.tableExists(table):
            (hashed.withColumn('ingestion_timestamp', F.current_timestamp())
             .write.format('delta').mode('errorifexists').saveAsTable(table))
            changed_rows = source_rows
        else:
            current = spark.table(table).select(*keys, F.col('record_hash').alias('old_hash'))
            changes = (hashed.join(current, keys, 'left')
                       .filter(F.col('old_hash').isNull() | (F.col('record_hash') != F.col('old_hash')))
                       .drop('old_hash')
                       .withColumn('ingestion_timestamp', F.current_timestamp()))
            # Materialize once to avoid recomputing merge source during Delta writes.
            changes = changes.cache()
            changed_rows = changes.count()
            if changed_rows:
                condition = ' AND '.join(f't.`{k}` = s.`{k}`' for k in keys)
                (DeltaTable.forName(spark, table).alias('t')
                 .merge(changes.alias('s'), condition)
                 .whenMatchedUpdateAll()
                 .whenNotMatchedInsertAll().execute())
            changes.unpersist()
        watermark = spec.get('watermark')
        max_date = raw.agg(F.max(watermark)).first()[0] if watermark else None
        ctl = spark.createDataFrame([(name, max_date, datetime.now(timezone.utc), run_id)],
            'table_name string, last_watermark date, last_success_at timestamp, last_run_id string')
        (DeltaTable.forName(spark, control('ingestion_control')).alias('t')
         .merge(ctl.alias('s'), 't.table_name = s.table_name')
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        status = 'SUCCESS'; message = 'Completed'
    except Exception as e:
        status = 'FAILED'; message = str(e)[:1000]
        raise
    finally:
        audit = spark.createDataFrame([(run_id, name, status, source_rows, changed_rows,
            message, started, datetime.now(timezone.utc))],
            'run_id string, table_name string, status string, source_rows long, changed_rows long, message string, started_at timestamp, ended_at timestamp')
        audit.write.format('delta').mode('append').saveAsTable(control('ingestion_audit'))
    print(f'{name}: {status}; source={source_rows}; inserted_or_updated={changed_rows}')

for spec in cfg['pipeline']['tables']:
    ingest(spec)
