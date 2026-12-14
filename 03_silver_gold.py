# Databricks notebook source
# Run after 02_ingest.py. SCD2 history records changes observed between runs.
import yaml
from pyspark.sql import functions as F
from delta.tables import DeltaTable
CONFIG_PATH = '/Workspace/Shared/sap_product_master_poc/sap_ingestion_config.yml'
with open(CONFIG_PATH, encoding='utf-8') as f:
    cfg = yaml.safe_load(f)
t = cfg['target']
bronze = lambda n: f"{t['catalog']}.{t['bronze_schema']}.{n}"
silver = lambda n: f"{t['catalog']}.{t['silver_schema']}.{n}"
gold = lambda n: f"{t['catalog']}.{t['gold_schema']}.{n}"

def apply_scd2(spec):
    name = spec['name']; keys = spec['keys']; table = silver(spec['silver'])
    incoming = spark.table(bronze(spec['bronze'])).drop('ingestion_timestamp')
    if not spark.catalog.tableExists(table):
        (incoming.withColumn('valid_from', F.current_timestamp())
         .withColumn('valid_to', F.lit(None).cast('timestamp'))
         .withColumn('is_current', F.lit(True))
         .write.format('delta').saveAsTable(table))
        return
    existing = spark.table(table).filter('is_current')
    old = existing.select(*keys, F.col('record_hash').alias('old_hash'))
    changed = (incoming.join(old, keys, 'left')
               .filter(F.col('old_hash').isNull() | (F.col('record_hash') != F.col('old_hash')))
               .drop('old_hash').cache())
    if changed.limit(1).count() == 0:
        changed.unpersist(); return
    # One stable batch timestamp for closing old versions and opening new versions.
    from datetime import datetime, timezone
    batch_time = datetime.now(timezone.utc)
    changed_keys = changed.select(*keys).distinct()
    condition = ' AND '.join(f't.`{k}` = s.`{k}`' for k in keys) + ' AND t.is_current = true'
    (DeltaTable.forName(spark, table).alias('t')
     .merge(changed_keys.alias('s'), condition)
     .whenMatchedUpdate(set={'valid_to': F.lit(batch_time), 'is_current': F.lit(False)})
     .execute())
    (changed.withColumn('valid_from', F.lit(batch_time))
     .withColumn('valid_to', F.lit(None).cast('timestamp'))
     .withColumn('is_current', F.lit(True))
     .write.format('delta').mode('append').saveAsTable(table))
    changed.unpersist()

for spec in cfg['pipeline']['tables']:
    apply_scd2(spec)

mara = spark.table(silver('mara')).filter('is_current').alias('m')
makt = spark.table(silver('makt')).filter('is_current').filter(F.col('SPRAS') == cfg['pipeline']['language']).alias('d')
product = (mara.join(makt, ['MANDT', 'MATNR'], 'left')
    .select('MANDT', 'MATNR', 'MTART', 'MATKL', 'MEINS', 'ERSDA', 'LAEDA',
            F.col('MAKTX').alias('product_description'), F.current_timestamp().alias('gold_updated_at')))
# Demo Gold is a current-state dimension; replace with MERGE for incremental production loads.
product.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').saveAsTable(gold(cfg['pipeline']['gold_table']))
