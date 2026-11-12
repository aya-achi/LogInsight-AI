-- Definition of bgl.logs_full_partitioned (reference only — already created in Impala).
-- LIVE table continuously fed by Spark Structured Streaming:
--   Kafka topic bgl-logs-full-v2 -> BGLStreamingApp (partitionBy("pdate"))
--   -> hdfs://namenode:8020/data/bgl/parquet_v2_partitioned
-- 4,747,963 rows expected (215 dates + '(null)' for the 34,470 continuation
-- lines where date IS NULL = 216 data partitions). SHOW PARTITIONS returns
-- 217 rows because Impala appends a Total summary line; that is not an
-- extra HDFS partition. pdate = COALESCE(date, '(null)') written by the
-- streaming job itself; the `date` column is preserved unchanged.
-- Partitions are discovered via ALTER TABLE ... RECOVER PARTITIONS (see the
-- refresh_impala task of the bgl_analytics_pipeline DAG).
-- Do NOT execute blindly: table already exists; use SHOW CREATE TABLE to verify.

CREATE EXTERNAL TABLE IF NOT EXISTS bgl.logs_full_partitioned (
  log_id STRING,
  raw_log STRING,
  kafka_timestamp TIMESTAMP,
  is_parsed BOOLEAN,
  label STRING,
  `timestamp` STRING,
  `date` STRING,
  node STRING,
  `time` STRING,
  node_repeat STRING,
  `type` STRING,
  component STRING,
  `level` STRING,
  content STRING
)
PARTITIONED BY (
  pdate STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/bgl/parquet_v2_partitioned'
TBLPROPERTIES ('OBJCAPABILITIES'='EXTREAD,EXTWRITE');
