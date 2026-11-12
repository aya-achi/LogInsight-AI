-- Definition of bgl.logs_full (reference only — already created in Impala).
-- Full BGL dataset: 4,747,963 rows produced via Kafka topic bgl-logs-full-v2
-- -> Spark Structured Streaming -> hdfs://namenode:8020/data/bgl/parquet_v2
-- Do NOT execute blindly: table already exists; use SHOW CREATE TABLE to verify.

CREATE EXTERNAL TABLE IF NOT EXISTS bgl.logs_full (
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
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/bgl/parquet_v2'
TBLPROPERTIES ('OBJCAPABILITIES'='EXTREAD,EXTWRITE');
