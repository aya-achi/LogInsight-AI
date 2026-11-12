-- Definition of bgl.log_windows (reference only — already created in Impala).
-- Windowed streaming aggregation written by BGLStreamingApp:
--   COUNT(*) per 1-minute window on EVENT time (BGL epoch `timestamp`
--   column, watermark 2 min) grouped by level x component,
--   is_parsed = true rows only.
--   -> hdfs://namenode:8020/data/bgl/analytics_stream/windows
-- Refreshed via REFRESH bgl.log_windows + COMPUTE STATS (DAG refresh_impala).
-- Do NOT execute blindly: table already exists; use SHOW CREATE TABLE to verify.

CREATE EXTERNAL TABLE IF NOT EXISTS bgl.log_windows (
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  `level` STRING,
  component STRING,
  `count` BIGINT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/bgl/analytics_stream/windows'
TBLPROPERTIES ('OBJCAPABILITIES'='EXTREAD,EXTWRITE');
