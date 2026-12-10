CREATE EXTERNAL TABLE `db_delay_pipeline.curated`(
  `pulled_at` string, 
  `trip_id` string, 
  `stop_id` string, 
  `station_name` string, 
  `delay_sec` bigint)
PARTITIONED BY ( 
  `year` string, 
  `month` string, 
  `day` string)
ROW FORMAT SERDE 
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
STORED AS INPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
OUTPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3://db-delay-pipeline-sricharan-274535057566-eu-central-1-an/curated'
TBLPROPERTIES (
  'last_modified_by'='hadoop', 
  'last_modified_time'='1796754691', 
  'projection.day.digits'='2', 
  'projection.day.range'='1,31', 
  'projection.day.type'='integer', 
  'projection.enabled'='true', 
  'projection.month.digits'='2', 
  'projection.month.range'='1,12', 
  'projection.month.type'='integer', 
  'projection.year.range'='2026,2035', 
  'projection.year.type'='integer', 
  'storage.location.template'='s3://db-delay-pipeline-sricharan-274535057566-eu-central-1-an/curated/year=${year}/month=${month}/day=${day}')