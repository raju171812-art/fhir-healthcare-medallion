from pyspark.sql import functions as F
from pyspark.sql.types import *

def ensure_control_tables(spark, prefix="fhir_meta_"):
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {prefix}run_log (
        run_id STRING, resource STRING, layer STRING, status STRING,
        started_at TIMESTAMP, finished_at TIMESTAMP, rows_processed BIGINT,
        message STRING
    ) USING DELTA""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {prefix}api_call_log (
        run_id STRING, resource STRING, page_no INT, api_url STRING,
        called_at TIMESTAMP, saved_at TIMESTAMP, http_status INT,
        rows_fetched BIGINT, raw_path STRING, status STRING, error_message STRING
    ) USING DELTA""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {prefix}watermark (
        resource STRING, last_successful_to TIMESTAMP, updated_at TIMESTAMP
    ) USING DELTA""")

def log_run(spark, run_id, resource, layer, status, rows=0, message=None, prefix="fhir_meta_"):
    row = [(run_id, resource, layer, status, int(rows), message)]
    df = spark.createDataFrame(row, ["run_id","resource","layer","status","rows_processed","message"])
    df = df.withColumn("started_at", F.current_timestamp()).withColumn("finished_at", F.current_timestamp())
    df.select("run_id","resource","layer","status","started_at","finished_at","rows_processed","message") \
      .write.format("delta").mode("append").saveAsTable(f"{prefix}run_log")
