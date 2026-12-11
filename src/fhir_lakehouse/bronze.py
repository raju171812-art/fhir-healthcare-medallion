import json
from pyspark.sql import functions as F
from pyspark.sql.types import *

def bundle_entries_to_rows(raw_files, resource):
    rows = []
    for path in raw_files:
        with open(path, "r", encoding="utf-8") as f:
            page = json.load(f)
        for entry in page.get("bundle", {}).get("entry", []):
            item = entry.get("resource")
            if item:
                rows.append({
                    "resource_id": item.get("id"),
                    "resource_type": item.get("resourceType", resource),
                    "version_id": (item.get("meta") or {}).get("versionId"),
                    "last_updated": (item.get("meta") or {}).get("lastUpdated"),
                    "extraction_timestamp": page.get("extraction_timestamp"),
                    "api_url_or_params": page.get("api_url_or_params"),
                    "saved_timestamp": page.get("saved_timestamp"),
                    "run_id": page.get("run_id"),
                    "load_date": page.get("load_date"),
                    "source_file": path,
                    "payload_json": json.dumps(item, ensure_ascii=False)
                })
    return rows

def write_bronze(spark, rows, table_name):
    schema = StructType([
        StructField("resource_id", StringType()), StructField("resource_type", StringType()),
        StructField("version_id", StringType()), StructField("last_updated", StringType()),
        StructField("extraction_timestamp", StringType()), StructField("api_url_or_params", StringType()),
        StructField("saved_timestamp", StringType()), StructField("run_id", StringType()),
        StructField("load_date", StringType()), StructField("source_file", StringType()),
        StructField("payload_json", StringType())
    ])
    df = spark.createDataFrame(rows, schema=schema)
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table_name)
    return df.count()
