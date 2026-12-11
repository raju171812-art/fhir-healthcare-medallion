from pyspark.sql import functions as F
from pyspark.sql.window import Window

def add_change_hash(df, payload_col="payload_json"):
    return df.withColumn(
        "hash_diff",
        F.sha2(F.coalesce(F.col(payload_col), F.lit("")), 256)
    )

def apply_scd2(spark, incoming_df, target_table):
    """
    Build a Type 2 history from every distinct FHIR resource version.

    FHIR version_id is the preferred version key. When it is unavailable,
    last_updated + payload hash is used as a deterministic fallback.
    Existing Silver history is combined with incoming rows so reruns are
    idempotent and intermediate versions in the incoming batch are retained.
    """
    incoming = add_change_hash(
        incoming_df.filter(F.col("resource_id").isNotNull())
    )

    if spark.catalog.tableExists(target_table):
        existing = spark.table(target_table)
        combined = existing.unionByName(incoming, allowMissingColumns=True)
    else:
        combined = incoming

    combined = add_change_hash(combined)
    if "valid_from" not in combined.columns:
        combined = combined.withColumn("valid_from", F.lit(None).cast("timestamp"))

    version_key = F.when(
        F.col("version_id").isNotNull(),
        F.concat(F.lit("version:"), F.col("version_id").cast("string"))
    ).otherwise(
        F.concat(
            F.lit("fallback:"),
            F.coalesce(F.col("last_updated").cast("string"), F.lit("")),
            F.lit(":"),
            F.col("hash_diff")
        )
    )

    combined = combined.withColumn("_version_key", version_key)

    # Keep one row for each resource/version, preferring the most recently
    # ingested copy when the same FHIR version is encountered again.
    dedupe_window = Window.partitionBy("resource_id", "_version_key").orderBy(
        F.col("saved_timestamp").desc_nulls_last(),
        F.col("load_date").desc_nulls_last()
    )
    combined = (
        combined
        .withColumn("_dedupe_rank", F.row_number().over(dedupe_window))
        .filter(F.col("_dedupe_rank") == 1)
        .drop("_dedupe_rank", "_version_key")
    )

    # Establish the full timeline for each resource.
    event_time = F.coalesce(
        F.to_timestamp("last_updated"),
        F.col("valid_from").cast("timestamp"),
        F.to_timestamp("saved_timestamp"),
        F.current_timestamp()
    )
    combined = combined.withColumn("_event_time", event_time)

    timeline = Window.partitionBy("resource_id").orderBy(
        F.col("_event_time").asc(),
        F.col("version_id").asc_nulls_first(),
        F.col("hash_diff").asc()
    )

    next_version = F.lead("_event_time").over(timeline)
    current_rank = F.row_number().over(
        Window.partitionBy("resource_id").orderBy(
            F.col("_event_time").desc(),
            F.col("version_id").desc_nulls_last(),
            F.col("hash_diff").desc()
        )
    )

    result = (
        combined
        .withColumn("valid_from", F.col("_event_time"))
        .withColumn("valid_to", next_version)
        .withColumn("is_current", current_rank == 1)
        .drop("_event_time")
    )

    result.write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(target_table)

    return result.count()
