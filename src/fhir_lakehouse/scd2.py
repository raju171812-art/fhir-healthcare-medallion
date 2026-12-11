from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

def add_change_hash(df, payload_col="payload_json"):
    return df.withColumn("hash_diff", F.sha2(F.coalesce(F.col(payload_col), F.lit("")), 256))

def latest_per_resource(df):
    w = Window.partitionBy("resource_id").orderBy(
        F.col("last_updated").desc_nulls_last(),
        F.col("version_id").desc_nulls_last()
    )
    return (add_change_hash(df)
            .filter(F.col("resource_id").isNotNull())
            .withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
            .withColumn("valid_from", F.coalesce(F.to_timestamp("last_updated"), F.current_timestamp()))
            .withColumn("valid_to", F.lit(None).cast("timestamp"))
            .withColumn("is_current", F.lit(True)))

def apply_scd2(spark, incoming_df, target_table):
    """
    Maintain one current row per resource_id and retain changed prior versions.
    A content-hash change closes the old current row and inserts a new current row.
    """
    incoming = latest_per_resource(incoming_df)
    if not spark.catalog.tableExists(target_table):
        incoming.write.format("delta").mode("overwrite").saveAsTable(target_table)
        return incoming.count()

    delta_target = DeltaTable.forName(spark, target_table)
    (delta_target.alias("t")
        .merge(incoming.alias("s"),
               "t.resource_id = s.resource_id AND t.is_current = true")
        .whenMatchedUpdate(
            condition="NOT (t.hash_diff <=> s.hash_diff)",
            set={"valid_to": "current_timestamp()", "is_current": "false"}
        )
        .execute())

    current = (spark.table(target_table)
               .filter(F.col("is_current") == True)
               .select("resource_id", "hash_diff"))
    new_versions = (incoming.alias("s")
                    .join(current.alias("c"),
                          (F.col("s.resource_id") == F.col("c.resource_id")) &
                          (F.col("s.hash_diff") == F.col("c.hash_diff")),
                          "left_anti"))
    new_versions.write.format("delta").mode("append").saveAsTable(target_table)
    return new_versions.count()
