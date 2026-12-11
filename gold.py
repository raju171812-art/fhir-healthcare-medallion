from pyspark.sql import functions as F

def build_gold(spark, resources, silver_prefix="fhir_silver_", gold_prefix="fhir_gold_"):
    counts = {}
    for resource in resources:
        source = f"{silver_prefix}{resource.lower()}"
        target = f"{gold_prefix}{resource.lower()}"
        if spark.catalog.tableExists(source):
            df = spark.table(source).filter(F.col("is_current") == True)
            df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
            counts[target] = df.count()
    return counts
