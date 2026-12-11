from .scd2 import apply_scd2

def build_silver(spark, resource, bronze_prefix="fhir_bronze_", silver_prefix="fhir_silver_"):
    bronze_table = f"{bronze_prefix}{resource.lower()}"
    silver_table = f"{silver_prefix}{resource.lower()}"
    source = spark.table(bronze_table)
    return apply_scd2(spark, source, silver_table)
