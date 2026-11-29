# deequ_checks.py
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def run_quality_checks(spark, df: DataFrame) -> None:
    """
    Ensure the input is non-empty and product IDs are present and unique.
    """
    result = df.agg(
        F.count("*").alias("row_count"),
        F.count("product_id").alias("non_null_product_ids"),
        F.countDistinct("product_id").alias("unique_product_ids"),
    ).first()

    failures = []
    if result["row_count"] == 0:
        failures.append("input is empty")
    if result["non_null_product_ids"] != result["row_count"]:
        failures.append("product_id contains null values")
    if result["unique_product_ids"] != result["row_count"]:
        failures.append("product_id contains duplicates")

    if failures:
        raise ValueError("Data quality checks failed: " + "; ".join(failures))

    print(f"Data quality checks passed for {result['row_count']} products.")