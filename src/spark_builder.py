# session_builder.py
from pyspark.sql import SparkSession

def get_spark(app_name="product_dim_scd2"):
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[1]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )