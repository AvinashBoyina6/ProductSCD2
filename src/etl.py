# etl.py
from pyspark.sql import DataFrame
from pyspark.sql.functions import lit, to_date
from pyspark.storagelevel import StorageLevel
from datetime import datetime
import os
import tempfile
from google.cloud import storage

def read_daily_data(spark, bucket_uri: str, proc_date: str) -> DataFrame:
    """
    Reads products_{yyyy_MM_dd}.csv from GCS.
    """
    temp_path = None
    df = None
    try:
        if bucket_uri.startswith("gs://"):
            bucket_name = bucket_uri.removeprefix("gs://").split("/", 1)[0]
            relative_path = bucket_uri.removeprefix("gs://").partition("/")[2]
            blob_name = f"{relative_path}/input/products_{proc_date}.csv".strip("/")

            fd, temp_path = tempfile.mkstemp(suffix=".csv")
            os.close(fd)
            storage.Client(project="project-62f0cdbc-3a85-4bd1-9cf").bucket(bucket_name).blob(blob_name).download_to_filename(temp_path)
            path = temp_path
        else:
            path = f"{bucket_uri}/input/products_{proc_date}.csv"

        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(path)
        )
        if temp_path:
            df.persist(StorageLevel.DISK_ONLY)
            df.count()
        return df
    except Exception:
        if df is not None:
            df.unpersist()
        raise
    finally:
        if temp_path and os.path.exists(temp_path):
            os.unlink(temp_path)

def sculpt_scd2(df: DataFrame, proc_date: str) -> DataFrame:
    """
    Add SCD-2 bookkeeping columns:
      - effective_start_date
      - effective_end_date (NULL for new rows)
      - is_current flag
    """
    # interpret proc_date as a DATE
    date_lit = to_date(lit(proc_date), "yyyy_MM_dd")
    return (
      df
      .withColumn("effective_start_date", date_lit)
      .withColumn("effective_end_date", lit("3000-01-01").cast("date"))
      .withColumn("is_current", lit(True))
    )