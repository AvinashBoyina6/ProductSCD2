# writer.py
import csv
import os
import tempfile

from pyspark.sql import SparkSession
from google.cloud import storage
from google.cloud import bigquery

PRODUCT_COLUMNS = (
    "product_id",
    "name",
    "category",
    "price",
    "supplier",
    "status",
    "effective_start_date",
    "effective_end_date",
    "is_current",
)

PRODUCT_SCHEMA = (
    bigquery.SchemaField("product_id", "STRING"),
    bigquery.SchemaField("name", "STRING"),
    bigquery.SchemaField("category", "STRING"),
    bigquery.SchemaField("price", "FLOAT"),
    bigquery.SchemaField("supplier", "STRING"),
    bigquery.SchemaField("status", "STRING"),
    bigquery.SchemaField("effective_start_date", "DATE"),
    bigquery.SchemaField("effective_end_date", "DATE"),
    bigquery.SchemaField("is_current", "BOOL"),
)


def ensure_bigquery_resources(project, dataset, staging_table, target_table):
    client = bigquery.Client(project=project)
    dataset_ref = bigquery.Dataset(f"{project}.{dataset}")
    dataset_ref.location = "US"
    client.create_dataset(dataset_ref, exists_ok=True)

    for table_name in (staging_table, target_table):
        table = bigquery.Table(
            f"{project}.{dataset}.{table_name}",
            schema=PRODUCT_SCHEMA,
        )
        client.create_table(table, exists_ok=True)


def write_to_staging(df, project, dataset, staging_table):
    """
    Replace the staging table contents using a local CSV load job.
    """
    client = bigquery.Client(project=project)
    table_id = f"{project}.{dataset}.{staging_table}"
    temp_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            suffix=".csv",
            delete=False,
        ) as csv_file:
            temp_path = csv_file.name
            csv_writer = csv.writer(csv_file)
            csv_writer.writerow(PRODUCT_COLUMNS)
            for row in df.select(*PRODUCT_COLUMNS).toLocalIterator():
                csv_writer.writerow(
                    [
                        value.isoformat() if hasattr(value, "isoformat") else
                        "true" if value is True else
                        "false" if value is False else
                        value
                        for value in row
                    ]
                )

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            skip_leading_rows=1,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            schema=PRODUCT_SCHEMA,
        )
        with open(temp_path, "rb") as csv_file:
            client.load_table_from_file(
                csv_file,
                table_id,
                job_config=job_config,
                rewind=True,
            ).result()
    finally:
        if temp_path and os.path.exists(temp_path):
            os.unlink(temp_path)

def merge_scd2_bq(
    spark: SparkSession,
    project: str,
    dataset: str,
    staging_table: str,
    target_table: str,
):
    """
    Expire old SCD2 rows and upsert new/changed ones directly in BigQuery.
    """
    columns = ", ".join(PRODUCT_COLUMNS)
    differences = " OR ".join(
        f"T.{column} IS DISTINCT FROM S.{column}"
        for column in ("name", "category", "price", "supplier", "status")
    )
    merge_sql = f"""
    BEGIN TRANSACTION;

    UPDATE `{project}.{dataset}.{target_table}` AS T
    SET
      is_current = FALSE,
      effective_end_date = S.effective_start_date
    FROM `{project}.{dataset}.{staging_table}` AS S
    WHERE T.product_id = S.product_id
      AND T.is_current
      AND ({differences});

    INSERT INTO `{project}.{dataset}.{target_table}` ({columns})
    SELECT {", ".join(f"S.{column}" for column in PRODUCT_COLUMNS)}
    FROM `{project}.{dataset}.{staging_table}` AS S
    WHERE NOT EXISTS (
      SELECT 1
      FROM `{project}.{dataset}.{target_table}` AS T
      WHERE T.product_id = S.product_id
        AND T.is_current
    );

    COMMIT TRANSACTION;
    """

    client = bigquery.Client(project=project)
    job = client.query(merge_sql)
    job.result()
    print(f"SCD2 merge completed: {job.job_id}")

# import subprocess

# def archive_processed_csv(bucket, date):
#     src = f"gs://{bucket}/products/input/products_{date}.csv"
#     dst = f"gs://{bucket}/products/archive/products_{date}.csv"
#     subprocess.check_call(["gsutil", "mv", src, dst])

def archive_processed_csv(bucket_name: str, proc_date: str):
    client = storage.Client(project="project-62f0cdbc-3a85-4bd1-9cf")
    bucket = client.bucket(bucket_name)
    src = bucket.blob(f"products/input/products_{proc_date}.csv")
    dst_name = f"products/archive/products_{proc_date}.csv"
    bucket.copy_blob(src, bucket, dst_name)
    src.delete()