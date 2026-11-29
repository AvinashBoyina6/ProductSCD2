# main.py
import argparse
from datetime import datetime

import spark_builder
import etl
import deequ_checks
import writer

# main file for the Product Dimension SCD2 pipeline. This orchestrates the ETL process:
def main():
    project = "project-62f0cdbc-3a85-4bd1-9cf"
    dataset = "product_dwh"
    staging_table = "dim_products_staging"
    target_table = "dim_products"

    p = argparse.ArgumentParser()
    p.add_argument("--date", help="yyyy_MM_dd to process", required=False)
    args = p.parse_args()

    proc_date = args.date or datetime.utcnow().strftime("%Y_%m_%d")

    spark = spark_builder.get_spark("Product Dimension SCD")
    try:
        # 1) Read
        df = etl.read_daily_data(spark, "gs://spark_datasets_gds/products", proc_date)
        # 2) Quality
        deequ_checks.run_quality_checks(spark, df)
        # 3) Sculpt SCD2
        df2 = etl.sculpt_scd2(df, proc_date)
        writer.ensure_bigquery_resources(project, dataset, staging_table, target_table)
        # 4) Stage
        writer.write_to_staging(df2, project, dataset, staging_table)
        # 5) Merge
        writer.merge_scd2_bq(spark, project, dataset, staging_table, target_table)
        # 6) Archive
        writer.archive_processed_csv("spark_datasets_gds", proc_date)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()