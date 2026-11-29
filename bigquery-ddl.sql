-- 1) Create the dataset if it doesn’t exist
CREATE SCHEMA IF NOT EXISTS `project-62f0cdbc-3a85-4bd1-9cf.product_dwh`
OPTIONS(
  location="US"
);

-- 2) Staging table (overwrite every run; same schema as your incoming file + SCD-2 cols)
CREATE TABLE IF NOT EXISTS `project-62f0cdbc-3a85-4bd1-9cf.product_dwh.dim_products_staging` (
  product_id             STRING,
  name                   STRING,
  category               STRING,
  price                  FLOAT64,
  supplier               STRING,
  status               STRING,
  effective_start_date   DATE,
  effective_end_date     DATE,
  is_current             BOOL
);

-- 3) Dimension table with SCD-2 history
CREATE TABLE IF NOT EXISTS `project-62f0cdbc-3a85-4bd1-9cf.product_dwh.dim_products` (
  product_id             STRING,
  name                   STRING,
  category               STRING,
  price                  FLOAT64,
  supplier               STRING,
  status               STRING,
  effective_start_date   DATE,
  effective_end_date     DATE,
  is_current             BOOL
);