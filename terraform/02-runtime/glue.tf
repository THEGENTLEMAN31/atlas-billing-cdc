# ---------------------------------------------------------------------------
# Glue 5.0 Python Shell-less Spark ETL jobs + shipped script artifacts
# ---------------------------------------------------------------------------
resource "aws_s3_object" "glue_script" {
  bucket = local.scr_bucket
  key    = "glue/aws_glue_cdc.py"
  source = "${path.module}/glue/aws_glue_cdc.py"
  etag   = filemd5("${path.module}/glue/aws_glue_cdc.py")
}

resource "aws_s3_object" "cdc_streaming_module" {
  bucket = local.scr_bucket
  key    = "glue/cdc_streaming.py"
  source = "${path.module}/../../src/streaming/cdc_streaming.py"
  etag   = filemd5("${path.module}/../../src/streaming/cdc_streaming.py")
}

locals {
  glue_conf = join(" --conf ", [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.glue_catalog.warehouse=s3://${local.lake_bucket}/warehouse/",
    "spark.sql.defaultCatalog=glue_catalog",
    "spark.sql.session.timeZone=UTC",
  ])

  glue_common_args = {
    "--datalake-formats" = "iceberg"
    "--conf"             = local.glue_conf
    "--extra-py-files"   = "s3://${local.scr_bucket}/glue/cdc_streaming.py"
    "--raw_bucket"       = local.raw_bucket
    "--warehouse"        = "s3://${local.lake_bucket}/warehouse/"
    "--bronze_db"        = "atlas_bronze"
    "--silver_db"        = "atlas_silver"
    "--gold_db"          = "atlas_gold"
  }
}

resource "aws_glue_job" "bronze" {
  name              = "${var.project}-bronze"
  description       = "DMS Parquet raw -> Bronze Iceberg CDC archive (glue_catalog.atlas_bronze.cdc_events)"
  role_arn          = local.foundation.glue_role_arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 30
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${local.scr_bucket}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }

  default_arguments = merge(local.glue_common_args, { "--job_mode" = "bronze" })

  execution_property {
    max_concurrent_runs = 1
  }

  depends_on = [aws_s3_object.glue_script, aws_s3_object.cdc_streaming_module]
}

resource "aws_glue_job" "silver" {
  name              = "${var.project}-silver"
  description       = "Bronze CDC envelopes -> Silver Iceberg current state (validate, quarantine, dedup, MERGE, tombstones)"
  role_arn          = local.foundation.glue_role_arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 30
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${local.scr_bucket}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }

  default_arguments = merge(local.glue_common_args, { "--job_mode" = "silver" })

  execution_property {
    max_concurrent_runs = 1
  }

  depends_on = [aws_s3_object.glue_script, aws_s3_object.cdc_streaming_module]
}
