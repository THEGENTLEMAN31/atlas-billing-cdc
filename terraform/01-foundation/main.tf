data "aws_caller_identity" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
  prefix     = "${var.project}-${local.account_id}"

  buckets = {
    raw       = "${local.prefix}-raw"
    lakehouse = "${local.prefix}-lakehouse"
    athena    = "${local.prefix}-athena-results"
    scripts   = "${local.prefix}-scripts"
  }

  glue_databases = ["atlas_bronze", "atlas_silver", "atlas_gold"]
}

# ---------------------------------------------------------------------------
# S3 buckets: DMS raw landing, Iceberg warehouse, Athena results, job scripts
# ---------------------------------------------------------------------------
resource "aws_s3_bucket" "this" {
  for_each = local.buckets

  bucket        = each.value
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "this" {
  for_each = aws_s3_bucket.this

  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# ---------------------------------------------------------------------------
# Glue Data Catalog databases (Iceberg namespaces for Bronze/Silver/Gold)
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_database" "this" {
  for_each = toset(local.glue_databases)

  name        = each.value
  description = "Atlas Billing CDC Iceberg namespace (${each.value})"
}

# ---------------------------------------------------------------------------
# IAM: Glue ETL jobs (raw -> Bronze/Silver Iceberg tables)
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${var.project}-glue-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "glue_s3" {
  statement {
    sid     = "ListBuckets"
    actions = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [
      aws_s3_bucket.this["raw"].arn,
      aws_s3_bucket.this["lakehouse"].arn,
      aws_s3_bucket.this["scripts"].arn,
      aws_s3_bucket.this["athena"].arn,
    ]
  }

  statement {
    sid     = "Objects"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [
      "${aws_s3_bucket.this["raw"].arn}/*",
      "${aws_s3_bucket.this["lakehouse"].arn}/*",
      "${aws_s3_bucket.this["scripts"].arn}/*",
      "${aws_s3_bucket.this["athena"].arn}/*",
    ]
  }
}

resource "aws_iam_role_policy" "glue_s3" {
  name   = "${var.project}-glue-s3"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_s3.json
}

# ---------------------------------------------------------------------------
# IAM: DMS S3 target (writes raw CDC files)
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "dms_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["dms.amazonaws.com", "dms.eu-west-3.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "dms" {
  name               = "${var.project}-dms-s3-role"
  assume_role_policy = data.aws_iam_policy_document.dms_assume.json
}

data "aws_iam_policy_document" "dms_s3" {
  statement {
    sid       = "ListRaw"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.this["raw"].arn]
  }

  statement {
    sid       = "WriteRaw"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.this["raw"].arn}/*"]
  }
}

resource "aws_iam_role_policy" "dms_s3" {
  name   = "${var.project}-dms-s3"
  role   = aws_iam_role.dms.id
  policy = data.aws_iam_policy_document.dms_s3.json
}

# ---------------------------------------------------------------------------
# IAM: ECS Fargate task that runs dbt-athena (Gold)
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "ecs_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "ecs_execution" {
  name               = "${var.project}-ecs-execution-role"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy_attachment" "ecs_execution" {
  role       = aws_iam_role.ecs_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role" "ecs_task" {
  name               = "${var.project}-ecs-task-role"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

data "aws_iam_policy_document" "ecs_task" {
  statement {
    sid       = "ListBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.this["lakehouse"].arn, aws_s3_bucket.this["athena"].arn]
  }

  statement {
    sid     = "Objects"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [
      "${aws_s3_bucket.this["lakehouse"].arn}/dbt/*",
      "${aws_s3_bucket.this["athena"].arn}/*",
    ]
  }

  # dbt-athena reads Bronze/Silver Iceberg tables created by Glue (metadata and
  # data files live under the lakehouse warehouse prefix) to build Gold.
  statement {
    sid       = "ReadSourceIcebergTables"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.this["lakehouse"].arn}/warehouse/*"]
  }

  # Demo scope: dbt-athena needs broad Glue/Athena access to create, replace and
  # query Gold tables. Tighten with resource ARNs / permission boundaries for prod.
  statement {
    sid       = "GlueCatalog"
    actions   = ["glue:*"]
    resources = ["*"]
  }

  statement {
    sid       = "Athena"
    actions   = ["athena:*"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "ecs_task" {
  name   = "${var.project}-ecs-task"
  role   = aws_iam_role.ecs_task.id
  policy = data.aws_iam_policy_document.ecs_task.json
}
