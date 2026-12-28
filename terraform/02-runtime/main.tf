data "terraform_remote_state" "foundation" {
  backend = "local"
  config = {
    path = "${path.module}/../01-foundation/terraform.tfstate"
  }
}

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

locals {
  tags        = { Project = var.project, Environment = "demo", ManagedBy = "terraform", Layer = "runtime" }
  account_id  = data.aws_caller_identity.current.account_id
  region      = data.aws_region.current.name
  foundation  = data.terraform_remote_state.foundation.outputs
  raw_bucket  = local.foundation.bucket_names["raw"]
  lake_bucket = local.foundation.bucket_names["lakehouse"]
  ath_bucket  = local.foundation.bucket_names["athena"]
  scr_bucket  = local.foundation.bucket_names["scripts"]
  subnet_ids  = sort(data.aws_subnets.default.ids)
  vpc_id      = data.aws_vpc.default.id
}

# ---------------------------------------------------------------------------
# Security groups (default VPC keeps the demo small; no NAT gateway charges)
# ---------------------------------------------------------------------------
resource "aws_security_group" "rds" {
  name        = "${var.project}-rds-sg"
  description = "Atlas Billing RDS source: DMS replication instance + admin CIDR"
  vpc_id      = local.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# Keep ingress as standalone rules: inline `ingress` on the SG is authoritative
# and would wipe the DMS rule whenever admin_cidr changes.
resource "aws_security_group_rule" "rds_from_admin" {
  type              = "ingress"
  description       = "Admin psql seeding/validation"
  from_port         = 5432
  to_port           = 5432
  protocol          = "tcp"
  security_group_id = aws_security_group.rds.id
  cidr_blocks       = [var.admin_cidr]
}

resource "aws_security_group" "dms" {
  name        = "${var.project}-dms-sg"
  description = "Atlas Billing DMS replication instance"
  vpc_id      = local.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group_rule" "rds_from_dms" {
  type                     = "ingress"
  description              = "DMS to RDS PostgreSQL"
  from_port                = 5432
  to_port                  = 5432
  protocol                 = "tcp"
  security_group_id        = aws_security_group.rds.id
  source_security_group_id = aws_security_group.dms.id
}

resource "aws_security_group" "ecs" {
  name        = "${var.project}-ecs-sg"
  description = "Atlas Billing dbt-athena Fargate task"
  vpc_id      = local.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ---------------------------------------------------------------------------
# RDS PostgreSQL 16 source with logical replication enabled
# ---------------------------------------------------------------------------
resource "random_password" "rds" {
  length  = 24
  special = false
}

resource "aws_db_subnet_group" "rds" {
  name       = "${var.project}-rds-subnets"
  subnet_ids = local.subnet_ids
}

resource "aws_db_parameter_group" "pg16" {
  name        = "${var.project}-pg16"
  family      = "postgres16"
  description = "Atlas Billing source: logical replication for DMS CDC"

  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "max_replication_slots"
    value        = "10"
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "max_wal_senders"
    value        = "10"
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "max_logical_replication_workers"
    value        = "4"
    apply_method = "pending-reboot"
  }
}

resource "aws_db_instance" "source" {
  identifier                   = "${var.project}-source"
  engine                       = "postgres"
  engine_version               = "16"
  instance_class               = "db.t4g.micro"
  allocated_storage            = 20
  storage_type                 = "gp3"
  storage_encrypted            = true
  db_name                      = "atlas"
  username                     = "atlas"
  password                     = random_password.rds.result
  parameter_group_name         = aws_db_parameter_group.pg16.name
  db_subnet_group_name         = aws_db_subnet_group.rds.name
  vpc_security_group_ids       = [aws_security_group.rds.id]
  publicly_accessible          = true
  multi_az                     = false
  backup_retention_period      = 0
  auto_minor_version_upgrade   = false
  apply_immediately            = true
  deletion_protection          = false
  skip_final_snapshot          = true
  copy_tags_to_snapshot        = false
  performance_insights_enabled = false
  monitoring_interval          = 0
  max_allocated_storage        = 0
}

# ---------------------------------------------------------------------------
# DMS: RDS PostgreSQL -> S3 raw bucket (Parquet, full load + CDC)
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# DMS account-level service roles (required to create a replication subnet group)
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "dms_vpc_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["dms.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "dms_vpc" {
  name               = "dms-vpc-role"
  assume_role_policy = data.aws_iam_policy_document.dms_vpc_assume.json
}

resource "aws_iam_role_policy_attachment" "dms_vpc" {
  role       = aws_iam_role.dms_vpc.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonDMSVPCManagementRole"
}

resource "aws_iam_role" "dms_cwl" {
  name               = "dms-cloudwatch-logs-role"
  assume_role_policy = data.aws_iam_policy_document.dms_vpc_assume.json
}

resource "aws_iam_role_policy_attachment" "dms_cwl" {
  role       = aws_iam_role.dms_cwl.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonDMSCloudWatchLogsRole"
}

resource "aws_dms_replication_subnet_group" "this" {
  replication_subnet_group_id          = "${var.project}-dms-subnets"
  replication_subnet_group_description = "Atlas Billing DMS replication subnet group"
  subnet_ids                           = local.subnet_ids

  depends_on = [
    aws_iam_role_policy_attachment.dms_vpc,
    aws_iam_role_policy_attachment.dms_cwl,
  ]
}

resource "aws_dms_replication_instance" "this" {
  replication_instance_id      = "${var.project}-dms"
  replication_instance_class   = "dms.t3.large"
  engine_version               = "3.6.1"
  allocated_storage            = 20
  apply_immediately            = true
  auto_minor_version_upgrade   = true
  multi_az                     = false
  publicly_accessible          = true
  replication_subnet_group_id  = aws_dms_replication_subnet_group.this.id
  vpc_security_group_ids       = [aws_security_group.dms.id]
  preferred_maintenance_window = "sun:10:00-sun:10:30"
}

resource "aws_dms_endpoint" "source" {
  endpoint_id   = "${var.project}-source"
  endpoint_type = "source"
  engine_name   = "postgres"
  server_name   = aws_db_instance.source.address
  port          = 5432
  database_name = "atlas"
  username      = "atlas"
  password      = random_password.rds.result
  ssl_mode      = "require"
}

resource "aws_dms_s3_endpoint" "target" {
  endpoint_id             = "${var.project}-s3-target"
  endpoint_type           = "target"
  ssl_mode                = "none"
  bucket_name             = local.raw_bucket
  bucket_folder           = "cdc"
  cdc_path                = "cdc"
  service_access_role_arn = local.foundation.dms_role_arn

  data_format                                 = "parquet"
  compression_type                            = "NONE"
  cdc_inserts_and_updates                     = true
  include_op_for_full_load                    = true
  use_task_start_time_for_full_load_timestamp = true
  parquet_timestamp_in_millisecond            = true
  timestamp_column_name                       = "source_ts_ms"
  cdc_max_batch_interval                      = 10
  cdc_min_file_size                           = 1
  parquet_version                             = "parquet-2-0"
  max_file_size                               = 65536
}

resource "aws_dms_replication_task" "this" {
  replication_task_id      = "${var.project}-cdc"
  migration_type           = "full-load-and-cdc"
  replication_instance_arn = aws_dms_replication_instance.this.replication_instance_arn
  source_endpoint_arn      = aws_dms_endpoint.source.endpoint_arn
  target_endpoint_arn      = aws_dms_s3_endpoint.target.endpoint_arn
  start_replication_task   = false

  table_mappings = jsonencode({
    rules = [
      for idx, table in ["plans", "customers", "subscriptions", "invoices", "payments"] : {
        "rule-type"      = "selection"
        "rule-id"        = tostring(idx + 1)
        "rule-name"      = tostring(idx + 1)
        "object-locator" = { "schema-name" = "public", "table-name" = table }
        "rule-action"    = "include"
      }
    ]
  })

  replication_task_settings = jsonencode({
    TargetMetadata = {
      TargetSchema       = "public"
      SupportLobs        = false
      FullLobMode        = false
      LobChunkSize       = 64
      LimitedSizeLobMode = true
      LobMaxSize         = 2000000
      InlineLobMaxSize   = 0
    }
    FullLoadSettings = {
      TargetTablePrepMode             = "DO_NOTHING"
      CreatePkAfterFullLoad           = false
      StopTaskCachedChangesApplied    = false
      StopTaskCachedChangesNotApplied = false
      MaxFullLoadSubTasks             = 1
      TransactionConsistencyTimeout   = 600
      CommitRate                      = 1000
    }
    Logging = {
      EnableLogging = true
      LogComponents = [
        { Id = "SOURCE_UNLOAD", Severity = "LOGGER_SEVERITY_DEFAULT" },
        { Id = "TARGET_LOAD", Severity = "LOGGER_SEVERITY_DEFAULT" },
        { Id = "SOURCE_CAPTURE", Severity = "LOGGER_SEVERITY_DEFAULT" },
        { Id = "TARGET_APPLY", Severity = "LOGGER_SEVERITY_DEFAULT" },
        { Id = "TASK_MANAGER", Severity = "LOGGER_SEVERITY_DEFAULT" }
      ]
    }
  })

  depends_on = [aws_dms_replication_instance.this]
}
