# ---------------------------------------------------------------------------
# Athena workgroup + ECR/ECS Fargate dbt-athena runner
# ---------------------------------------------------------------------------
resource "aws_athena_workgroup" "this" {
  name  = "atlas-billing-wg"
  state = "ENABLED"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false

    result_configuration {
      output_location = "s3://${local.ath_bucket}/athena/"
    }
  }
}

resource "aws_ecr_repository" "dbt" {
  name                 = "${var.project}-dbt"
  image_tag_mutability = "MUTABLE"
  force_delete         = true

  image_scanning_configuration {
    scan_on_push = false
  }
}

resource "aws_cloudwatch_log_group" "dbt" {
  name              = "/ecs/${var.project}-dbt"
  retention_in_days = 7
}

resource "aws_ecs_cluster" "this" {
  name = "${var.project}-dbt"

  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

resource "aws_ecs_task_definition" "dbt" {
  family                   = "${var.project}-dbt"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = local.foundation.ecs_execution_role_arn
  task_role_arn            = local.foundation.ecs_task_role_arn

  container_definitions = jsonencode([
    {
      name      = "dbt"
      image     = "${aws_ecr_repository.dbt.repository_url}:latest"
      essential = true
      environment = [
        { name = "DBT_TARGET", value = "aws" },
        { name = "DBT_PROFILES_DIR", value = "/opt/dbt" },
        { name = "DBT_ATHENA_STAGING_DIR", value = "s3://${local.ath_bucket}/dbt/staging/" },
        { name = "DBT_ATHENA_DATA_DIR", value = "s3://${local.lake_bucket}/dbt/" },
        { name = "DBT_ATHENA_SCHEMA", value = "atlas_gold" },
        { name = "DBT_ATHENA_DATABASE", value = "AwsDataCatalog" },
        { name = "DBT_ATHENA_WORKGROUP", value = aws_athena_workgroup.this.name },
        { name = "DBT_SILVER_DATABASE", value = "AwsDataCatalog" },
        { name = "DBT_SILVER_SCHEMA", value = "atlas_silver" },
        { name = "AWS_REGION", value = local.region }
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.dbt.name
          "awslogs-region"        = local.region
          "awslogs-stream-prefix" = "dbt"
        }
      }
    }
  ])

  depends_on = [aws_cloudwatch_log_group.dbt]
}

# ---------------------------------------------------------------------------
# Step Functions: Glue Bronze -> Glue Silver -> ECS Fargate dbt-athena
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "sfn_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "sfn" {
  name               = "${var.project}-sfn-role"
  assume_role_policy = data.aws_iam_policy_document.sfn_assume.json
}

data "aws_iam_policy_document" "sfn" {
  statement {
    sid     = "RunGlueJobs"
    actions = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
    resources = [
      aws_glue_job.bronze.arn,
      aws_glue_job.silver.arn,
      "${aws_glue_job.bronze.arn}*",
      "${aws_glue_job.silver.arn}*",
    ]
  }

  statement {
    sid       = "RunEcsTasks"
    actions   = ["ecs:RunTask", "ecs:DescribeTasks", "ecs:StopTask"]
    resources = ["*"]
  }

  statement {
    sid     = "PassEcsRoles"
    actions = ["iam:PassRole"]
    resources = [
      local.foundation.ecs_execution_role_arn,
      local.foundation.ecs_task_role_arn,
    ]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["ecs-tasks.amazonaws.com"]
    }
  }

  # Rules that Step Functions creates to wait for Glue / ECS .sync tasks.
  statement {
    sid       = "SyncEventRules"
    actions   = ["events:PutRule", "events:DescribeRule", "events:DeleteRule", "events:PutTargets", "events:RemoveTargets"]
    resources = ["arn:aws:events:${local.region}:${local.account_id}:rule/*"]
  }
}

resource "aws_iam_role_policy" "sfn" {
  name   = "${var.project}-sfn"
  role   = aws_iam_role.sfn.id
  policy = data.aws_iam_policy_document.sfn.json
}

resource "aws_sfn_state_machine" "pipeline" {
  name     = "${var.project}-pipeline"
  role_arn = aws_iam_role.sfn.arn
  type     = "STANDARD"

  definition = jsonencode({
    Comment = "Atlas Billing CDC batch lakehouse: Glue Bronze -> Glue Silver -> dbt-athena Gold"
    StartAt = "BronzeGlueJob"
    States = {
      BronzeGlueJob = {
        Type     = "Task"
        Resource = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = {
          JobName = aws_glue_job.bronze.name
        }
        Next = "SilverGlueJob"
        Retry = [
          { ErrorEquals = ["States.TaskFailed"], IntervalSeconds = 30, MaxAttempts = 1, BackoffRate = 1.5 }
        ]
      }
      SilverGlueJob = {
        Type     = "Task"
        Resource = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = {
          JobName = aws_glue_job.silver.name
        }
        Next = "RunDbtAthena"
        Retry = [
          { ErrorEquals = ["States.TaskFailed"], IntervalSeconds = 30, MaxAttempts = 1, BackoffRate = 1.5 }
        ]
      }
      RunDbtAthena = {
        Type     = "Task"
        Resource = "arn:aws:states:::ecs:runTask.sync"
        Parameters = {
          LaunchType     = "FARGATE"
          Cluster        = aws_ecs_cluster.this.arn
          TaskDefinition = aws_ecs_task_definition.dbt.arn
          NetworkConfiguration = {
            AwsvpcConfiguration = {
              Subnets        = local.subnet_ids
              SecurityGroups = [aws_security_group.ecs.id]
              AssignPublicIp = "ENABLED"
            }
          }
        }
        End = true
        Retry = [
          { ErrorEquals = ["States.TaskFailed"], IntervalSeconds = 30, MaxAttempts = 1, BackoffRate = 1.5 }
        ]
      }
    }
  })

  depends_on = [aws_iam_role_policy.sfn]
}

# ---------------------------------------------------------------------------
# EventBridge Scheduler (created DISABLED to avoid surprise runs/costs)
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${var.project}-scheduler-role"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

resource "aws_iam_role_policy" "scheduler" {
  name = "${var.project}-scheduler"
  role = aws_iam_role.scheduler.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["states:StartExecution"]
        Resource = [aws_sfn_state_machine.pipeline.arn]
      }
    ]
  })
}

resource "aws_scheduler_schedule" "hourly" {
  name        = "${var.project}-hourly"
  description = "Hourly batch lakehouse refresh (Glue Bronze/Silver -> dbt-athena Gold). Disabled by default."
  state       = "DISABLED"

  flexible_time_window {
    mode = "OFF"
  }

  schedule_expression = "rate(1 hour)"

  target {
    arn      = aws_sfn_state_machine.pipeline.arn
    role_arn = aws_iam_role.scheduler.arn
  }
}
