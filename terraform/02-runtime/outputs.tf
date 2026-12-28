output "rds_endpoint" {
  value = aws_db_instance.source.address
}

output "rds_port" {
  value = aws_db_instance.source.port
}

output "rds_db_name" {
  value = aws_db_instance.source.db_name
}

output "rds_username" {
  value = aws_db_instance.source.username
}

output "rds_password" {
  value     = random_password.rds.result
  sensitive = true
}

output "dms_replication_instance_arn" {
  value = aws_dms_replication_instance.this.replication_instance_arn
}

output "dms_task_arn" {
  value = aws_dms_replication_task.this.replication_task_arn
}

output "glue_bronze_job" {
  value = aws_glue_job.bronze.name
}

output "glue_silver_job" {
  value = aws_glue_job.silver.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.this.name
}

output "ecr_repository_url" {
  value = aws_ecr_repository.dbt.repository_url
}

output "ecs_cluster_arn" {
  value = aws_ecs_cluster.this.arn
}

output "ecs_task_definition_arn" {
  value = aws_ecs_task_definition.dbt.arn
}

output "ecs_security_group_id" {
  value = aws_security_group.ecs.id
}

output "ecs_subnet_ids" {
  value = local.subnet_ids
}

output "log_group_name" {
  value = aws_cloudwatch_log_group.dbt.name
}

output "state_machine_arn" {
  value = aws_sfn_state_machine.pipeline.arn
}

output "scheduler_schedule_name" {
  value = aws_scheduler_schedule.hourly.name
}

output "raw_bucket" {
  value = local.raw_bucket
}

output "lakehouse_bucket" {
  value = local.lake_bucket
}

output "athena_bucket" {
  value = local.ath_bucket
}

output "scripts_bucket" {
  value = local.scr_bucket
}

output "glue_role_arn" {
  value = local.foundation.glue_role_arn
}
