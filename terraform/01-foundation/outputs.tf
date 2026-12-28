output "account_id" {
  value = local.account_id
}

output "prefix" {
  value = local.prefix
}

output "bucket_names" {
  value = { for k, b in aws_s3_bucket.this : k => b.id }
}

output "bucket_arns" {
  value = { for k, b in aws_s3_bucket.this : k => b.arn }
}

output "glue_databases" {
  value = [for db in aws_glue_catalog_database.this : db.name]
}

output "glue_role_arn" {
  value = aws_iam_role.glue.arn
}

output "dms_role_arn" {
  value = aws_iam_role.dms.arn
}

output "ecs_execution_role_arn" {
  value = aws_iam_role.ecs_execution.arn
}

output "ecs_task_role_arn" {
  value = aws_iam_role.ecs_task.arn
}
