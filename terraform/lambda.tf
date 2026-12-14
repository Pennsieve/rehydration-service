### REHYDRATION TRIGGER

resource "aws_lambda_function" "rehydration_fargate_trigger_lambda" {
  description                    = "Lambda Function which triggers FARGATE to start rehydration task (image tag: ${var.image_tag})"
  function_name                  = "${var.environment_name}-${var.service_name}-fargate-trigger-lambda-${data.terraform_remote_state.region.outputs.aws_region_shortname}"
  reserved_concurrent_executions = 1 // don't allow concurrent lambda's
  handler                        = "bootstrap"
  runtime                        = "provided.al2023"
  architectures                  = ["arm64"]
  role                           = aws_iam_role.rehydration_lambda_role.arn
  timeout                        = 30
  memory_size                    = 128
  s3_bucket                      = var.lambda_bucket
  s3_key                         = "${var.service_name}/service/rehydration-service-${var.image_tag}.zip"

  vpc_config {
    subnet_ids         = tolist(data.terraform_remote_state.vpc.outputs.private_subnet_ids)
    security_group_ids = [
      data.terraform_remote_state.platform_infrastructure.outputs.rehydration_service_security_group_id
    ]
  }

  environment {
    variables = {
      ENV                                    = var.environment_name
      IMAGE_TAG                              = var.image_tag
      TASK_DEF_ARN                           = aws_ecs_task_definition.rehydration_ecs_task_definition.arn,
      CLUSTER_ARN                            = data.terraform_remote_state.fargate.outputs.ecs_cluster_arn,
      SUBNET_IDS                             = join(",", data.terraform_remote_state.vpc.outputs.private_subnet_ids),
      SECURITY_GROUP                         = data.terraform_remote_state.platform_infrastructure.outputs.rehydration_fargate_security_group_id,
      REGION                                 = var.aws_region,
      LOG_LEVEL                              = "info",
      TASK_DEF_CONTAINER_NAME                = var.tier,
      PENNSIEVE_DOMAIN                       = data.terraform_remote_state.account.outputs.domain_name
      EMAIL_SERVICE_QUEUE_URL                = data.terraform_remote_state.email_service.outputs.email_service_queue_url
      FARGATE_IDEMPOTENT_DYNAMODB_TABLE_NAME = aws_dynamodb_table.idempotency_table.name,
      REQUEST_TRACKING_DYNAMODB_TABLE_NAME   = aws_dynamodb_table.tracking_table.name,
      REHYDRATION_TTL_DAYS                   = local.rehydration_ttl_days,
    }
  }

  # Resource tag: discoverable in the Console (Tags tab) and fleet-wide via the
  # Resource Groups Tagging API (get-resources --tag-filters Key=ImageTag).
  tags = merge(local.common_tags, {
    ImageTag = var.image_tag
  })
}

resource "aws_lambda_function" "expiration_lambda" {
  description   = "A function to run periodically to search for Rehydrations that should be expired and deleted (image tag: ${var.image_tag})"
  function_name = "${var.environment_name}-rehydration-expiration-lambda-${data.terraform_remote_state.region.outputs.aws_region_shortname}"
  handler       = "bootstrap"
  runtime       = "provided.al2023"
  architectures = ["arm64"]
  role          = aws_iam_role.expiration_lambda_role.arn
  timeout       = 300
  memory_size   = 128
  s3_bucket     = var.lambda_bucket
  s3_key        = "${var.service_name}/expiration/rehydration-expiration-${var.image_tag}.zip"

  vpc_config {
    subnet_ids         = tolist(data.terraform_remote_state.vpc.outputs.private_subnet_ids)
    security_group_ids = [data.terraform_remote_state.platform_infrastructure.outputs.upload_v2_security_group_id]
  }

  environment {
    variables = {
      ENV                                    = var.environment_name
      IMAGE_TAG                              = var.image_tag
      PENNSIEVE_DOMAIN                       = data.terraform_remote_state.account.outputs.domain_name,
      REGION                                 = var.aws_region,
      FARGATE_IDEMPOTENT_DYNAMODB_TABLE_NAME = aws_dynamodb_table.idempotency_table.name,
    }
  }

  # Resource tag: discoverable in the Console (Tags tab) and fleet-wide via the
  # Resource Groups Tagging API (get-resources --tag-filters Key=ImageTag).
  tags = merge(local.common_tags, {
    ImageTag = var.image_tag
  })
}

resource "aws_lambda_permission" "expiration_rule_permission" {
  statement_id  = "AllowExecutionFromCloudWatch"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.expiration_lambda.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.expiration_cloudwatch_event_rule.arn
}