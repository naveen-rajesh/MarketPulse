# MarketPulse on AWS.
#
#   MSK (2 small brokers) -> ECS Fargate: ingest, archiver, detector x2
#                         -> Lambda (anomalies topic) -> DynamoDB dedupe -> SNS
#   S3 event store, CloudWatch logs + metrics + one alarm.
#
# Cost warning: MSK is the expensive part (~$70/month for 2x kafka.t3.small).
# `terraform destroy` when you're done playing.

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 5.60" }
    archive = { source = "hashicorp/archive", version = "~> 2.4" }
  }
}

provider "aws" {
  region = var.region
}

locals {
  name = "marketpulse"
  common_env = [
    { name = "KAFKA_BOOTSTRAP", value = aws_msk_cluster.this.bootstrap_brokers },
    { name = "S3_BUCKET", value = aws_s3_bucket.events.bucket },
    { name = "SYMBOLS", value = var.symbols },
  ]
}

# ---------------------------------------------------------------- storage
resource "aws_s3_bucket" "events" {
  bucket_prefix = "${local.name}-events-"
  force_destroy = true
}

resource "aws_s3_bucket_lifecycle_configuration" "events" {
  bucket = aws_s3_bucket.events.id
  rule {
    id     = "cool-off-old-ticks"
    status = "Enabled"
    filter { prefix = "raw/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
  }
}

resource "aws_dynamodb_table" "alert_state" {
  name         = "${local.name}-alert-state"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  attribute {
    name = "pk"
    type = "S"
  }
  ttl {
    attribute_name = "ttl"
    enabled        = true
  }
}

resource "aws_ecr_repository" "app" {
  name         = local.name
  force_delete = true
}

# ---------------------------------------------------------------- network
resource "aws_security_group" "app" {
  name   = "${local.name}-app"
  vpc_id = var.vpc_id
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "msk" {
  name   = "${local.name}-msk"
  vpc_id = var.vpc_id
  ingress {
    from_port       = 9092
    to_port         = 9092
    protocol        = "tcp"
    security_groups = [aws_security_group.app.id]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ---------------------------------------------------------------- kafka
resource "aws_msk_cluster" "this" {
  cluster_name           = local.name
  kafka_version          = "3.6.0"
  number_of_broker_nodes = 2

  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = slice(var.private_subnet_ids, 0, 2)
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info { volume_size = 20 }
    }
  }

  # plaintext inside the VPC only; the security group is the boundary
  encryption_info {
    encryption_in_transit {
      client_broker = "PLAINTEXT"
      in_cluster    = true
    }
  }
}

# ---------------------------------------------------------------- ECS
resource "aws_ecs_cluster" "this" {
  name = local.name
  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

data "aws_iam_policy_document" "ecs_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "exec" {
  name               = "${local.name}-ecs-exec"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy_attachment" "exec" {
  role       = aws_iam_role.exec.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role" "task" {
  name               = "${local.name}-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy" "task_s3" {
  role = aws_iam_role.task.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:PutObject", "s3:GetObject"],
        Resource = "${aws_s3_bucket.events.arn}/*" },
      { Effect = "Allow", Action = ["s3:ListBucket"], Resource = aws_s3_bucket.events.arn },
    ]
  })
}

resource "aws_cloudwatch_log_group" "svc" {
  for_each          = var.services
  name              = "/${local.name}/${each.key}"
  retention_in_days = 14
}

resource "aws_ecs_task_definition" "svc" {
  for_each                 = var.services
  family                   = "${local.name}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = each.value.cpu
  memory                   = each.value.memory
  execution_role_arn       = aws_iam_role.exec.arn
  task_role_arn            = aws_iam_role.task.arn
  runtime_platform {
    cpu_architecture        = "ARM64"
    operating_system_family = "LINUX"
  }
  container_definitions = jsonencode([{
    name        = each.key
    image       = "${aws_ecr_repository.app.repository_url}:${var.image_tag}"
    command     = each.value.command
    essential   = true
    environment = local.common_env
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.svc[each.key].name
        awslogs-region        = var.region
        awslogs-stream-prefix = each.key
      }
    }
  }])
}

resource "aws_ecs_service" "svc" {
  for_each        = var.services
  name            = each.key
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.svc[each.key].arn
  desired_count   = each.value.count
  launch_type     = "FARGATE"
  network_configuration {
    subnets         = var.private_subnet_ids
    security_groups = [aws_security_group.app.id]
  }
}

# ---------------------------------------------------------------- alerts
resource "aws_sns_topic" "alerts" {
  name = "${local.name}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alert_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

data "archive_file" "lambda" {
  type        = "zip"
  source_file = "${path.module}/../../lambda/alert_handler.py"
  output_path = "${path.module}/.build/alert_handler.zip"
}

resource "aws_iam_role" "lambda" {
  name = "${local.name}-alerts-lambda"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole",
    Principal = { Service = "lambda.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_msk" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaMSKExecutionRole"
}

resource "aws_iam_role_policy" "lambda_app" {
  role = aws_iam_role.lambda.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["dynamodb:PutItem"], Resource = aws_dynamodb_table.alert_state.arn },
      { Effect = "Allow", Action = ["sns:Publish"], Resource = aws_sns_topic.alerts.arn },
    ]
  })
}

resource "aws_lambda_function" "alerts" {
  function_name    = "${local.name}-alerts"
  role             = aws_iam_role.lambda.arn
  runtime          = "python3.12"
  handler          = "alert_handler.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 30
  architectures    = ["arm64"]
  environment {
    variables = {
      DEDUPE_TABLE  = aws_dynamodb_table.alert_state.name
      SNS_TOPIC_ARN = aws_sns_topic.alerts.arn
    }
  }
  vpc_config {
    subnet_ids         = var.private_subnet_ids
    security_group_ids = [aws_security_group.app.id]
  }
}

resource "aws_lambda_event_source_mapping" "anomalies" {
  event_source_arn  = aws_msk_cluster.this.arn
  function_name     = aws_lambda_function.alerts.arn
  topics            = ["anomalies"]
  starting_position = "LATEST"
  batch_size        = 50
}

# one alarm worth having: the market is weird *everywhere*, or the detector is broken
resource "aws_cloudwatch_metric_alarm" "storm" {
  alarm_name          = "${local.name}-anomaly-storm"
  namespace           = "MarketPulse"
  metric_name         = "Anomalies"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 50
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}
