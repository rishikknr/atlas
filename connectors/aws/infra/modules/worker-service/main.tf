terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0, < 7.0"
    }
  }
}

resource "aws_cloudwatch_log_group" "worker" {
  name              = "/atlas/workers/${var.name}"
  retention_in_days = 30
}

resource "aws_ecs_task_definition" "worker" {
  family                   = var.name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = tostring(var.cpu)
  memory                   = tostring(var.memory)
  task_role_arn            = var.task_role_arn
  execution_role_arn       = var.execution_role_arn
  lifecycle {
    precondition {
      condition = !var.native_enabled || var.desired_count == 0 || (var.native_approved &&
        contains(keys(var.secrets), "SPRING_DATASOURCE_PASSWORD"))
      error_message = "An active native worker requires approval and a dedicated database secret reference."
    }
    precondition {
      condition = var.native_enabled || !contains(
      split(",", replace(lookup(var.environment, "SPRING_PROFILES_ACTIVE", ""), " ", "")), "native")
      error_message = "Enable native mode through native_enabled and its explicit approval gate."
    }
  }
  container_definitions = jsonencode([{
    name         = var.name
    image        = var.image
    essential    = true
    user         = "10001:10001"
    stopTimeout  = 60
    portMappings = [{ containerPort = 8080, protocol = "tcp" }]
    environment = [for key, value in var.environment : {
      name = key, value = value
    }]
    secrets = [for key, value in var.secrets : {
      name = key, valueFrom = value
    }]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.worker.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "worker"
      }
    }
  }])
}

resource "aws_ecs_service" "worker" {
  name            = var.name
  cluster         = var.cluster_arn
  task_definition = aws_ecs_task_definition.worker.arn
  desired_count   = var.desired_count
  launch_type     = "FARGATE"
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = var.security_group_ids
    assign_public_ip = false
  }
}
