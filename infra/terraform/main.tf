/**
 * Production migration path: AWS-native managed services.
 *
 * NOT production-ready. This module is a deliberately incomplete sketch
 * of the production architecture — it documents intent and demonstrates
 * the resource shape, but skips:
 *   - Full VPC + subnet + routing layout (assumes provided VPC vars)
 *   - Production-grade IAM policies (uses AWS-managed policies as placeholders)
 *   - Secret rotation, KMS key management
 *   - VPC endpoints for S3/Glue
 *   - Multi-AZ failover testing
 *
 * That work belongs in a private fork with its own CI + plan-review workflow.
 */

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.30"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "vpc_id" {
  type        = string
  description = "VPC into which managed services will be deployed"
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "Private subnets across multiple AZs for MSK + RDS + EMR"
}

locals {
  name_prefix = "rtp-${var.environment}"
  common_tags = {
    Project     = "realtime-trading-pipeline"
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

# ---------------------------------------------------------------------------
# Amazon MSK (Kafka)
# ---------------------------------------------------------------------------
resource "aws_security_group" "msk" {
  name_prefix = "${local.name_prefix}-msk-"
  vpc_id      = var.vpc_id
  description = "Security group for MSK cluster"
  tags        = local.common_tags
}

resource "aws_msk_configuration" "default" {
  name              = "${local.name_prefix}-msk-config"
  kafka_versions    = ["3.7.x"]
  server_properties = <<-EOT
    auto.create.topics.enable=false
    default.replication.factor=3
    min.insync.replicas=2
    num.partitions=12
    log.retention.hours=24
  EOT
}

resource "aws_msk_cluster" "this" {
  cluster_name           = "${local.name_prefix}-msk"
  kafka_version          = "3.7.x"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = "kafka.m7g.large"
    client_subnets  = var.private_subnet_ids
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info {
        volume_size = 100
      }
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.default.arn
    revision = aws_msk_configuration.default.latest_revision
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  tags = local.common_tags
}

# ---------------------------------------------------------------------------
# AWS Glue Schema Registry (replaces Confluent Schema Registry)
# ---------------------------------------------------------------------------
resource "aws_glue_registry" "schemas" {
  registry_name = "${local.name_prefix}-schemas"
  description   = "Avro schemas for trading pipeline event topics"
  tags          = local.common_tags
}

# Schema definitions are uploaded by CI/CD using aws_glue_schema resources;
# stub one to demonstrate the pattern:
resource "aws_glue_schema" "trade" {
  schema_name       = "trade"
  registry_arn      = aws_glue_registry.schemas.arn
  data_format       = "AVRO"
  compatibility     = "BACKWARD"
  schema_definition = file("${path.module}/../../schemas/trade.avsc")
  tags              = local.common_tags
}

# ---------------------------------------------------------------------------
# RDS Postgres (OLAP store)
# ---------------------------------------------------------------------------
resource "aws_security_group" "rds" {
  name_prefix = "${local.name_prefix}-rds-"
  vpc_id      = var.vpc_id
  description = "Security group for RDS Postgres"
  tags        = local.common_tags
}

resource "aws_db_subnet_group" "this" {
  name       = "${local.name_prefix}-pg"
  subnet_ids = var.private_subnet_ids
  tags       = local.common_tags
}

resource "aws_db_instance" "postgres" {
  identifier              = "${local.name_prefix}-pg"
  engine                  = "postgres"
  engine_version          = "16.2"
  instance_class          = "db.t4g.medium"
  allocated_storage       = 100
  storage_encrypted       = true
  db_name                 = "trading"
  username                = "trading"
  manage_master_user_password = true
  vpc_security_group_ids  = [aws_security_group.rds.id]
  db_subnet_group_name    = aws_db_subnet_group.this.name
  multi_az                = var.environment == "prod"
  backup_retention_period = 7
  deletion_protection     = var.environment == "prod"
  skip_final_snapshot     = var.environment != "prod"
  tags                    = local.common_tags
}

# ---------------------------------------------------------------------------
# EMR Serverless (Spark)
# ---------------------------------------------------------------------------
resource "aws_emrserverless_application" "spark" {
  name          = "${local.name_prefix}-spark"
  release_label = "emr-7.1.0"
  type          = "spark"

  initial_capacity {
    initial_capacity_type = "Driver"
    initial_capacity_config {
      worker_count = 1
      worker_configuration {
        cpu    = "4 vCPU"
        memory = "16 GB"
      }
    }
  }

  initial_capacity {
    initial_capacity_type = "Executor"
    initial_capacity_config {
      worker_count = 4
      worker_configuration {
        cpu    = "4 vCPU"
        memory = "16 GB"
      }
    }
  }

  maximum_capacity {
    cpu    = "32 vCPU"
    memory = "128 GB"
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }

  tags = local.common_tags
}

# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------
output "msk_bootstrap_brokers_tls" {
  value = aws_msk_cluster.this.bootstrap_brokers_tls
}

output "schema_registry_arn" {
  value = aws_glue_registry.schemas.arn
}

output "rds_endpoint" {
  value = aws_db_instance.postgres.endpoint
}

output "emr_serverless_application_id" {
  value = aws_emrserverless_application.spark.id
}
