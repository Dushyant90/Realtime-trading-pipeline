# AWS migration path

The Terraform module in this directory documents the production migration path from local Docker Compose to AWS-managed services.

## What this is

A **deliberately incomplete** sketch showing intent and resource shape. Use it as a starting point for a private fork; do not deploy it as-is.

## What it provisions

| Local | AWS |
|-------|-----|
| Kafka container | Amazon MSK (3 brokers, m7g.large, TLS in-transit) |
| Confluent Schema Registry | AWS Glue Schema Registry |
| Postgres container | RDS Postgres 16 (multi-AZ in prod, single-AZ in dev) |
| Spark containers | EMR Serverless (Spark application) |

## What it does not handle

- VPC, subnet, NAT gateway, routing tables (assumed inputs)
- Production IAM (uses managed policies as placeholders)
- Secrets Manager rotation policies
- KMS customer-managed keys
- VPC endpoints for S3 / Glue
- CloudWatch alarms, dashboards
- Cross-region disaster recovery
- ECS/Fargate tasks for the producer, anomaly, dq, api, and dashboard services

## Usage (when ready)

```bash
cd infra/terraform
terraform init
terraform plan -var "vpc_id=vpc-xxx" -var "private_subnet_ids=[\"subnet-a\",\"subnet-b\",\"subnet-c\"]"
terraform apply
```

## Cost considerations

Rough monthly cost for a dev-tier deployment of this stack (us-east-1, mid-2024 prices, on-demand):

- MSK 3x kafka.m7g.large + 100GB EBS each: ~$280
- RDS db.t4g.medium + 100GB gp3: ~$70
- EMR Serverless (idle hours billed, 15-min auto-stop): variable; ~$50-150 depending on workload
- Glue Schema Registry: <$5

A production-tier deployment with multi-AZ everywhere is roughly 3–4x.
