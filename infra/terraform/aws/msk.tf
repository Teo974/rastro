# Topics (pix.transactions.v1, med.claims.v1) are created by the platform's topic
# tooling with the same settings as docker-compose.yml.

resource "aws_security_group" "msk" {
  name        = "${local.prefix}-msk"
  description = "MSK Serverless brokers for ${local.prefix}"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "msk_iam_from_vpc" {
  security_group_id = aws_security_group.msk.id
  description       = "Kafka over SASL/IAM from inside the VPC"
  cidr_ipv4         = data.aws_vpc.this.cidr_block
  ip_protocol       = "tcp"
  from_port         = 9098
  to_port           = 9098
}

resource "aws_vpc_security_group_egress_rule" "msk_all" {
  security_group_id = aws_security_group.msk.id
  description       = "Responses and broker-to-broker traffic"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

resource "aws_msk_serverless_cluster" "events" {
  cluster_name = "${local.prefix}-events"

  vpc_config {
    subnet_ids         = var.private_subnet_ids
    security_group_ids = [aws_security_group.msk.id]
  }

  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }
}
