resource "aws_redshift_subnet_group" "main" {
  name       = "${local.prefix}-subnet-group"
  subnet_ids = ["subnet-12345678", "subnet-23456789"]

  tags = local.tags
}

resource "aws_redshift_cluster" "analytics" {
  cluster_identifier        = "${local.prefix}-redshift"
  database_name             = "banking"
  master_username           = "bankadmin"
  master_password           = "ChangeMeInSecretsManager123!"
  node_type                 = "ra3.xlplus"
  cluster_type              = "single-node"
  encrypted                 = true
  kms_key_id                = aws_kms_key.data_lake.arn
  cluster_subnet_group_name = aws_redshift_subnet_group.main.name
  skip_final_snapshot       = true
  publicly_accessible       = false

  tags = local.tags
}
