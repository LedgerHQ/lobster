module "my-app" {
  source = "git::ssh://git@github.com/LedgerHQ/tf-aws-ledger-apps.git//my-app?ref=my-app-1.0.0"

  env = "stg"

  atlantis_role = "arn:aws:iam::454902641012:role/Atlantis-non-prd"

  tags = {
    terraform    = "true"
    environment  = "stg"
    owner        = "team-infra-sre@ledger.fr"
    project      = "1000"
    organization = "consumer"
    service      = "my-app"
    tenancy      = "dedicated"
  }

  rds = {
    pg_version                      = "15.2"
    pg_instance_class               = "db.t4g.small"
    pg_storage_type                 = "gp3"
    pg_backup                       = true
    pg_min_allocated_storage        = 20
    pg_backup_retention_period      = 7
    pg_performance_insights_enabled = false
    pg_deletion_protection          = false
  }
}
