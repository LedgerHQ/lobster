terraform {
  backend "s3" {
    bucket         = "ledger-sandbox-tfstates"
    key            = "my-app/sbx.tfstate"
    region         = "eu-west-1"
    role_arn       = "arn:aws:iam::454902641012:role/Atlantis-non-prd"
    encrypt        = true
    dynamodb_table = "ledger-sandbox-terraform-state-lock"
  }
}
