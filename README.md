# scala-project-template 🚀
A template for scala project. This repo use [commonlib](https://github.com/LedgerHQ/sre-charts/tree/main/charts/commonlib) helm chart.

## Setup repository

- [ ] Uncomment line from 38 to 51 in `.github/workflows/push.yml`

Integration with `atlantis` for terraform

- [ ] Add this repository url in https://github.com/LedgerHQ/infra-helm-values/blob/master/labs/atlantis/non-production.yaml
- [ ] In `setting` of the repo, add and configure webhook
  - Payload URL: https://admin:xxxx@atlantis-non-prd.ledgerlabs.net/events (create ticket for PE to configure the webhook)
  - Content-Type: application/json
  - Secret: ASK PE team
  - Events: "Let me select individual events."
    - [x] Issue comments
    - [x] Pull requests
    - [x] Pull requests reviews
    - [x] Pushes
  - [x] Active
  
  -> Save

## Description 

My app project description.

## Documentation 📖

* Github:
  [backend](https://github.com/LedgerHQ/my-app)
* [Confluence](https://ledgerhq.atlassian.net/wiki/spaces/BE/pages/4161175870/Cloud+Sync+service)
* [Developer guide](https://github.com/LedgerHQ/my-app/blob/main/docs/developer-guide.md)
* Slack:
  [`#proj-wallet_sync`](https://ledger.slack.com/archives/C04TM00GE95) |
  [`#backend-b2c-private-my-app`](https://ledger.slack.com/)
* API docs:
    * [OpenAPI](/docs/openapi):
      [swagger](/docs/openapi/swagger) |
      [redoc](/docs/openapi/redoc) |
      [schema](/docs/openapi/swagger/my-app.yaml)
    * [AsyncAPI](/docs/asyncapi):
      [studio](https://studio.asyncapi.com/?load=https://my-app.aws.prd.ldg-tech.com/docs/asyncapi/my-app.yaml) |
      [schema](/docs/asyncapi/my-app.yaml)
* Environments:
    * staging:
      `https://my-app.aws.stg.ldg-tech.com` |
      [ArgoCD](https://argocd.aws.stg.ldg-tech.com/applications/my-app-stg) |
      [SRE](https://github.com/LedgerHQ/sre-argocd/tree/main/deploy/shared-application-2021-cluster/applications/xxxx-my-app) |
      [Datadog](https://ledgerstg.datadoghq.eu/TODO) |
      [Logs](https://ledgerstg.datadoghq.eu/logs?query=service:my-app) |
      [Traces](https://ledgerstg.datadoghq.eu/apm/traces?query=service:my-app)
    * production:
      `https://my-app.aws.prd.ldg-tech.com` |
      [ArgoCD](https://argocd.aws.stg.ldg-tech.com/applications/my-app-stg) |
      [SRE](https://github.com/LedgerHQ/sre-argocd/tree/main/deploy/shared-application-2086-cluster/applications/xxxx-my-app) |
      [Datadog](https://app.datadoghq.eu/TODO) |
      [Logs](https://app.datadoghq.eu/logs?query=service:my-app) |
      [Traces](https://app.datadoghq.eu/apm/traces?query=service:my-app)

## Usage ⚙️

| Environment variable | Description | Default Value |
| :------------------: | :---------: | ------------- |
|      ENV_VAR_1       |  MY ENV 1   | X1            |
|      ENV_VAR_2       |  MY ENV 2   | X2            |


## Enforcing conventional commit ⚠️

This repo follows the angular [conventional commits](https://conventionalcommits.org/).

