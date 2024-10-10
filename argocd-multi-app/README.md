# Argocd-multi-app

Template example to use [Commonlib](https://github.com/LedgerHQ/sre-charts/tree/main/charts/commonlib) helm chart to deploy `multiple` apps with argocd.

The difference between `single` and `multi` app is the declaration of apps inside `template` folder and `values.yaml` file.

## Installation

After choosing the template which suit to your needs, delete the other `argocd-*` folder and rename the one you choose to `argocd`.

## Dry run

To test if the helm chart is well configured

1. Install commonlib helm chart
```bash
helm dependency build
```
2. Execute helm dry-run command
```bash
helm template  --dry-run myapp . --namespace dummy --debug > output-dry-run.yaml
```