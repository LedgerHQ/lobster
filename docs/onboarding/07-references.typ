#import "lib.typ": *

= References

== Confluence Pages

#grid(
  columns: (1fr, 1fr),
  column-gutter: 16pt,
  row-gutter: 4pt,
  [- #extlink("https://ledgerhq.atlassian.net/wiki/spaces/BE/pages/6450118984", "Lobster Knowledge Base"): architecture, use cases],
  [- #extlink("https://ledgerhq.atlassian.net/wiki/spaces/BE/pages/4314333340", "Atlas Troubleshooting"): firefighting, ArgoCD],
  [- #extlink("https://ledgerhq.atlassian.net/wiki/spaces/BE/pages/6445138062", "Atlas Architecture Improvement"): decoupling proposal],
  [- #extlink("https://ledgerhq.atlassian.net/wiki/spaces/BE/pages/5696782461", "EVM Nodes Deployment"): Erigon v3, load balancing],
  [- #extlink("https://ledgerhq.atlassian.net/wiki/spaces/BE/pages/6564839481", "Atlas/A4 Indexing Issues"): reorg incident],
  [- #extlink("https://ledgerhq.atlassian.net/wiki/spaces/BE/pages/6851198979", "Onboarding Checklist"): Cyril's checklist],
  [- #extlink("https://ledgerhq.atlassian.net/wiki/spaces/TA/pages/6216941627", "PubSub WebSocket Bridge"): streaming design],
  [- #extlink("https://ledgerhq.atlassian.net/wiki/spaces/BE/pages/4596793382", "A4 Events"): Avro streaming spec],
  [- #extlink("https://ledgerhq.atlassian.net/wiki/spaces/BE/pages/6538100741", "A4 Support Matrix"): supported chains],
)

== Git Repositories

#grid(
  columns: (1fr, 1fr),
  column-gutter: 16pt,
  row-gutter: 4pt,
  [- #extlink("https://github.com/LedgerHQ/lobster", "LedgerHQ/lobster"): project source code],
  [- #extlink("https://github.com/LedgerHQ/backend-blockchain-services", "backend-blockchain-services"): Helm / ArgoCD],
  [- #extlink("https://github.com/LedgerHQ/cloud-wallet-services", "cloud-wallet-services"): Docusaurus docs],
  [- #extlink("https://github.com/LedgerHQ/atlas-v2", "LedgerHQ/atlas-v2"): Atlas indexer],
)

== Infrastructure Links

#grid(
  columns: (1fr, 1fr),
  column-gutter: 16pt,
  row-gutter: 4pt,
  [- #extlink("https://argocd.infra.ldg-prd.net/applications?labels=application%3Datlas", "ArgoCD Production"): Atlas applications],
  [- #extlink("https://argocd-non-prod.infra.ldg-prd.net/applications??labels=application%3Datlas", "ArgoCD Staging"): Atlas applications],
  [- #extlink("https://app.datadoghq.eu/dashboard/nhv-r8v-ye3/atlas---api-host", "Datadog API"): API host dashboard],
  [- #extlink("https://app.datadoghq.eu/dashboard/kwq-fva-2dr/atlas-indexing", "Datadog Indexing"): indexing dashboard],
  [- #extlink("https://app.datadoghq.eu/dashboard/js5-3ct-a4n/send-monitoring", "Datadog Send"): send monitoring],
  [- #extlink("https://app.datadoghq.eu/dashboard/sjc-4m5-fxb/lobster", "Datadog Production: Lobster"): node monitoring],
  [- #extlink("https://ledgerstg.datadoghq.eu/dashboard/4cc-828-sg8/lobster", "Datadog Staging: Lobster"): node monitoring],
  [- #extlink("https://ledgerhq.atlassian.net/jira/dashboards/13736", "Jira Dashboard"): team board],
  [- #extlink("https://ledgerhq.awsapps.com/start", "AWS SSO"): console access],
  [- #extlink("https://ledger-fr.okta.com/", "Okta SSO"): SSO portal],
)

== Libraries to Study

#grid(
  columns: (1fr, 1fr),
  column-gutter: 16pt,
  row-gutter: 4pt,
  [- #extlink("https://http4s.org", "HTTP4s"): HTTP server/client],
  [- #extlink("https://fs2.io", "fs2"): streaming (core of Lobster)],
  [- #extlink("https://typelevel.org/cats-effect/", "Cats Effect"): effect system],
  [- #extlink("https://fs2-data.gnieh.org/", "fs2-data"): JSON token streaming],
  [- #extlink("https://circe.github.io/circe/", "Circe"): JSON codec],
  [- #extlink("https://www.jsonrpc.org/", "JsonRPC Spec"): proxied protocol],
  [- #extlink("https://netty.io/", "Netty"): Track A investigation],
  [- #extlink("https://pekko.apache.org/", "Apache Pekko"): Track C investigation],
  [- #extlink("https://docs.scala-lang.org/scala3/book/introduction.html", "Scala 3 Book"): language reference],
)
