#import "lib.typ": *

= Cloud Wallet & Backend Blockchain Architecture

This section provides the broader architectural context in which Lobster operates. Understanding the full request path, from Ledger Live down to blockchain nodes, is essential to grasp why Lobster's routing decisions have direct consequences on data correctness.

== Overall Architecture

Ledger's backend serves two families of blockchains through distinct tiers.

=== Tier 1 — Own Explorers Stack (BTC, ETH, EVM chains) #text(size: 9pt, fill: rgb("#dc2626"), weight: "bold")[ — Target Architecture]

#let tier1-box(fill-color, stroke-color, body) = rect(
  fill: fill-color,
  stroke: 1pt + stroke-color,
  radius: 4pt,
  inset: 8pt,
  body,
)

#let blue-fill = rgb("#dbeafe")
#let blue-stroke = rgb("#2563eb")
#let green-fill = rgb("#dcfce7")
#let green-stroke = rgb("#16a34a")
#let grey-fill = rgb("#f3f4f6")
#let grey-stroke = rgb("#6b7280")
#let orange-fill = rgb("#fed7aa")
#let orange-stroke = rgb("#ea580c")

#block(breakable: false)[
  #block(
    width: 100%,
    inset: 10pt,
    fill: rgb("#fef2f2"),
    stroke: (left: 3pt + rgb("#dc2626")),
    radius: (right: 4pt),
  )[
    #text(size: 9pt, fill: rgb("#991b1b"))[This diagram represents the *target architecture*. Today, Vault already calls A4, but Ledger Live still routes through Coin Modules (Tier 2 path). The migration to have Ledger Live call A4 directly is ongoing. Coin Modules (e.g. lama-ethereum) already target Atlas. The internship contributes to making this architecture viable at scale.]
  ]

  #v(0.4em)

  #align(center)[
    #block(width: 95%)[
      #set text(size: 9pt)

      #align(center)[
        #tier1-box(grey-fill, grey-stroke)[
          #align(center)[*Ledger Live / Vault Client*]
        ]
      ]
      #align(center)[#text(size: 14pt)[↓] #text(size: 7pt, fill: luma(100))[ REST API]]
      #v(-4pt)

      #align(center)[
        #tier1-box(blue-fill, blue-stroke)[
          #align(center)[*LAMA* — Ledger Account Manager API]
        ]
      ]
      #align(center)[#text(size: 14pt)[↓] #text(size: 7pt, fill: luma(100))[ REST API]]
      #v(-4pt)

      #align(center)[
        #tier1-box(blue-fill, blue-stroke)[
          #align(center)[*A4* — Atlas Account Aggregates API]
        ]
      ]
      #align(center)[#text(size: 14pt)[↓] #text(size: 7pt, fill: luma(100))[ REST API]]
      #v(-4pt)

      #rect(
        width: 100%,
        stroke: 1.5pt + blue-stroke,
        radius: 6pt,
        inset: 10pt,
        fill: rgb("#f0f6ff"),
      )[
        #align(left)[#text(size: 8pt, weight: "bold", fill: blue-stroke)[Atlas — Blockchain Indexer]]
        #v(4pt)
        #grid(
          columns: (1fr, 1fr),
          column-gutter: 12pt,
          align(center)[
            #tier1-box(grey-fill, grey-stroke)[
              #align(center)[*Indexer* → PostgresDB]
            ]
          ],
          align(center)[
            #tier1-box(blue-fill, blue-stroke)[
              #align(center)[*API pods*]
            ]
          ],
        )
      ]
      #v(-2pt)

      #align(center)[#text(size: 14pt)[↓] #text(size: 7pt, fill: luma(100))[ JsonRPC]]
      #v(-4pt)

      #align(center)[
        #tier1-box(green-fill, green-stroke)[
          #align(center)[#text(weight: "bold", size: 11pt)[🦞 Lobster] — JsonRPC Reverse Proxy]
        ]
      ]
      #align(center)[#text(size: 14pt)[↓] #text(size: 7pt, fill: luma(100))[ JsonRPC]]
      #v(-4pt)

      #grid(
        columns: (1fr, 1fr, 1fr, 1fr),
        column-gutter: 6pt,
        align(center)[
          #tier1-box(orange-fill, orange-stroke)[
            #align(center)[Erigon\ Archive]
          ]
        ],
        align(center)[
          #tier1-box(orange-fill, orange-stroke)[
            #align(center)[Erigon\ Full]
          ]
        ],
        align(center)[
          #tier1-box(orange-fill, orange-stroke)[
            #align(center)[Geth]
          ]
        ],
        align(center)[
          #tier1-box(orange-fill, orange-stroke)[
            #align(center)[3rd-party\ (Helius, …)]
          ]
        ],
      )
    ]
  ]
]

=== Tier 2 — Coin Modules (Canton, others) #text(size: 9pt, fill: rgb("#2563eb"), weight: "bold")[ — Current Architecture]

#block(breakable: false)[
  #align(center)[
    #block(width: 95%)[
      #set text(size: 9pt)
      #let t2-box = tier1-box

      #grid(
        columns: (1fr, 1fr),
        column-gutter: 16pt,
        [
          #align(center)[#text(weight: "bold", size: 8pt, fill: luma(100))[Ledger Live (B2C)]]
          #v(4pt)
          #align(center)[
            #t2-box(grey-fill, grey-stroke)[#align(center)[*Ledger Live*]]
          ]
          #align(center)[#text(size: 14pt)[↓]]
          #v(-4pt)
          #align(center)[
            #t2-box(grey-fill, grey-stroke)[#align(center)[*Coin Module* (JS)]]
          ]
          #align(center)[#text(size: 14pt)[↓] #text(size: 7pt, fill: luma(100))[ direct RPC]]
          #v(-4pt)
          #align(center)[
            #t2-box(orange-fill, orange-stroke)[#align(center)[*Blockchain Node*]]
          ]
        ],
        [
          #align(center)[#text(weight: "bold", size: 8pt, fill: luma(100))[Vault (B2B)]]
          #v(4pt)
          #align(center)[
            #t2-box(grey-fill, grey-stroke)[#align(center)[*Vault Client*]]
          ]
          #align(center)[#text(size: 14pt)[↓]]
          #v(-4pt)
          #align(center)[
            #t2-box(blue-fill, blue-stroke)[#align(center)[*A4*]]
          ]
          #align(center)[#text(size: 14pt)[↓]]
          #v(-4pt)
          #align(center)[
            #t2-box(blue-fill, blue-stroke)[#align(center)[*ALPACA*]]
          ]
          #align(center)[#text(size: 14pt)[↓]]
          #v(-4pt)
          #align(center)[
            #t2-box(grey-fill, grey-stroke)[#align(center)[*Coin Module* (JS)]]
          ]
          #align(center)[#text(size: 14pt)[↓] #text(size: 7pt, fill: luma(100))[ direct RPC]]
          #v(-4pt)
          #align(center)[
            #t2-box(orange-fill, orange-stroke)[#align(center)[*Blockchain Node*]]
          ]
        ],
      )
    ]
  ]
]

== Lobster's Role in Detail

The *ETH explorer* (Atlas) uses Lobster to reach Erigon nodes for: #code[getBalance], #code[getNonce], #code[getCode], ERC20 balance lookups, and #code[sendRawTransaction].

The *BTC explorer* does _not_ use Lobster. BTC relies on the UTXO model; Atlas computes balance state directly from its PostgresDB rather than querying a node at read time.

*Solana* is a special case: it does _not_ follow the Tier 2 Coin Module path. Solana has its own internal node with a Lobster instance in front, using `Switch` to route calls by method and `Failover` (JrpcFailover) to fall back between internal nodes and external providers (e.g. Helius for archival data).

Lobster continuously probes all configured nodes and routes traffic based on health. Health checks are configured per-endpoint as `Periodic(action, period)` where the action is either `CheckHttp` (HTTP GET returns 200) or `CheckJrpc` (a JsonRPC call succeeds). When a node fails its health check, it is marked unhealthy and traffic shifts to the next candidate in the topology.

== Per-Datacenter Deployment

#block(breakable: false)[
  #figure(
    table(
      columns: (auto, auto, auto, auto),
      align: (left, left, left, left),
      stroke: 0.5pt + luma(180),
      inset: 8pt,
      fill: (x, y) => if y == 0 { rgb("#f0f4f8") } else { none },
      table.header([*DC*], [*Location*], [*Provider*], [*Env*]),
      [RBX], [Roubaix, France],        [OVH],     [Production],
      [BHS], [Beauharnois, Canada],    [OVH],     [Production],
      [FSN], [Falkenstein, Germany],    [Hetzner], [Production],
      [FSN], [Falkenstein, Germany],    [Hetzner], [Staging],
      [SBG], [Strasbourg, France],     [OVH],     [Staging],
    ),
    caption: [Datacenter locations],
  )
]

*CloudFlare* performs geo-routing: end users hit the closest datacenter.
- #code[explorers.api.live.ledger.com] → geo-routed across all DCs
- #code[explorers.api.vault.ledger.com] → always RBX (Vault traffic is pinned)

Each production datacenter runs the full stack: *Indexer*, *API pods*, *Lobster*, and *blockchain nodes*. The *staging* environment (FSN + SBG) is where Cyril will deploy and test his changes before they reach production.

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#fef3c7"),
  stroke: (left: 3pt + rgb("#f59e0b")),
  radius: (right: 4pt),
)[
  *Hetzner & blockchain:* Hetzner has an anti-blockchain policy, which creates deployment differences. In particular, Solana nodes cannot run on Hetzner infrastructure. This affects both the FSN production and staging DCs.
]

== Deployment Repository

All deployment configurations live in a single monorepo:

#align(center)[
  #extlink("https://github.com/LedgerHQ/backend-blockchain-services", "github.com/LedgerHQ/backend-blockchain-services")
]

The Lobster Helm chart template lives at #code[/helm/lobster-standalone] at the root of the backend-blockchain-services repository. Topology configs are Helm values under the #code[lobster-standalone] key in the deployment repo.
Example path: #code[deploy/production/nodes/atlas-eth-mainnet-node/values.yaml]

== ArgoCD

ArgoCD provides a UI to visualise and manage deployments. All ArgoCD configuration is managed in:

#align(center)[
  #extlink("https://github.com/LedgerHQ/sre-argocd", "github.com/LedgerHQ/sre-argocd")
]

Atlas applications are labeled #code[application=atlas]:

#align(center)[
  #extlink("https://argocd.infra.ldg-prd.net/applications?labels=application%3Datlas", "ArgoCD Prod — Atlas applications")
]

#align(center)[
  #extlink("https://argocd-non-prod.infra.ldg-prd.net/applications??labels=application%3Datlas", "ArgoCD Staging — Atlas applications")
]

== Observability (Datadog)

- *Lobster:* #extlink("https://app.datadoghq.eu/dashboard/sjc-4m5-fxb/lobster", "Lobster dashboard")
- *Atlas API:* #extlink("https://app.datadoghq.eu/dashboard/nhv-r8v-ye3/atlas---api-host", "atlas — api host")
- *Indexing:* #extlink("https://app.datadoghq.eu/dashboard/kwq-fva-2dr/atlas-indexing", "atlas indexing")
- *Send monitoring:* #extlink("https://app.datadoghq.eu/dashboard/js5-3ct-a4n/send-monitoring", "send monitoring")

== Real-World Incident: Reorgs and Consistency

In December 2025, load-balancing through Lobster caused *data inconsistency during blockchain reorgs*. When Atlas was indexing a chain of blocks and the underlying node switched mid-indexing (due to round-robin), the new node could report a different chain tip, leading to partial or contradictory data in the index.

The fix was switching from load-balancing to *failover mode* (sticky node), ensuring that all requests during an indexing batch hit the same backend.

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#fef3c7"),
  stroke: 1pt + rgb("#f59e0b"),
  radius: 4pt,
)[
  *Takeaway:* Lobster's routing decisions have _direct impact on data correctness_. The choice between load-balancing and failover is not merely a performance concern; it is a consistency concern.
]

== Architecture Improvement Proposal

The current Atlas architecture couples API health to indexer sync state. If the indexer falls behind, the _entire_ API degrades, even endpoints that only need a live node (#code[getBalance], #code[getNonce], #code[sendRawTransaction]).

*Proposal* (#extlink("https://ledgerhq.atlassian.net/wiki/spaces/BE/pages/6445138062", "Atlas Architecture Improvement")):
- *Decouple* node-dependent APIs (send, getBalance, getNonce) from indexed-data APIs (transaction history, operations).
- Deploy a *dedicated Lobster instance* for the node API and pending API.
- This reduces the blast radius: if the indexer falls behind, only transaction history is affected; balance queries and sends continue unimpeded.

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#f0fdf4"),
  stroke: 1pt + rgb("#16a34a"),
  radius: 4pt,
)[
  This decoupling is a key architectural evolution that Cyril may contribute to during the internship.
]
