#import "lib.typ": *

= What is Lobster

Lobster is a *reverse proxy* for the #extlink("https://www.jsonrpc.org/", "JsonRPC") protocol, the de facto RPC standard used by most blockchains.

- *Repository:* #extlink("https://github.com/LedgerHQ/lobster", "github.com/LedgerHQ/lobster")
- Lobster allows describing a *topology of nodes* (called "remotes") linking frontend endpoints to backend blockchain nodes. The topology is specified in TOML configuration files.
- *Performance focus:* minimal inspection of the request body, streaming response treatment using #code[fs2-data-json] token streams (not zero-copy today, but designed to avoid full materialisation).

== Why not nginx / HAProxy?

- nginx and HAProxy only understand HTTP: they have *no awareness* of the JsonRPC protocol built on top of it.
- To inspect JsonRPC method names (needed for routing and failover decisions), nginx would require a custom plugin.
- nginx's *high-level plugin interface* materialises request and response bodies entirely in memory, defeating performance goals.
- nginx's *low-level plugin interface* operates at such a granular level that it is impractical for JsonRPC parsing.
- Neither nginx nor HAProxy supports WebSocket protocol passthrough with JsonRPC awareness.

Lobster's composable topology is its *key differentiator*: the ability to build complex routing graphs by composing primitive nodes (Switch, FallBack, Failover, LoadBalancer, Rewrite) is unique among JsonRPC proxies.

== Feature Comparison

#block(breakable: false)[
  #figure(
    table(
      columns: (auto, 1fr, 1fr),
      align: (left, center, center),
      stroke: 0.5pt + luma(180),
      inset: 8pt,
      fill: (x, y) => if y == 0 { rgb("#f0f4f8") } else { none },
      table.header(
        [*Feature*], [*nginx / HAProxy*], [*Lobster*],
      ),
      [Fallback],           [✓], [✓],
      [Load balancing],     [✓], [✓],
      [Failover],           [—], [✓],
      [Method switch],      [—], [✓],
      [Method rewrite],     [—], [✓],
      [Nested topologies],  [—], [✓],
    ),
    caption: [Feature comparison: nginx/HAProxy vs Lobster],
  )
]

== Current Use Cases

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#f8fafc"),
  stroke: (left: 3pt + rgb("#94a3b8")),
  radius: (right: 4pt),
)[
  *Glossary*\
  *RPC provider*: a third-party company (Infura, Alchemy, QuickNode, Helius...) that sells access to blockchain nodes as a service, so you don't need to run your own.\
  *Helius*: a Solana-specific RPC provider, notably offering access to archival data (historical blocks).\
  *MEV* (Maximal Extractable Value): the profit that can be extracted by reordering or inserting transactions in a block. "MEV-protected" means the transaction is sent through a private relay (e.g.\ Flashbots) to prevent front-running by bots. "Sponsored" means a partner covers the gas fees on behalf of the user.
]

- *Automatic fallback* between a node and its replica in most Atlas deployments.
- *Automatic fallback to RPC providers* when both local nodes (primary + replica in the same DC) are down.
- *Failover for Solana* #code[getBlock] combining our historical nodes with #extlink("https://www.helius.dev/", "Helius") archives.
- *Routing Solana queries* depending on request method.
- *Routing MEV-protected or sponsored transactions* to partner relays.
- *Load balancing* for BNB / Polygon pools of nodes.

All of this works *transparently* without modifying client applications.
