// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Lobster Datadog dashboard in CUE, bound to serverCatalog.metrics so renamed/removed OTel metrics fail `mise run vet`.
// @ref: @/polaris/kb/server/server.gen.cue
// @ref: $> mise run dashboards:datadog:copy lobster
package datadog

import (
	"strings"
	"ledger.com/lobster/polaris/kb/server"
)

// @invariant: Every metric referenced in this dashboard MUST exist in serverCatalog.metrics (generated from Scala Instruments).
// Renaming or removing a metric in Scala + running `mise run docs:gen` immediately fails `cue vet` here.
let M = {for m in server.serverCatalog.metrics {(m.name): m.name}}

// @invariant: Every catalog metric must appear in a Datadog metric query.
// Match the full metric name between the aggregator and the tag filter.
metricChecks: {
	[string]: true
	let Queries = strings.Join([
		for group in dashboards.lobster.groups
		for widget in group.widgets if widget.definition.requests != _|_
		for request in widget.definition.requests if request.queries != _|_
		for q in request.queries if q.data_source == "metrics" {q.query},
	], "\n")
	for name in M {
		"\(name): used in Lobster dashboard": strings.Contains(Queries, ":\(name){")
	}
}

// @what: Shared template-variable scopes matching Datadog tag prefixes.
let Base = "$instance_name,$datacenter"
let Remote = "\(Base),$remote_name"
let FrontendRemote = "\(Remote),$method,layer:frontend"
let Backend = "\(Remote),layer:backend"
let BackendRemote = "\(Remote),$method,layer:backend"

let Green = #Threshold & {palette: "white_on_green"}
let Yellow = #Threshold & {palette: "white_on_yellow"}
let Red = #Threshold & {palette: "white_on_red"}

dashboards: lobster: #Dashboard & {
	title:             "Lobster"
	description:       "JSON-RPC proxy observability: Golden Signals, Frontend traffic & payload sizes, Backend latency & HTTP pool, Cache & Store, Resilience, WebSockets, Monitors & WARN/ERROR logs. Source: lobster polaris/datadog/lobster.cue"
	default_timeframe: {type: "live", unit: "hour", value: 4}
	#humanize: {
		_header:   "Lobster Observability Dashboard"
		purpose:   "End-to-end operational view of Lobster JSON-RPC proxies across frontend, backend, cache, resilience, and WebSockets."
		firefight: "Start at Group 1 (Golden Signals) to classify the blast radius (traffic spike, error rate, latency, or health drop), then jump to the matching domain group."
	}
	template_variables: [
		{name: "instance_name", prefix: "instance_name"},
		{name: "datacenter", prefix: "datacenter"},
		{name: "layer", prefix: "layer", available_values: ["frontend", "backend"]},
		{name: "remote_name", prefix: "remote.name"},
		{name: "method", prefix: "method"},
		{name: "user_agent_name", prefix: "user_agent.name"},
	]
	template_variable_presets: [
		{
			name:               "Frontend only"
			template_variables: [{name: "layer", values: ["frontend"]}]
		},
		{
			name:               "Backend only"
			template_variables: [{name: "layer", values: ["backend"]}]
		},
	]
	tags: ["team:backend-blockchain"]

	groups: [
		{
			title: "1. Overview — Golden Signals"
			color: "blue"
			grid:  {w: 6, h: 3}
			#humanize: {
				_header:   "Group 1: Golden Signals"
				purpose:   "At-a-glance triage strip: traffic, success rate, p95 latency, cache efficiency, remote health, and WS clients."
				firefight: "Any red/yellow KPI tells you which group below to open first."
			}
			panels: [
				#Value & {
					title: "Incoming RPS"
					queries: query1: "sum:\(M.lobster_incoming_request_number){\(Remote),layer:frontend,$user_agent_name}.as_rate()"
					aggregator: "avg"
					unit:       #RequestsPerSec
					precision:  1
					layout:     {x: 0, y: 0, width: 2, height: 2}
					#humanize: {
						_header:    "Incoming Frontend RPS"
						purpose:    "Total frontend request rate (HTTP & WebSocket JSON-RPC, after oversized-batch rejection)."
						firefight:  "Sudden spike = traffic surge or client retry storm; sudden drop to 0 = ingress/LB outage or caller cut off."
						check_next: "Top Callers by User-Agent & Method Volume Change vs 1 Day Ago."
					}
				},
				#Value & {
					title: "Frontend RPC Success %"
					queries: {
						ok:    "sum:\(M.lobster_remote_request_number){\(FrontendRemote),success:true}.as_count()"
						total: "sum:\(M.lobster_remote_request_number){\(FrontendRemote)}.as_count()"
					}
					formula:    "100 * default_zero(ok) / total"
					aggregator: "sum"
					unit:       #Percent
					precision:  2
					thresholds: [
						Green & {comparator: ">=", value: 99.5},
						Yellow & {comparator: ">=", value: 98},
						Red & {comparator: "<", value: 98},
					]
					layout: {x: 2, y: 0, width: 2, height: 2}
					#humanize: {
						_header:    "Frontend RPC Success %"
						purpose:    "Percentage of frontend JSON-RPC calls returning a non-error response."
						firefight:  "Below 99.5% means callers are seeing RPC failures or upstream outages. Check whether it is one method, one remote, or all traffic."
						check_next: "RPC Breakdown Sunburst, Remote Summary Table, and WARN/ERROR Logs."
					}
				},
				#Value & {
					title: "p95 Request Latency"
					queries: query1: "p95:\(M.lobster_remote_batch_duration){\(Remote),layer:frontend}"
					aggregator: "percentile"
					unit:       #Millis
					precision:  0
					thresholds: [
						Green & {comparator: "<=", value: 250},
						Yellow & {comparator: "<=", value: 1000},
						Red & {comparator: ">", value: 1000},
					]
					layout: {x: 4, y: 0, width: 2, height: 2}
					#humanize: {
						_header:    "p95 Request Round-Trip Latency"
						purpose:    "95th percentile end-to-end HTTP request round-trip duration (single RPC call or JSON-RPC batch) across selected remotes."
						firefight:  "High p95 with normal TTFB = large response payloads or slow body streaming; high p95 with high TTFB = slow upstream node."
						check_next: "Request Round-Trip Duration vs HTTP TTFB."
					}
				},
				#Value & {
					title: "Cache Hit Rate"
					queries: {
						served: "sum:\(M.lobster_remote_cache_hit_number){\(Remote),$method,outcome IN (hit,coalesced)}.as_count()"
						total:  "sum:\(M.lobster_remote_cache_hit_number){\(Remote),$method}.as_count()"
					}
					formula:    "100 * default_zero(served) / total"
					aggregator: "sum"
					unit:       #Percent
					precision:  1
					thresholds: [
						Green & {comparator: ">=", value: 50},
						Yellow & {comparator: ">=", value: 20},
						Red & {comparator: "<", value: 20},
					]
					layout: {x: 6, y: 0, width: 2, height: 2}
					#humanize: {
						_header:    "Cache Hit Rate %"
						purpose:    "Share of Cache lookups that a store or an in-flight request serves without an additional upstream call."
						firefight:  "Sudden drop amplifies upstream load and latency. Usually caused by cache thrashing (evictions), pod restart, or a new uncacheable query pattern."
						check_next: "Cache Hit Rate (%) by Method."
					}
				},
				#Value & {
					title: "Min Remote Health"
					queries: query1: "min:\(M.lobster_remote_health){\(Remote),$layer}"
					aggregator: "last"
					precision:  0
					thresholds: [
						Green & {comparator: ">=", value: 1},
						Red & {comparator: "<", value: 1},
					]
					layout: {x: 8, y: 0, width: 2, height: 2}
					#humanize: {
						_header:    "Minimum Remote Health (0/1)"
						purpose:    "Shows 0 as soon as any remote in scope fails its health check."
						firefight:  "Red (0) means at least one upstream backend is marked unhealthy and traffic is failing over or degraded."
						check_next: "Remote Health Status & Remote Summary Table."
					}
				},
				#Value & {
					title: "Connected WS Clients"
					queries: query1: "sum:\(M.lobster_ws_clients){\(Base),$user_agent_name}"
					aggregator: "last"
					precision:  0
					layout:     {x: 10, y: 0, width: 2, height: 2}
					#humanize: {
						_header:    "Connected WebSocket Clients"
						purpose:    "Current count of open WebSocket client connections."
						firefight:  "Sharp drop = pod restart, upstream WS disconnect, or network blip; runaway climb = clients reconnecting without closing old sockets."
						check_next: "Group 6 (WebSocket) duration & close_reason."
					}
				},
				#Timeseries & {
					title: "Request Handling Breakdown (Upstream / Cache / Coalesce / Rejected)"
					queries: {
						upstream:     "sum:\(M.lobster_remote_request_number){\(BackendRemote)}.as_rate()"
						cache_hit:    "sum:\(M.lobster_remote_cache_hit_number){\(Remote),$method,outcome:hit}.as_rate()"
						coalesced:    "sum:\(M.lobster_remote_cache_hit_number){\(Remote),$method,outcome:coalesced}.as_rate()"
						backpressure: "sum:\(M.lobster_backpressure_rejected_number){\(Remote),$method}.as_rate()"
						oversized:    "sum:\(M.lobster_incoming_batch_rejected_number){\(Base),$method}.as_rate()"
					}
					formulas: [
						{formula: "default_zero(upstream)", alias: "upstream"},
						{formula: "default_zero(cache_hit)", alias: "cache hit"},
						{formula: "default_zero(coalesced)", alias: "coalesced"},
						{formula: "default_zero(backpressure)", alias: "backpressure (429)"},
						{formula: "default_zero(oversized)", alias: "oversized batch"},
					]
					display: "area"
					palette: "dog_classic"
					unit:    #RequestsPerSec
					layout:  {x: 0, y: 2, width: 6, height: 3}
					#humanize: {
						_header:    "Request Handling Breakdown"
						purpose:    "Stacked RPS split across backend attempts (`layer:backend`, including failover/retries), Cache hits, Coalesce deduplications, and rejections (Backpressure 429 / oversized batch)."
						firefight:  "Shows at a glance whether a spike is hitting upstream nodes, being absorbed by Cache/Coalesce, or getting shed by protective limits."
						check_next: "Group 4 (Cache & Store) or Group 5 (Resilience)."
					}
				},
				#Timeseries & {
					title: "Frontend RPC Outcomes — Success vs Failure"
					queries: {
						ok: "sum:\(M.lobster_remote_request_number){\(FrontendRemote),success:true} by {instance_name,datacenter}.as_count()"
					}
					formulas: [{formula: "ok", alias: "success"}]
					display:  "bars"
					palette:  "green"
					extra_requests: [
						{
							queries: {
								fail: "sum:\(M.lobster_remote_request_number){\(FrontendRemote),success:false} by {instance_name,datacenter}.as_count()"
							}
							formulas: [{formula: "fail", alias: "error"}]
							display:  "bars"
							palette:  "warm"
						},
					]
					layout: {x: 6, y: 2, width: 6, height: 3}
					#humanize: {
						_header:    "Frontend RPC Outcomes Over Time"
						purpose:    "Absolute volume of succeeded vs failed frontend JSON-RPC calls."
						firefight:  "Pinpoints the exact minute errors started — correlate timestamp with deploys, upstream outages, or traffic spikes."
						check_next: "Remote Summary Table & Lobster WARN/ERROR Logs."
					}
				},
			]
		},
		{
			title: "2. Frontend — Traffic, Callers & Payload Size"
			color: "purple"
			grid:  {w: 6, h: 3}
			#humanize: {
				_header:   "Group 2: Frontend Traffic & Payloads"
				purpose:   "Identifies who is calling Lobster, which RPC methods dominate, how large responses are, and whether batches are rejected."
				firefight: "Use during load spikes, OOMs, or bandwidth saturation to find the offending caller or method."
			}
			panels: [
				#Toplist & {
					title:   "Top RPC Methods (Frontend)"
					query:   "sum:\(M.lobster_remote_request_number){\(FrontendRemote)} by {method}.as_count()"
					limit:   15
					palette: "purple"
					layout:  {x: 0, y: 0, width: 4, height: 3}
					#humanize: {
						_header:    "Top RPC Methods"
						purpose:    "Ranks the highest-volume JSON-RPC methods on the frontend."
						firefight:  "Quickly spots a single method flooding the proxy or dominating upstream quota."
						check_next: "Method Volume Change vs 1 Day Ago & Response Size per Method."
					}
				},
				#Toplist & {
					title:   "Top Callers by User-Agent"
					query:   "sum:\(M.lobster_incoming_request_number){\(Remote),layer:frontend,$user_agent_name} by {user_agent.name}.as_count()"
					limit:   15
					palette: "cool"
					layout:  {x: 4, y: 0, width: 4, height: 3}
					#humanize: {
						_header:    "Top Callers by User-Agent"
						purpose:    "Breaks down incoming HTTP requests by configured `userAgents` classification."
						firefight:  "Identifies which downstream service or client is causing a traffic surge or retry storm."
						check_next: "Filter `$user_agent_name` template variable to isolate that caller."
					}
				},
				#Sunburst & {
					title:  "RPC Breakdown (Remote -> Method -> Success)"
					query:  "sum:\(M.lobster_remote_request_number){\(FrontendRemote)} by {remote.name,method,success}.as_count()"
					layout: {x: 8, y: 0, width: 4, height: 3}
					#humanize: {
						_header:    "RPC Breakdown Sunburst"
						purpose:    "Hierarchical share of traffic across `remote.name`, `method`, and `success`."
						firefight:  "Click any slice to see whether errors are isolated to one remote or one method across all remotes."
						check_next: "Remote Summary Table."
					}
				},
				#Table & {
					title: "Response Size per Method (p50 / p95 / p99)"
					queries: {
						p50_sz: {query: "p50:\(M.lobster_remote_response_bytes){\(Remote),$method} by {method}", aggregator: "percentile"}
						p95_sz: {query: "p95:\(M.lobster_remote_response_bytes){\(Remote),$method} by {method}", aggregator: "percentile"}
						p99_sz: {query: "p99:\(M.lobster_remote_response_bytes){\(Remote),$method} by {method}", aggregator: "percentile"}
					}
					columns: [
						{formula: "p50_sz", alias: "p50", number_format: unit: #Bytes},
						{formula: "p95_sz", alias: "p95", cell_display_mode: "bar", number_format: unit: #Bytes},
						{formula: "p99_sz", alias: "p99", number_format: unit: #Bytes},
					]
					sort_by: 1
					limit:   25
					layout:  {x: 0, y: 3, width: 6, height: 3}
					#humanize: {
						_header:    "Response Size Percentiles per Method"
						purpose:    "Ranked table of p50/p95/p99 JSON-RPC payload sizes per method to size `maxBytes` of `Memory` and streaming buffers."
						firefight:  "Multi-MiB p95/p99 methods explain heap pressure, GC pauses, and slow tail latency."
						check_next: "Response Bandwidth — Top 5 Methods."
					}
				},
				#Timeseries & {
					title: "Response Bandwidth — Top 5 Methods (bytes/s)"
					queries: query1: "top(sum:\(M.lobster_remote_response_bytes){\(Remote),$method} by {method}.as_rate(), 5, 'mean', 'desc')"
					formulas:    [{formula: "query1", alias: "bytes/s"}]
					unit:        #BytesPerSec
					show_legend: true
					layout:      {x: 6, y: 3, width: 6, height: 3}
					#humanize: {
						_header:    "Response Egress Bandwidth (Top 5 Methods)"
						purpose:    "Top 5 JSON-RPC methods by aggregate response throughput in bytes/s."
						firefight:  "Pinpoints which method is saturating NIC/egress bandwidth or memory allocation rate (high RPS x medium payload)."
						check_next: "Response Size per Method table & Top RPC Methods."
					}
				},
				#Change & {
					title:         "Method Volume Change vs 1 Day Ago"
					query:         "sum:\(M.lobster_remote_request_number){\(FrontendRemote)} by {method}.as_count()"
					compare_to:    "day_before"
					change_type:   "absolute"
					increase_good: true
					layout:        {x: 0, y: 6, width: 4, height: 3}
					#humanize: {
						_header:    "Method Volume Change (DoD, absolute)"
						purpose:    "Compares current per-method RPC call volume against the same window 24h earlier (absolute delta, avoids low-volume % noise)."
						firefight:  "Immediately highlights a newly deployed client loop or broken caller that spiked a specific method."
						check_next: "Top Callers by User-Agent."
					}
				},
				#Timeseries & {
					title: "Avg Batch Size (RPC calls / HTTP req)"
					queries: {
						reqs:    "sum:\(M.lobster_remote_request_number){\(Remote),$layer} by {remote.name}.as_count()"
						batches: "sum:\(M.lobster_remote_batch_number){\(Remote),$layer} by {remote.name}.as_count()"
					}
					formulas: [{formula: "reqs / batches", alias: "calls / HTTP req"}]
					yaxis:    {include_zero: true, label: "calls / HTTP req"}
					layout:   {x: 4, y: 6, width: 4, height: 3}
					#humanize: {
						_header:    "Avg JSON-RPC Calls per HTTP Request"
						purpose:    "Average number of JSON-RPC calls packed into each HTTP request per remote (1 = unbatched, >1 = JSON-RPC batching)."
						firefight:  "A sudden drop to 1 means batching broke (more HTTP overhead & pool pressure); a sudden jump risks hitting `maxIncomingBatchSize` or upstream timeouts."
						check_next: "Rejected Oversized Incoming Batches."
					}
				},
				#Timeseries & {
					title: "Rejected Oversized Incoming Batches (calls)"
					queries: query1: "sum:\(M.lobster_incoming_batch_rejected_number){\(Base),$method,$user_agent_name} by {method,user_agent.name,datacenter,instance_name}.as_count()"
					formulas: [{formula: "query1", alias: "rejected calls"}]
					display:  "bars"
					palette:  "warm"
					layout:   {x: 8, y: 6, width: 4, height: 3}
					#humanize: {
						_header:    "Oversized Incoming Batches Rejected"
						purpose:    "Counts JSON-RPC calls rejected because the incoming batch exceeded `maxIncomingBatchSize`."
						firefight:  "Non-zero means a caller is sending batches larger than Lobster allows and getting rejected before routing."
						check_next: "Check `user_agent.name` tag to identify the caller and review `maxIncomingBatchSize`."
					}
				},
			]
		},
		{
			title: "3. Backend — Traffic, Latency & Errors"
			color: "orange"
			grid:  {w: 6, h: 3}
			#humanize: {
				_header:   "Group 3: Backend Traffic, Latency & Errors"
				purpose:   "Tracks upstream request volume per provider and isolates node performance, error rates, and HTTP TTFB per remote."
				firefight: "Use to monitor provider request counts over time or when p95 latency climbs, timeouts appear, or one upstream node degrades."
			}
			panels: [
				#Table & {
					title: "Remote Summary (Health, Volume, Error %, Latency p50/p95/p99, TTFB p95)"
					queries: {
						health: {query: "min:\(M.lobster_remote_health){\(Backend)} by {remote.name,instance_name}", aggregator: "last"}
						calls:  {query: "sum:\(M.lobster_remote_request_number){\(BackendRemote)} by {remote.name,instance_name}.as_count()", aggregator: "sum"}
						failed: {query: "sum:\(M.lobster_remote_request_number){\(BackendRemote),success:false} by {remote.name,instance_name}.as_count()", aggregator: "sum"}
						p50_ms: {query: "p50:\(M.lobster_remote_batch_duration){\(Backend)} by {remote.name,instance_name}", aggregator: "percentile"}
						p95_ms: {query: "p95:\(M.lobster_remote_batch_duration){\(Backend)} by {remote.name,instance_name}", aggregator: "percentile"}
						p99_ms: {query: "p99:\(M.lobster_remote_batch_duration){\(Backend)} by {remote.name,instance_name}", aggregator: "percentile"}
						ttfb:   {query: "p95:\(M.lobster_remote_http_ttfb){\(Remote)} by {remote.name,instance_name}", aggregator: "percentile"}
					}
					columns: [
						{
							formula: "health"
							alias:   "health"
							conditional_formats: [
								Green & {comparator: ">=", value: 1},
								Red & {comparator: "<", value: 1},
							]
						},
						{formula: "calls", alias: "RPC calls", cell_display_mode: "bar"},
						{
							formula: "100 * default_zero(failed) / calls"
							alias:   "error %"
							number_format: unit: #Percent
							conditional_formats: [
								Red & {comparator: ">=", value: 5},
								Yellow & {comparator: ">=", value: 1},
								Green & {comparator: "<", value: 1},
							]
						},
						{formula: "p50_ms", alias: "p50 (ms)", number_format: unit: #Millis},
						{formula: "p95_ms", alias: "p95 (ms)", cell_display_mode: "bar", number_format: unit: #Millis},
						{formula: "p99_ms", alias: "p99 (ms)", number_format: unit: #Millis},
						{formula: "ttfb", alias: "p95 TTFB (ms)", number_format: unit: #Millis},
					]
					sort_by: 1
					layout:  {x: 0, y: 0, width: 12, height: 3}
					#humanize: {
						_header:    "Per-Remote Health & Performance Table"
						purpose:    "Side-by-side comparison of every backend remote: health, volume, error %, p50/p95/p99 latency, and p95 TTFB."
						firefight:  "Instantly pinpoints a single bad upstream node in a LoadBalancer or Failover pool."
						check_next: "Filter `$remote_name` to that node and inspect TTFB + WARN/ERROR Logs."
					}
				},
				#Timeseries & {
					title: "Backend RPC Requests Sent to Provider (count)"
					queries: query1: "sum:\(M.lobster_remote_request_number){\(BackendRemote)} by {remote.name}.as_count()"
					formulas: [{formula: "query1", alias: "RPC calls"}]
					display:  "bars"
					palette:  "dog_classic"
					layout:   {x: 0, y: 3, width: 6, height: 3}
					#humanize: {
						_header:    "Backend RPC Requests Sent to Provider Over Time"
						purpose:    "Total JSON-RPC calls sent to each backend provider over time (both succeeded and failed, regardless of outcome)."
						firefight:  "Tracks upstream provider consumption and quota burn over time, or verifies traffic shifts during failover and load-balancer changes."
						check_next: "Backend RPC Methods by Provider & Remote Summary Table."
					}
				},
				#Table & {
					title: "Backend RPC Methods by Provider"
					queries: {
						calls: {query: "sum:\(M.lobster_remote_request_number){\(BackendRemote)} by {remote.name,method}.as_count()", aggregator: "sum"}
					}
					columns: [
						{formula: "calls", alias: "RPC calls", cell_display_mode: "bar"},
					]
					sort_by: 0
					limit:   50
					layout:  {x: 6, y: 3, width: 6, height: 3}
					#humanize: {
						_header:    "Backend RPC Methods Sent to Each Provider"
						purpose:    "Breakdown of JSON-RPC methods sent to each backend provider (total calls regardless of outcome), ranked by volume."
						firefight:  "Shows which RPC methods drive traffic to each provider, e.g. verifying Switch method routing or spotting costly methods hitting a paid provider."
						check_next: "Backend RPC Requests Sent to Provider & Remote Summary Table."
					}
				},
				#Timeseries & {
					title: "Request Round-Trip Duration — p95 by Remote (ms)"
					queries: query1: "top(p95:\(M.lobster_remote_batch_duration){\(Backend)} by {remote.name}, 8, 'mean', 'desc')"
					formulas: [{formula: "query1", alias: "p95"}]
					unit:     #Millis
					layout:   {x: 0, y: 6, width: 4, height: 3}
					#humanize: {
						_header:    "Request Round-Trip Duration (p95 by Remote)"
						purpose:    "p95 HTTP round-trip time over time (1 clean curve per remote, top 8 slowest)."
						firefight:  "Compare with HTTP TTFB: if round-trip duration >> TTFB, time is spent streaming/parsing huge bodies; if round-trip ≈ TTFB, the upstream node is the bottleneck."
						check_next: "HTTP TTFB to Remote & Response Size per Method."
					}
				},
				#Timeseries & {
					title: "HTTP TTFB to Remote — p95 by Remote (ms)"
					queries: query1: "top(p95:\(M.lobster_remote_http_ttfb){\(Remote)} by {remote.name}, 8, 'mean', 'desc')"
					formulas: [{formula: "query1", alias: "p95 TTFB"}]
					unit:     #Millis
					layout:   {x: 4, y: 6, width: 4, height: 3}
					#humanize: {
						_header:    "HTTP Time-To-First-Byte (p95 by Remote)"
						purpose:    "p95 time from request dispatch to HTTP response headers received over time (1 clean curve per remote, top 8 slowest)."
						firefight:  "Spikes here mean the upstream blockchain node is overloaded or network latency increased."
						check_next: "Remote Summary Table & WARN/ERROR Logs."
					}
				},
				#Timeseries & {
					title: "HTTP In-Flight Connections by Remote"
					queries: query1: "sum:\(M.lobster_remote_http_inflight){\(Remote)} by {remote.name,instance_name}"
					formulas: [{formula: "query1", alias: "in-flight"}]
					palette:  "orange"
					layout:   {x: 8, y: 6, width: 4, height: 3}
					#humanize: {
						_header:    "HTTP In-Flight Checked-Out Connections"
						purpose:    "Active `client.run` connections currently checked out per remote."
						firefight:  "A floor ratcheting upward at low traffic signals leaked HTTP connections or unreleased permits; spikes mean slow upstream responses piling up."
						check_next: "Request Round-Trip Duration & HTTP TTFB."
					}
				},
			]
		},
		{
			title: "4. Cache & Store"
			color: "green"
			grid:  {w: 6, h: 3}
			#humanize: {
				_header:   "Group 4: Cache & Store"
				purpose:   "Compare Cache offload with Store operations, latency, and the PostgreSQL write budget. The remote filter uses each component's own name."
				firefight: "Check here when upstream load spikes unexpectedly without a matching frontend RPS increase."
			}
			panels: [
				#Timeseries & {
					title:  "Cache Offload Rate (%) by Remote"
					layout: {x: 0, y: 0, width: 6, height: 3}
					queries: {
						served: "sum:\(M.lobster_remote_cache_hit_number){\(Remote),$method,outcome IN (hit,coalesced)} by {instance_name,datacenter,remote.name}.as_count()"
						total:  "sum:\(M.lobster_remote_cache_hit_number){\(Remote),$method} by {instance_name,datacenter,remote.name}.as_count()"
					}
					formulas: [{formula: "100 * default_zero(served) / total", alias: "offload %"}]
					unit:     #Percent
					palette:  "green"
					yaxis:    {include_zero: true, max: "100"}
					markers:  [{label: "50% target", value: "y = 50", display_type: "ok dashed"}]
					#humanize: {
						_header:    "Cache Offload Rate % by Remote"
						purpose:    "Percentage of Cache lookups that a store or an in-flight request serves without an additional upstream call."
						firefight:  "A sudden drop sends all missed traffic to upstream nodes. Usually caused by a pod restart, TTL expiry, or a new uncacheable query pattern."
						check_next: "Cache Offload Rate (%) by Method."
					}
				},
				#Timeseries & {
					title:  "Cache Offload Rate (%) by Method"
					layout: {x: 6, y: 0, width: 6, height: 3}
					queries: {
						served: "sum:\(M.lobster_remote_cache_hit_number){\(Remote),$method,outcome IN (hit,coalesced)} by {method,remote.name}.as_count()"
						total:  "sum:\(M.lobster_remote_cache_hit_number){\(Remote),$method} by {method,remote.name}.as_count()"
					}
					formulas:    [{formula: "100 * default_zero(served) / total", alias: "offload %"}]
					unit:        #Percent
					palette:     "green"
					yaxis:       {include_zero: true, max: "100"}
					show_legend: false
					#humanize: {
						_header:    "Cache Offload Rate % by Method"
						purpose:    "Per-method percentage of Cache lookups absorbed without hitting upstream (cache hit + in-flight coalescing)."
						firefight:  "A low offload % on a supposedly cacheable method points to high-cardinality params, too-short TTL, or oversized responses larger than the store accepts."
						check_next: "Response Size per Method."
					}
				},
				#Timeseries & {
					title: "Store Operations per Second by Outcome"
					queries: query1: "sum:\(M.lobster_store_operation_number){\(Remote),$method} by {remote.name,strategy,operation,outcome}.as_rate()"
					layout: {x: 0, y: 3, width: 4, height: 3}
					#humanize: {
						_header:    "Store Operations"
						purpose:    "Counts each distinct lookup key per batch and each completed write attempt. Includes direct reads."
						firefight:  "Group errors and skipped operations by reason. Check for timeouts, busy slots (concurrency), and write limits (capacity)."
						check_next: "Store Latency and PostgreSQL Pending Write Bytes."
					}
				},
				#Timeseries & {
					title: "Store Latency — p95 by Operation (ms)"
					queries: query1: "p95:\(M.lobster_store_operation_duration){\(Remote)} by {remote.name,strategy,operation}"
					formulas: [{formula: "query1 * 1000", alias: "p95"}]
					unit:     #Millis
					layout:   {x: 4, y: 3, width: 4, height: 3}
					#humanize: {
						_header:    "Store Latency"
						purpose:    "Shows latency per key across all methods. PostgreSQL write latency includes time in the queue and the wait for a connection."
						firefight:  "If write latency increases, check how much of the write budget is in use."
						check_next: "PostgreSQL Pending Write Bytes."
					}
				},
				#Timeseries & {
					title: "PostgreSQL Pending Write Bytes — Max per Store"
					queries: query1: "max:\(M.lobster_store_postgresql_pending_bytes){\(Remote)} by {remote.name,network,instance_name}"
					unit:    #Bytes
					markers: [{label: "64 MiB budget", value: "y = 67108864", display_type: "error dashed"}]
					layout:  {x: 8, y: 3, width: 4, height: 3}
					#humanize: {
						_header:    "PostgreSQL Pending Write Bytes"
						purpose:    "Shows the largest reservation for queued and active writes across processes. Each process has a 64 MiB budget per store."
						firefight:  "Near the limit, check for skipped writes with reason:capacity."
						check_next: "Store Operations per Second by Outcome."
					}
				},
			]
		},
		{
			title: "5. Resilience — Health, Outlier Detection & Backpressure"
			color: "yellow"
			grid:  {w: 6, h: 3}
			#humanize: {
				_header:   "Group 5: Resilience & Protection"
				purpose:   "Shows active protective actions: health check failures, Envoy-style outlier ejections, and rate-limit backpressure."
				firefight: "Check here when callers see HTTP 429s, sudden failover, or uneven load across backends."
			}
			panels: [
				#Timeseries & {
					title: "Remote Health Status (0 = unhealthy, 1 = healthy)"
					queries: query1: "min:\(M.lobster_remote_health){\(Remote),$layer} by {remote.name,host.name,datacenter,instance_name}"
					formulas: [{formula: "query1", alias: "health"}]
					yaxis:    {include_zero: true, max: "1.1"}
					markers:  [{label: "healthy", value: "y = 1", display_type: "ok dashed"}]
					#humanize: {
						_header:    "Remote Health Timeline"
						purpose:    "Tracks periodic/passive health state per remote (`1` = healthy, `0` = unhealthy)."
						firefight:  "Flapping between 0 and 1 indicates an unstable upstream node or overly aggressive health-check timeout; flat 0 = node is down."
						check_next: "Outlier Detection Ejections & Lobster WARN/ERROR Logs."
					}
				},
				#Timeseries & {
					title: "Outlier Detection Ejections"
					queries: query1: "sum:\(M.lobster_outlier_detection_ejections_number){\(Remote)} by {remote.name,datacenter,instance_name}.as_count()"
					formulas: [{formula: "query1", alias: "ejections"}]
					display:  "bars"
					palette:  "warm"
					#humanize: {
						_header:    "Outlier Detection Ejections"
						purpose:    "Counts how many times OutlierDetection temporarily ejected an unhealthy backend from the pool."
						firefight:  "Repeated ejections on one remote confirm it is returning consecutive 5xx/transport errors; ejections across ALL remotes mean a network or provider-wide outage."
						check_next: "Remote Health Timeline & Lobster WARN/ERROR Logs."
					}
				},
				#Timeseries & {
					title: "Backpressure Rejected Calls"
					queries: query1: "sum:\(M.lobster_backpressure_rejected_number){\(Remote),$method} by {remote.name,method,datacenter,instance_name}.as_count()"
					formulas: [{formula: "query1", alias: "rejected"}]
					display:  "bars"
					palette:  "orange"
					#humanize: {
						_header:    "Backpressure Rejected Calls (HTTP 429 / -32005)"
						purpose:    "JSON-RPC calls rejected by a Backpressure token bucket before reaching upstream."
						firefight:  "Non-zero means callers are receiving 429 / RateLimitExhausted because a paid provider quota or rate limit was hit."
						check_next: "Backpressure Available Tokens & Top Callers by User-Agent."
					}
				},
				#Timeseries & {
					title: "Backpressure Available Tokens"
					queries: query1: "min:\(M.lobster_backpressure_tokens_available){\(Remote)} by {remote.name,datacenter,instance_name}"
					formulas: [{formula: "query1", alias: "tokens"}]
					palette:  "cool"
					#humanize: {
						_header:    "Backpressure Token Bucket Headroom"
						purpose:    "Remaining tokens in each Backpressure bucket."
						firefight:  "Approaching 0 is an early warning before 429 rejections start; check the slope to estimate time until quota exhaustion vs next refresh window."
						check_next: "Backpressure Rejected Calls."
					}
				},
				#Timeseries & {
					title: "HTTP Mirror Outcomes"
					queries: query1: "sum:\(M.lobster_mirror_request_number){\(Remote)} by {remote.name,outcome}.as_count()"
					formulas: [{formula: "query1", alias: "requests or batches"}]
					display:  "bars"
					#humanize: {
						_header:    "HTTP Mirror Outcomes"
						purpose:    "Count each request or batch once. Drained responses can include JSON-RPC errors."
						firefight:  "Unhealthy and saturated count skipped copies. Check failed and timeout counts before comparing backends."
						check_next: "Remote Health Timeline and Backend Latency."
					}
				},
			]
		},
		{
			title: "6. WebSocket"
			color: "purple"
			grid:  {w: 4, h: 3}
			#humanize: {
				_header:   "Group 6: WebSocket Subscriptions"
				purpose:   "Monitors live WebSocket clients, connection stability, and subscription notification volume."
				firefight: "Use when clients report dropped subscriptions, reconnect storms, or missed blockchain notifications."
			}
			panels: [
				#Timeseries & {
					title: "Connected WebSocket Clients"
					queries: query1: "sum:\(M.lobster_ws_clients){\(Base),$user_agent_name} by {user_agent.name,datacenter,instance_name}"
					formulas: [{formula: "query1", alias: "clients"}]
					display:  "area"
					palette:  "purple"
					#humanize: {
						_header:    "Connected WS Clients by User-Agent"
						purpose:    "Active WebSocket client count broken down by caller."
						firefight:  "Sawtooth pattern = reconnect loop; sudden drop to 0 = WS frontend/upstream disruption."
						check_next: "WS Connection Duration (`close_reason`)."
					}
				},
				#Timeseries & {
					title: "WS Connection Duration — avg & max (s)"
					queries: {
						avg_s: "avg:\(M.lobster_ws_connection_duration){\(Base),$user_agent_name} by {user_agent.name,close_reason}"
						max_s: "max:\(M.lobster_ws_connection_duration){\(Base),$user_agent_name} by {user_agent.name,close_reason}"
					}
					formulas: [
						{formula: "avg_s", alias: "avg"},
						{formula: "max_s", alias: "max"},
					]
					unit: #Seconds
					#humanize: {
						_header:    "WS Connection Lifespan by Close Reason"
						purpose:    "Duration of closed WebSocket connections grouped by `user_agent.name` and `close_reason`."
						firefight:  "Very short durations (<10s) indicate handshake/auth failures, slow-consumer kicks, or upstream disconnects."
						check_next: "Lobster WARN/ERROR Logs."
					}
				},
				#Timeseries & {
					title: "WS Notifications per Connection — avg & max"
					queries: {
						avg_n: "avg:\(M.lobster_ws_connection_notifications){\(Base),$user_agent_name} by {user_agent.name,close_reason}"
						max_n: "max:\(M.lobster_ws_connection_notifications){\(Base),$user_agent_name} by {user_agent.name,close_reason}"
					}
					formulas: [
						{formula: "avg_n", alias: "avg"},
						{formula: "max_n", alias: "max"},
					]
					palette: "cool"
					#humanize: {
						_header:    "WS Notifications Delivered per Connection"
						purpose:    "Count of subscription notifications pushed to a client before disconnect."
						firefight:  "Zero notifications on long-lived connections means subscriptions are silently stalled (upstream not pushing events)."
						check_next: "Connected WS Clients & Upstream Health."
					}
				},
			]
		},
		{
			title: "7. Monitors & Logs"
			color: "gray"
			grid:  {w: 12, h: 4}
			#humanize: {
				_header:   "Group 7: Alerts & Diagnostic Logs"
				purpose:   "Surfaces firing Datadog monitors alongside structured Lobster WARN/ERROR logs."
				firefight: "Once metrics pinpoint the time window and remote/method, read the exact error messages and stack traces here."
			}
			panels: [
				#MonitorSummary & {
					title:  "Lobster Monitors"
					query:  "lobster"
					layout: {x: 0, y: 0, width: 4, height: 4}
					#humanize: {
						_header:    "Active Lobster Monitors"
						purpose:    "Live status of all Datadog monitors matching `lobster`."
						firefight:  "Shows which alerts are currently firing or warning and when they last triggered."
						check_next: "Click any alerting monitor to inspect its evaluation graph and runbook."
					}
				},
				#LogStream & {
					title:  "Lobster WARN & ERROR Logs"
					query:  "service:*lobster* kube_app_instance:$instance_name.value $datacenter status:(warn OR error)"
					layout: {x: 4, y: 0, width: 8, height: 4}
					#humanize: {
						_header:    "Lobster WARN & ERROR Log Stream"
						purpose:    "Real-time stream of warning and error logs (including configured RPC error logs and upstream exceptions)."
						firefight:  "Gives the exact upstream HTTP status, JSON-RPC error code, or exception class behind any metric spike."
						check_next: "Click into Log Explorer to filter by `method`, `remote.name`, or `error.class`."
					}
				},
			]
		},
	]
}
