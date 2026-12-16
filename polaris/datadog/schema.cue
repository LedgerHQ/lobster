// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

// @what: Complete Datadog Dashboard API v1 CUE DSL. Authors write compact panel inputs; `out` is Datadog Dashboard JSON.
// @ref: https://docs.datadoghq.com/api/latest/dashboards/
// @ref: $> mise run dashboards:datadog:copy
package datadog

import "list"

dashboards: [string]~(Name,_): #Dashboard

// @what: The mise task exports one Datadog JSON document per dashboard.
rendered: {for n, d in dashboards {
	(n): d.out
}}

// ---------------------------------------------------------------------------
// Shared primitives
// ---------------------------------------------------------------------------

#Layout: {
	x:           int & >=0 & <=11
	y:           int & >=0
	width:       int & >=1 & <=12
	height:      int & >=1
	_withinGrid: true & (x+width <= 12)
}

#Palette: *"dog_classic" | "cool" | "warm" | "purple" | "orange" | "green" | "grey" | "datadog16" | "datadog32" | "semantic" | "classic" | "dog_classic_area" | "cool_line" | "warm_line" | "purple_line" | "orange_line" | "green_line" | "grey_line"

#Aggregator: "avg" | "last" | "max" | "min" | "sum" | "percentile"

#LiveSpan: "1m" | "5m" | "10m" | "15m" | "30m" | "1h" | "4h" | "1d" | "2d" | "1w" | "1mo" | "3mo" | "6mo" | "week_to_date" | "month_to_date" | "1y" | "alert"

#WidgetTime: {
	live_span: #LiveSpan
} | {
	type: "fixed"
	from: int
	to:   int
}

#DefaultTimeframe: {
	type:  "live"
	unit:  "minute" | "hour" | "day" | "week" | "month"
	value: int & >=1
} | {
	type: "fixed"
	from: int
	to:   int
}

#Unit: {
	type:           "canonical_unit"
	unit_name?:     string
	per_unit_name?: string
}

#Bytes:          #Unit & {unit_name: "byte"}
#BinaryBytes:    #Unit & {unit_name: "bibyte"}
#BytesPerSec:    #Bytes & {per_unit_name: "second"}
#Percent:        #Unit & {unit_name: "percent"}
#Millis:         #Unit & {unit_name: "millisecond"}
#Seconds:        #Unit & {unit_name: "second"}
#Micros:         #Unit & {unit_name: "microsecond"}
#RequestsPerSec: #Unit & {unit_name: "request", per_unit_name: "second"}

#Axis: {
	include_zero?: *true | bool
	scale?:        *"linear" | "sqrt" | "log" | "pow"
	min?:          string
	max?:          string
	label?:        string
}

#Formula: {
	formula: string
	alias?:  string
	limit?: {
		count: int & >=1
		order: *"desc" | "asc"
	}
	cell_display_mode?: "number" | "bar"
	number_format?: unit: #Unit
	conditional_formats?: [...#Threshold]
	style?: {
		palette?:       #Palette
		palette_index?: int & >=0
	}
}

#Threshold: {
	comparator:       ">" | ">=" | "<" | "<="
	value:            number
	palette:          "white_on_green" | "white_on_yellow" | "white_on_red" | "green_on_white" | "yellow_on_white" | "red_on_white" | "custom_bg" | "custom_text"
	custom_bg_color?: string
	custom_fg_color?: string
	hide_value?:      bool
	image_url?:       string
	metric?:          string
	timeframe?:       string
}

#Marker: {
	label?:       string
	value:        string // e.g. "y = 90" or "0 < y < 100"
	display_type: *"error dashed" | "warning dashed" | "ok dashed" | "info dashed" | "error solid" | "warning solid" | "ok solid" | "info solid" | "error bold" | "warning bold" | "ok bold" | "info bold"
}

#EventOverlay: {
	q:              string
	tags_execution: *"and" | "or"
}

#CustomLink: {
	label?:          string
	link?:           string
	override_label?: string
	is_hidden?:      bool
}

#TimeseriesRequest: {
	queries: [string]: string
	formulas:       *[{formula: "query1"}] | [...#Formula]
	display:        *"line" | "bars" | "area"
	palette:        #Palette
	line_type:      *"solid" | "dashed" | "dotted"
	line_width:     *"normal" | "thin" | "thick"
	on_right_yaxis: *false | bool
	unit:           *null | #Unit

	out: {
		"formulas": [for f in formulas {
			f
			if unit != null {
				number_format: *{"unit": unit} | _
			}
		}]
		"queries":       [for n, q in queries {name: n, data_source: "metrics", query: q}]
		response_format: "timeseries"
		style:           {order_by: "values", "palette": palette, "line_type": line_type, "line_width": line_width}
		display_type:    display
		if on_right_yaxis {"on_right_yaxis": true}
	}
}

// @what: Polaris display-protocol metadata for explaining a panel during incidents and debugging.
// @ref: https://github.com/LedgerHQ/polaris (cue-display-protocol: #humanize)
#PanelHumanize: {
	_header:     string
	purpose:     string
	firefight:   string
	check_next?: string
}

// @what: Anything a group or dashboard can hold. It has an `out` definition, an optional fixed layout, and optional Polaris #humanize metadata.
#Panel: {
	out:       {...}
	layout:    *null | #Layout
	#humanize: #PanelHumanize
	...
}

// ---------------------------------------------------------------------------
// Core Metrics & Analytics Widgets
// ---------------------------------------------------------------------------

#Timeseries: {
	title:       string
	description: *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	// @what: Shorthand primary request (query name -> Datadog metric query).
	queries: [string]: string
	formulas:       *[{formula: "query1"}] | [...#Formula]
	extra_requests: *[] | [...#TimeseriesRequest]
	unit:           *null | #Unit
	display:        *"line" | "bars" | "area"
	palette:        #Palette
	line_type:      *"solid" | "dashed" | "dotted"
	line_width:     *"normal" | "thin" | "thick"
	show_legend:    *true | bool
	legend_layout:  *"auto" | "horizontal" | "vertical"
	legend:         *["avg", "min", "max", "value"] | [...string]
	markers:        *[] | [...#Marker]
	events:         *[] | [...#EventOverlay]
	yaxis:          *null | #Axis
	right_yaxis:    *null | #Axis
	time:           *null | #WidgetTime
	custom_links:   *[] | [...#CustomLink]
	layout:         *null | #Layout
	#humanize:      #PanelHumanize

	let PrimaryReq = #TimeseriesRequest & {
		"queries":    queries
		"formulas":   formulas
		"display":    display
		"palette":    palette
		"line_type":  line_type
		"line_width": line_width
		"unit":       unit
	}

	out: {
		"description": description
		if yaxis != null {"yaxis": yaxis}
		if right_yaxis != null {"right_yaxis": right_yaxis}
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		if len(events) > 0 {"events": events}
		"title":         title
		title_size:      "16"
		title_align:     "left"
		"show_legend":   show_legend
		"legend_layout": legend_layout
		legend_columns:  legend
		type:            "timeseries"
		"markers":       markers
		requests: [
			PrimaryReq.out,
			for r in extra_requests {r.out},
		]
	}
}

#Value: {
	title:       string
	description: *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	queries: [string]: string
	formula:      *"query1" | string
	aggregator:   *"avg" | #Aggregator
	unit:         *null | #Unit
	custom_unit:  *null | string
	precision:    *0 | int
	autoscale:    *true | bool
	background:   *true | bool
	text_align:   *"left" | "center" | "right"
	thresholds:   *[] | [...#Threshold]
	time:         *null | #WidgetTime
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize

	out: {
		"description": description
		if time != null {"time": time}
		if custom_unit != null {"custom_unit": custom_unit}
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title":      title
		title_size:   "16"
		title_align:  "left"
		"text_align": text_align
		type:         "query_value"
		requests: [{
			formulas: [{
				"formula": formula
				if unit != null {number_format: "unit": unit}
			}]
			"queries":       [for n, q in queries {name: n, data_source: "metrics", query: q, "aggregator": aggregator}]
			response_format: "scalar"
			if len(thresholds) > 0 {conditional_formats: thresholds}
		}]
		"autoscale": autoscale
		"precision": precision
		if background {timeseries_background: {type: "area", yaxis: include_zero: true}}
	}
}

// @what: One row per tag group, one column per formula.
#Table: {
	title:       string
	description: *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	queries: [string]: {
		query:      string
		aggregator: *"last" | #Aggregator
	}
	columns: [...#Formula]
	// @what: Index in `columns` of the column the rows sort on.
	sort_by:        *0 | int & >=0
	sort_order:     *"desc" | "asc"
	limit:          *100 | int & >=1
	has_search_bar: *"auto" | "always" | "never"
	time:           *null | #WidgetTime
	custom_links:   *[] | [...#CustomLink]
	layout:         *null | #Layout
	#humanize:      #PanelHumanize
	out: {
		"description": description
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title":          title
		title_size:       "16"
		title_align:      "left"
		type:             "query_table"
		"has_search_bar": has_search_bar
		requests: [{
			"queries":       [for n, q in queries {name: n, data_source: "metrics", query: q.query, aggregator: q.aggregator}]
			formulas:        columns
			response_format: "scalar"
			sort:            {count: limit, order_by: [{type: "formula", index: sort_by, order: sort_order}]}
		}]
	}
}

#Toplist: {
	title:        string
	description:  *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:        string
	aggregator:   *"sum" | #Aggregator
	limit:        *10 | int & >=1
	sort_order:   *"desc" | "asc"
	unit:         *null | #Unit
	display_type: *"stacked" | "flat"
	palette:      #Palette
	time:         *null | #WidgetTime
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize
	out: {
		"description": description
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title":     title
		title_size:  "16"
		title_align: "left"
		type:        "toplist"
		requests: [{
			formulas: [{
				formula: "query1"
				if unit != null {number_format: "unit": unit}
			}]
			queries:         [{name: "query1", data_source: "metrics", "query": query, "aggregator": aggregator}]
			response_format: "scalar"
			sort:            {count: limit, order_by: [{type: "formula", index: 0, order: sort_order}]}
		}]
		style: {
			display:   {type: display_type, legend: "automatic"}
			"palette": palette
		}
	}
}

#BarChart: {
	title:       string
	description: *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	queries: [string]: string
	formulas:     *[{formula: "query1"}] | [...#Formula]
	aggregator:   *"sum" | #Aggregator
	limit:        *10 | int & >=1
	sort_order:   *"desc" | "asc"
	display_type: *"stacked" | "flat"
	palette:      #Palette
	time:         *null | #WidgetTime
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize
	out: {
		"description": description
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title":     title
		title_size:  "16"
		title_align: "left"
		type:        "bar_chart"
		requests: [{
			"formulas":      formulas
			"queries":       [for n, q in queries {name: n, data_source: "metrics", query: q, "aggregator": aggregator}]
			response_format: "scalar"
			sort:            {count: limit, order_by: [{type: "formula", index: 0, order: sort_order}]}
		}]
		style: {
			display:   {type: display_type, legend: "automatic"}
			"palette": palette
		}
	}
}

#Change: {
	title:         string
	description:   *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:         string
	aggregator:    *"sum" | #Aggregator
	compare_to:    *"day_before" | "hour_before" | "week_before" | "month_before"
	change_type:   *"relative" | "absolute"
	increase_good: *true | bool
	order_by:      *"change" | "name" | "present" | "past"
	order_dir:     *"desc" | "asc"
	show_present:  *true | bool
	time:          *null | #WidgetTime
	custom_links:  *[] | [...#CustomLink]
	layout:        *null | #Layout
	#humanize:     #PanelHumanize
	let _shift = {
		hour_before:  "-1h"
		day_before:   "-1d"
		week_before:  "-1w"
		month_before: "-1mo"
	}[compare_to]
	out: {
		"description": description
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title":     title
		title_size:  "16"
		title_align: "left"
		type:        "change"
		requests: [{
			queries: [{name: "query1", data_source: "metrics", "query": query, "aggregator": aggregator}]
			formulas: [
				{formula: "calendar_shift(query1, \"\(_shift)\", \"UTC\")"},
				{formula: "query1"},
			]
			response_format: "scalar"
			"compare_to":    compare_to
			"change_type":   change_type
			"increase_good": increase_good
			"order_by":      order_by
			"order_dir":     order_dir
			"show_present":  show_present
		}]
	}
}

#HeatMap: {
	title:        string
	description:  *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:        string
	palette:      #Palette
	show_legend:  *true | bool
	yaxis:        *null | #Axis
	markers:      *[] | [...#Marker]
	time:         *null | #WidgetTime
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize
	out: {
		"description": description
		if yaxis != null {"yaxis": yaxis}
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		if len(markers) > 0 {"markers": markers}
		"title":       title
		title_size:    "16"
		title_align:   "left"
		"show_legend": show_legend
		type:          "heatmap"
		requests: [{
			q:     query
			style: {"palette": palette}
		}]
	}
}

#Distribution: {
	title:        string
	description:  *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:        string
	palette:      #Palette
	markers:      *[] | [...#Marker]
	xaxis:        *null | #Axis
	yaxis:        *null | #Axis
	time:         *null | #WidgetTime
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize
	out: {
		"description": description
		if xaxis != null {"xaxis": xaxis}
		if yaxis != null {"yaxis": yaxis}
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		if len(markers) > 0 {"markers": markers}
		"title":     title
		title_size:  "16"
		title_align: "left"
		type:        "distribution"
		requests: [{
			q:     query
			style: {"palette": palette}
		}]
	}
}

#ScatterPlot: {
	title:           string
	description:     *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	x_query:         string
	x_aggregator:    *"avg" | #Aggregator
	y_query:         string
	y_aggregator:    *"avg" | #Aggregator
	color_by_groups: *[] | [...string]
	palette:         #Palette
	xaxis:           *null | #Axis
	yaxis:           *null | #Axis
	time:            *null | #WidgetTime
	custom_links:    *[] | [...#CustomLink]
	layout:          *null | #Layout
	#humanize:       #PanelHumanize
	out: {
		"description": description
		if xaxis != null {"xaxis": xaxis}
		if yaxis != null {"yaxis": yaxis}
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		if len(color_by_groups) > 0 {"color_by_groups": color_by_groups}
		"title":     title
		title_size:  "16"
		title_align: "left"
		"palette":   palette
		type:        "scatterplot"
		requests: {
			x: {q: x_query, aggregator: x_aggregator}
			y: {q: y_query, aggregator: y_aggregator}
		}
	}
}

#Sunburst: {
	title:        string
	description:  *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:        string
	aggregator:   *"sum" | #Aggregator
	limit:        *500 | int & >=1
	palette:      *"datadog16" | #Palette
	time:         *null | #WidgetTime
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize
	let _limit = limit
	out: {
		"description": description
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title":     title
		title_size:  "16"
		title_align: "left"
		type:        "sunburst"
		legend:      {type: "automatic"}
		requests: [{
			formulas:        [{formula: "query1", limit: {count: _limit, order: "desc"}}]
			queries:         [{name: "query1", data_source: "metrics", "query": query, "aggregator": aggregator}]
			response_format: "scalar"
			style:           {"palette": palette}
		}]
	}
}

#TreeMap: {
	title:        string
	description:  *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:        string
	aggregator:   *"sum" | #Aggregator
	time:         *null | #WidgetTime
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize
	out: {
		"description": description
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title": title
		type:    "treemap"
		requests: [{
			formulas:        [{formula: "query1"}]
			queries:         [{name: "query1", data_source: "metrics", "query": query, "aggregator": aggregator}]
			response_format: "scalar"
		}]
	}
}

#Geomap: {
	title:        string
	description:  *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:        string
	aggregator:   *"avg" | #Aggregator
	palette:      #Palette
	palette_flip: *false | bool
	focus:        *"WORLD" | string
	time:         *null | #WidgetTime
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize
	out: {
		"description": description
		if time != null {"time": time}
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title":     title
		title_size:  "16"
		title_align: "left"
		type:        "geomap"
		requests: [{
			formulas:        [{formula: "query1"}]
			queries:         [{name: "query1", data_source: "metrics", "query": query, "aggregator": aggregator}]
			response_format: "scalar"
		}]
		style: {"palette": palette, "palette_flip": palette_flip}
		view:  {"focus": focus}
	}
}

// @what: Repeating unit graph — auto-splits a source widget by tag dimension (e.g. one chart per remote.name).
#SplitGraph: {
	title:              string
	source:             #Panel
	split_by:           string
	limit:              *8 | int & >=1 & <=500
	size:               *"md" | "xs" | "sm" | "md" | "lg"
	has_uniform_y_axes: *true | bool
	sort_order:         *"desc" | "asc"
	sort_metric:        *null | string
	time:               *null | #WidgetTime
	layout:             *null | #Layout
	#humanize:          #PanelHumanize
	out: {
		if time != null {"time": time}
		"title":                  title
		type:                     "split_group"
		"size":                   size
		"has_uniform_y_axes":     has_uniform_y_axes
		source_widget_definition: source.out
		split_config: {
			split_dimensions: [{one_graph_per: split_by}]
			"limit":          limit
			sort: {
				order: sort_order
				if sort_metric != null {
					compute: {aggregation: "sum", metric: sort_metric}
				}
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Logs, Events & Streams Widgets
// ---------------------------------------------------------------------------

#ListStream: {
	title:       string
	description: *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	data_source: *"logs_stream" | "rum_issue_stream" | "apm_issue_stream" | "audit_stream" | "ci_pipeline_stream" | "event_stream" | "logs_pattern_stream"
	query:       string
	columns: *[
		{field: "status_line", width: "auto"},
		{field: "timestamp", width: "auto"},
		{field: "host", width: "auto"},
		{field: "message", width: "auto"},
		{field: "content", width: "compact"},
	] | [...{field: string, width: *"auto" | "compact" | "full"}]
	time:      *null | #WidgetTime
	layout:    *null | #Layout
	#humanize: #PanelHumanize
	out: {
		"description": description
		if time != null {"time": time}
		"title": title
		type:    "list_stream"
		requests: [{
			response_format: "event_list"
			"query": {
				"data_source": data_source
				query_string:  query
				indexes:       []
				storage:       "hot"
				sort:          {order: "desc", column: "timestamp"}
			}
			"columns": columns
		}]
	}
}

#LogStream: #ListStream & {
	data_source: "logs_stream"
}

#EventStream: {
	title:          string
	description:    *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:          string
	event_size:     *"s" | "l"
	tags_execution: *"and" | "or"
	time:           *null | #WidgetTime
	layout:         *null | #Layout
	#humanize:      #PanelHumanize
	out: {
		"description": description
		if time != null {"time": time}
		"title":          title
		title_size:       "16"
		title_align:      "left"
		type:             "event_stream"
		"query":          query
		"event_size":     event_size
		"tags_execution": tags_execution
	}
}

#EventTimeline: {
	title:          string
	description:    *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:          string
	tags_execution: *"and" | "or"
	time:           *null | #WidgetTime
	layout:         *null | #Layout
	#humanize:      #PanelHumanize
	out: {
		"description": description
		if time != null {"time": time}
		"title":          title
		title_size:       "16"
		title_align:      "left"
		type:             "event_timeline"
		"query":          query
		"tags_execution": tags_execution
	}
}

// ---------------------------------------------------------------------------
// Alerting, Monitors & SLO Widgets
// ---------------------------------------------------------------------------

#MonitorSummary: {
	title:               string
	description:         *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:               string
	summary_type:        *"monitors" | "groups" | "combined"
	display_format:      *"countsAndList" | "counts" | "list"
	color_preference:    *"text" | "background"
	hide_zero_counts:    *true | bool
	show_last_triggered: *true | bool
	show_priority:       *false | bool
	sort:                *"status,asc" | "name,asc" | "name,desc" | "status,desc" | "triggered,asc" | "triggered,desc" | "priority,asc" | "priority,desc"
	layout:              *null | #Layout
	#humanize:           #PanelHumanize
	out: {
		"description":         description
		"title":               title
		title_size:            "16"
		title_align:           "left"
		type:                  "manage_status"
		"query":               query
		"summary_type":        summary_type
		"display_format":      display_format
		"color_preference":    color_preference
		"hide_zero_counts":    hide_zero_counts
		"show_last_triggered": show_last_triggered
		"show_priority":       show_priority
		"sort":                sort
	}
}

#AlertGraph: {
	title:       string
	description: *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	alert_id:    string
	viz_type:    *"timeseries" | "toplist"
	time:        *null | #WidgetTime
	layout:      *null | #Layout
	#humanize:   #PanelHumanize
	out: {
		"description": description
		if time != null {"time": time}
		"title":     title
		title_size:  "16"
		title_align: "left"
		type:        "alert_graph"
		"alert_id":  alert_id
		"viz_type":  viz_type
	}
}

#AlertValue: {
	title:       string
	description: *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	alert_id:    string
	precision:   *0 | int
	unit:        *null | string
	text_align:  *"left" | "center" | "right"
	layout:      *null | #Layout
	#humanize:   #PanelHumanize
	out: {
		"description": description
		if unit != null {"unit": unit}
		"title":      title
		title_size:   "16"
		title_align:  "left"
		"text_align": text_align
		type:         "alert_value"
		"alert_id":   alert_id
		"precision":  precision
	}
}

#CheckStatus: {
	title:       string
	description: *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	check:       string
	grouping:    *"check" | "cluster"
	group:       *null | string
	group_by:    *[] | [...string]
	tags:        *[] | [...string]
	time:        *null | #WidgetTime
	layout:      *null | #Layout
	#humanize:   #PanelHumanize
	out: {
		"description": description
		if group != null {"group": group}
		if len(group_by) > 0 {"group_by": group_by}
		if len(tags) > 0 {"tags": tags}
		if time != null {"time": time}
		"title":     title
		title_size:  "16"
		title_align: "left"
		type:        "check_status"
		"check":     check
		"grouping":  grouping
	}
}

#SLO: {
	title:                    string
	description:              *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	slo_id:                   string
	view_type:                *"detail" | string
	view_mode:                *"overall" | "component" | "both"
	time_windows:             *["7d", "30d"] | [...("7d" | "30d" | "90d" | "week_to_date" | "previous_week" | "month_to_date" | "previous_month" | "global_time")]
	show_error_budget:        *true | bool
	additional_query_filters: *null | string
	layout:                   *null | #Layout
	#humanize:                #PanelHumanize
	out: {
		"description": description
		if additional_query_filters != null {"additional_query_filters": additional_query_filters}
		"title":             title
		title_size:          "16"
		title_align:         "left"
		type:                "slo"
		"slo_id":            slo_id
		"view_type":         view_type
		"view_mode":         view_mode
		"time_windows":      time_windows
		"show_error_budget": show_error_budget
	}
}

#SLOList: {
	title:       string
	description: *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	query:       string
	limit:       *25 | int & >=1 & <=100
	layout:      *null | #Layout
	#humanize:   #PanelHumanize
	out: {
		"description": description
		"title":       title
		title_size:    "16"
		title_align:   "left"
		type:          "slo_list"
		requests: [{
			request_type: "slo_list"
			"query": {
				query_string: query
				"limit":      limit
			}
		}]
	}
}

// ---------------------------------------------------------------------------
// Infrastructure & Topology Widgets
// ---------------------------------------------------------------------------

#HostMap: {
	title:           string
	description:     *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	fill_query:      string
	size_query:      *null | string
	node_type:       *"host" | "container"
	group:           *[] | [...string]
	scope:           *[] | [...string]
	palette:         #Palette
	palette_flip:    *false | bool
	no_group_hosts:  *true | bool
	no_metric_hosts: *true | bool
	layout:          *null | #Layout
	#humanize:       #PanelHumanize
	out: {
		"description": description
		if len(group) > 0 {"group": group}
		if len(scope) > 0 {"scope": scope}
		"title":           title
		title_size:        "16"
		title_align:       "left"
		type:              "hostmap"
		"node_type":       node_type
		"no_group_hosts":  no_group_hosts
		"no_metric_hosts": no_metric_hosts
		requests: {
			fill: {q: fill_query}
			if size_query != null {size: {q: size_query}}
		}
		style: {"palette": palette, "palette_flip": palette_flip}
	}
}

#ServiceMap: {
	title:        string
	description:  *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	service:      string
	filters:      *["*"] | [...string]
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize
	out: {
		"description": description
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title":     title
		title_size:  "16"
		title_align: "left"
		type:        "servicemap"
		"service":   service
		"filters":   filters
	}
}

#ServiceSummary: {
	title:              string
	description:        *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	env:                string
	service:            string
	span_name:          string
	display_format:     *"two_column" | "one_column" | "three_column"
	size_format:        *"medium" | "small" | "large"
	show_hits:          *true | bool
	show_errors:        *true | bool
	show_latency:       *true | bool
	show_breakdown:     *true | bool
	show_distribution:  *true | bool
	show_resource_list: *false | bool
	time:               *null | #WidgetTime
	layout:             *null | #Layout
	#humanize:          #PanelHumanize
	out: {
		"description": description
		if time != null {"time": time}
		"title":              title
		title_size:           "16"
		title_align:          "left"
		type:                 "trace_service"
		"env":                env
		"service":            service
		"span_name":          span_name
		"display_format":     display_format
		"size_format":        size_format
		"show_hits":          show_hits
		"show_errors":        show_errors
		"show_latency":       show_latency
		"show_breakdown":     show_breakdown
		"show_distribution":  show_distribution
		"show_resource_list": show_resource_list
	}
}

#TopologyMap: {
	title:        string
	description:  *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	data_source:  *"service_map" | string
	service:      string
	filters:      *["*"] | [...string]
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize
	out: {
		"description": description
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title":     title
		title_size:  "16"
		title_align: "left"
		type:        "topology_map"
		requests: [{
			request_type: "topology"
			query: {
				"data_source": data_source
				"service":     service
				"filters":     filters
			}
		}]
	}
}

// ---------------------------------------------------------------------------
// Layout, Docs & Interactive Widgets
// ---------------------------------------------------------------------------

#Note: {
	content:        string
	color:          *"gray" | "blue" | "yellow" | "pink" | "purple" | "vivid_yellow" | "white" | "green" | "orange" | "vivid_blue" | "vivid_purple" | "vivid_pink" | "vivid_orange" | "vivid_green"
	font_size:      *"14" | string
	text_align:     *"left" | "center" | "right"
	vertical_align: *"top" | "center" | "bottom"
	show_tick:      *false | bool
	tick_pos:       *"50%" | string
	tick_edge:      *"left" | "right" | "top" | "bottom"
	has_padding:    *true | bool
	layout:         *null | #Layout
	#humanize:      #PanelHumanize
	out: {
		type:             "note"
		"content":        content
		background_color: color
		"font_size":      font_size
		"text_align":     text_align
		"vertical_align": vertical_align
		"show_tick":      show_tick
		"tick_pos":       tick_pos
		"tick_edge":      tick_edge
		"has_padding":    has_padding
	}
}

#FreeText: {
	text:             string
	color:            *"#4d4d4d" | string
	background_color: *"transparent" | string
	font_size:        *"auto" | string
	text_align:       *"left" | "center" | "right"
	layout:           *null | #Layout
	#humanize:        #PanelHumanize
	out: {
		type:               "free_text"
		"text":             text
		"color":            color
		"background_color": background_color
		"font_size":        font_size
		"text_align":       text_align
	}
}

#Image: {
	url:            string
	sizing:         *"contain" | "fill" | "center" | "zoom" | "fit" | "cover"
	has_background: *false | bool
	has_border:     *false | bool
	layout:         *null | #Layout
	#humanize:      #PanelHumanize
	out: {
		type:             "image"
		"url":            url
		"sizing":         sizing
		"has_background": has_background
		"has_border":     has_border
	}
}

#IFrame: {
	url:       string
	layout:    *null | #Layout
	#humanize: #PanelHumanize
	out: {
		type:  "iframe"
		"url": url
	}
}

#Powerpack: {
	title:            string
	powerpack_id:     string
	background_color: *"blue" | string
	show_title:       *true | bool
	banner_img:       *null | string
	layout:           *null | #Layout
	#humanize:        #PanelHumanize
	out: {
		if banner_img != null {"banner_img": banner_img}
		"title":            title
		type:               "powerpack"
		"powerpack_id":     powerpack_id
		"background_color": background_color
		"show_title":       show_title
	}
}

#RunWorkflow: {
	title:        string
	description:  *"\(#humanize.purpose) — Firefight: \(#humanize.firefight)" | string
	workflow_id:  string
	inputs:       *[] | [...{name: string, value: string}]
	custom_links: *[] | [...#CustomLink]
	layout:       *null | #Layout
	#humanize:    #PanelHumanize
	out: {
		"description": description
		if len(inputs) > 0 {"inputs": inputs}
		if len(custom_links) > 0 {"custom_links": custom_links}
		"title":       title
		title_size:    "16"
		title_align:   "left"
		type:          "run_workflow"
		"workflow_id": workflow_id
	}
}

// @what: Escape hatch for any Datadog widget type not explicitly modeled (e.g. wildcard, sankey, funnel, cohort, heatgrid).
#RawWidget: {
	definition: {type: string, ...}
	layout:     *null | #Layout
	#humanize:  #PanelHumanize
	out:        definition
}

// @what: Panels without a fixed layout flow left to right on a `grid.w` x `grid.h` grid.
#Group: {
	title:      string
	color:      *"blue" | "gray" | "white" | "yellow" | "orange" | "red" | "green" | "purple" | "vivid_blue" | "vivid_purple" | "vivid_pink" | "vivid_orange" | "vivid_yellow" | "vivid_green"
	show_title: *true | bool
	grid:       {w: *6 | 2 | 3 | 4 | 6 | 12, h: *2 | int}
	panels:     [...#Panel]
	#humanize:  #PanelHumanize

	let PerRow = div(12, grid.w)

	// @invariant: A group must use either all-explicit or all-automatic panel layouts; mixing them would cause automatic placement to overlap explicit rectangles.
	let _explicitCount = len([for p in panels if p.layout != null {1}])
	_noMixedLayouts: true & (_explicitCount == 0 || _explicitCount == len(panels))
	widgets: [for i, p in panels {
		definition: p.out
		layout: {
			if p.layout != null {
				p.layout
			}
			if p.layout == null {
				x:      mod(i, PerRow) * grid.w
				y:      div(i, PerRow) * grid.h
				width:  grid.w
				height: grid.h
			}
		}
	}]
	// @what: The title bar takes one row.
	height: list.Max([0, for w in widgets {w.layout.y + w.layout.height}]) + 1

	out: {
		"title":          title
		background_color: color
		"show_title":     show_title
		type:             "group"
		layout_type:      "ordered"
		"widgets":        widgets
	}
}

// ---------------------------------------------------------------------------
// Dashboard Container
// ---------------------------------------------------------------------------

#TemplateVariable: {
	// @invariant: Datadog variable names must be alphanumeric/underscore; dots are property accessors (e.g. `$var.value`).
	name:              string & =~"^[a-zA-Z0-9_]+$"
	prefix:            string
	available_values?: [...string]
	defaults:          *["*"] | [...string]
	type?:             "filter" | "group"
}

#TemplateVariablePreset: {
	name: string
	template_variables: [...{
		name:   string
		values: [...string]
	}]
}

// @what: Dashboard tab (Datadog accepts 1-indexed "@N" positional widget references).
#Tab: {
	name:       string
	widget_ids: [...(string | int)]
}

#Dashboard: {
	title:             string
	description:       string
	layout_type:       *"ordered" | "free"
	reflow_type:       *"fixed" | "auto"
	default_timeframe: *null | #DefaultTimeframe
	header: *null | {
		logo:   *null | string
		note:   string
		height: *2 | int & >=1
	}
	groups:                    [...#Group]
	tabs:                      *[] | [...#Tab]
	template_variables:        [...#TemplateVariable]
	template_variable_presets: *[] | [...#TemplateVariablePreset]
	tags:                      [...string]
	notify_list:               *[] | [...string]
	restricted_roles:          *[] | [...string]
	pause_auto_refresh:        *null | bool
	#humanize:                 #PanelHumanize

	let HasHeader = header != null
	let HeaderHeight = [if HasHeader {header.height}, 0][0]
	let HasLogo = [if HasHeader {header.logo != null}, false][0]
	let Heights = [for g in groups {
		g.height
	}]
	out: {
		"title":       title
		"description": description
		if default_timeframe != null {"default_timeframe": default_timeframe}
		widgets: [
			if HasHeader && HasLogo {
				definition: {type: "image", url: header.logo, sizing: "contain", has_background: false, has_border: false}
				if layout_type == "free" || reflow_type == "fixed" {
					layout: {x: 0, y: 0, width: 2, height: HeaderHeight}
				}
			},
			if HasHeader {
				definition: {
					type:             "note"
					content:          header.note
					background_color: "gray"
					font_size:        "14"
					text_align:       "left"
					vertical_align:   "top"
					show_tick:        false
					tick_pos:         "50%"
					tick_edge:        "left"
					has_padding:      true
				}
				if layout_type == "free" || reflow_type == "fixed" {
					layout: {
						if HasLogo {x: 2, width: 10}
						if !HasLogo {x: 0, width: 12}
						y:      0
						height: HeaderHeight
					}
				}
			},
			for i, g in groups {
				definition: g.out
				if layout_type == "free" || reflow_type == "fixed" {
					layout: {x: 0, y: HeaderHeight + list.Sum([for j, h in Heights if j < i {
						h
					}]), width: 12, height: g.height}
				}
			},
		]
		if len(tabs) > 0 {"tabs": tabs}
		"template_variables": template_variables
		if len(template_variable_presets) > 0 {
			"template_variable_presets": template_variable_presets
		}
		"layout_type": layout_type
		"notify_list": notify_list
		if len(restricted_roles) > 0 {"restricted_roles": restricted_roles}
		if pause_auto_refresh != null {"pause_auto_refresh": pause_auto_refresh}
		if layout_type == "ordered" {"reflow_type": reflow_type}
		"tags": tags
	}
}
