#!/usr/bin/env bash
# compare.sh — compare two loadtest result folders
# Usage: ./compare.sh <folder-a> <folder-b> [label-a] [label-b]
set -euo pipefail

# ── args ──────────────────────────────────────────────────────────────────────
DIR_A="${1:-}"
DIR_B="${2:-}"
LABEL_A="${3:-$(basename "$DIR_A")}"
LABEL_B="${4:-$(basename "$DIR_B")}"

if [[ -z "$DIR_A" || -z "$DIR_B" ]]; then
  echo "Usage: $0 <folder-a> <folder-b> [label-a] [label-b]" >&2
  exit 1
fi
for d in "$DIR_A" "$DIR_B"; do
  [[ -d "$d" ]] || { echo "Directory not found: $d" >&2; exit 1; }
done

# ── helpers ───────────────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'

header() { echo -e "\n${BOLD}${CYAN}══ $* ══${RESET}"; }
row()    { printf "  %-38s %-18s %-18s %s\n" "$@"; }
divider(){ printf "  %s\n" "$(printf '─%.0s' {1..80})"; }

# delta with sign and colour: delta_pct ref new
delta_pct() {
  local ref="$1" new="$2"
  awk -v r="$ref" -v n="$new" -v RED="$RED" -v GREEN="$GREEN" -v RESET="$RESET" '
  BEGIN {
    if (r == 0) { print "(n/a)"; exit }
    pct = (n - r) / r * 100
    sign = (pct >= 0) ? "+" : ""
    # lower is better for latency/gc; higher is better for throughput/checks
    # we just show the raw delta with colour (caller decides good/bad)
    colour = (pct < 0) ? GREEN : RED
    printf "%s%s%.1f%%%s", colour, sign, pct, RESET
  }'
}

# same but green when negative (lower = better)
delta_lower_better() { delta_pct "$1" "$2"; }

# green when positive (higher = better)
delta_higher_better() {
  local ref="$1" new="$2"
  awk -v r="$ref" -v n="$new" -v RED="$RED" -v GREEN="$GREEN" -v RESET="$RESET" '
  BEGIN {
    if (r == 0) { print "(n/a)"; exit }
    pct = (n - r) / r * 100
    sign = (pct >= 0) ? "+" : ""
    colour = (pct >= 0) ? GREEN : RED
    printf "%s%s%.1f%%%s", colour, sign, pct, RESET
  }'
}

# normalize_time <value_with_unit> → ms as float
# Handles: 1.3ms  0.5s  761.91µs  (unitless treated as ms)
normalize_ms() {
  awk -v v="$1" '
  BEGIN {
    if (v ~ /µs$/) {
      gsub(/µs$/, "", v); printf "%.3f", v / 1000
    } else if (v ~ /ms$/) {
      gsub(/ms$/, "", v); printf "%.3f", v + 0
    } else if (v ~ /s$/) {
      gsub(/s$/, "", v);  printf "%.3f", v * 1000
    } else {
      printf "%.3f", v + 0
    }
  }'
}

# k6_field <file> <keyword> <stat_name>
# Finds the line containing <keyword> and extracts the value of <stat_name>=<value>[unit],
# returning the value normalized to ms.
k6_field() {
  local file="$1" keyword="$2" stat="$3"
  local raw
  raw=$(awk -v kw="$keyword" -v st="$stat" '
    $0 ~ kw {
      n = split($0, parts, " ")
      for (i=1; i<=n; i++) {
        if (index(parts[i], st "=") == 1) {
          print substr(parts[i], length(st)+2)
          exit
        }
      }
    }
  ' "$file")
  [[ -n "$raw" ]] && normalize_ms "$raw"
}

# k6_pct_field <file> <keyword> <pct_label>  e.g. "p(90)"
k6_pct_field() {
  local file="$1" keyword="$2" pct="$3"
  local raw
  raw=$(awk -v kw="$keyword" -v pct="$pct" '
    $0 ~ kw {
      target = pct "="
      pos = index($0, target)
      if (pos > 0) {
        rest = substr($0, pos + length(target))
        n = split(rest, a, " ")
        print a[1]
        exit
      }
    }
  ' "$file")
  [[ -n "$raw" ]] && normalize_ms "$raw"
}

# k6_rps <file>  — extract req/s from "http_reqs.: 3001  200.03/s"
k6_rps() {
  awk '
    /http_reqs/ && /\/s/ {
      for (i=1; i<=NF; i++) {
        if ($i ~ /^[0-9]+(\.[0-9]+)?\/s$/) {
          val = $i; gsub(/\/s/, "", val); print val; exit
        }
      }
    }
  ' "$1"
}

# k6_checks_rate <file>  — extract success % from "checks_succeeded...: 100.00%"
k6_checks_rate() {
  awk '
    /checks_succeeded/ {
      for (i=1; i<=NF; i++) {
        if ($i ~ /^[0-9]+\.[0-9]+%$/) {
          val = $i; gsub(/%/, "", val); print val; exit
        }
      }
    }
  ' "$1"
}

# k6_fail_rate <file>
k6_fail_rate() {
  awk '
    /http_req_failed/ {
      for (i=1; i<=NF; i++) {
        if ($i ~ /^[0-9]+\.[0-9]+%$/) {
          val = $i; gsub(/%/, "", val); print val; exit
        }
      }
    }
  ' "$1"
}

# k6_data_received <file>  — "691 MB" or "1.4 GB"
k6_data_received() {
  awk '
    /data_received/ {
      for (i=1; i<=NF; i++) {
        if ($i ~ /^[0-9]+(\.[0-9]+)?$/ && $(i+1) ~ /^[A-Z]+B$/) {
          print $i " " $(i+1); exit
        }
      }
    }
  ' "$1"
}

# ── k6 comparison per scenario txt file ───────────────────────────────────────
compare_k6() {
  local name="$1"
  local fa="$DIR_A/$name" fb="$DIR_B/$name"

  [[ -f "$fa" && -f "$fb" ]] || {
    echo -e "  ${YELLOW}⚠ $name not found in both folders — skipped${RESET}"
    return
  }

  header "k6 — $name"
  row "Metric" "$LABEL_A" "$LABEL_B" "Δ"
  divider

  # ── throughput ──
  local rps_a rps_b
  rps_a=$(k6_rps "$fa"); rps_b=$(k6_rps "$fb")
  [[ -n "$rps_a" && -n "$rps_b" ]] && row "Throughput (req/s)" "$rps_a" "$rps_b" "$(delta_higher_better "$rps_a" "$rps_b")"

  # ── latency ──
  for stat in avg min med max; do
    local va vb
    va=$(k6_field "$fa" "http_req_duration" "$stat")
    vb=$(k6_field "$fb" "http_req_duration" "$stat")
    [[ -n "$va" && -n "$vb" ]] && row "http_req_duration $stat (ms)" "$va" "$vb" "$(delta_lower_better "$va" "$vb")"
  done
  for pct in "p(90)" "p(95)"; do
    local va vb
    va=$(k6_pct_field "$fa" "http_req_duration" "$pct")
    vb=$(k6_pct_field "$fb" "http_req_duration" "$pct")
    [[ -n "$va" && -n "$vb" ]] && row "http_req_duration $pct (ms)" "$va" "$vb" "$(delta_lower_better "$va" "$vb")"
  done

  # ── checks ──
  local ca cb
  ca=$(k6_checks_rate "$fa"); cb=$(k6_checks_rate "$fb")
  [[ -n "$ca" && -n "$cb" ]] && row "Checks success rate (%)" "$ca" "$cb" "$(delta_higher_better "$ca" "$cb")"

  local fail_a fail_b
  fail_a=$(k6_fail_rate "$fa"); fail_b=$(k6_fail_rate "$fb")
  [[ -n "$fail_a" && -n "$fail_b" ]] && row "HTTP failure rate (%)" "$fail_a" "$fail_b" "$(delta_lower_better "$fail_a" "$fail_b")"

  # ── data ──
  local dr_a dr_b
  dr_a=$(k6_data_received "$fa"); dr_b=$(k6_data_received "$fb")
  [[ -n "$dr_a" && -n "$dr_b" ]] && row "Data received" "$dr_a" "$dr_b" "" || true
}

# ── JVM CSV comparison per scenario phase ─────────────────────────────────────
csv_col_avg() {
  # csv_col_avg <file> <scenario> <col_index 1-based>
  local file="$1" scenario="$2" col="$3"
  awk -F',' -v s="$scenario" -v c="$col" '
    NR>1 && $1==s { sum+=$c; n++ }
    END { if (n>0) printf "%.1f", sum/n }
  ' "$file"
}

csv_col_max() {
  local file="$1" scenario="$2" col="$3"
  awk -F',' -v s="$scenario" -v c="$col" '
    NR>1 && $1==s { if($c>mx) mx=$c }
    END { printf "%.1f", mx+0 }
  ' "$file"
}

compare_jvm_scenario() {
  local scenario="$1"
  local fa="$DIR_A/jvm-metrics.csv" fb="$DIR_B/jvm-metrics.csv"

  [[ -f "$fa" && -f "$fb" ]] || return

  # check if scenario exists in both files
  local na nb
  na=$(awk -F',' -v s="$scenario" 'NR>1 && $1==s {n++} END{print n+0}' "$fa")
  nb=$(awk -F',' -v s="$scenario" 'NR>1 && $1==s {n++} END{print n+0}' "$fb")
  [[ "$na" -gt 0 && "$nb" -gt 0 ]] || return

  header "JVM — $scenario"
  row "Metric" "$LABEL_A" "$LABEL_B" "Δ"
  divider

  # col indices: 3=heap_used_mb 4=heap_committed_mb 6=non_heap_used_mb
  #              7=thread_count  8=gc_count  9=gc_time_ms  10=cpu_load_pct
  local v_a v_b

  v_a=$(csv_col_avg "$fa" "$scenario" 3); v_b=$(csv_col_avg "$fb" "$scenario" 3)
  row "Heap used avg (MB)"       "$v_a" "$v_b" "$(delta_lower_better "$v_a" "$v_b")"

  v_a=$(csv_col_max "$fa" "$scenario" 3); v_b=$(csv_col_max "$fb" "$scenario" 3)
  row "Heap used max (MB)"       "$v_a" "$v_b" "$(delta_lower_better "$v_a" "$v_b")"

  v_a=$(csv_col_avg "$fa" "$scenario" 4); v_b=$(csv_col_avg "$fb" "$scenario" 4)
  row "Heap committed avg (MB)"  "$v_a" "$v_b" "$(delta_lower_better "$v_a" "$v_b")"

  v_a=$(csv_col_avg "$fa" "$scenario" 6); v_b=$(csv_col_avg "$fb" "$scenario" 6)
  row "Non-heap used avg (MB)"   "$v_a" "$v_b" "$(delta_lower_better "$v_a" "$v_b")"

  v_a=$(csv_col_avg "$fa" "$scenario" 7); v_b=$(csv_col_avg "$fb" "$scenario" 7)
  row "Thread count avg"         "$v_a" "$v_b" "$(delta_lower_better "$v_a" "$v_b")"

  # GC: compute total GC count and time as (max - min) per run
  local gc_count_a gc_count_b gc_time_a gc_time_b
  gc_count_a=$(awk -F',' -v s="$scenario" 'NR>1 && $1==s {if(NR==2||$8<mn){mn=$8} if($8>mx){mx=$8}} END{print mx-mn+0}' "$fa")
  gc_count_b=$(awk -F',' -v s="$scenario" 'NR>1 && $1==s {if(NR==2||$8<mn){mn=$8} if($8>mx){mx=$8}} END{print mx-mn+0}' "$fb")
  # use awk properly for min tracking
  gc_count_a=$(awk -F',' -v s="$scenario" 'NR>1 && $1==s {v=$8; if(!init){mn=v;mx=v;init=1} else{if(v<mn)mn=v; if(v>mx)mx=v}} END{print mx-mn+0}' "$fa")
  gc_count_b=$(awk -F',' -v s="$scenario" 'NR>1 && $1==s {v=$8; if(!init){mn=v;mx=v;init=1} else{if(v<mn)mn=v; if(v>mx)mx=v}} END{print mx-mn+0}' "$fb")
  gc_time_a=$(awk  -F',' -v s="$scenario" 'NR>1 && $1==s {v=$9; if(!init){mn=v;mx=v;init=1} else{if(v<mn)mn=v; if(v>mx)mx=v}} END{print mx-mn+0}' "$fa")
  gc_time_b=$(awk  -F',' -v s="$scenario" 'NR>1 && $1==s {v=$9; if(!init){mn=v;mx=v;init=1} else{if(v<mn)mn=v; if(v>mx)mx=v}} END{print mx-mn+0}' "$fb")
  row "GC cycles (total)"        "$gc_count_a" "$gc_count_b" "$(delta_lower_better "$gc_count_a" "$gc_count_b")"
  row "GC time total (ms)"       "$gc_time_a"  "$gc_time_b"  "$(delta_lower_better "$gc_time_a"  "$gc_time_b")"

  v_a=$(csv_col_avg "$fa" "$scenario" 10); v_b=$(csv_col_avg "$fb" "$scenario" 10)
  row "CPU load avg (%)"         "$v_a" "$v_b" "$(delta_lower_better "$v_a" "$v_b")"

  v_a=$(csv_col_max "$fa" "$scenario" 10); v_b=$(csv_col_max "$fb" "$scenario" 10)
  row "CPU load max (%)"         "$v_a" "$v_b" "$(delta_lower_better "$v_a" "$v_b")"
}

# ── main ──────────────────────────────────────────────────────────────────────
echo -e "${BOLD}Loadtest comparison${RESET}"
echo -e "  A: ${YELLOW}${LABEL_A}${RESET}  (${DIR_A})"
echo -e "  B: ${YELLOW}${LABEL_B}${RESET}  (${DIR_B})"
echo -e "  Δ colour: ${GREEN}improvement${RESET} / ${RED}regression${RESET} (context-dependent)"

# collect scenarios from txt files present in both directories (deduped, bash 3 compat)
declare -a SCENARIOS
while IFS= read -r s; do
  SCENARIOS+=("$s")
done < <(
  for f in "$DIR_A"/*.txt "$DIR_B"/*.txt; do
    [[ -f "$f" ]] && basename "$f"
  done | sort -u
)

for s in "${SCENARIOS[@]}"; do
  compare_k6 "$s"
done

# JVM scenarios from CSV col1 unique values
if [[ -f "$DIR_A/jvm-metrics.csv" && -f "$DIR_B/jvm-metrics.csv" ]]; then
  declare -a JVM_SCENARIOS
  while IFS= read -r s; do
    JVM_SCENARIOS+=("$s")
  done < <(
    { tail -n +2 "$DIR_A/jvm-metrics.csv"; tail -n +2 "$DIR_B/jvm-metrics.csv"; } \
      | cut -d',' -f1 | sort -u
  )
  for s in "${JVM_SCENARIOS[@]}"; do
    compare_jvm_scenario "$s"
  done
fi

echo ""
