#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2024 Ledger SAS
# SPDX-License-Identifier: Apache-2.0
# Export from backend-blockchain-services tomlConf blocks from lobster-standalone YAML configs into individual .toml files.
#
# Usage: export-lobster-toml.sh <search_dir> <output_dir>
#   search_dir  Root directory to search recursively for values.yaml files
#   output_dir  Directory where .toml files will be written
#
# Example:
#   export-lobster-toml.sh backend-blockchain-services/deploy/staging/nodes deposit

set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Usage: $0 <search_dir> <output_dir>" >&2
  exit 1
fi

SEARCH_DIR="${1%/}"
OUTPUT_DIR="${2%/}"

if [[ ! -d "$SEARCH_DIR" ]]; then
  echo "Error: search directory '$SEARCH_DIR' does not exist." >&2
  exit 1
fi

mkdir -p "$OUTPUT_DIR"

found=0
skipped=0

while IFS= read -r yaml_file; do
  # Skip files that have no lobster-standalone section
  if ! grep -q "^lobster-standalone:" "$yaml_file" 2>/dev/null; then
    continue
  fi

  # Skip files with no tomlConf
  if ! grep -q "tomlConf:" "$yaml_file" 2>/dev/null; then
    ((skipped++)) || true
    echo "  [skip] $yaml_file — lobster-standalone present but no tomlConf" >&2
    continue
  fi

  # Derive node name from the parent directory name
  node_name="$(basename "$(dirname "$yaml_file")")"
  output_file="$OUTPUT_DIR/${node_name}.toml"

  # Extract the tomlConf block using awk:
  #   1. Find the "tomlConf: |" line and record its indent level + 2 (content indent)
  #   2. Collect all following lines that are either blank or indented >= content_indent
  #   3. Strip exactly content_indent leading spaces from each line
  #   4. Stop at the first non-blank line with less indentation
  awk '
    /tomlConf:[[:space:]]*\|/ {
      # Measure indentation of the "tomlConf:" key itself
      match($0, /^[[:space:]]+/)
      key_indent = RLENGTH < 0 ? 0 : RLENGTH
      # Content is indented one YAML level deeper (2 spaces)
      content_indent = key_indent + 2
      in_block = 1
      next
    }
    in_block {
      # Blank line — keep as-is (part of the block)
      if (/^[[:space:]]*$/) {
        print ""
        next
      }
      # Measure this line indentation
      match($0, /^[[:space:]]+/)
      line_indent = RLENGTH < 0 ? 0 : RLENGTH
      # Line is less indented than expected → end of block
      if (line_indent < content_indent) {
        in_block = 0
        next
      }
      # Strip exactly content_indent leading spaces and print
      print substr($0, content_indent + 1)
    }
  ' "$yaml_file" > "$output_file"

  # Check the output is non-empty
  if [[ ! -s "$output_file" ]]; then
    rm -f "$output_file"
    ((skipped++)) || true
    echo "  [skip] $yaml_file — tomlConf block was empty" >&2
    continue
  fi

  ((found++)) || true
  echo "  [ok]   $output_file"

done < <(find "$SEARCH_DIR" -name "*.yaml" -o -name "*.yml" | sort)

echo ""
echo "Done. Exported $found TOML file(s) to '$OUTPUT_DIR/' ($skipped skipped)."
