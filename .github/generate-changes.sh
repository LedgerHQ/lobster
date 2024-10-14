#!/usr/bin/env bash

#########################################################################################
#                                                                                       #
#  Bash script template from https://betterdev.blog/minimal-safe-bash-script-template/  #
#                                                                                       #
#########################################################################################
set -Eeuo pipefail
trap cleanup SIGINT SIGTERM ERR EXIT

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd -P)

usage() {
  cat << EOF # remove the space between << and EOF, this is due to web plugin issue
Usage: $(basename "${BASH_SOURCE[0]}") [-h] [-v] --output output_file
Script description here.
Available options:
-h, --help      Print this help and exit
-v, --verbose   Print script debug info
-o, --output    output filename
-t, --tag       Previous tag to generate changelog from
EOF
  exit
}

cleanup() {
  trap - SIGINT SIGTERM ERR EXIT
  # script cleanup here
}

setup_colors() {
  if [[ -t 2 ]] && [[ -z "${NO_COLOR-}" ]] && [[ "${TERM-}" != "dumb" ]]; then
    NOFORMAT='\033[0m' RED='\033[0;31m' GREEN='\033[0;32m' ORANGE='\033[0;33m' BLUE='\033[0;34m' PURPLE='\033[0;35m' CYAN='\033[0;36m' YELLOW='\033[1;33m'
  else
    NOFORMAT='' RED='' GREEN='' ORANGE='' BLUE='' PURPLE='' CYAN='' YELLOW=''
  fi
}

msg() {
  echo >&2 -e "${1-}"
}

die() {
  local msg=$1
  local code=${2-1} # default exit status 1
  msg "$msg"
  exit "$code"
}

parse_params() {
  # default values of variables set from params
  output_file=''

  while :; do
    case "${1-}" in
    -h | --help) usage ;;
    -v | --verbose) set -x ;;
    --no-color) NO_COLOR=1 ;;
    -f | --flag) flag=1 ;; # example flag
    -t | --tag)
      tag="${2-}"
      [[ -z "${tag-}" ]] && die "Missing required parameter: tag"
      echo "test: ${2-}"
      shift
      ;;
    -o | --output) # example named parameter
      output_file="${2-}"
      [[ -z "${output_file-}" ]] && die "Missing required parameter: output"
      shift
      ;;
    -?*) die "Unknown option: $1" ;;
    *) break ;;
    esac
    shift
  done


  # check required params and arguments
  [[ -z "${output_file-}" ]] && die "Missing required parameter: output"
  [ $(git tag -l "$tag") ] && previous_tag=$tag || die "Missing parameter tag or unknown tag: $tag"

  return 0
}

check_dependencies() {
  echo >&2 -n "Checking dependencies... "
  local dependencies=("git")
  for name in "${dependencies[@]}"; do
    [[ $(which $name 2>/dev/null) ]] || { echo >&2 -en "\n$name needs to be installed. Use 'sudo apt-get install $name'";deps=1; }
  done
  [[ ${deps-} -ne 1 ]] && echo >&2 "OK" || die "Install the above and rerun this script"
}

parse_params "$@"
setup_colors
check_dependencies

# script logic here

echo "## Changes" > "${output_file}"
echo >> "${output_file}"
git --no-pager log --pretty=%s "${previous_tag}"..HEAD | awk -f "${script_dir}/group_by_gitmoji.awk" >> "${output_file}"