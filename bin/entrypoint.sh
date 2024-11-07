#!/usr/bin/env bash

set -o nounset
set -o errexit

# $1 would be the scala script file "script.sc"
# $2 would be the env file (like .env) that contains the environment variables
cd /home/ledger
/app/scala-cli run -v --extra-jar /app/lobster-uber.jar "$1" -- "$2"