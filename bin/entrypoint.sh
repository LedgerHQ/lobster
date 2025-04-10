#!/usr/bin/env bash

set -o nounset
set -o errexit

set -o allexport
source /config/dynamic/script.env
set +o allexport

echo "Running script: $1"
/app/scala-cli run --verbose \
                   --jvm $JDK_VERSION \
                   --java-opt "-XX:+UseZGC" \
                   --java-opt "-XX:+ZGenerational" \
                   --extra-jar /app/lobster-uber.jar \
                   "$1" 
