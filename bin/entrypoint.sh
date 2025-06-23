#!/usr/bin/env bash

set -o nounset
set -o errexit

set -o allexport
test -f /config/dynamic/script.env && source /config/dynamic/script.env || echo "No script.env found"
set +o allexport

echo "Running script: $1"
/app/scala-cli run --verbose \
                   --jvm $JDK_VERSION \
                   --java-opt "-XX:+UseZGC" \
                   --java-opt "-XX:+ZGenerational" \
                   --extra-jar /app/lobster-uber.jar \
                   "$1" 
