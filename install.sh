rm -rf lobster-*
sbt 'clean;Universal/packageBin'
unzip target/universal/lobster*
