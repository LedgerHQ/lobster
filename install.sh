# SPDX-FileCopyrightText: 2025 Ledger SAS
#
# SPDX-License-Identifier: Apache-2.0

rm -rf lobster-*
sbt 'clean;Universal/packageBin'
unzip target/universal/lobster*
