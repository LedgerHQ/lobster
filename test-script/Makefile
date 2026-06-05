# SPDX-FileCopyrightText: 2024 Ledger SAS
# SPDX-License-Identifier: Apache-2.0

SHELL := /bin/bash

PAYLOAD ?=
TIMEOUT ?= 120

PROJECT_ROOT := $(abspath ..)
RESULT_DIR   := results/$(shell date +"%Y-%m-%d_%H-%M-%S")

-include .env

.PHONY: run clean help

help:
	@echo "Usage: make run URL=<backend> PAYLOAD=<jsonrpc> [TIMEOUT=120]"
	@echo ""
	@echo "PAYLOAD is the raw JSON-RPC body (single request or batch array)."
	@echo ""
	@echo "Examples:"
	@echo "  make run URL=https://explorers.api.vault.ledger-test.com/nodes/eth \\"
	@echo "           PAYLOAD='{\"jsonrpc\":\"2.0\",\"method\":\"trace_block\",\"params\":[\"0x177C321\"],\"id\":1}'"
	@echo ""
	@echo "  make run URL=https://explorers.api.vault.ledger-test.com/nodes/eth \\"
	@echo "           PAYLOAD='[{\"jsonrpc\":\"2.0\",\"method\":\"trace_block\",\"params\":[\"0x177C321\"],\"id\":1},{\"jsonrpc\":\"2.0\",\"method\":\"eth_blockNumber\",\"params\":[],\"id\":2}]'"

run:
ifndef URL
	$(error URL is required. Run 'make help' for usage)
endif
ifndef PAYLOAD
	$(error PAYLOAD is required. Run 'make help' for usage)
endif
	@mkdir -p $(RESULT_DIR)
	@echo "Building uber jar..."
	cd $(PROJECT_ROOT) && sbt assembly 2>&1 | tee $(abspath $(RESULT_DIR))/build.log | tail -3
	@test -f $(PROJECT_ROOT)/target/lobster-uber.jar || { echo "ERROR: sbt assembly failed"; exit 1; }
	@{ \
		echo "Starting Lobster..."; \
		BACKEND_URL="$(URL)" NODE_AUTH_TOKEN="$(NODE_AUTH_TOKEN)" \
			java -jar $(PROJECT_ROOT)/target/lobster-uber.jar $(abspath topology.toml) \
			> $(RESULT_DIR)/lobster.log 2>&1 & \
		LOBSTER_PID=$$!; \
		trap "kill $$LOBSTER_PID 2>/dev/null" EXIT; \
		for i in $$(seq 1 30); do \
			curl -s -o /dev/null --connect-timeout 1 http://localhost:8082 2>/dev/null && break; \
			[ "$$i" -eq 30 ] && { echo "ERROR: Lobster timeout"; exit 1; }; \
			sleep 1; \
		done; \
		echo '$(PAYLOAD)' > $(RESULT_DIR)/request.json; \
		echo "Sending payload..."; \
		curl -s -o $(RESULT_DIR)/response.json -w "HTTP %{http_code}  %{time_total}s  %{size_download} bytes\n" \
			--max-time $(TIMEOUT) -X POST http://localhost:8082 \
			-H "Content-Type: application/json" -d @$(RESULT_DIR)/request.json; \
		echo "Results: $(RESULT_DIR)/"; \
	}

clean:
	rm -rf results/
