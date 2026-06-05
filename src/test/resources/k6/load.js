// SPDX-FileCopyrightText: 2024 Ledger SAS
// SPDX-License-Identifier: Apache-2.0

import http from "k6/http";
import { check } from "k6";

const TARGET = __ENV.TARGET_URL || "http://localhost:8082";

const lightRequestPayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "eth_blockNumber",
  params: [],
  id: 1,
});

const heavyRequestPayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "eth_getLogs",
  params: [{ fromBlock: "0x0", toBlock: "latest" }],
  id: 1,
});

// Batch mixing a light call (eth_blockNumber), a meta call (eth_chainId), and
// a heavy call (eth_getLogs) — exercises the batch parsing path with a large
// response embedded in the array.
const batchRequestPayload = JSON.stringify([
  { jsonrpc: "2.0", method: "eth_blockNumber", params: [], id: 1 },
  { jsonrpc: "2.0", method: "eth_chainId", params: [], id: 2 },
  { jsonrpc: "2.0", method: "eth_getLogs", params: [{ fromBlock: "0x0", toBlock: "latest" }], id: 3 },
]);

export const options = {
  scenarios: {
    constant_load: {
      executor: "ramping-arrival-rate",
      startRate: 5,
      stages: [
        { target: 200, duration: "200s" },
        { target: 200, duration: "200s" },
      ],
      preAllocatedVUs: 500,
      maxVUs: 500,
    },
  },
};

export default function () {
  // 60% light single, 20% heavy single, 20% batch (light + heavy mixed)
  const r = Math.random();
  let payload;
  if (r < 0.60) {
    payload = lightRequestPayload;
  } else if (r < 0.80) {
    payload = heavyRequestPayload;
  } else {
    payload = batchRequestPayload;
  }

  const res = http.post(TARGET, payload, {
    headers: { "Content-Type": "application/json" },
    timeout: "30s",
  });

  const ok = check(res, {
    "status 200": (r) => r.status === 200,
  });

  if (!ok) {
    console.error(
      `[DEBUG] status=${res.status} url=${TARGET} body=${res.body ? res.body.substring(0, 500) : "<empty>"}`
    );
  }
}
