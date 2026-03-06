import http from "k6/http";
import { check } from "k6";
import { Rate } from "k6/metrics";

const errorRate = new Rate("rpc_errors");

const TARGET = __ENV.TARGET_URL || "http://localhost:8082";
const BATCH = __ENV.BATCH === "true";
const method = __ENV.RPC_METHOD || "eth_blockNumber";

function buildPayload() {
  const req = { jsonrpc: "2.0", method: method, params: [], id: 1 };
  if (!BATCH) return JSON.stringify(req);
  return JSON.stringify([
    { jsonrpc: "2.0", method: method, params: [], id: 1 },
    { jsonrpc: "2.0", method: method, params: [], id: 2 },
    { jsonrpc: "2.0", method: method, params: [], id: 3 },
  ]);
}

const payload = buildPayload();
const headers = { "Content-Type": "application/json" };

export const options = {
  scenarios: {
    ramp_to_ceiling: {
      executor: "ramping-arrival-rate",
      startRate: 50,
      timeUnit: "1s",
      preAllocatedVUs: 20,
      maxVUs: 200,
      stages: [
        { duration: "5s", target: 100 },
        { duration: "10s", target: 300 },
        { duration: "10s", target: 500 },
        { duration: "10s", target: 500 },
        { duration: "5s", target: 0 },
      ],
    },
  },
};

export default function () {
  const res = http.post(TARGET, payload, { headers });

  const ok = check(res, {
    "status 200": (r) => r.status === 200,
  });

  errorRate.add(!ok);
}
