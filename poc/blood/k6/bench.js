import http from "k6/http";
import { check } from "k6";

const TARGET = __ENV.TARGET_URL;
const SCENARIO = __ENV.SCENARIO || "small";
const VUS = parseInt(__ENV.VUS || "64", 10);
const DURATION = __ENV.DURATION || "20s";

const smallPayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "eth_blockNumber",
  params: [],
  id: 1,
});

const mediumPayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "eth_getBlockByNumber",
  params: ["latest", true],
  id: 1,
});

const largePayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "eth_getLogs",
  params: [{ fromBlock: "0x13c6b00", toBlock: "latest" }],
  id: 1,
});

const batch10Payload = JSON.stringify(
  Array.from({ length: 10 }, (_, i) => ({
    jsonrpc: "2.0",
    method: "eth_blockNumber",
    params: [],
    id: i + 1,
  }))
);

export const options = {
  vus: VUS,
  duration: DURATION,
  discardResponseBodies: true,
};

const params = {
  headers: { "Content-Type": "application/json" },
  timeout: "30s",
};

export default function () {
  let payload;
  if (SCENARIO === "small") {
    payload = smallPayload;
  } else if (SCENARIO === "medium") {
    payload = mediumPayload;
  } else if (SCENARIO === "large") {
    payload = largePayload;
  } else if (SCENARIO === "batch10") {
    payload = batch10Payload;
  } else {
    const r = Math.random();
    if (r < 0.6) payload = smallPayload;
    else if (r < 0.8) payload = mediumPayload;
    else if (r < 0.9) payload = largePayload;
    else payload = batch10Payload;
  }

  const res = http.post(TARGET, payload, params);
  check(res, { "status 200": (r) => r.status === 200 });
}
