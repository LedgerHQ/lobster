import http from "k6/http";
import { check } from "k6";

const TARGET = __ENV.TARGET_URL;
const SCENARIO = __ENV.SCENARIO || "small";
const RATE = parseInt(__ENV.RATE || "20", 10);
const DURATION = __ENV.DURATION || "15s";

const smallPayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "getSlot",
  params: [],
  id: 1,
});

const mediumPayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "getSignaturesForAddress",
  params: ["EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", { limit: 100 }],
  id: 1,
});

const largePayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "getSignaturesForAddress",
  params: ["EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", { limit: 1000 }],
  id: 1,
});

const batch5Payload = JSON.stringify([
  { jsonrpc: "2.0", method: "getSlot", params: [], id: 1 },
  { jsonrpc: "2.0", method: "getBlockHeight", params: [], id: 2 },
  { jsonrpc: "2.0", method: "getEpochInfo", params: [], id: 3 },
  { jsonrpc: "2.0", method: "getVersion", params: [], id: 4 },
  { jsonrpc: "2.0", method: "getHealth", params: [], id: 5 },
]);

export const options = {
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: DURATION,
      preAllocatedVUs: Math.min(RATE, 100),
      maxVUs: 200,
    },
  },
  discardResponseBodies: true,
};

const params = {
  headers: { "Content-Type": "application/json" },
  timeout: "30s",
};

export default function () {
  let payload = smallPayload;
  if (SCENARIO === "medium") payload = mediumPayload;
  else if (SCENARIO === "large") payload = largePayload;
  else if (SCENARIO === "batch5") payload = batch5Payload;

  const res = http.post(TARGET, payload, params);
  check(res, { "status 200": (r) => r.status === 200 });
}
