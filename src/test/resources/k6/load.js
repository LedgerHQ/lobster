import http from "k6/http";
import { check } from "k6";

const TARGET = __ENV.TARGET_URL || "http://localhost:8082";
const heavyRatio = parseFloat(__ENV.HEAVY_RATIO || "0.2");

const lightPayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "eth_blockNumber",
  params: [],
  id: 1,
});

const heavyPayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "eth_getLogs",
  params: [{ fromBlock: "0x0", toBlock: "latest" }],
  id: 1,
});

const headers = { "Content-Type": "application/json" };

let errorLogged = false;

export const options = {
  scenarios: {
    constant_load: {
      executor: "constant-arrival-rate",
      rate: 200,
      timeUnit: "1s",
      duration: "15s",
      preAllocatedVUs: 100,
      maxVUs: 200,
    },
  },
  thresholds: {
    checks: [{ threshold: "rate==1", abortOnFail: false }],
  },
};

export default function () {
  const body = Math.random() < heavyRatio ? heavyPayload : lightPayload;
  const res = http.post(TARGET, body, { headers });

  const ok = check(res, {
    "status 200": (r) => r.status === 200,
  });

  if (!ok && !errorLogged) {
    console.error(
      `[DEBUG] status=${res.status} url=${TARGET} body=${
        res.body ? res.body.substring(0, 500) : "<empty>"
      }`
    );
    errorLogged = true;
  }
}
