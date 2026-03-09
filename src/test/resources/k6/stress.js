import http from "k6/http";
import { check } from "k6";
import { Rate, Counter } from "k6/metrics";

const errorRate = new Rate("rpc_errors");
const status4xx = new Counter("status_4xx");
const status5xx = new Counter("status_5xx");
const statusOther = new Counter("status_other");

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
  const body = Math.random() < heavyRatio ? heavyPayload : lightPayload;
  const res = http.post(TARGET, body, { headers });

  if (res.status >= 400 && res.status < 500) status4xx.add(1);
  else if (res.status >= 500) status5xx.add(1);
  else if (res.status !== 200) statusOther.add(1);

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

  errorRate.add(!ok);
}
