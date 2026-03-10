import http from "k6/http";
import { check } from "k6";

const TARGET = __ENV.TARGET_URL || "http://localhost:8082";

/** Request body that triggers a heavy response from MockJsonRpcBackend */
const heavyResponseRequestPayload = JSON.stringify({
  jsonrpc: "2.0",
  method: "eth_getLogs",
  params: [{ fromBlock: "0x0", toBlock: "latest" }],
  id: 1,
});

let errorLogged = false;

export const options = {
  scenarios: {
    constant_load: {
      executor: "ramping-arrival-rate",
      startRate: 500,
      stages: [
        { target: 500, duration: "300s" },
      ],
      preAllocatedVUs: 250,
      maxVUs: 500,
    },
  },
  thresholds: {
    checks: [{ threshold: "rate==1", abortOnFail: false }],
  },
};

export default function () {
  const res = http.post(
    TARGET,
    heavyResponseRequestPayload,
    {
      headers: { "Content-Type": "application/json" },
      timeout: "30s"
    }
  );

  const ok = check(res, {
    "status 200": (r) => r.status === 200,
  });

  if (!ok && !errorLogged) {
    console.error(
      `[DEBUG] status=${res.status} url=${TARGET} body=${res.body ? res.body.substring(0, 500) : "<empty>"
      }`
    );
    errorLogged = true;
  }
}
