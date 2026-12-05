// Open-loop noisy-neighbour load for the v1 API.
//
// One k6 scenario per client, each a constant-arrival-rate executor, so the
// request rate is fixed and does not slow down when the server does (no
// coordinated omission). v1 has no tenants: the client name travels in the
// payload and is read back from Postgres with payload->>'client'.
//
// Env (all optional):
//   BASE_URL       default http://app:8000
//   PRIORITY       default critical   (one class for every client, see README)
//   DURATION       default 180s
//   QUIET_CLIENTS  default 4
//   QUIET_RPM      default 12         (jobs per minute per quiet client)
//   NOISY_RPM      default 120        (jobs per minute for client A; 0 = no noisy client)

import http from "k6/http";
import { check } from "k6";
import { Counter } from "k6/metrics";

const BASE_URL = __ENV.BASE_URL || "http://app:8000";
const PRIORITY = __ENV.PRIORITY || "critical";
const DURATION = __ENV.DURATION || "180s";
const QUIET_CLIENTS = parseInt(__ENV.QUIET_CLIENTS || "4", 10);
const QUIET_RPM = parseInt(__ENV.QUIET_RPM || "12", 10);
const NOISY_RPM = parseInt(__ENV.NOISY_RPM || "120", 10);

const accepted = new Counter("jobs_accepted");
const rejected = new Counter("jobs_rejected");

function clientScenario(client, rpm) {
  return {
    executor: "constant-arrival-rate",
    rate: rpm,
    timeUnit: "1m",
    duration: DURATION,
    preAllocatedVUs: 5,
    maxVUs: 50,
    exec: "submit",
    env: { CLIENT: client },
    tags: { client },
  };
}

const scenarios = {};
if (NOISY_RPM > 0) scenarios.client_A = clientScenario("A", NOISY_RPM);
"BCDEFGH"
  .slice(0, QUIET_CLIENTS)
  .split("")
  .forEach((c) => (scenarios[`client_${c}`] = clientScenario(c, QUIET_RPM)));

export const options = {
  scenarios,
  thresholds: {
    // Any rejection invalidates the run: the measured waits would only
    // cover the jobs that got in.
    jobs_rejected: ["count==0"],
  },
};

export function submit() {
  const body = JSON.stringify({
    payload: { type: "send_email", to: "bench@example.com", client: __ENV.CLIENT },
    priority: PRIORITY,
  });
  const res = http.post(`${BASE_URL}/jobs`, body, {
    headers: { "Content-Type": "application/json" },
  });
  const ok = check(res, { "status is 202": (r) => r.status === 202 });
  if (ok) accepted.add(1, { client: __ENV.CLIENT });
  else rejected.add(1, { client: __ENV.CLIENT, status: String(res.status) });
}
