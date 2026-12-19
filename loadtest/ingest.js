// k6 load test for POST /v1/events.
//   k6 run -e API_KEY=... -e RATE=150 -e BATCH=100 -e DURATION=60s loadtest/ingest.js
// Every event_id is unique per run (RUN_ID), so ClickHouse counts can be
// compared with what k6 saw accepted (see scripts/drills.sh).
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const KEY = __ENV.API_KEY;
const RATE = Number(__ENV.RATE || 100);       // requests per second
const BATCH = Number(__ENV.BATCH || 100);     // events per request
const RUN = __ENV.RUN_ID || `${Date.now()}`;
const TYPES = ['page.view', 'click', 'add_to_cart', 'checkout', 'search'];

const accepted = new Counter('events_accepted');
const backpressure = new Counter('backpressure_responses'); // 429/503 (expected under overload)

export const options = {
  discardResponseBodies: false,
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    ingest: {
      executor: 'constant-arrival-rate',
      rate: RATE, timeUnit: '1s', duration: __ENV.DURATION || '60s',
      preAllocatedVUs: Math.max(20, RATE), maxVUs: Math.max(50, RATE * 4),
    },
  },
  thresholds: {
    // 202/429/503 are expected (429/503 = backpressure, counted separately);
    // anything else (500, 400, 401, timeouts) is a failure.
    http_req_failed: ['rate<0.001'],
    'http_req_duration{status:202}': ['p(99)<250'],
  },
};

http.setResponseCallback(http.expectedStatuses(202, 429, 503));

export default function () {
  const now = new Date().toISOString();
  const events = [];
  for (let i = 0; i < BATCH; i++) {
    const u = Math.floor(Math.random() * 5000);
    events.push({
      event_id: `${RUN}_${__VU}_${__ITER}_${i}`,
      type: TYPES[(u + i) % TYPES.length],
      ts: now,
      user_id: `u${u}`,
      session_id: `s${u}_${__VU}`,
      properties: { path: `/p/${u % 200}`, ref: 'k6', w: 1280 },
    });
  }
  const res = http.post(`${BASE}/v1/events`, JSON.stringify({ events }), {
    headers: { 'Content-Type': 'application/json', 'X-API-Key': KEY },
    timeout: '10s',
  });
  if (res.status === 202) {
    const n = res.json('accepted');
    accepted.add(n);
    // Ack log for the drills' exact zero-loss check (one line per 202).
    if (__ENV.ACK_LOG) console.log(`ACK ${RUN}_${__VU}_${__ITER} ${n}`);
  } else if (res.status === 429 || res.status === 503) {
    backpressure.add(1);
    check(res, { 'backpressure has Retry-After': (r) => !!r.headers['Retry-After'] });
  }
  check(res, { 'status is 202/429/503': (r) => [202, 429, 503].includes(r.status) });
}
