// War scenario (W5-04, RIZ-37): every virtual user is a buyer who opens the sale at the same moment, joins the
// waiting room, polls until admitted (honouring retry_after_seconds), reserves one ticket and checks out with an
// Idempotency-Key. Payment happens on its own: the payment simulator runs with AUTO_PAY and calls the webhook.
//
// Run through `make loadtest-run` (loadtest/README.md). Settings, all optional:
//   VUS             number of buyers (default: every user in data/users.json, 5,000 after the default seed)
//   BASE_URL        API (default http://127.0.0.1:18082)
//   SOLDOUT_GRACE   how long a buyer keeps polling after the queue reports SOLD_OUT, in seconds (default 30):
//                   stock can come back when a hold expires, so buyers do not leave at the first SOLD_OUT
//   MAX_DURATION    hard stop for the scenario (default 15m)
//   RESULTS_DIR     where handleSummary writes (default loadtest/results)
//   RUN_LABEL       name of the result files (default: a timestamp)
import http from 'k6/http';
import { sleep } from 'k6';
import { SharedArray } from 'k6/data';
import { Counter, Rate, Trend } from 'k6/metrics';
import exec from 'k6/execution';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:18082';
const SOLDOUT_GRACE_S = Number(__ENV.SOLDOUT_GRACE || 30);
const RESULTS_DIR = __ENV.RESULTS_DIR || 'loadtest/results';
const RUN_LABEL = __ENV.RUN_LABEL || new Date().toISOString().replace(/[:.]/g, '-');

const users = new SharedArray('users', () => JSON.parse(open('./data/users.json')).users);
const run = JSON.parse(open('./data/run.json'));
const VUS = Number(__ENV.VUS || users.length);
if (VUS > users.length) {
  throw new Error(`VUS=${VUS} but data/users.json has only ${users.length} buyers: seed more users`);
}

export const options = {
  discardResponseBodies: true,
  scenarios: {
    war: {
      // Every buyer starts at once (the sale opening) and buys at most once.
      executor: 'per-vu-iterations',
      vus: VUS,
      iterations: 1,
      maxDuration: __ENV.MAX_DURATION || '15m',
    },
  },
  thresholds: {
    // RIZ-37 step 2. Business answers (SOLD_OUT, ALREADY_RESERVED, ...) are expected statuses per endpoint
    // (see EXPECTED below), so http_req_failed only counts unexpected responses: errors, timeouts, 5xx, 429.
    http_req_failed: ['rate<0.01'],
    'http_req_duration{endpoint:reserve}': ['p(95)<300'],
    // Reporting only: k6 keeps per-endpoint numbers only for sub-metrics that have a threshold.
    'http_req_duration{endpoint:join}': ['max>=0'],
    'http_req_duration{endpoint:status}': ['max>=0'],
    'http_req_duration{endpoint:checkout}': ['max>=0'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  setupTimeout: '60s',
};

// Statuses that are a normal answer for each endpoint. Anything else is an unexpected failure.
const EXPECTED = {
  join: http.expectedStatuses(200),
  status: http.expectedStatuses(200),
  // 201 reserved; 409 SOLD_OUT / ALREADY_RESERVED / RESERVATION_IN_PROGRESS; 403 when the admission ran out
  reserve: http.expectedStatuses(201, 403, 409),
  // 201 order created; 409 when an order already exists (idempotent retry); 410 when the hold expired
  checkout: http.expectedStatuses(201, 409, 410),
};

const reservationSuccess = new Counter('reservation_success');
const soldOut = new Counter('sold_out');
const checkoutSuccess = new Counter('checkout_success');
const timeInQueue = new Trend('time_in_queue', true);
const unexpectedOutcome = new Rate('unexpected_outcome');

function params(user, endpoint, extraHeaders) {
  return {
    headers: Object.assign({
      Authorization: `Bearer ${user.token}`,
      'Content-Type': 'application/json',
      // The API trusts X-Forwarded-For only from the loopback (TRUSTED_PROXIES), where k6 runs: every buyer
      // gets its own client address, so the per-IP queue-join limit applies per buyer.
      'X-Forwarded-For': user.ip,
    }, extraHeaders || {}),
    tags: { endpoint },
    responseCallback: EXPECTED[endpoint],
    responseType: 'text',
    timeout: '30s',
  };
}

function json(res) {
  try {
    return JSON.parse(res.body);
  } catch (_) {
    return {};
  }
}

function errorCode(res) {
  const body = json(res);
  return (body.error && body.error.code) || '';
}

// uuidv4 for the Idempotency-Key (k6 has crypto.randomUUID in its web crypto API).
function uuid() {
  return crypto.randomUUID();
}

// Pick a category in proportion to its quota, so buyers spread like real ones.
function categoryOrder() {
  const total = run.categories.reduce((n, c) => n + c.quota, 0);
  let r = Math.random() * total;
  const first = run.categories.find((c) => (r -= c.quota) < 0) || run.categories[0];
  return [first].concat(run.categories.filter((c) => c.id !== first.id));
}

// waitForAdmission returns an admission token, or '' when the buyer gives up (sold out for too long).
function waitForAdmission(user) {
  const start = Date.now();
  let res = http.post(`${BASE_URL}/v1/events/${run.event_id}/queue/join`, null, params(user, 'join'));
  let soldOutSince = 0;
  for (;;) {
    if (res.status !== 200) {
      unexpectedOutcome.add(1, { step: 'queue' });
      return '';
    }
    const view = json(res);
    if (view.status === 'ADMITTED' && view.admission_token) {
      timeInQueue.add(Date.now() - start);
      return view.admission_token;
    }
    if (view.status === 'SOLD_OUT') {
      soldOutSince = soldOutSince || Date.now();
      if (Date.now() - soldOutSince > SOLDOUT_GRACE_S * 1000) {
        soldOut.add(1, { step: 'queue' });
        return '';
      }
    } else {
      soldOutSince = 0;
    }
    sleep(Math.max(1, Number(view.retry_after_seconds) || 1));
    res = http.get(`${BASE_URL}/v1/events/${run.event_id}/queue/status`, params(user, 'status'));
  }
}

// reserve tries the categories in order; SOLD_OUT in one moves to the next (the admission is given back on
// failure, design D6). Returns the reservation id or ''.
function reserve(user, token) {
  for (const cat of categoryOrder()) {
    const res = http.post(`${BASE_URL}/v1/reservations`, JSON.stringify({ category_id: cat.id, qty: 1 }),
      params(user, 'reserve', { 'X-Queue-Token': token }));
    if (res.status === 201) {
      reservationSuccess.add(1);
      return json(res).id;
    }
    const code = errorCode(res);
    if (code !== 'SOLD_OUT') {
      unexpectedOutcome.add(1, { step: 'reserve', code: code || String(res.status) });
      return '';
    }
  }
  soldOut.add(1, { step: 'reserve' });
  return '';
}

function checkout(user, reservationID) {
  const res = http.post(`${BASE_URL}/v1/checkout`, JSON.stringify({ reservation_id: reservationID }),
    params(user, 'checkout', { 'Idempotency-Key': uuid() }));
  if (res.status === 201) {
    checkoutSuccess.add(1);
    unexpectedOutcome.add(0, { step: 'checkout' });
    return;
  }
  unexpectedOutcome.add(1, { step: 'checkout', code: errorCode(res) || String(res.status) });
}

export default function () {
  const user = users[exec.vu.idInTest - 1];
  const token = waitForAdmission(user);
  if (!token) {
    return;
  }
  const reservationID = reserve(user, token);
  if (reservationID) {
    checkout(user, reservationID);
  }
}

function metric(data, name, stat) {
  const m = data.metrics[name];
  return m && m.values[stat] !== undefined ? m.values[stat] : null;
}

// handleSummary keeps the whole k6 summary as JSON plus a short text report, under loadtest/results/.
export function handleSummary(data) {
  const ms = (v) => (v === null ? '-' : `${v.toFixed(1)} ms`);
  const n = (name) => metric(data, name, 'count') || 0;
  const lines = [
    `run ${RUN_LABEL}: ${VUS} buyers, event ${run.event_id}, ${run.expected_sold} tickets`,
    `reservation_success ${n('reservation_success')}  checkout_success ${n('checkout_success')}  sold_out ${n('sold_out')}`,
    `http_reqs ${n('http_reqs')} (${(metric(data, 'http_reqs', 'rate') || 0).toFixed(1)}/s)  ` +
      `http_req_failed ${((metric(data, 'http_req_failed', 'rate') || 0) * 100).toFixed(3)}%  ` +
      `unexpected_outcome ${((metric(data, 'unexpected_outcome', 'rate') || 0) * 100).toFixed(3)}%`,
  ];
  for (const ep of ['join', 'status', 'reserve', 'checkout']) {
    const key = `http_req_duration{endpoint:${ep}}`;
    lines.push(`${ep.padEnd(9)} p95 ${ms(metric(data, key, 'p(95)'))}  p99 ${ms(metric(data, key, 'p(99)'))}  max ${ms(metric(data, key, 'max'))}`);
  }
  lines.push(`time_in_queue p50 ${ms(metric(data, 'time_in_queue', 'med'))}  p95 ${ms(metric(data, 'time_in_queue', 'p(95)'))}`);
  const text = lines.join('\n') + '\n';
  return {
    stdout: text,
    [`${RESULTS_DIR}/${RUN_LABEL}.summary.json`]: JSON.stringify(data, null, 2),
    [`${RESULTS_DIR}/${RUN_LABEL}.summary.txt`]: text,
  };
}
