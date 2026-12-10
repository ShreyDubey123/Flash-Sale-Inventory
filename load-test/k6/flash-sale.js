import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const SALE_ID = __ENV.SALE_ID || '1';
const TOTAL_USERS = parseInt(__ENV.TOTAL_USERS || '50000', 10);

const soldOutCounter = new Counter('reserve_sold_out');
const confirmingCounter = new Counter('reserve_confirming');
const pausedCounter = new Counter('reserve_paused');
const rateLimitedCounter = new Counter('reserve_rate_limited');
const duplicateCounter = new Counter('reserve_duplicate');
const successCounter = new Counter('reserve_success');
const errorCounter = new Counter('reserve_other_error');
const reserveDuration = new Trend('reserve_duration_ms');

export const options = {
  scenarios: {
    flash_sale_spike: {
      executor: 'ramping-arrival-rate',
      startRate: 5000,
      timeUnit: '1s',
      preAllocatedVUs: 1000,
      maxVUs: 5000,
      stages: [
        { target: 20000, duration: '1s' },
        { target: 20000, duration: '2s' },
      ],
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<250'],
  },
};

export default function () {
  const userId = ((__VU - 1) * 100000 + __ITER) % TOTAL_USERS + 1;
  const res = http.post(
    `${BASE_URL}/api/sales/${SALE_ID}/reservations`,
    null,
    {
      headers: {
        'X-User-Id': String(userId),
      },
    }
  );

  reserveDuration.add(res.timings.duration);

  if (res.status === 200) {
    successCounter.add(1);
  } else if (res.status === 202) {
    confirmingCounter.add(1);
  } else if (res.status === 409) {
    const body = res.body || '';
    if (body.includes('DUPLICATE')) {
      duplicateCounter.add(1);
    } else {
      soldOutCounter.add(1);
    }
  } else if (res.status === 429) {
    rateLimitedCounter.add(1);
  } else if (res.status === 503) {
    pausedCounter.add(1);
  } else {
    errorCounter.add(1);
  }

  check(res, {
    'valid flash-sale status': (r) =>
      r.status === 200 || r.status === 202 || r.status === 409 || r.status === 429 || r.status === 503,
  });
}
