import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const SALE_ID = __ENV.SALE_ID || '1';
const TOTAL_USERS = parseInt(__ENV.TOTAL_USERS || '50000', 10);
const VUS = parseInt(__ENV.VUS || '500', 10);

const soldOutCounter = new Counter('reserve_sold_out');
const confirmingCounter = new Counter('reserve_confirming');
const pausedCounter = new Counter('reserve_paused');
const rateLimitedCounter = new Counter('reserve_rate_limited');
const duplicateCounter = new Counter('reserve_duplicate');
const successCounter = new Counter('reserve_success');
const errorCounter = new Counter('reserve_other_error');
const reserveDuration = new Trend('reserve_duration_ms');

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    flash_sale_50k: {
      executor: 'shared-iterations',
      vus: VUS,
      iterations: TOTAL_USERS,
      maxDuration: '60s',
    },
  },
  thresholds: {
    checks: ['rate>0.99'],
  },
};

export default function () {
  const userId = (exec.scenario.iterationInTest % TOTAL_USERS) + 1;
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
