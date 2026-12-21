// Sends payments, refunds and reads at a fixed rate, whatever the response times are.
import http from 'k6/http';
import { check } from 'k6';
import { uuidv4 } from './uuid.js';

const base = __ENV.BASE_URL || 'http://localhost:8080';
const admin = 'tr_00000000000000000000000000000001_demo-admin';
const rate = Number(__ENV.RATE || 300);
// The limit is 100 requests per second for each API key.
const keyCount = Math.ceil(rate / 50);
const merchants = Number(__ENV.MERCHANTS || keyCount);

export const options = {
  scenarios: {
    payments: {
      executor: 'ramping-arrival-rate',
      startRate: 10,
      timeUnit: '1s',
      preAllocatedVUs: rate,
      maxVUs: rate * 4,
      stages: [
        { target: rate, duration: '10s' },
        { target: rate, duration: '40s' },
      ],
    },
  },
  thresholds: {
    'http_req_failed{kind:create}': ['rate<0.001'],
    'http_req_duration{kind:create}': ['p(95)<150', 'p(99)<400'],
    'http_req_duration{kind:read}': ['p(95)<50'],
    checks: ['rate>0.999'],
    dropped_iterations: ['count==0'],
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
};

function call(method, path, key, body, kind) {
  return http.request(method, base + path, body && JSON.stringify(body), {
    headers: { Authorization: `Bearer ${key}`, 'Content-Type': 'application/json', 'Idempotency-Key': uuidv4() },
    tags: { kind, name: `${method} ${path.replace(/[0-9a-f-]{36}/, '{id}')}` },
  });
}

export function setup() {
  const ids = [];
  for (let i = 0; i < merchants; i++) {
    const id = call('POST', '/v1/admin/merchants', admin, {
      name: `Load ${i}`,
      currencies: [{ currency: 'EUR', fee_bps: 270, fee_fixed: 30, negative_balance_limit: 100000 }],
    }, 'setup').json('id');
    call('PUT', `/v1/admin/merchants/${id}/routing-rules`, admin, { rules: [{ providers: ['alpha', 'bravo'] }] }, 'setup');
    ids.push(id);
  }
  const keys = [];
  for (let i = 0; i < keyCount; i++) {
    keys.push(call('POST', `/v1/admin/merchants/${ids[i % merchants]}/api-keys`, admin, { label: 'load' }, 'setup').json('secret'));
  }
  return keys;
}

export default function (keys) {
  const key = keys[Math.floor(Math.random() * keys.length)];
  const amount = 100 + Math.floor(Math.random() * 50000);
  const created = call('POST', '/v1/payments', key, { amount, currency: 'EUR', payment_token: 'tok_ok' }, 'create');
  if (!check(created, { captured: (r) => r.status === 201 && r.json('status') === 'captured' })) return;
  const path = `/v1/payments/${created.json('id')}`;
  if (Math.random() < 0.2) {
    check(call('GET', path, key, null, 'read'), { read: (r) => r.status === 200 && r.json('amount') === amount });
  }
  if (Math.random() < 0.1) {
    check(call('POST', `${path}/refunds`, key, { amount: 50 }, 'refund'), { refunded: (r) => r.json('status') === 'succeeded' });
  }
}
