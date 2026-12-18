import http from 'k6/http';
import { Rate } from 'k6/metrics';

const base = __ENV.BASE_URL || 'http://localhost:8000';
const rate = Number(__ENV.RATE || 50);
const available = new Rate('available');
const fast = new Rate('within_latency_slo');

export const options = {
  scenarios: {
    simple: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '1m',
      preAllocatedVUs: Math.min(300, Math.ceil(rate * 0.4) + 10),
      maxVUs: Math.min(2000, Math.max(600, Math.ceil(rate * 0.75))),
    },
  },
  thresholds: {
    available: ['rate>=0.995'],
    within_latency_slo: ['rate>=0.99'],
    http_req_failed: ['rate<=0.005'],
    dropped_iterations: ['count==0'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
  systemTags: ['status', 'method', 'name', 'scenario', 'expected_response'],
};

export default function () {
  const itemId = 1000001 + Math.floor(Math.random() * 1000);
  const response = http.post(base + '/simple_predict?item_id=' + itemId, null, {
    tags: { name: 'POST /simple_predict' },
    timeout: '8s',
  });
  available.add(response.status > 0 && response.status < 500);
  fast.add(response.status > 0 && response.timings.duration <= 400);
}
