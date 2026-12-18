import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';

const base = __ENV.BASE_URL || 'http://localhost:8000';
const rate = Number(__ENV.RATE || 3800);
const duration = Number(__ENV.SECONDS || 20);
const body = JSON.stringify({
  item_id: 1, seller_id: 1, is_verified_seller: false, images_qty: 0,
  name: 'Bike', description: 'Load test', category: 1,
});

function stage(rps, seconds, start, vus) {
  return {
    executor: 'constant-arrival-rate', rate: rps, timeUnit: '1s',
    startTime: start + 's', duration: seconds + 's',
    preAllocatedVUs: vus, maxVUs: vus, gracefulStop: '8s',
  };
}

export const options = {
  scenarios: {
    baseline: stage(20, 6, 0, 40),
    stress: stage(rate, duration, 6, 2000),
    recovery: stage(20, 12, 6 + duration, 80),
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

function metrics(name) {
  return {
    ok: new Trend(name + '_ok_ms', true),
    failed: new Rate(name + '_failed'),
    rejected: new Counter(name + '_rejected'),
  };
}

const baseline = metrics('baseline');
const stress = metrics('stress');
const recovery = Array.from({ length: 6 }, (_, i) => metrics('after_' + (i * 2) + 's'));

export default function () {
  const phase = exec.scenario.name;
  // Окна восстановления определяем по старту запроса. Поздние ответы нагрузки
  // остаются в stress и не попадают в выборку новых запросов после неё.
  const window = Math.min(5, Math.floor((Date.now() - exec.scenario.startTime) / 2000));
  const stats = phase === 'stress' ? stress : phase === 'baseline' ? baseline : recovery[window];
  const res = http.post(base + '/predict', body, {
    headers: { 'Content-Type': 'application/json' }, timeout: '8s',
  });
  const ok = res.status === 200;
  stats.failed.add(!ok);
  stats.rejected.add(res.status === 503 && !!res.headers['Retry-After'] ? 1 : 0);
  if (ok) stats.ok.add(res.timings.duration);
}
