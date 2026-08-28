import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Gauge, Rate } from 'k6/metrics';

import {
  buildOperation,
  classifyUpload,
  deviceID,
  loadUserID,
  maxPrometheusMetric,
  operationID,
  parseCacheVersion,
  sumPrometheusMetric,
} from './load_helpers.mjs';

const baseURL = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/+$/, '');
const relayMetricsURL = __ENV.RELAY_METRICS_URL || 'http://127.0.0.1:8081/metrics';
const userIDBase = __ENV.USER_ID_BASE || '9000000000000';
const duration = __ENV.DURATION || '30s';
const pullVUs = environmentInteger('PULL_VUS', 4, 0);
const uploadVUs = environmentInteger('UPLOAD_VUS', 4, 0);
const conflictVUs = environmentInteger('CONFLICT_VUS', 4, 0);
const conflictUsers = environmentInteger('CONFLICT_USERS', 1, 1);
const metricsEvery = environmentInteger('METRICS_EVERY', 10, 1);
const conflictPause = environmentNumber('CONFLICT_PAUSE_SECONDS', 0.02, 0);

const scenarios = {};
addScenario(scenarios, 'pulls', pullVUs, 'pullWorkload');
addScenario(scenarios, 'uploads', uploadVUs, 'uploadWorkload');
addScenario(scenarios, 'conflicts', conflictVUs, 'conflictWorkload');
if (Object.keys(scenarios).length === 0) {
  throw new Error('at least one load scenario must have a positive VU count');
}

export const options = {
  scenarios,
  thresholds: {
    checks: ['rate>0.99'],
    http_req_failed: ['rate<0.01'],
    'http_req_duration{route:shelf_list}': ['p(95)<500'],
    'http_req_duration{route:shelf_update}': ['p(95)<750'],
    bookshelf_load_unexpected_response_rate: ['rate<0.01'],
  },
};

const operations = new Counter('bookshelf_load_operations_total');
const uploadApplied = new Counter('bookshelf_load_upload_applied_total');
const uploadStale = new Counter('bookshelf_load_cache_stale_total');
const uploadBusy = new Counter('bookshelf_load_sync_busy_total');
const unexpectedResponses = new Rate('bookshelf_load_unexpected_response_rate');
const outboxPending = new Gauge('bookshelf_load_outbox_pending');
const outboxProcessing = new Gauge('bookshelf_load_outbox_processing');
const outboxDead = new Gauge('bookshelf_load_outbox_dead');
const outboxOldestAge = new Gauge('bookshelf_load_outbox_oldest_age_seconds');
const outboxCollectErrors = new Gauge('bookshelf_load_outbox_collect_errors');

export function pullWorkload() {
  const userID = loadUserID(userIDBase, 0, __VU);
  const device = deviceID(0, __VU);
  pullCurrentVersion(userID, device, 'pull');
  sampleRelayMetrics();
}

export function uploadWorkload() {
  const userID = loadUserID(userIDBase, 1, __VU);
  const device = deviceID(1, __VU);
  const bookID = String(1_000_000 + __VU);
  uploadAfterPull(userID, device, bookID, 1, false);
  sampleRelayMetrics();
}

export function conflictWorkload() {
  const sharedIndex = ((__VU - 1) % conflictUsers) + 1;
  const userID = loadUserID(userIDBase, 2, sharedIndex);
  const device = deviceID(2, __VU);
  const bookID = String(2_000_000 + sharedIndex);
  uploadAfterPull(userID, device, bookID, 2, true);
  sampleRelayMetrics();
}

export default function defaultWorkload() {
  pullWorkload();
}

function uploadAfterPull(userID, device, bookID, scenario, allowConflict) {
  const workflow = allowConflict ? 'conflict' : 'upload';
  const cacheVersion = pullCurrentVersion(userID, device, workflow);
  if (cacheVersion === null) {
    return;
  }
  if (allowConflict && conflictPause > 0) {
    sleep(conflictPause);
  }

  const now = Date.now();
  const operation = buildOperation({
    iteration: __ITER,
    bookID,
    changedAtMS: now,
    operationID: operationID(scenario, __VU, __ITER + 1),
  });
  const response = http.post(
    `${baseURL}/api/v1/shelf/update?cache_ver=${cacheVersion}`,
    JSON.stringify({ device_id: device, client_now_ms: now, items: [operation] }),
    {
      headers: requestHeaders(userID, device, true),
      tags: { workflow, route: 'shelf_update' },
      responseCallback: http.expectedStatuses(200, 409),
    },
  );
  operations.add(1, { workflow, operation: 'upload' });
  const classification = classifyUpload(response.status, response.body);
  const accepted = classification === 'applied' || (allowConflict && (classification === 'stale' || classification === 'busy'));
  unexpectedResponses.add(!accepted, { workflow, operation: 'upload' });
  check(response, { 'upload returns an expected result': () => accepted }, { workflow, route: 'shelf_update' });

  if (classification === 'applied') {
    uploadApplied.add(1, { workflow });
  } else if (classification === 'stale') {
    uploadStale.add(1, { workflow });
  } else if (classification === 'busy') {
    uploadBusy.add(1, { workflow });
  }
}

function pullCurrentVersion(userID, device, workflow) {
  const response = http.get(`${baseURL}/api/v1/shelf/list?page=1&limit=200`, {
    headers: requestHeaders(userID, device, false),
    tags: { workflow, route: 'shelf_list' },
    responseCallback: http.expectedStatuses(200),
  });
  operations.add(1, { workflow, operation: 'pull' });
  const cacheVersion = response.status === 200 ? parseCacheVersion(response.body) : null;
  const succeeded = cacheVersion !== null;
  unexpectedResponses.add(!succeeded, { workflow, operation: 'pull' });
  check(response, { 'pull returns a final-page cache version': () => succeeded }, { workflow, route: 'shelf_list' });
  return cacheVersion;
}

function sampleRelayMetrics() {
  if (__VU !== 1 || __ITER % metricsEvery !== 0) {
    return;
  }
  const response = http.get(relayMetricsURL, {
    tags: { workflow: 'observability', route: 'relay_metrics' },
    responseCallback: http.expectedStatuses(200),
  });
  const succeeded = response.status === 200;
  unexpectedResponses.add(!succeeded, { workflow: 'observability', operation: 'metrics' });
  check(response, { 'Relay metrics scrape succeeds': () => succeeded }, { workflow: 'observability', route: 'relay_metrics' });
  if (!succeeded) {
    return;
  }
  const tags = { workflow: 'observability' };
  outboxPending.add(sumPrometheusMetric(response.body, 'bookshelf_outbox_events', { status: 'PENDING' }), tags);
  outboxProcessing.add(sumPrometheusMetric(response.body, 'bookshelf_outbox_events', { status: 'PROCESSING' }), tags);
  outboxDead.add(sumPrometheusMetric(response.body, 'bookshelf_outbox_events', { status: 'DEAD' }), tags);
  outboxOldestAge.add(maxPrometheusMetric(response.body, 'bookshelf_outbox_oldest_age_seconds'), tags);
  outboxCollectErrors.add(sumPrometheusMetric(response.body, 'bookshelf_outbox_collect_errors'), tags);
}

function requestHeaders(userID, device, json) {
  const headers = {
    'X-User-ID': userID,
    'X-Device-ID': device,
  };
  if (json) {
    headers['Content-Type'] = 'application/json';
  }
  return headers;
}

function addScenario(target, name, vus, exec) {
  if (vus > 0) {
    target[name] = { executor: 'constant-vus', exec, vus, duration };
  }
}

function environmentInteger(name, fallback, minimum) {
  const raw = __ENV[name];
  const value = raw === undefined || raw === '' ? fallback : Number(raw);
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new Error(`${name} must be an integer greater than or equal to ${minimum}`);
  }
  return value;
}

function environmentNumber(name, fallback, minimum) {
  const raw = __ENV[name];
  const value = raw === undefined || raw === '' ? fallback : Number(raw);
  if (!Number.isFinite(value) || value < minimum) {
    throw new Error(`${name} must be a number greater than or equal to ${minimum}`);
  }
  return value;
}
