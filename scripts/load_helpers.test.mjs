import assert from 'node:assert/strict';
import test from 'node:test';

import {
  buildOperation,
  classifyUpload,
  loadUserID,
  maxPrometheusMetric,
  operationID,
  parseCacheVersion,
  sumPrometheusMetric,
} from './load_helpers.mjs';

test('load users start at the configured high base and remain scenario-isolated', () => {
  assert.equal(loadUserID('9000000000000', 2, 7), '9000002000007');
  assert.notEqual(loadUserID('9000000000000', 1, 7), loadUserID('9000000000000', 2, 7));
  assert.throws(() => loadUserID('9007199254740991', 1, 1), /safe integer/);
});

test('operation IDs are canonical, deterministic, and iteration-specific', () => {
  assert.match(operationID(2, 7, 11), /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-8[0-9a-f]{3}-[0-9a-f]{12}$/);
  assert.equal(operationID(2, 7, 11), operationID(2, 7, 11));
  assert.notEqual(operationID(2, 7, 11), operationID(2, 7, 12));
});

test('upload operations cycle through add, progress, and remove without growing state', () => {
  const shared = { bookID: '77', changedAtMS: 123456, operationID: operationID(1, 2, 3) };
  assert.deepEqual(buildOperation({ ...shared, iteration: 0 }), {
    op_id: shared.operationID,
    book_id: '77',
    type: 'ADD',
    changed_at_ms: 123456,
    book_name: 'Load Test Book 77',
    author: 'Cloud Bookshelf Load Test',
  });
  assert.deepEqual(buildOperation({ ...shared, iteration: 1 }), {
    op_id: shared.operationID,
    book_id: '77',
    type: 'UPDATE_PROGRESS',
    changed_at_ms: 123456,
    chapter_id: '1',
    chapter_order: 1,
    content_version: '1',
    anchor_id: 'load-anchor',
    anchor_offset: 1,
    percent_bp: 5000,
  });
  assert.deepEqual(buildOperation({ ...shared, iteration: 2 }), {
    op_id: shared.operationID,
    book_id: '77',
    type: 'REMOVE',
    changed_at_ms: 123456,
  });
});

test('cache versions and expected upload conflicts are classified without hiding failures', () => {
  assert.equal(parseCacheVersion('{"cache_ver":"18446744073709551615"}'), '18446744073709551615');
  assert.equal(parseCacheVersion('{"cache_ver":17}'), null);
  assert.equal(classifyUpload(200, '{}'), 'applied');
  assert.equal(classifyUpload(409, '{"code":"CACHE_VER_STALE"}'), 'stale');
  assert.equal(classifyUpload(409, '{"code":"SYNC_BUSY"}'), 'busy');
  assert.equal(classifyUpload(500, '{"code":"INTERNAL"}'), 'unexpected');
});

test('Prometheus samples sum only the requested metric and labels', () => {
  const body = `
# HELP bookshelf_outbox_events Durable Outbox rows by status.
bookshelf_outbox_events{cluster="0",status="PENDING",table="outbox_event_00"} 2
bookshelf_outbox_events{cluster="1",status="PENDING",table="outbox_event_03"} 3
bookshelf_outbox_events{cluster="0",status="DEAD",table="outbox_event_00"} 1
bookshelf_outbox_oldest_age_seconds{cluster="0",table="outbox_event_00"} 4.5
bookshelf_outbox_oldest_age_seconds{cluster="1",table="outbox_event_03"} 7
`;
  assert.equal(sumPrometheusMetric(body, 'bookshelf_outbox_events', { status: 'PENDING' }), 5);
  assert.equal(sumPrometheusMetric(body, 'bookshelf_outbox_events', { status: 'DEAD' }), 1);
  assert.equal(maxPrometheusMetric(body, 'bookshelf_outbox_oldest_age_seconds'), 7);
});
