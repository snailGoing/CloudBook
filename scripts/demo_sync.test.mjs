import assert from 'node:assert/strict';
import test from 'node:test';

import * as demoSync from '../internal/transport/httpapi/demo/sync.mjs';

const {
  applyPull,
  createEmptyState,
  parseIdentity,
  storageKey,
  synchronize,
} = demoSync;

const identityA = {
  device: 'A',
  deviceID: '00000000-0000-4000-8000-00000000000a',
  userID: '9000000000001',
};

test('A and B use different canonical device identities and storage keys', () => {
  const a = parseIdentity('?device=A&user_id=9000000000001');
  const b = parseIdentity('?device=B&user_id=9000000000001');

  assert.deepEqual(a, identityA);
  assert.deepEqual(b, {
    device: 'B',
    deviceID: '00000000-0000-4000-8000-00000000000b',
    userID: '9000000000001',
  });
  assert.equal(storageKey(a), 'cloudbook.demo.9000000000001.A');
  assert.equal(storageKey(b), 'cloudbook.demo.9000000000001.B');
});

test('identity parser rejects unknown devices and noncanonical safe user IDs', () => {
  for (const search of [
    '?device=C&user_id=9000000000001',
    '?device=A&user_id=0',
    '?device=A&user_id=01',
    '?device=A&user_id=9007199254740992',
    '?device=A&user_id=not-a-number',
  ]) {
    assert.throws(() => parseIdentity(search), /INVALID_DEMO_IDENTITY/);
  }
});

test('book drafts randomize metadata and use a unique Picsum cover seed', () => {
  const randomValues = [0, 0, 0.999, 0.999];
  const coverSeeds = [
    '11111111-1111-4111-8111-111111111111',
    '22222222-2222-4222-8222-222222222222',
  ];
  const dependencies = {
    random: () => randomValues.shift(),
    uuid: () => coverSeeds.shift(),
  };

  const first = demoSync.createRandomBookDraft(dependencies);
  const second = demoSync.createRandomBookDraft(dependencies);

  assert.ok(first.bookName);
  assert.ok(first.author);
  assert.notEqual(first.bookName, second.bookName);
  assert.notEqual(first.author, second.author);
  assert.equal(first.coverURI, 'https://picsum.photos/seed/11111111-1111-4111-8111-111111111111/320/480');
  assert.equal(second.coverURI, 'https://picsum.photos/seed/22222222-2222-4222-8222-222222222222/320/480');
});

test('full pull replaces local books and delta tombstones remove books', () => {
  const original = {
    ...createEmptyState(),
    cacheVersion: '1',
    books: { '1': book('1', '旧书') },
  };
  const full = applyPull(original, {
    mode: 'FULL',
    cacheVersion: '2',
    items: [book('2', '新书'), { ...book('3', '已删除'), on_shelf: false }],
  });
  assert.deepEqual(Object.keys(full.books), ['2']);
  assert.equal(full.cacheVersion, '2');
  assert.deepEqual(original.books, { '1': book('1', '旧书') });

  const delta = applyPull(full, {
    mode: 'DELTA',
    cacheVersion: '3',
    items: [{ ...book('2', '新书'), on_shelf: false }, book('4', '第四本书')],
  });
  assert.deepEqual(Object.keys(delta.books), ['4']);
  assert.equal(delta.cacheVersion, '3');
});

test('local bookshelf orders cloud and pending books by latest operation time', () => {
  const state = {
    ...createEmptyState(),
    books: {
      '7001': { ...book('7001', '较早的云端书'), last_changed_at_ms: 1000 },
      '7002': { ...book('7002', '较新的云端书'), last_changed_at_ms: 3000 },
    },
    pending: [
      {
        op_id: '11111111-1111-4111-8111-111111111111',
        book_id: '7003',
        type: 'ADD',
        changed_at_ms: 2000,
        book_name: '本地新增书',
        author: '本地作者',
        cover_uri: '',
      },
      {
        op_id: '22222222-2222-4222-8222-222222222222',
        book_id: '7001',
        type: 'UPDATE_PROGRESS',
        changed_at_ms: 4000,
        percent_bp: 5200,
      },
    ],
  };

  const books = demoSync.listLocalBooks(state);

  assert.deepEqual(books.map((entry) => entry.book_id), ['7001', '7002', '7003']);
  assert.deepEqual(books.map((entry) => entry.last_changed_at_ms), [4000, 3000, 2000]);
  assert.equal(books[0].percent_bp, 5200);
  assert.equal(state.books['7001'].last_changed_at_ms, 1000);
});

test('synchronize collects every pull page before committing the final version', async () => {
  const api = sequenceAPI([
    {
      page: 1,
      mode: 'FULL',
      sync_id: '00112233445566778899aabbccddeeff',
      items: [book('1', '第一页')],
      next_page: 2,
    },
    {
      page: 2,
      mode: 'FULL',
      items: [book('2', '第二页')],
      next_page: null,
      cache_ver: '8',
    },
  ]);

  const result = await synchronize(api, identityA, createEmptyState());

  assert.deepEqual(Object.keys(result.books), ['1', '2']);
  assert.equal(result.cacheVersion, '8');
  assert.equal(result.pending.length, 0);
});

test('malformed pagination rejects without partially changing the caller state', async () => {
  const original = {
    ...createEmptyState(),
    cacheVersion: '2',
    books: { '7': book('7', '保留的书') },
  };
  const snapshot = structuredClone(original);
  const api = sequenceAPI([
    {
      page: 1,
      mode: 'DELTA',
      sync_id: '00112233445566778899aabbccddeeff',
      items: [{ ...book('7', '准备删除'), on_shelf: false }],
      next_page: 3,
    },
  ]);

  await assert.rejects(() => synchronize(api, identityA, original), /INVALID_PULL_PAGE/);
  assert.deepEqual(original, snapshot);
});

test('local operation builders queue valid immutable upload items', () => {
  const dependencies = {
    now: () => 1_700_000_000_000,
    uuid: () => '11111111-1111-4111-8111-111111111111',
  };
  const empty = createEmptyState();
  const added = demoSync.queueAdd(empty, {
    bookID: '7001',
    bookName: '云端书架测试',
    author: 'CloudBook',
    coverURI: '',
  }, dependencies);
  assert.deepEqual(added.pending, [{
    op_id: '11111111-1111-4111-8111-111111111111',
    book_id: '7001',
    type: 'ADD',
    changed_at_ms: 1_700_000_000_000,
    book_name: '云端书架测试',
    author: 'CloudBook',
    cover_uri: '',
  }]);
  assert.deepEqual(empty, createEmptyState());

  dependencies.uuid = () => '22222222-2222-4222-8222-222222222222';
  const progressed = demoSync.queueProgress(added, { bookID: '7001', percentBP: 3750 }, dependencies);
  assert.deepEqual(progressed.pending[1], {
    op_id: '22222222-2222-4222-8222-222222222222',
    book_id: '7001',
    type: 'UPDATE_PROGRESS',
    changed_at_ms: 1_700_000_000_000,
    chapter_id: '1',
    chapter_order: 1,
    content_version: '1',
    anchor_id: 'demo-progress',
    anchor_offset: 0,
    percent_bp: 3750,
  });

  dependencies.uuid = () => '33333333-3333-4333-8333-333333333333';
  const removed = demoSync.queueRemove(progressed, { bookID: '7001' }, dependencies);
  assert.equal(removed.pending[2].type, 'REMOVE');
  assert.equal(removed.pending[2].book_id, '7001');
});

test('repeated progress changes keep only the latest pending operation per book', () => {
  const initial = {
    ...createEmptyState(),
    books: { '7001': book('7001', '云端书架测试') },
  };
  const first = demoSync.queueProgress(initial, { bookID: '7001', percentBP: 1200 }, {
    now: () => 1_700_000_000_100,
    uuid: () => '11111111-1111-4111-8111-111111111111',
  });
  const latest = demoSync.queueProgress(first, { bookID: '7001', percentBP: 6400 }, {
    now: () => 1_700_000_000_200,
    uuid: () => '22222222-2222-4222-8222-222222222222',
  });

  assert.deepEqual(latest.pending, [{
    op_id: '22222222-2222-4222-8222-222222222222',
    book_id: '7001',
    type: 'UPDATE_PROGRESS',
    changed_at_ms: 1_700_000_000_200,
    chapter_id: '1',
    chapter_order: 1,
    content_version: '1',
    anchor_id: 'demo-progress',
    anchor_offset: 0,
    percent_bp: 6400,
  }]);
  assert.equal(first.pending.length, 1);
  assert.equal(first.pending[0].percent_bp, 1200);
  assert.deepEqual(initial.pending, []);
});

test('stale upload pulls once and retries the unchanged pending batch', async () => {
  const pending = addOperation('7001');
  const state = {
    ...createEmptyState(),
    cacheVersion: '1',
    pending: [pending],
  };
  const api = scriptedAPI([
    { method: 'upload', error: apiError('CACHE_VER_STALE') },
    { method: 'pull', response: singlePage('DELTA', '2', []) },
    { method: 'upload', response: uploadResponse('3', pending.op_id) },
    { method: 'pull', response: singlePage('FULL', '3', [book('7001', '已同步')]) },
  ]);

  const result = await synchronize(api, identityA, state);

  assert.deepEqual(api.methods, ['upload', 'pull', 'upload', 'pull']);
  assert.equal(result.cacheVersion, '3');
  assert.equal(result.pending.length, 0);
  assert.equal(result.books['7001'].book_name, '已同步');
  assert.deepEqual(state.pending, [pending]);
});

test('a second stale upload stops without dropping pending operations', async () => {
  const pending = addOperation('7002');
  const state = {
    ...createEmptyState(),
    cacheVersion: '4',
    pending: [pending],
  };
  const snapshot = structuredClone(state);
  const api = scriptedAPI([
    { method: 'upload', error: apiError('CACHE_VER_STALE') },
    { method: 'pull', response: singlePage('DELTA', '5', []) },
    { method: 'upload', error: apiError('CACHE_VER_STALE') },
  ]);

  await assert.rejects(() => synchronize(api, identityA, state), /CACHE_VER_STALE/);
  assert.deepEqual(api.methods, ['upload', 'pull', 'upload']);
  assert.deepEqual(state, snapshot);
});

test('fetch API sends same-origin identity headers and preserves stable error codes', async () => {
  const requests = [];
  const api = demoSync.createAPI(async (url, options) => {
    requests.push({ url, options });
    return new Response(JSON.stringify({ code: 'SYNC_BUSY' }), {
      status: 409,
      headers: { 'Content-Type': 'application/json' },
    });
  });

  await assert.rejects(
    () => api.upload(identityA, '9', [addOperation('7003')]),
    (error) => error.code === 'SYNC_BUSY',
  );
  assert.equal(requests[0].url, '/api/v1/shelf/update?cache_ver=9');
  assert.equal(requests[0].options.headers['X-User-ID'], identityA.userID);
  assert.equal(requests[0].options.headers['X-Device-ID'], identityA.deviceID);
  const body = JSON.parse(requests[0].options.body);
  assert.equal(body.device_id, identityA.deviceID);
  assert.deepEqual(body.items, [addOperation('7003')]);
});

function sequenceAPI(responses) {
  const queue = structuredClone(responses);
  return {
    async pull() {
      if (queue.length === 0) {
        throw new Error('unexpected pull');
      }
      return queue.shift();
    },
    async upload() {
      throw new Error('unexpected upload');
    },
  };
}

function scriptedAPI(steps) {
  const queue = [...steps];
  return {
    methods: [],
    async pull() {
      return runStep(this, 'pull');
    },
    async upload() {
      return runStep(this, 'upload');
    },
    now() {
      return 1_700_000_000_000;
    },
  };

  function runStep(api, method) {
    api.methods.push(method);
    const step = queue.shift();
    assert.equal(step?.method, method);
    if (step.error) {
      throw step.error;
    }
    return structuredClone(step.response);
  }
}

function singlePage(mode, cacheVersion, items) {
  return { page: 1, mode, items, next_page: null, cache_ver: cacheVersion };
}

function uploadResponse(cacheVersion, opID) {
  return { cache_ver: cacheVersion, item_results: [{ op_id: opID, status: 'APPLIED_CLIENT_WINS' }] };
}

function apiError(code) {
  const error = new Error(code);
  error.code = code;
  return error;
}

function addOperation(bookID) {
  return {
    op_id: '44444444-4444-4444-8444-444444444444',
    book_id: bookID,
    type: 'ADD',
    changed_at_ms: 1_700_000_000_000,
    book_name: '待同步书籍',
    author: 'CloudBook',
    cover_uri: '',
  };
}

function book(id, name) {
  return {
    book_id: id,
    book_name: name,
    author: '测试作者',
    cover_uri: '',
    on_shelf: true,
    added_at_ms: 1,
    removed_at_ms: 0,
    last_read_at_ms: 0,
    has_progress: false,
    chapter_id: '0',
    chapter_order: 0,
    content_version: '0',
    anchor_id: '',
    anchor_offset: 0,
    percent_bp: 0,
    last_op_type: 'ADD',
    last_changed_at_ms: 1,
    last_device_id: identityA.deviceID,
    last_change_ver: '1',
  };
}
