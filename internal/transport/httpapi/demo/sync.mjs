export const DEVICE_IDS = Object.freeze({
  A: '00000000-0000-4000-8000-00000000000a',
  B: '00000000-0000-4000-8000-00000000000b',
});

const decimalPattern = /^(0|[1-9][0-9]*)$/;
const draftBookNames = Object.freeze([
  '雾中灯塔',
  '山河来信',
  '星海旅人',
  '长街旧梦',
  '风起云间',
  '时间的回声',
  '纸上远方',
  '月光图书馆',
]);
const draftAuthors = Object.freeze([
  '林川',
  '苏遥',
  '顾北辰',
  '沈知夏',
  '江晚晴',
  '陆星河',
  '程木',
  '许清和',
]);

export function parseIdentity(search) {
  const parameters = new URLSearchParams(search);
  const device = parameters.get('device');
  const userID = parameters.get('user_id') || '';
  const numericUserID = Number(userID);
  if (!(device in DEVICE_IDS) || !decimalPattern.test(userID) || userID === '0' || !Number.isSafeInteger(numericUserID) || String(numericUserID) !== userID) {
    throw protocolError('INVALID_DEMO_IDENTITY');
  }
  return { device, deviceID: DEVICE_IDS[device], userID };
}

export function storageKey(identity) {
  return `cloudbook.demo.${identity.userID}.${identity.device}`;
}

export function createEmptyState() {
  return { cacheVersion: null, books: {}, pending: [], lastSyncedAt: null };
}

export function createRandomBookDraft(dependencies = {}) {
  const random = dependencies.random ?? Math.random;
  const seed = dependencies.uuid?.() ?? globalThis.crypto?.randomUUID?.();
  if (typeof random !== 'function' || typeof seed !== 'string' || seed.length === 0) {
    throw protocolError('RANDOM_UNAVAILABLE');
  }
  return {
    bookName: randomChoice(draftBookNames, random),
    author: randomChoice(draftAuthors, random),
    coverURI: `https://picsum.photos/seed/${encodeURIComponent(seed)}/320/480`,
  };
}

export function queueAdd(state, input, dependencies = {}) {
  if (!validPositiveSafeDecimal(input.bookID) || !input.bookName?.trim() || !input.author?.trim()) {
    throw protocolError('INVALID_LOCAL_OPERATION');
  }
  return appendOperation(state, {
    op_id: operationUUID(dependencies),
    book_id: input.bookID,
    type: 'ADD',
    changed_at_ms: operationTime(dependencies),
    book_name: input.bookName.trim(),
    author: input.author.trim(),
    cover_uri: input.coverURI?.trim() || '',
  });
}

export function queueProgress(state, input, dependencies = {}) {
  if (!knownBook(state, input.bookID) || !Number.isInteger(input.percentBP) || input.percentBP < 0 || input.percentBP > 10_000) {
    throw protocolError('INVALID_LOCAL_OPERATION');
  }
  const result = cloneState(state);
  result.pending = result.pending.filter((operation) => operation.book_id !== input.bookID || operation.type !== 'UPDATE_PROGRESS');
  result.pending.push({
    op_id: operationUUID(dependencies),
    book_id: input.bookID,
    type: 'UPDATE_PROGRESS',
    changed_at_ms: operationTime(dependencies),
    chapter_id: '1',
    chapter_order: 1,
    content_version: '1',
    anchor_id: 'demo-progress',
    anchor_offset: 0,
    percent_bp: input.percentBP,
  });
  return result;
}

export function queueRemove(state, input, dependencies = {}) {
  if (!knownBook(state, input.bookID)) {
    throw protocolError('INVALID_LOCAL_OPERATION');
  }
  return appendOperation(state, {
    op_id: operationUUID(dependencies),
    book_id: input.bookID,
    type: 'REMOVE',
    changed_at_ms: operationTime(dependencies),
  });
}

export function applyPull(state, pull) {
  if (!pull || !['FULL', 'DELTA'].includes(pull.mode) || !validDecimal(pull.cacheVersion) || !Array.isArray(pull.items)) {
    throw protocolError('INVALID_PULL_RESPONSE');
  }
  const books = pull.mode === 'FULL' ? {} : cloneBooks(state.books);
  for (const item of pull.items) {
    if (!item || !validPositiveDecimal(item.book_id) || typeof item.on_shelf !== 'boolean') {
      throw protocolError('INVALID_PULL_RESPONSE');
    }
    if (item.on_shelf) {
      books[item.book_id] = { ...item };
    } else {
      delete books[item.book_id];
    }
  }
  return {
    ...cloneState(state),
    books,
    cacheVersion: pull.cacheVersion,
  };
}

export function listLocalBooks(state) {
  const books = new Map(Object.entries(state.books).map(([id, book]) => [id, { ...book, pending: false }]));
  for (const operation of state.pending) {
    if (operation.type === 'ADD') {
      books.set(operation.book_id, {
        book_id: operation.book_id,
        book_name: operation.book_name,
        author: operation.author,
        cover_uri: operation.cover_uri,
        on_shelf: true,
        percent_bp: 0,
        last_op_type: 'ADD',
        last_changed_at_ms: operation.changed_at_ms,
        pending: true,
      });
      continue;
    }
    const book = books.get(operation.book_id);
    if (!book) {
      continue;
    }
    if (operation.type === 'UPDATE_PROGRESS') {
      Object.assign(book, {
        percent_bp: operation.percent_bp,
        last_op_type: 'UPDATE_PROGRESS',
        last_changed_at_ms: operation.changed_at_ms,
        pending: true,
      });
    } else if (operation.type === 'REMOVE') {
      Object.assign(book, {
        on_shelf: false,
        last_op_type: 'REMOVE',
        last_changed_at_ms: operation.changed_at_ms,
        pending: true,
      });
    }
  }
  return [...books.values()].sort((left, right) => {
    const timeDifference = operationTimeForSort(right) - operationTimeForSort(left);
    return timeDifference || left.book_name.localeCompare(right.book_name, 'zh-CN');
  });
}

export async function synchronize(api, identity, state) {
  let working = cloneState(state);
  const initialPull = working.cacheVersion === null;
  if (initialPull) {
    working = applyPull(working, await pullAll(api, identity, null));
  }
  if (working.pending.length > 0) {
    const pendingBatch = working.pending.map((operation) => ({ ...operation }));
    let upload;
    try {
      upload = await api.upload(identity, working.cacheVersion, pendingBatch);
    } catch (error) {
      if (error?.code !== 'CACHE_VER_STALE') {
        throw error;
      }
      working = applyPull(working, await pullAll(api, identity, working.cacheVersion));
      upload = await api.upload(identity, working.cacheVersion, pendingBatch);
    }
    validateUpload(upload);
    working = { ...working, cacheVersion: upload.cache_ver, pending: [] };
    working = applyPull(working, await pullAll(api, identity, null));
  } else if (!initialPull) {
    working = applyPull(working, await pullAll(api, identity, working.cacheVersion));
  }
  return { ...working, lastSyncedAt: typeof api.now === 'function' ? api.now() : Date.now() };
}

export function createAPI(fetchImpl = globalThis.fetch, baseURL = '') {
  if (typeof fetchImpl !== 'function') {
    throw protocolError('FETCH_UNAVAILABLE');
  }
  return {
    now: () => Date.now(),
    async pull(identity, request) {
      const query = new URLSearchParams();
      query.set('page', String(request.page));
      if (request.syncID) {
        query.set('sync_id', request.syncID);
      } else {
        query.set('limit', String(request.limit));
        if (request.cacheVersion !== null) {
          query.set('cache_ver', request.cacheVersion);
        }
      }
      return requestJSON(fetchImpl, `${baseURL}/api/v1/shelf/list?${query}`, {
        method: 'GET',
        headers: identityHeaders(identity),
      });
    },
    async upload(identity, cacheVersion, items) {
      return requestJSON(fetchImpl, `${baseURL}/api/v1/shelf/update?cache_ver=${encodeURIComponent(cacheVersion)}`, {
        method: 'POST',
        headers: { ...identityHeaders(identity), 'Content-Type': 'application/json' },
        body: JSON.stringify({
          device_id: identity.deviceID,
          client_now_ms: Date.now(),
          items,
        }),
      });
    },
    async ready() {
      return requestJSON(fetchImpl, `${baseURL}/health/ready`, { method: 'GET' });
    },
  };
}

async function pullAll(api, identity, cacheVersion) {
  let page = 1;
  let syncID = null;
  let mode = null;
  const items = [];
  for (;;) {
    const response = await api.pull(identity, page === 1
      ? { page, limit: 200, cacheVersion }
      : { page, syncID });
    if (!response || response.page !== page || !['FULL', 'DELTA'].includes(response.mode) || !Array.isArray(response.items)) {
      throw protocolError('INVALID_PULL_PAGE');
    }
    if (mode === null) {
      mode = response.mode;
    } else if (response.mode !== mode) {
      throw protocolError('INVALID_PULL_PAGE');
    }
    items.push(...response.items.map((item) => ({ ...item })));
    if (response.next_page === null) {
      if (!validDecimal(response.cache_ver)) {
        throw protocolError('INVALID_PULL_PAGE');
      }
      return { mode, items, cacheVersion: response.cache_ver };
    }
    if (!Number.isInteger(response.next_page) || response.next_page !== page + 1) {
      throw protocolError('INVALID_PULL_PAGE');
    }
    if (page === 1) {
      if (typeof response.sync_id !== 'string' || response.sync_id.length === 0) {
        throw protocolError('INVALID_PULL_PAGE');
      }
      syncID = response.sync_id;
    }
    page = response.next_page;
  }
}

function cloneState(state) {
  return {
    cacheVersion: state.cacheVersion,
    books: cloneBooks(state.books),
    pending: state.pending.map((operation) => ({ ...operation })),
    lastSyncedAt: state.lastSyncedAt,
  };
}

function appendOperation(state, operation) {
  const result = cloneState(state);
  result.pending.push(operation);
  return result;
}

function knownBook(state, bookID) {
  return validPositiveSafeDecimal(bookID) && (Boolean(state.books[bookID]) || state.pending.some((operation) => operation.book_id === bookID && operation.type === 'ADD'));
}

function operationUUID(dependencies) {
  const uuid = dependencies.uuid?.() ?? globalThis.crypto?.randomUUID?.();
  if (typeof uuid !== 'string') {
    throw protocolError('UUID_UNAVAILABLE');
  }
  return uuid;
}

function operationTime(dependencies) {
  const timestamp = dependencies.now?.() ?? Date.now();
  if (!Number.isSafeInteger(timestamp) || timestamp <= 0) {
    throw protocolError('INVALID_LOCAL_OPERATION');
  }
  return timestamp;
}

function randomChoice(values, random) {
  const value = random();
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0 || value >= 1) {
    throw protocolError('RANDOM_UNAVAILABLE');
  }
  return values[Math.floor(value * values.length)];
}

function operationTimeForSort(book) {
  return Number.isSafeInteger(book.last_changed_at_ms) ? book.last_changed_at_ms : 0;
}

function validateUpload(upload) {
  if (!upload || !validDecimal(upload.cache_ver) || !Array.isArray(upload.item_results)) {
    throw protocolError('INVALID_UPLOAD_RESPONSE');
  }
}

function identityHeaders(identity) {
  return { 'X-User-ID': identity.userID, 'X-Device-ID': identity.deviceID };
}

async function requestJSON(fetchImpl, url, options) {
  let response;
  try {
    response = await fetchImpl(url, options);
  } catch (cause) {
    const error = protocolError('NETWORK_ERROR');
    error.cause = cause;
    throw error;
  }
  let body;
  try {
    body = await response.json();
  } catch (cause) {
    const error = protocolError('INVALID_API_RESPONSE');
    error.cause = cause;
    throw error;
  }
  if (!response.ok) {
    throw protocolError(typeof body?.code === 'string' ? body.code : 'HTTP_ERROR');
  }
  if (!body || typeof body !== 'object') {
    throw protocolError('INVALID_API_RESPONSE');
  }
  return body;
}

function cloneBooks(books) {
  return Object.fromEntries(Object.entries(books).map(([bookID, book]) => [bookID, { ...book }]));
}

function validDecimal(value) {
  return typeof value === 'string' && decimalPattern.test(value);
}

function validPositiveDecimal(value) {
  return validDecimal(value) && value !== '0';
}

function validPositiveSafeDecimal(value) {
  if (!validPositiveDecimal(value)) {
    return false;
  }
  const number = Number(value);
  return Number.isSafeInteger(number) && String(number) === value;
}

function protocolError(code) {
  const error = new Error(code);
  error.code = code;
  return error;
}
