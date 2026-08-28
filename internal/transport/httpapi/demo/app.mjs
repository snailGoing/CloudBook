import {
  createAPI,
  createEmptyState,
  parseIdentity,
  queueAdd,
  queueProgress,
  queueRemove,
  storageKey,
  synchronize,
} from './sync.mjs';

const elements = {
  accountID: document.querySelector('#account-id'),
  activity: document.querySelector('#activity-status'),
  activityCode: document.querySelector('#activity-code'),
  activityMessage: document.querySelector('#activity-message'),
  addButton: document.querySelector('#add-button'),
  authorInput: document.querySelector('#book-author'),
  bookCount: document.querySelector('#book-count'),
  bookDialog: document.querySelector('#book-dialog'),
  bookForm: document.querySelector('#book-form'),
  bookList: document.querySelector('#book-list'),
  bookTemplate: document.querySelector('#book-template'),
  cacheVersion: document.querySelector('#cache-version'),
  closeDialog: document.querySelector('#dialog-close'),
  connection: document.querySelector('#connection-status'),
  connectionLabel: document.querySelector('#connection-label'),
  coverInput: document.querySelector('#book-cover'),
  deviceName: document.querySelector('#device-name'),
  emptyState: document.querySelector('#empty-state'),
  lastSynced: document.querySelector('#last-synced'),
  nameInput: document.querySelector('#book-name'),
  peerButton: document.querySelector('#peer-button'),
  pendingCount: document.querySelector('#pending-count'),
  pullIndicator: document.querySelector('#pull-indicator'),
  pullLabel: document.querySelector('#pull-label'),
  syncButton: document.querySelector('#sync-button'),
};

const api = createAPI();
let identity;
let state = createEmptyState();
let syncing = false;
let pullStart = null;
let pullDistance = 0;

boot();

async function boot() {
  try {
    identity = parseIdentity(location.search);
    state = loadState(identity);
  } catch (error) {
    disableWorkspace();
    setActivity('设备或账号参数无效', 'error', error.code);
    return;
  }

  elements.deviceName.textContent = `设备 ${identity.device}`;
  elements.accountID.textContent = identity.userID;
  const peer = identity.device === 'A' ? 'B' : 'A';
  elements.peerButton.textContent = `设备 ${peer} ↗`;
  elements.peerButton.addEventListener('click', () => openPeer(peer));
  elements.syncButton.addEventListener('click', () => runSync());
  elements.addButton.addEventListener('click', () => elements.bookDialog.showModal());
  elements.closeDialog.addEventListener('click', () => elements.bookDialog.close());
  document.querySelector('#dialog-cancel').addEventListener('click', () => elements.bookDialog.close());
  elements.bookForm.addEventListener('submit', queueBook);
  installPullGesture();
  render();
  checkReadiness();
  await runSync();
}

function loadState(currentIdentity) {
  const raw = sessionStorage.getItem(storageKey(currentIdentity));
  if (!raw) {
    return createEmptyState();
  }
  try {
    const parsed = JSON.parse(raw);
    if (!parsed || !Array.isArray(parsed.pending) || !parsed.books || typeof parsed.books !== 'object') {
      throw new Error('invalid state');
    }
    return {
      cacheVersion: typeof parsed.cacheVersion === 'string' ? parsed.cacheVersion : null,
      books: parsed.books,
      pending: parsed.pending,
      lastSyncedAt: Number.isSafeInteger(parsed.lastSyncedAt) ? parsed.lastSyncedAt : null,
    };
  } catch {
    sessionStorage.removeItem(storageKey(currentIdentity));
    return createEmptyState();
  }
}

function saveState() {
  sessionStorage.setItem(storageKey(identity), JSON.stringify(state));
}

async function runSync() {
  if (syncing || !identity) {
    return;
  }
  syncing = true;
  setControlsDisabled(true);
  setActivity(state.pending.length > 0 ? '正在上传并拉取' : '正在拉取云端书架', 'pending');
  elements.syncButton.querySelector('.sync-icon').style.transform = 'rotate(180deg)';
  try {
    state = await synchronize(api, identity, state);
    saveState();
    render();
    setActivity('同步完成', 'success');
    setConnection('online', '服务正常');
  } catch (error) {
    setActivity(errorMessage(error.code), 'error', error.code || 'UNKNOWN');
    if (error.code === 'NETWORK_ERROR' || error.code === 'TEMPORARY_UNAVAILABLE') {
      setConnection('offline', '连接异常');
    }
  } finally {
    syncing = false;
    setControlsDisabled(false);
    elements.syncButton.querySelector('.sync-icon').style.transform = '';
    resetPullIndicator();
  }
}

async function checkReadiness() {
  try {
    await api.ready();
    setConnection('online', '服务正常');
  } catch {
    setConnection('offline', '连接异常');
  }
}

function queueBook(event) {
  event.preventDefault();
  try {
    state = queueAdd(state, {
      bookID: createBookID(),
      bookName: elements.nameInput.value,
      author: elements.authorInput.value,
      coverURI: elements.coverInput.value,
    });
    saveState();
    elements.bookForm.reset();
    elements.bookDialog.close();
    render();
    setActivity('新增操作等待上传', 'pending');
  } catch (error) {
    setActivity('书籍信息无效', 'error', error.code);
  }
}

function createBookID() {
  const random = new Uint16Array(1);
  crypto.getRandomValues(random);
  return String(Date.now() * 1000 + random[0] % 1000);
}

function render() {
  const books = visibleBooks();
  elements.bookList.replaceChildren();
  for (const entry of books) {
    elements.bookList.append(renderBook(entry));
  }
  elements.emptyState.hidden = books.length !== 0;
  elements.bookCount.textContent = `${books.length} 本`;
  elements.cacheVersion.textContent = state.cacheVersion ?? '未同步';
  elements.pendingCount.textContent = String(state.pending.length);
  elements.lastSynced.textContent = state.lastSyncedAt ? formatTime(state.lastSyncedAt) : '-';
}

function visibleBooks() {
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
        pending: true,
      });
    } else if (operation.type === 'REMOVE') {
      Object.assign(book, { on_shelf: false, last_op_type: 'REMOVE', pending: true });
    }
  }
  return [...books.values()].sort((left, right) => {
    if (left.on_shelf !== right.on_shelf) {
      return left.on_shelf ? -1 : 1;
    }
    return left.book_name.localeCompare(right.book_name, 'zh-CN');
  });
}

function renderBook(book) {
  const fragment = elements.bookTemplate.content.cloneNode(true);
  const row = fragment.querySelector('.book-row');
  const cover = fragment.querySelector('.book-cover');
  row.dataset.bookID = book.book_id;
  row.dataset.removing = String(!book.on_shelf);
  cover.src = safeCoverURL(book.cover_uri);
  cover.alt = `${book.book_name} 封面`;
  cover.addEventListener('error', () => {
    cover.src = '/demo/default-cover.png';
  }, { once: true });
  fragment.querySelector('.book-title').textContent = book.book_name || `书籍 ${book.book_id}`;
  fragment.querySelector('.book-author').textContent = book.author || '未知作者';
  fragment.querySelector('.pending-badge').hidden = !book.pending;
  fragment.querySelector('.last-operation').textContent = operationLabel(book.last_op_type, book.on_shelf);

  const progress = fragment.querySelector('.progress-input');
  const output = fragment.querySelector('.progress-value');
  progress.value = String(book.percent_bp || 0);
  output.value = formatPercent(progress.value);
  progress.disabled = !book.on_shelf || syncing;
  progress.addEventListener('input', () => {
    output.value = formatPercent(progress.value);
  });
  progress.addEventListener('change', () => {
    try {
      state = queueProgress(state, { bookID: book.book_id, percentBP: Number(progress.value) });
      saveState();
      render();
      setActivity('进度更新等待上传', 'pending');
    } catch (error) {
      setActivity('阅读进度无效', 'error', error.code);
    }
  });

  const remove = fragment.querySelector('.delete-button');
  remove.disabled = !book.on_shelf || syncing;
  remove.addEventListener('click', () => {
    try {
      state = queueRemove(state, { bookID: book.book_id });
      saveState();
      render();
      setActivity('删除操作等待上传', 'pending');
    } catch (error) {
      setActivity('无法删除该书籍', 'error', error.code);
    }
  });
  return fragment;
}

function safeCoverURL(value) {
  if (!value) {
    return '/demo/default-cover.png';
  }
  try {
    const url = new URL(value, location.origin);
    return ['http:', 'https:'].includes(url.protocol) ? url.href : '/demo/default-cover.png';
  } catch {
    return '/demo/default-cover.png';
  }
}

function setControlsDisabled(disabled) {
  elements.syncButton.disabled = disabled;
  elements.addButton.disabled = disabled;
  elements.peerButton.disabled = disabled;
  for (const control of elements.bookList.querySelectorAll('button, input')) {
    control.disabled = disabled || control.closest('[data-removing="true"]') !== null;
  }
}

function disableWorkspace() {
  setControlsDisabled(true);
  elements.connection.dataset.state = 'offline';
  elements.connectionLabel.textContent = '参数错误';
}

function setConnection(status, label) {
  elements.connection.dataset.state = status;
  elements.connectionLabel.textContent = label;
}

function setActivity(message, status, code = '') {
  elements.activity.dataset.state = status;
  elements.activityMessage.textContent = message;
  elements.activityCode.textContent = code;
  elements.activityCode.hidden = code === '';
}

function openPeer(peer) {
  const url = new URL('/demo', location.origin);
  url.searchParams.set('device', peer);
  url.searchParams.set('user_id', identity.userID);
  window.open(url, '_blank', 'noopener');
}

function installPullGesture() {
  document.addEventListener('touchstart', (event) => {
    if (window.scrollY <= 0 && !syncing && !elements.bookDialog.open) {
      pullStart = event.touches[0].clientY;
      pullDistance = 0;
    }
  }, { passive: true });
  document.addEventListener('touchmove', (event) => {
    if (pullStart === null) {
      return;
    }
    pullDistance = Math.max(0, Math.min(110, event.touches[0].clientY - pullStart));
    if (pullDistance > 8) {
      elements.pullIndicator.dataset.visible = 'true';
      elements.pullIndicator.dataset.ready = String(pullDistance >= 72);
      elements.pullLabel.textContent = pullDistance >= 72 ? '松开同步' : '下拉同步';
    }
  }, { passive: true });
  document.addEventListener('touchend', () => {
    const shouldSync = pullDistance >= 72;
    pullStart = null;
    if (shouldSync) {
      void runSync();
    } else {
      resetPullIndicator();
    }
  }, { passive: true });
}

function resetPullIndicator() {
  pullDistance = 0;
  elements.pullIndicator.dataset.visible = 'false';
  elements.pullIndicator.dataset.ready = 'false';
  elements.pullLabel.textContent = '下拉同步';
}

function formatPercent(value) {
  return `${Math.round(Number(value) / 100)}%`;
}

function formatTime(timestamp) {
  return new Intl.DateTimeFormat('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit' }).format(timestamp);
}

function operationLabel(operation, onShelf) {
  if (!onShelf || operation === 'REMOVE') {
    return '待删除';
  }
  if (operation === 'UPDATE_PROGRESS') {
    return '阅读进度';
  }
  return '已加入书架';
}

function errorMessage(code) {
  const messages = {
    CACHE_VER_STALE: '云端版本持续变化，请稍后重试',
    COMMIT_UNKNOWN: '提交状态未知，请重新拉取',
    INVALID_API_RESPONSE: '服务响应格式异常',
    INVALID_PULL_PAGE: '分页同步响应异常',
    NETWORK_ERROR: '无法连接同步服务',
    SYNC_BUSY: '账号正在同步，请稍后重试',
    TEMPORARY_UNAVAILABLE: '同步服务暂不可用',
    UNAUTHORIZED: '当前环境未启用可信设备身份',
  };
  return messages[code] || '同步失败，本地操作已保留';
}
