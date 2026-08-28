const scenarioStride = 1_000_000;
const maxUUIDSuffix = 0xffffffffffff;

export function loadUserID(baseValue, scenario, userIndex) {
  const base = Number(baseValue);
  requireSafeInteger(base, 'USER_ID_BASE');
  requireNonnegativeInteger(scenario, 'scenario');
  requireNonnegativeInteger(userIndex, 'user index');
  const result = base + scenario * scenarioStride + userIndex;
  requireSafeInteger(result, 'derived user ID');
  if (result <= 0) {
    throw new Error('derived user ID must be positive');
  }
  return String(result);
}

export function operationID(scenario, vu, iteration) {
  requireNonnegativeInteger(scenario, 'scenario');
  requireNonnegativeInteger(vu, 'VU');
  requireNonnegativeInteger(iteration, 'iteration');
  const suffixValue = scenario * 100_000_000_000 + vu * 10_000_000 + iteration;
  requireSafeInteger(suffixValue, 'operation ID suffix');
  if (suffixValue > maxUUIDSuffix) {
    throw new Error('operation ID suffix exceeds 48 bits');
  }
  const suffix = suffixValue.toString(16).padStart(12, '0');
  return `00000000-0000-4000-8000-${suffix}`;
}

export function deviceID(scenario, vu) {
  return operationID(scenario, vu, 0);
}

export function buildOperation({ iteration, bookID, changedAtMS, operationID: id }) {
  requireNonnegativeInteger(iteration, 'iteration');
  requirePositiveInteger(changedAtMS, 'changed_at_ms');
  if (!/^[1-9][0-9]*$/.test(String(bookID))) {
    throw new Error('book ID must be a positive decimal string');
  }
  const operation = {
    op_id: id,
    book_id: String(bookID),
    changed_at_ms: changedAtMS,
  };
  switch (iteration % 3) {
    case 0:
      return {
        ...operation,
        type: 'ADD',
        book_name: `Load Test Book ${bookID}`,
        author: 'Cloud Bookshelf Load Test',
      };
    case 1:
      return {
        ...operation,
        type: 'UPDATE_PROGRESS',
        chapter_id: '1',
        chapter_order: 1,
        content_version: '1',
        anchor_id: 'load-anchor',
        anchor_offset: 1,
        percent_bp: 5000,
      };
    default:
      return { ...operation, type: 'REMOVE' };
  }
}

export function parseCacheVersion(body) {
  try {
    const value = JSON.parse(body).cache_ver;
    return typeof value === 'string' && /^(0|[1-9][0-9]*)$/.test(value) ? value : null;
  } catch (_) {
    return null;
  }
}

export function classifyUpload(status, body) {
  if (status === 200) {
    return 'applied';
  }
  if (status !== 409) {
    return 'unexpected';
  }
  try {
    const code = JSON.parse(body).code;
    if (code === 'CACHE_VER_STALE') {
      return 'stale';
    }
    if (code === 'SYNC_BUSY') {
      return 'busy';
    }
  } catch (_) {
    return 'unexpected';
  }
  return 'unexpected';
}

export function sumPrometheusMetric(body, metricName, requiredLabels = {}) {
  return prometheusMetricValues(body, metricName, requiredLabels).reduce((total, value) => total + value, 0);
}

export function maxPrometheusMetric(body, metricName, requiredLabels = {}) {
  const values = prometheusMetricValues(body, metricName, requiredLabels);
  return values.length === 0 ? 0 : Math.max(...values);
}

function prometheusMetricValues(body, metricName, requiredLabels) {
  const escapedName = escapeRegExp(metricName);
  const sample = new RegExp(`^${escapedName}(?:\\{([^}]*)\\})?\\s+([-+]?(?:[0-9]*\\.)?[0-9]+(?:[eE][-+]?[0-9]+)?)`);
  const values = [];
  for (const rawLine of String(body).split('\n')) {
    const match = sample.exec(rawLine.trim());
    if (!match) {
      continue;
    }
    const labels = parseLabels(match[1] || '');
    if (!Object.entries(requiredLabels).every(([key, value]) => labels[key] === value)) {
      continue;
    }
    const value = Number(match[2]);
    if (Number.isFinite(value)) {
      values.push(value);
    }
  }
  return values;
}

function parseLabels(value) {
  const labels = {};
  const pattern = /([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"/g;
  let match;
  while ((match = pattern.exec(value)) !== null) {
    labels[match[1]] = match[2].replace(/\\n/g, '\n').replace(/\\"/g, '"').replace(/\\\\/g, '\\');
  }
  return labels;
}

function escapeRegExp(value) {
  return String(value).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function requireSafeInteger(value, name) {
  if (!Number.isSafeInteger(value)) {
    throw new Error(`${name} must be a safe integer`);
  }
}

function requireNonnegativeInteger(value, name) {
  requireSafeInteger(value, name);
  if (value < 0) {
    throw new Error(`${name} must be nonnegative`);
  }
}

function requirePositiveInteger(value, name) {
  requireSafeInteger(value, name);
  if (value <= 0) {
    throw new Error(`${name} must be positive`);
  }
}
