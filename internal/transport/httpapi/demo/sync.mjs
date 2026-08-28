export function createEmptyState() {
  return { cacheVersion: null, books: {}, pending: [], lastSyncedAt: null };
}
