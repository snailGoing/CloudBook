import http from 'k6/http';
import { check } from 'k6';

export const options = {
  vus: Number(__ENV.VUS || 10),
  duration: __ENV.DURATION || '30s',
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500'],
  },
};

const baseURL = __ENV.BASE_URL || 'http://127.0.0.1:8080';

export default function () {
  const headers = {
    'X-User-ID': String(__VU),
    'X-Device-ID': '00000000-0000-4000-8000-000000000001',
  };
  const pull = http.get(`${baseURL}/api/v1/shelf/list?page=1&limit=200`, { headers });
  check(pull, {
    'pull succeeds': (response) => response.status === 200,
    'pull returns a cache version': (response) => {
      try {
        return typeof response.json('cache_ver') === 'string';
      } catch (_) {
        return false;
      }
    },
  });
}
