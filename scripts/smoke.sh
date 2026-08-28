#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"

base_url=${BOOKSHELF_BASE_URL:-http://127.0.0.1:${API_PORT:-8080}}
user_id=${SMOKE_USER_ID:-$(( $(date +%s) * 100000 + $$ ))}
device_id=00000000-0000-4000-8000-000000000001
work_dir=$(mktemp -d "${TMPDIR:-/tmp}/bookshelf-smoke.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT

request() {
  local method=$1
  local path=$2
  local output=$3
  local body=${4:-}
  local expected=${5:-200}
  local args=(-sS -o "$output" -w '%{http_code}' -X "$method"
    -H "X-User-ID: $user_id" -H "X-Device-ID: $device_id" -H 'Content-Type: application/json')
  if [[ -n "$body" ]]; then
    args+=(-d "@$body")
  fi
  local status
  status=$(curl "${args[@]}" "$base_url$path")
  if [[ "$status" != "$expected" ]]; then
    jq . "$output" >&2 || true
    echo "smoke: $method $path returned $status, want $expected" >&2
    exit 1
  fi
}

demo_status=$(curl -sS -o "$work_dir/demo.html" -w '%{http_code}' \
  "$base_url/demo?device=A&user_id=$user_id")
if [[ "$demo_status" != 200 ]] || ! grep -q 'CloudBook' "$work_dir/demo.html"; then
  echo "smoke: demo returned $demo_status or invalid document" >&2
  exit 1
fi

make_batch() {
  local output=$1
  local first=$2
  local count=$3
  local now_ms=$4
  jq -n \
    --arg device "$device_id" \
    --argjson first "$first" \
    --argjson count "$count" \
    --argjson now "$now_ms" '
      def pad12: ("000000000000" + tostring)[-12:];
      {
        device_id: $device,
        client_now_ms: $now,
        items: [range(0; $count) as $index | {
          op_id: ("00000000-0000-4000-8000-" + (($first + $index) | pad12)),
          book_id: (($first + $index) | tostring),
          type: "ADD",
          changed_at_ms: $now,
          book_name: ("Smoke Book " + (($first + $index) | tostring)),
          author: "Smoke Author"
        }]
      }' >"$output"
}

now_ms=$(($(date +%s) * 1000))
make_batch "$work_dir/batch-1.json" 100000 200 "$now_ms"
request POST '/api/v1/shelf/update?cache_ver=0' "$work_dir/upload-1.json" "$work_dir/batch-1.json"
jq -e '.cache_ver == "1" and (.item_results | length) == 200 and all(.item_results[]; .status == "APPLIED_CLIENT_WINS")' "$work_dir/upload-1.json" >/dev/null

make_batch "$work_dir/batch-2.json" 100200 1 "$now_ms"
request POST '/api/v1/shelf/update?cache_ver=1' "$work_dir/upload-2.json" "$work_dir/batch-2.json"
jq -e '.cache_ver == "2" and (.item_results | length) == 1 and .item_results[0].status == "APPLIED_CLIENT_WINS"' "$work_dir/upload-2.json" >/dev/null

request GET '/api/v1/shelf/list?page=1&limit=100' "$work_dir/page-1.json"
jq -e '.page == 1 and .mode == "FULL" and (.items | length) == 100 and .next_page == 2 and (has("cache_ver") | not)' "$work_dir/page-1.json" >/dev/null
sync_id=$(jq -er '.sync_id' "$work_dir/page-1.json")

request GET "/api/v1/shelf/list?sync_id=$sync_id&page=2" "$work_dir/page-2.json"
jq -e '.page == 2 and (.items | length) == 100 and .next_page == 3 and (has("cache_ver") | not)' "$work_dir/page-2.json" >/dev/null
request GET "/api/v1/shelf/list?sync_id=$sync_id&page=2" "$work_dir/page-2-replay.json"
jq -e --slurpfile first "$work_dir/page-2.json" '.items == $first[0].items and .mode == $first[0].mode and .next_page == $first[0].next_page' "$work_dir/page-2-replay.json" >/dev/null

request GET "/api/v1/shelf/list?sync_id=$sync_id&page=3" "$work_dir/page-3.json"
jq -e '.page == 3 and (.items | length) == 1 and .cache_ver == "2" and .next_page == null' "$work_dir/page-3.json" >/dev/null
request GET "/api/v1/shelf/list?sync_id=$sync_id&page=4" "$work_dir/page-4.json" '' 500
jq -e '.code == "SYNC_SESSION_CORRUPTED"' "$work_dir/page-4.json" >/dev/null

remove_ms=$((now_ms + 1000))
jq -n --arg device "$device_id" --argjson now "$remove_ms" '{
  device_id: $device,
  client_now_ms: $now,
  items: [{
    op_id: "ffffffff-0000-4000-8000-000000100000",
    book_id: "100000",
    type: "REMOVE",
    changed_at_ms: $now
  }]
}' >"$work_dir/remove.json"
request POST '/api/v1/shelf/update?cache_ver=2' "$work_dir/remove-response.json" "$work_dir/remove.json"
jq -e '.cache_ver == "3" and .item_results[0].status == "APPLIED_CLIENT_WINS"' "$work_dir/remove-response.json" >/dev/null

request GET '/api/v1/shelf/list?page=1&limit=100&cache_ver=2' "$work_dir/delta.json"
jq -e '.mode == "DELTA" and .cache_ver == "3" and (.items | length) == 1 and .items[0].book_id == "100000" and (.items[0].on_shelf | not) and .items[0].last_op_type == "REMOVE"' "$work_dir/delta.json" >/dev/null

set +e
docker compose -f deploy/compose.yaml exec -T kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic bookshelf.state.changed.v1 \
  --from-beginning \
  --timeout-ms 15000 \
  --property print.key=true \
  --property key.separator=$'\t' >"$work_dir/kafka.txt" 2>"$work_dir/kafka.err"
set -e

matched=false
while IFS=$'\t' read -r key payload; do
  if [[ "$key" == "$user_id" ]] && jq -e '.cache_version == "3" and (.changes | any(.book_id == "100000" and .type == "REMOVE"))' <<<"$payload" >/dev/null 2>&1; then
    matched=true
    break
  fi
done <"$work_dir/kafka.txt"
if [[ "$matched" != true ]]; then
  echo "smoke: matching Outbox-derived Kafka event not observed for user $user_id" >&2
  tail -20 "$work_dir/kafka.err" >&2 || true
  exit 1
fi

echo "smoke: PASS user=$user_id pages=3 replay=ok page4=SYNC_SESSION_CORRUPTED tombstone=ok kafka=ok"
