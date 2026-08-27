local metadata = redis.call('HMGET', KEYS[1], 'user_id', 'device_id', 'page_count', 'last_served_page', 'mode', 'target_version')

if metadata[1] == false then
  return {'EXPIRED'}
end
for i = 1, 6 do
  if metadata[i] == false then
    return {'CORRUPTED'}
  end
end

if metadata[1] ~= ARGV[1] or metadata[2] ~= ARGV[2] then
  return {'FORBIDDEN'}
end

local page_count = tonumber(metadata[3])
local last_served = tonumber(metadata[4])
local requested_page = tonumber(ARGV[3])
local target_version = tonumber(metadata[6])
if page_count == nil or page_count < 1 or last_served == nil or last_served < 1 or last_served > page_count or requested_page == nil or requested_page < 1 or (metadata[5] ~= 'FULL' and metadata[5] ~= 'DELTA') or target_version == nil or target_version < 0 then
  return {'CORRUPTED'}
end

if requested_page ~= last_served and requested_page ~= last_served + 1 then
  return {'OUT_OF_ORDER', tostring(last_served + 1)}
end

local payload = redis.call('HGET', KEYS[1], 'page:' .. requested_page)
if payload == false then
  return {'CORRUPTED'}
end

if requested_page == last_served + 1 then
  redis.call('HSET', KEYS[1], 'last_served_page', requested_page)
end

if requested_page == page_count then
  return {'PAGE', tostring(requested_page), payload, '1', metadata[6]}
end
return {'PAGE', tostring(requested_page), payload, '0', ''}
