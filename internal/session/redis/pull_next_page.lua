if redis.call('EXISTS', KEYS[1]) == 0 then
  return {'EXPIRED'}
end

local metadata = redis.call('HMGET', KEYS[1], 'user_id', 'device_id', 'page_count', 'last_served_page', 'mode', 'target_version')

for i = 1, 6 do
  if metadata[i] == false then
    return {'CORRUPTED'}
  end
end

if metadata[1] ~= ARGV[1] or metadata[2] ~= ARGV[2] then
  return {'FORBIDDEN'}
end

local max_uint64 = '18446744073709551615'

local function is_canonical_positive_decimal(value)
  return string.match(value, '^[1-9][0-9]*$') ~= nil
end

local function is_canonical_uint64(value)
  if value == '0' then
    return true
  end
  if not is_canonical_positive_decimal(value) then
    return false
  end
  if #value ~= #max_uint64 then
    return #value < #max_uint64
  end
  return value <= max_uint64
end

local function compare_decimal(left, right)
  if #left ~= #right then
    if #left < #right then
      return -1
    end
    return 1
  end
  if left == right then
    return 0
  end
  if left < right then
    return -1
  end
  return 1
end

local function increment_decimal(value)
  local digits = {string.byte(value, 1, #value)}
  for i = #digits, 1, -1 do
    if digits[i] < string.byte('9') then
      digits[i] = digits[i] + 1
      return string.char(unpack(digits))
    end
    digits[i] = string.byte('0')
  end
  return '1' .. string.char(unpack(digits))
end

local page_count = metadata[3]
local last_served = metadata[4]
local requested_page = ARGV[3]
local target_version = metadata[6]
if not is_canonical_positive_decimal(page_count) or not is_canonical_positive_decimal(last_served) or not is_canonical_positive_decimal(requested_page) or not is_canonical_uint64(target_version) or (metadata[5] ~= 'FULL' and metadata[5] ~= 'DELTA') then
  return {'CORRUPTED'}
end

if compare_decimal(last_served, page_count) > 0 or compare_decimal(requested_page, page_count) > 0 then
  return {'CORRUPTED'}
end

local expected_page = increment_decimal(last_served)
if requested_page ~= last_served and requested_page ~= expected_page then
  return {'OUT_OF_ORDER', expected_page}
end

local payload = redis.call('HGET', KEYS[1], 'page:' .. requested_page)
if payload == false then
  return {'CORRUPTED'}
end

if requested_page == expected_page then
  redis.call('HSET', KEYS[1], 'last_served_page', requested_page)
end

if requested_page == page_count then
  return {'PAGE', tostring(requested_page), payload, '1', metadata[6]}
end
return {'PAGE', tostring(requested_page), payload, '0', ''}
