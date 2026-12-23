-- 原子地检查租约令牌、分配序号、写入事件并通知等待者。
-- 条目 ID 为 "<序号>-0"，因此按序号续读就是按 ID 范围读取。
--
-- KEYS: 1 事件流  2 元数据（seq 最后序号，fence 最大令牌，ended 已结束，n0..n31 最近写入的 nonce）
-- ARGV: 1 token  2 nonce  3 调用方已知的最后序号  4 结束一段事件流  5 终态  6 运行结束后才到达
--       7 恢复挂起的运行  8 事件 JSON  9 保留毫秒数  10 通知频道  11 运行 ID
-- 返回序号；-1 令牌过时，-2 此前的事件已丢失。
local meta = redis.call('HMGET', KEYS[2], 'seq', 'fence', 'ended')
local seq = tonumber(meta[1] or '0')
local fence = tonumber(meta[2] or '0')
local token = tonumber(ARGV[1])
local known = tonumber(ARGV[3])

-- 同一次写入被客户端重发：返回首次分配的序号。
local slots = {}
for i = 0, 31 do slots[i + 1] = 'n' .. i end
for _, v in ipairs(redis.call('HMGET', KEYS[2], unpack(slots))) do
  if v then
    local sep = string.find(v, ':', 1, true)
    if string.sub(v, sep + 1) == ARGV[2] then return tonumber(string.sub(v, 1, sep - 1)) end
  end
end

if token > 0 and token < fence then return -1 end

local exists = redis.call('EXISTS', KEYS[1]) == 1
local lost = seq < known or (seq > 0) ~= exists or (seq == 0 and ARGV[7] == '1')
if lost then
  if ARGV[4] ~= '1' then return -2 end
  -- 结束事件：接在已知的最大序号之后，让订阅方仍能读到。
  if known > seq then seq = known end
  if exists then
    local tail = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)
    if tail[1] then
      local id = tonumber(string.match(tail[1][1], '^(%d+)'))
      if id > seq then seq = id end
    end
  end
end

seq = seq + 1
local num = string.format('%.0f', seq)
redis.call('XADD', KEYS[1], num .. '-0', 'data', ARGV[8])
redis.call('HSET', KEYS[2], 'seq', num, 'n' .. string.format('%.0f', seq % 32), num .. ':' .. ARGV[2])
if token > fence then redis.call('HSET', KEYS[2], 'fence', ARGV[1]) end

local ended = meta[3] or ARGV[5] == '1' or (seq == 1 and ARGV[6] == '1')
if ended then
  redis.call('HSET', KEYS[2], 'ended', '1')
  redis.call('PEXPIRE', KEYS[1], ARGV[9])
  redis.call('PEXPIRE', KEYS[2], ARGV[9])
end
redis.call('PUBLISH', ARGV[10], ARGV[11])
return seq
