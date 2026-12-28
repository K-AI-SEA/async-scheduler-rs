-- Every state change is one atomic call: ARGV = operation, arguments. KEYS[1] is the prefix (one cluster slot).
--   job:<id>     hash  the job            due:<queue>  zset  due time in ms; for a running job, when its lease ends
--   key:<jobKey> hash  id, owner, result  retrying / failed / succeeded  zset  time of the last attempt
--   cron         hash  recurring jobs     cron:due     zset  next fire time        cron:config  set  ids from Jobs config
-- `run` is a fencing token: it changes on every claim, finish, delete and retry, so a stale worker cannot write.
local P, t, call = KEYS[1], redis.call('TIME'), redis.call
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local DAY = 86400000
local VIEW = {'state', 'queue', 'url', 'method', 'attempts', 'error', 'created', 'updated', 'next'}
local ops = {}

local function job(id) return P .. 'job:' .. id end
local function emit(event) call('PUBLISH', P .. 'events', event) end
local function schedule(zset, id, at, event)
  call('ZADD', P .. zset, at, id)
  if call('ZRANGE', P .. zset, 0, 0)[1] == id then emit(event) end   -- the new earliest: wake the sleepers
end
local function wait(zset)
  local first = call('ZRANGE', P .. zset, 0, 0, 'WITHSCORES')
  return first[2] and math.max(0, first[2] - now) or -1
end
local function unlist(id)
  call('ZREM', P .. 'due:' .. call('HGET', job(id), 'queue'), id)
  call('ZREM', P .. 'retrying', id)
  call('ZREM', P .. 'failed', id)
  call('ZREM', P .. 'succeeded', id)
end
-- Drops the entries whose job has expired.
local function trim()
  call('ZREMRANGEBYSCORE', P .. 'failed', '-inf', now - 30 * DAY)
  call('ZREMRANGEBYSCORE', P .. 'succeeded', '-inf', now - DAY)
end

function ops.add(id, queue, at, delay, payload, url, method, key, owner)
  at = tonumber(at) or now + delay
  if key ~= '' then
    local k = P .. 'key:' .. key
    local existing = call('HGET', k, 'id')
    if existing then return existing end
    call('HSET', k, 'id', id, 'owner', owner)
    call('PEXPIRE', k, DAY + math.max(0, at - now))
  end
  call('HSET', job(id), 'call', payload, 'queue', queue, 'url', url, 'method', method, 'attempts', 0, 'run', 0,
    'state', at > now and 'Scheduled' or 'Enqueued', 'created', now, 'updated', now, 'next', at)
  schedule('due:' .. queue, id, at, queue)
  return id
end

function ops.claim(queue, limit, lease)
  local due, claimed = P .. 'due:' .. queue, {}
  for _, id in ipairs(call('ZRANGEBYSCORE', due, '-inf', now, 'LIMIT', 0, limit)) do
    local payload = call('HGET', job(id), 'call')
    if payload then
      local run = call('HINCRBY', job(id), 'run', 1)
      call('HSET', job(id), 'state', 'Processing', 'updated', now)
      call('ZADD', due, now + lease, id)
      local attempts, next = unpack(call('HMGET', job(id), 'attempts', 'next'))
      claimed[#claimed + 1] = {id, run, attempts, payload, math.max(0, now - (tonumber(next) or now))}
    else
      call('ZREM', due, id)
    end
  end
  return {wait('due:' .. queue), claimed}
end

function ops.renew(id, run, lease)
  if call('HGET', job(id), 'run') ~= run then return 0 end
  call('ZADD', P .. 'due:' .. call('HGET', job(id), 'queue'), now + lease, id)
  return 1
end

function ops.finish(id, run, state, err, delay, key, owner, ttl, status, ctype, body)
  local j = job(id)
  if call('HGET', j, 'run') ~= run then return 0 end
  call('HINCRBY', j, 'run', 1)
  call('HSET', j, 'state', state, 'error', err, 'updated', now)
  if state ~= 'Succeeded' then call('HINCRBY', j, 'attempts', 1) end
  if state == 'Retrying' then
    call('HSET', j, 'next', now + delay)
    call('ZADD', P .. 'retrying', now, id)
    local queue = call('HGET', j, 'queue')
    schedule('due:' .. queue, id, now + delay, queue)
    return 1
  end
  unlist(id)
  call('HDEL', j, 'next')
  if state == 'Failed' then
    call('ZADD', P .. 'failed', now, id)
    call('PEXPIRE', j, 30 * DAY)
  else
    call('HDEL', j, 'call')
    call('ZADD', P .. 'succeeded', now, id)
    call('PEXPIRE', j, DAY)
  end
  trim()
  if ttl ~= '' then
    local k = P .. 'key:' .. key
    call('HSET', k, 'id', id, 'owner', owner, 'status', status, 'type', ctype, 'body', body, 'error', err)
    call('PEXPIRE', k, ttl)
  end
  if key ~= '' then emit('done:' .. id) end
  return 1
end

function ops.by_key(key)
  local r = call('HMGET', P .. 'key:' .. key, 'id', 'owner', 'status', 'type', 'body', 'error')
  r[7] = r[1] and call('HGET', job(r[1]), 'state')
  return r
end

function ops.get(id) return call('HMGET', job(id), unpack(VIEW)) end

function ops.list(which, offset, limit)
  trim()
  local jobs = {}
  for _, id in ipairs(call('ZREVRANGE', P .. which, offset, offset + limit - 1)) do
    jobs[#jobs + 1] = {id, ops.get(id)}
  end
  return {call('ZCARD', P .. which), jobs}
end

-- Not finished and not failed so far: what is due, less what is retrying (which is always due too). Soonest first.
local function pending()
  return call('ZCARD', P .. 'due:default') + call('ZCARD', P .. 'due:async') - call('ZCARD', P .. 'retrying')
end

function ops.list_pending(offset, limit)
  local last, found, jobs = offset + limit + call('ZCARD', P .. 'retrying') - 1, {}, {}
  for _, queue in ipairs({'default', 'async'}) do
    local due = call('ZRANGE', P .. 'due:' .. queue, 0, last, 'WITHSCORES')
    for i = 1, #due, 2 do
      if not call('ZSCORE', P .. 'retrying', due[i]) then found[#found + 1] = {due[i], tonumber(due[i + 1])} end
    end
  end
  table.sort(found, function(a, b) return a[2] < b[2] or (a[2] == b[2] and a[1] < b[1]) end)
  for i = offset + 1, math.min(offset + limit, #found) do
    jobs[#jobs + 1] = {found[i][1], ops.get(found[i][1])}
  end
  return {pending(), jobs}
end

function ops.counts()
  return {call('ZCOUNT', P .. 'due:default', '-inf', now), call('ZCOUNT', P .. 'due:async', '-inf', now),
    call('ZCOUNT', P .. 'failed', now - 30 * DAY, '+inf'), call('ZCARD', P .. 'retrying'),
    pending(), call('ZCOUNT', P .. 'succeeded', now - DAY, '+inf')}
end

function ops.delete(id)
  if call('EXISTS', job(id)) == 0 then return 0 end
  unlist(id)
  call('HINCRBY', job(id), 'run', 1)
  call('HDEL', job(id), 'call', 'next')
  call('HSET', job(id), 'state', 'Deleted', 'updated', now)
  call('PEXPIRE', job(id), DAY)
  emit('done:' .. id)
  return 1
end

function ops.retry(id)
  local state = call('HGET', job(id), 'state')
  if not state then return -1 end
  if state ~= 'Failed' and state ~= 'Retrying' then return 0 end
  unlist(id)
  call('HINCRBY', job(id), 'run', 1)
  call('HSET', job(id), 'state', 'Enqueued', 'attempts', 0, 'updated', now, 'next', now)
  call('PERSIST', job(id))
  local queue = call('HGET', job(id), 'queue')
  schedule('due:' .. queue, id, now, queue)
  return 1
end

function ops.cron_set(id, recurring, next)
  local old = call('HGET', P .. 'cron', id)
  call('HSET', P .. 'cron', id, recurring)
  -- Same cron: keep the pending fire time, so a restart never skips a slot.
  if not (old and cjson.decode(old).cron == cjson.decode(recurring).cron and call('ZSCORE', P .. 'cron:due', id)) then
    schedule('cron:due', id, next, 'cron')
  end
end

function ops.cron_delete(id)
  call('ZREM', P .. 'cron:due', id)
  return call('HDEL', P .. 'cron', id)
end

function ops.cron_list()
  local all = {}
  for _, id in ipairs(call('ZRANGE', P .. 'cron:due', 0, -1)) do
    all[#all + 1] = {id, call('ZSCORE', P .. 'cron:due', id), call('HGET', P .. 'cron', id)}
  end
  return all
end

function ops.cron_due()
  local due = {}
  for _, id in ipairs(call('ZRANGEBYSCORE', P .. 'cron:due', '-inf', now, 'LIMIT', 0, 100)) do
    due[#due + 1] = {id, call('ZSCORE', P .. 'cron:due', id), call('HGET', P .. 'cron', id)}
  end
  return {wait('cron:due'), due}
end

-- Only the replica that still sees the slot it read gets to fire it.
function ops.cron_fire(id, seen, next, ...)
  if tonumber(call('ZSCORE', P .. 'cron:due', id) or -1) ~= tonumber(seen) then return 0 end
  call('ZADD', P .. 'cron:due', next, id)
  ops.add(...)
  return 1
end

function ops.config_ids() return call('SMEMBERS', P .. 'cron:config') end

function ops.set_config_ids(...)
  call('DEL', P .. 'cron:config')
  if select('#', ...) > 0 then call('SADD', P .. 'cron:config', ...) end
end

return ops[ARGV[1]](unpack(ARGV, 2))
