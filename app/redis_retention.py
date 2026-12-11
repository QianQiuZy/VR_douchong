"""Expire complete Redis details after their matching SQL snapshot commits."""

LEGACY_DETAIL_SECONDS = 30 * 24 * 60 * 60  # Deadlines written before the 72-hour policy.
ARCHIVED_DETAIL_SECONDS = 3 * 24 * 60 * 60

# The receipt remains after expiration so a partial set cannot masquerade as
# complete history. On a real change PERSIST removes the previous deadline.
RETAIN_SCRIPT = """
local detail, receipt = KEYS[1], KEYS[2]
if redis.call('EXISTS', detail) == 0 then
    redis.call('HSETNX', receipt, detail, ARGV[1])
    return 1
end
if redis.call('SCARD', detail) ~= tonumber(ARGV[2]) then return 0 end
local deadline = redis.call('HGET', receipt, detail)
if not deadline or redis.call('PTTL', detail) == -1 or tonumber(deadline) > tonumber(ARGV[1]) then
    deadline = ARGV[1]
    redis.call('HSET', receipt, detail, deadline)
end
if deadline then
    redis.call('EXPIREAT', detail, deadline)
    if string.match(detail, '^vr:steel:%d+$') then
        redis.call('EXPIREAT', detail .. ':events', deadline)
    end
end
return 1
"""
