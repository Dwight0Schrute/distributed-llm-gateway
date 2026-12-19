local rpm_key = KEYS[1]
local tpm_key = KEYS[2]

local rpm_capacity = tonumber(ARGV[1])
local tpm_capacity = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local req_cost = tonumber(ARGV[4])
local tok_cost = tonumber(ARGV[5])
local ttl = tonumber(ARGV[6])

local rpm_data = redis.call("HMGET", rpm_key, "tokens", "last_refill")
local rpm_tokens = tonumber(rpm_data[1])
local rpm_last = tonumber(rpm_data[2])

if rpm_tokens == nil then
    rpm_tokens = rpm_capacity
    rpm_last = now
end

local rpm_elapsed = math.max(0, now - rpm_last)
local rpm_rate = rpm_capacity / 60.0
rpm_tokens = math.min(rpm_capacity, rpm_tokens + (rpm_elapsed * rpm_rate))

local tpm_data = redis.call("HMGET", tpm_key, "tokens", "last_refill")
local tpm_tokens = tonumber(tpm_data[1])
local tpm_last = tonumber(tpm_data[2])

if tpm_tokens == nil then
    tpm_tokens = tpm_capacity
    tpm_last = now
end

local tpm_elapsed = math.max(0, now - tpm_last)
local tpm_rate = tpm_capacity / 60.0
tpm_tokens = math.min(tpm_capacity, tpm_tokens + (tpm_elapsed * tpm_rate))

if rpm_tokens < req_cost or tpm_tokens < tok_cost then
    local missing_rpm = math.max(0, req_cost - rpm_tokens)
    local missing_tpm = math.max(0, tok_cost - tpm_tokens)
    local wait_rpm = 0
    local wait_tpm = 0

    if rpm_rate > 0 then
        wait_rpm = missing_rpm / rpm_rate
    end
    if tpm_rate > 0 then
        wait_tpm = missing_tpm / tpm_rate
    end

    local retry_after = math.max(1, math.ceil(math.max(wait_rpm, wait_tpm)))

    redis.call("HSET", rpm_key, "tokens", rpm_tokens, "last_refill", now)
    redis.call("EXPIRE", rpm_key, ttl)
    redis.call("HSET", tpm_key, "tokens", tpm_tokens, "last_refill", now)
    redis.call("EXPIRE", tpm_key, ttl)

    return {0, math.floor(rpm_tokens), math.floor(tpm_tokens), retry_after}
end

rpm_tokens = rpm_tokens - req_cost
tpm_tokens = tpm_tokens - tok_cost

redis.call("HSET", rpm_key, "tokens", rpm_tokens, "last_refill", now)
redis.call("EXPIRE", rpm_key, ttl)
redis.call("HSET", tpm_key, "tokens", tpm_tokens, "last_refill", now)
redis.call("EXPIRE", tpm_key, ttl)

return {1, math.floor(rpm_tokens), math.floor(tpm_tokens), 0}
