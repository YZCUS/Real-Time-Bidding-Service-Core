package budgetlimiter

// Lua script for atomic budget deduction
// KEYS[1]: budget key (advertiser_id)
// ARGV[1]: cost amount
// Returns: remaining budget if successful, -1 if insufficient
const DeductBudgetScript = `
local current = redis.call('GET', KEYS[1])
if not current then
    return -1
end

current = tonumber(current)
local cost = tonumber(ARGV[1])

if current >= cost then
    local remaining = current - cost
    redis.call('SET', KEYS[1], remaining)
    return remaining
else
    return -1
end
`

// Lua script for atomic budget check without deduction
const CheckBudgetScript = `
local current = redis.call('GET', KEYS[1])
if not current then
    return 0
end
return tonumber(current)
`
