package budgetlimiter

// Lua script for atomic budget deduction
// KEYS[1]: budget key (advertiser_id)
// ARGV[1]: cost amount
// Returns: exact remaining budget string if successful, or a status string
const DeductBudgetScript = `
if redis.call('EXISTS', KEYS[1]) == 0 then
    return 'budget_not_found'
end

local remaining = redis.call('DECRBY', KEYS[1], ARGV[1])

if remaining < 0 then
    redis.call('INCRBY', KEYS[1], ARGV[1])
    return 'insufficient_budget'
end

return redis.call('GET', KEYS[1])
`
