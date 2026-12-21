-- name: InsertMerchant :one
INSERT INTO merchants (id, name) VALUES (@id, @name) RETURNING *;

-- name: ListMerchants :many
SELECT * FROM merchants ORDER BY id;

-- name: InsertMerchantCurrency :exec
INSERT INTO merchant_currencies (merchant_id, currency, fee_bps, fee_fixed, negative_balance_limit)
VALUES (@merchant_id, @currency, @fee_bps, @fee_fixed, @negative_balance_limit);

-- name: ListMerchantCurrencies :many
SELECT * FROM merchant_currencies ORDER BY merchant_id, currency;

-- name: InsertAPIKey :one
INSERT INTO api_keys (id, role, merchant_id, secret_hash, label)
VALUES (@id, @role, @merchant_id, @secret_hash, @label)
RETURNING *;

-- name: GetActiveAPIKey :one
SELECT k.id, k.role, k.merchant_id, k.secret_hash, coalesce(m.status = 'suspended', false)::boolean AS suspended
FROM api_keys k
LEFT JOIN merchants m ON m.id = k.merchant_id
WHERE k.id = @id AND k.revoked_at IS NULL;

-- name: RevokeAPIKey :execrows
UPDATE api_keys SET revoked_at = now() WHERE id = @id AND revoked_at IS NULL;

-- name: LockMerchant :one
-- FOR UPDATE would also block new payments, which reference this row.
SELECT id FROM merchants WHERE id = @id FOR NO KEY UPDATE;

-- name: ListRoutingRules :many
SELECT * FROM routing_rules WHERE merchant_id = @merchant_id ORDER BY priority;

-- name: DeleteRoutingRules :exec
DELETE FROM routing_rules WHERE merchant_id = @merchant_id;

-- name: InsertRoutingRule :exec
INSERT INTO routing_rules (id, merchant_id, priority, currency, min_amount, max_amount, providers)
VALUES (@id, @merchant_id, @priority, @currency, @min_amount, @max_amount, @providers);

-- name: MatchRoutingRule :one
SELECT providers
FROM routing_rules
WHERE merchant_id = @merchant_id
  AND (currency IS NULL OR currency = @currency::text)
  AND (min_amount IS NULL OR min_amount <= @amount::bigint)
  AND (max_amount IS NULL OR max_amount >= @amount::bigint)
ORDER BY priority
LIMIT 1;
