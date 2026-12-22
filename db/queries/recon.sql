-- name: InsertSettlementFile :execrows
INSERT INTO settlement_files (id, provider, settlement_id, content_hash, imported_by)
VALUES (@id, @provider, @settlement_id, @content_hash, @imported_by)
ON CONFLICT (provider, settlement_id) DO NOTHING;

-- name: FindSettlementFile :one
SELECT id, content_hash FROM settlement_files WHERE provider = @provider AND settlement_id = @settlement_id;

-- name: InsertSettlementRows :copyfrom
INSERT INTO settlement_rows (file_id, line, reference, type, transaction_id, currency, gross, fee, net)
VALUES (@file_id, @line, @reference, @type, @transaction_id, @currency, @gross, @fee, @net);

-- name: ListSettlementFiles :many
SELECT f.id, f.provider, f.settlement_id, f.created_at,
       count(*) FILTER (WHERE r.result = 'pending')             AS pending,
       count(*) FILTER (WHERE r.result = 'matched')             AS matched,
       count(*) FILTER (WHERE r.result = 'missing_in_truerail') AS missing_in_truerail,
       count(*) FILTER (WHERE r.result = 'amount_mismatch')     AS amount_mismatch,
       count(*) FILTER (WHERE r.result = 'status_mismatch')     AS status_mismatch,
       count(*) FILTER (WHERE r.result = 'duplicate')           AS duplicate
FROM settlement_files f
LEFT JOIN settlement_rows r ON r.file_id = f.id
WHERE (sqlc.narg(id)::uuid IS NULL OR f.id = sqlc.narg(id))
  AND (sqlc.narg(before)::uuid IS NULL OR f.id < sqlc.narg(before))
GROUP BY f.id
ORDER BY f.id DESC
LIMIT @page_size;

-- name: ListPendingSettlementRows :many
SELECT r.*, f.provider
FROM settlement_rows r
JOIN settlement_files f ON f.id = r.file_id
WHERE r.result = 'pending'
ORDER BY r.id
LIMIT @batch_size;

-- name: LockPendingSettlementRow :one
SELECT id FROM settlement_rows WHERE id = @id AND result = 'pending' FOR UPDATE SKIP LOCKED;

-- name: FinishSettlementRow :exec
UPDATE settlement_rows
SET result = @result, operation_id = @operation_id, processed_at = now()
WHERE id = @id;

-- name: MarkOperationSettled :exec
UPDATE provider_operations SET settled_at = now() WHERE id = @id;

-- name: InsertException :exec
INSERT INTO exceptions (kind, provider, currency, amount, detail, operation_id, settlement_row_id)
VALUES (@kind, @provider, @currency, @amount, @detail, @operation_id, @settlement_row_id)
ON CONFLICT DO NOTHING;

-- name: InsertMissingAtProvider :execrows
INSERT INTO exceptions (kind, provider, currency, amount, detail, operation_id)
SELECT 'missing_at_provider', o.provider, o.currency, CASE o.kind WHEN 'refund' THEN -o.amount ELSE o.amount END,
       'no settlement contains this ' || o.kind, o.id
FROM provider_operations o
WHERE o.settled_at IS NULL AND o.state = 'succeeded' AND o.kind IN ('capture', 'refund')
  AND o.updated_at < now() - make_interval(secs => @after_seconds)
  AND NOT EXISTS (
      SELECT FROM exceptions e
      WHERE e.operation_id = o.id AND e.kind = 'missing_at_provider' AND e.status = 'open')
LIMIT @batch_size
ON CONFLICT DO NOTHING;

-- name: GetException :one
SELECT e.*, o.payment_id, o.kind AS operation_kind
FROM exceptions e
LEFT JOIN provider_operations o ON o.id = e.operation_id
WHERE e.id = @id;

-- name: LockOpenException :one
SELECT id FROM exceptions WHERE id = @id AND status = 'open' FOR UPDATE;

-- name: ListExceptions :many
SELECT e.*, o.payment_id
FROM exceptions e
LEFT JOIN provider_operations o ON o.id = e.operation_id
WHERE (sqlc.narg(id)::uuid IS NULL OR e.id = sqlc.narg(id))
  AND (sqlc.narg(status)::text IS NULL OR e.status = sqlc.narg(status))
  AND (sqlc.narg(before)::uuid IS NULL OR e.id < sqlc.narg(before))
ORDER BY e.id DESC
LIMIT @page_size;

-- name: ResolveException :exec
UPDATE exceptions
SET status = 'resolved', action = @action, note = @note, resolved_by = @resolved_by, resolved_at = now()
WHERE id = @id;

-- name: CloseOperationExceptions :exec
UPDATE exceptions
SET status = 'resolved', action = 'none', note = @note, resolved_at = now()
WHERE operation_id = @operation_id AND kind = @kind AND status = 'open';
