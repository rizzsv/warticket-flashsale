-- name: ClaimKey :execrows
INSERT INTO idempotency_keys (user_id, key, request_hash, status, lock_token, locked_at, created_at, response_headers)
VALUES (sqlc.arg(user_id), sqlc.arg(key), sqlc.arg(request_hash), 'IN_PROGRESS', sqlc.arg(lock_token), now(), now(), '{}'::jsonb)
ON CONFLICT (user_id, key) DO NOTHING;

-- name: ReclaimKey :execrows
-- Atomically takes over a key whose TTL elapsed (any payload) or whose IN_PROGRESS owner is stale
-- (same payload only), so a crashed request never blocks the client forever.
UPDATE idempotency_keys
SET request_hash     = sqlc.arg(request_hash),
    status           = 'IN_PROGRESS',
    lock_token       = sqlc.arg(lock_token),
    locked_at        = now(),
    created_at       = now(),
    response_code    = NULL,
    response_body    = NULL,
    response_headers = '{}'::jsonb
WHERE user_id = sqlc.arg(user_id)
  AND key = sqlc.arg(key)
  AND (
        created_at < now() - make_interval(secs => sqlc.arg(ttl_seconds)::float8)
        OR (
            status = 'IN_PROGRESS'
            AND request_hash = sqlc.arg(request_hash)
            AND locked_at < now() - make_interval(secs => sqlc.arg(lock_timeout_seconds)::float8)
        )
      );

-- name: GetKey :one
SELECT user_id, key, request_hash, status, response_code, response_headers, response_body, created_at, locked_at
FROM idempotency_keys
WHERE user_id = sqlc.arg(user_id)
  AND key = sqlc.arg(key);

-- name: CompleteKey :execrows
UPDATE idempotency_keys
SET status           = 'COMPLETED',
    response_code    = sqlc.arg(response_code),
    response_headers = sqlc.arg(response_headers),
    response_body    = sqlc.arg(response_body)
WHERE user_id = sqlc.arg(user_id)
  AND key = sqlc.arg(key)
  AND lock_token = sqlc.arg(lock_token)
  AND status = 'IN_PROGRESS';

-- name: ReleaseKey :execrows
DELETE FROM idempotency_keys
WHERE user_id = sqlc.arg(user_id)
  AND key = sqlc.arg(key)
  AND lock_token = sqlc.arg(lock_token)
  AND status = 'IN_PROGRESS';

-- name: DeleteExpiredKeys :execrows
DELETE FROM idempotency_keys
WHERE created_at < now() - make_interval(secs => sqlc.arg(ttl_seconds)::float8);
