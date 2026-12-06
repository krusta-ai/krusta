-- Who created each thread (`{"user_id"?, "tenant_id"?}`), NULL when no caller with a user
-- or tenant did. Threads created before this migration have no owner.
ALTER TABLE krusta_threads ADD COLUMN IF NOT EXISTS owner JSONB;
