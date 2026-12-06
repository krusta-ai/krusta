-- Who created each thread (JSON `{"user_id"?, "tenant_id"?}`), NULL when no caller with a
-- user or tenant did. Threads created before this migration have no owner.
ALTER TABLE krusta_threads ADD COLUMN owner TEXT;
