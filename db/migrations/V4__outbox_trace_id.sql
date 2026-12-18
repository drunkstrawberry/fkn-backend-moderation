-- For events created before this migration the relay uses event_id.
ALTER TABLE outbox ADD COLUMN trace_id TEXT;
