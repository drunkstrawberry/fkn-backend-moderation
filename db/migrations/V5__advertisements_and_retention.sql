-- Keep earlier SQL examples working through an updatable view.
ALTER TABLE items RENAME TO advertisements;
CREATE VIEW items AS SELECT * FROM advertisements;

CREATE INDEX outbox_published_idx ON outbox (published_at) WHERE published_at IS NOT NULL;
CREATE INDEX processed_events_time_idx ON processed_events (processed_at);
