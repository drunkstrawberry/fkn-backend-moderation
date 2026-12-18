ALTER TABLE items ADD COLUMN is_closed BOOLEAN NOT NULL DEFAULT false;

CREATE INDEX moderation_results_item_id_idx ON moderation_results (item_id);
