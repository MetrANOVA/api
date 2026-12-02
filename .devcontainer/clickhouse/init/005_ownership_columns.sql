ALTER TABLE metranova.nodes
    ADD COLUMN IF NOT EXISTS source Nullable(String),
    ADD COLUMN IF NOT EXISTS source_id Nullable(String);

ALTER TABLE metranova.resource_configuration
    ADD COLUMN IF NOT EXISTS source Nullable(String),
    ADD COLUMN IF NOT EXISTS source_id Nullable(String);
