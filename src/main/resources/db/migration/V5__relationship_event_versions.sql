CREATE TABLE relationship_event_version (
    aggregate_id UUID PRIMARY KEY,
    version BIGINT NOT NULL CHECK (version > 0)
);
