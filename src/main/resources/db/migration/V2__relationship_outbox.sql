CREATE TABLE relationship_outbox (
    id UUID PRIMARY KEY,
    sequence_number BIGINT GENERATED ALWAYS AS IDENTITY,
    partition_key UUID NOT NULL,
    causation_id UUID,
    payload TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX relationship_outbox_pending_idx
    ON relationship_outbox (sequence_number)
    WHERE published_at IS NULL;

CREATE INDEX relationship_outbox_partition_pending_idx
    ON relationship_outbox (partition_key, sequence_number)
    WHERE published_at IS NULL;
