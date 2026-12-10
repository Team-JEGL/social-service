ALTER TABLE relationship_outbox
    ADD COLUMN claim_token UUID,
    ADD COLUMN claim_expires_at TIMESTAMPTZ,
    ADD CONSTRAINT relationship_outbox_claim_pair
        CHECK ((claim_token IS NULL) = (claim_expires_at IS NULL));
