CREATE INDEX follow_active_lookup ON follow_relationship (follower_id, followee_id) WHERE state = 'ACTIVE';
CREATE INDEX block_reverse_lookup ON relationship_block (blocked_id, blocker_id);
