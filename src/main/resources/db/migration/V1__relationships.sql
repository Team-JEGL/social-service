CREATE TABLE follow_relationship (
    relationship_id uuid PRIMARY KEY,
    follower_id uuid NOT NULL,
    followee_id uuid NOT NULL,
    state text,
    created_at timestamptz NOT NULL,
    activated_at timestamptz,
    UNIQUE (follower_id, followee_id),
    CHECK (follower_id <> followee_id),
    CHECK (state IN ('REQUESTED', 'ACTIVE')),
    CHECK ((state IS NOT DISTINCT FROM 'ACTIVE') = (activated_at IS NOT NULL))
);

CREATE INDEX follow_outgoing_page ON follow_relationship
    (follower_id, created_at DESC, relationship_id DESC) WHERE state IS NOT NULL;
CREATE INDEX follow_incoming_page ON follow_relationship
    (followee_id, state, created_at DESC, relationship_id DESC) WHERE state IS NOT NULL;

CREATE TABLE relationship_block (
    block_id uuid PRIMARY KEY,
    blocker_id uuid NOT NULL,
    blocked_id uuid NOT NULL,
    created_at timestamptz NOT NULL,
    UNIQUE (blocker_id, blocked_id),
    CHECK (blocker_id <> blocked_id)
);

CREATE INDEX block_page ON relationship_block (blocker_id, created_at DESC, block_id DESC);

CREATE TABLE relationship_mute (
    user_id uuid NOT NULL,
    muted_user_id uuid NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (user_id, muted_user_id),
    CHECK (user_id <> muted_user_id)
);

CREATE INDEX mute_page ON relationship_mute (user_id, created_at DESC, muted_user_id DESC);

CREATE TABLE social_settings (
    user_id uuid PRIMARY KEY,
    follow_approval text NOT NULL CHECK (follow_approval IN ('PUBLIC', 'PRIVATE'))
);
