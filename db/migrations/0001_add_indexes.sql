-- 0001 - Hot-path indexes for Changes Dashboard, Features pivot, Profile History
-- Replace ${SUFFIX} with the active suffix (defaults to `live`).
-- MySQL 8+ ignores CREATE INDEX IF NOT EXISTS, so wrap with a stored routine
-- or apply conditionally. For 5.7+ compatibility we use plain CREATE INDEX
-- and allow duplicate errors (run twice = noop after first success).

-- tweets (users + hashtags suffix variants). Adjust table names to the suffix
-- your deployment uses. Default: live.

CREATE INDEX idx_tweets_users_posts_user_id
    ON tweets_users_posts_live (username);

CREATE INDEX idx_tweets_users_posts_publication_date
    ON tweets_users_posts_live (publication_date);

CREATE INDEX idx_tweets_users_posts_user_date
    ON tweets_users_posts_live (username, publication_date);

CREATE INDEX idx_tweets_hashtags_posts_publication_date
    ON tweets_hashtags_posts_live (publication_date);

-- post_changes: Changes dashboard filters by created_at and username.
CREATE INDEX idx_post_changes_created_at
    ON post_changes_live (created_at);

CREATE INDEX idx_post_changes_username
    ON post_changes_live (username);

CREATE INDEX idx_post_changes_type_created
    ON post_changes_live (change_type, created_at);

-- profile_snapshots: Profile History queries by username ordered by snapshot_time.
CREATE INDEX idx_profile_snapshots_user_time
    ON profile_snapshots_live (username, snapshot_time DESC);

-- identity_changes: Chameleons leaderboard orders by detected_at.
CREATE INDEX idx_identity_changes_user_time
    ON identity_changes_live (username, detected_at DESC);

-- user_features: pivot selects by username + feature_name.
CREATE INDEX idx_user_features_user_feature
    ON user_features_live (username, feature_name);

CREATE INDEX idx_user_features_computed_at
    ON user_features_live (computed_at);

-- network_edges (already has indexes from _ensure_network_table but we add
-- a composite for the weighted graph query).
CREATE INDEX idx_network_edges_type_weight
    ON network_edges_live (edge_type, weight);
