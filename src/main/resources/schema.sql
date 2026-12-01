CREATE TABLE IF NOT EXISTS rollout (
    batch BIGINT PRIMARY KEY AUTO_INCREMENT,
    config_value VARCHAR(200) NOT NULL,
    pilot_site VARCHAR(24) NOT NULL,
    state VARCHAR(12) NOT NULL
);
CREATE TABLE IF NOT EXISTS rollout_head (
    id INT PRIMARY KEY,
    current_batch BIGINT,
    FOREIGN KEY (current_batch) REFERENCES rollout(batch)
);
INSERT INTO rollout_head(id) SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM rollout_head WHERE id=1);
CREATE TABLE IF NOT EXISTS receipt (
    batch BIGINT NOT NULL,
    node_id VARCHAR(32) NOT NULL,
    site VARCHAR(24) NOT NULL,
    PRIMARY KEY (batch,node_id),
    FOREIGN KEY (batch) REFERENCES rollout(batch)
);

CREATE TABLE IF NOT EXISTS rollout_outbox (
    sequence_no BIGINT PRIMARY KEY AUTO_INCREMENT,
    event_id VARCHAR(48) NOT NULL UNIQUE,
    batch BIGINT NOT NULL,
    site VARCHAR(24) NOT NULL,
    kind VARCHAR(16) NOT NULL,
    sent BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE (batch,kind),
    FOREIGN KEY (batch) REFERENCES rollout(batch)
);

CREATE TABLE IF NOT EXISTS gate_policy (
    batch BIGINT PRIMARY KEY,
    min_nodes INT NOT NULL,
    min_requests BIGINT NOT NULL,
    max_error_bps INT NOT NULL,
    FOREIGN KEY (batch) REFERENCES rollout(batch)
);
CREATE TABLE IF NOT EXISTS gate_sample (
    batch BIGINT NOT NULL,
    sample_id VARCHAR(48) NOT NULL,
    node_id VARCHAR(32) NOT NULL,
    request_count BIGINT NOT NULL,
    error_count BIGINT NOT NULL,
    PRIMARY KEY (batch,sample_id),
    FOREIGN KEY (batch,node_id) REFERENCES receipt(batch,node_id)
);
