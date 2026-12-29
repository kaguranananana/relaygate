CREATE TABLE IF NOT EXISTS rg_device (
    device_id VARCHAR(64) PRIMARY KEY,
    owner_user_id VARCHAR(64) NOT NULL,
    name VARCHAR(128) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'ONLINE',
    created_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS rg_session (
    session_id VARCHAR(64) PRIMARY KEY,
    device_id VARCHAR(64) NOT NULL,
    owner_user_id VARCHAR(64) NOT NULL,
    title VARCHAR(255) NOT NULL,
    source VARCHAR(32),
    native_id VARCHAR(128),
    created_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS rg_channel_event (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    channel VARCHAR(128) NOT NULL,
    seq BIGINT NOT NULL,
    message_id VARCHAR(128) NOT NULL,
    sender_id VARCHAR(128),
    payload_json MEDIUMTEXT NOT NULL,
    server_ts BIGINT NOT NULL,
    CONSTRAINT uk_rg_channel_msg UNIQUE (channel, message_id),
    INDEX idx_rg_channel_seq (channel, seq)
);
