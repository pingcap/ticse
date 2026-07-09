CREATE DATABASE IF NOT EXISTS gc_metrics_validation;
USE gc_metrics_validation;
CREATE TABLE IF NOT EXISTS kv_payload (
    id BIGINT PRIMARY KEY,
    payload VARBINARY(16384) NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
