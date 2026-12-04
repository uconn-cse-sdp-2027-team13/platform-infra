CREATE TABLE IF NOT EXISTS pod_resource_sample (
    job_id VARCHAR(36) NOT NULL,
    attempt_number INT UNSIGNED NOT NULL,
    pod_name VARCHAR(255) NOT NULL,
    sampled_at DATETIME(6) NOT NULL,
    cpu_nanocores BIGINT UNSIGNED NOT NULL,
    memory_bytes BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (job_id, attempt_number, pod_name, sampled_at),
    CONSTRAINT fk_resource_sample_job FOREIGN KEY (job_id) REFERENCES job(job_id)
);

ALTER TABLE job_attempt
    ADD COLUMN peak_memory_bytes BIGINT UNSIGNED,
    ADD COLUMN execution_duration_ms BIGINT UNSIGNED;
