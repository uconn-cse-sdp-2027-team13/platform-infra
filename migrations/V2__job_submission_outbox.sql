CREATE TABLE IF NOT EXISTS job_submission_outbox (
    job_id VARCHAR(36) PRIMARY KEY,
    submitted_at DATETIME(6) NOT NULL,
    schema_version INT NOT NULL,
    attempt INT NOT NULL,
    CONSTRAINT fk_submission_job FOREIGN KEY (job_id) REFERENCES job(job_id),
    INDEX idx_submission_order (submitted_at, job_id)
);
