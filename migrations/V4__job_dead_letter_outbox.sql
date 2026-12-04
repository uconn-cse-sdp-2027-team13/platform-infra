-- Dead-letter outbox (job-orchestrator RESIL-2). The status tracker inserts a row in the same
-- transaction that moves a job to DEAD_LETTERED, deletes it once the jobs:dlq record is
-- confirmed in Redis, and its retry janitor republishes rows that are left behind.
CREATE TABLE IF NOT EXISTS job_dead_letter_outbox (
    job_id VARCHAR(36) NOT NULL,
    attempt INT UNSIGNED NOT NULL,
    reason TEXT NOT NULL,
    exit_code INT NULL,
    dead_lettered_at DATETIME(3) NOT NULL,
    PRIMARY KEY (job_id, attempt),
    CONSTRAINT fk_dead_letter_job FOREIGN KEY (job_id) REFERENCES job(job_id),
    INDEX idx_dead_letter_order (dead_lettered_at, job_id)
);
