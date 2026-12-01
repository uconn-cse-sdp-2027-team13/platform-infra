ALTER TABLE job
    ADD COLUMN retry_at DATETIME(3) NULL AFTER updated_at,
    ADD INDEX idx_job_state_retry_at (state, retry_at);
