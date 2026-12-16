ALTER TABLE job_alerts.accounts
    ADD COLUMN IF NOT EXISTS platform_rating smallint
    CHECK (platform_rating BETWEEN 1 AND 5);
