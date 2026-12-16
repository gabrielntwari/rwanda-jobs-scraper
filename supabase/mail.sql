ALTER TABLE job_alerts.worker ADD COLUMN IF NOT EXISTS gmail_ok timestamptz;
CREATE TABLE IF NOT EXISTS job_alerts.mail_codes (
 account bigint PRIMARY KEY REFERENCES job_alerts.accounts(id) ON DELETE CASCADE,
 binding text NOT NULL,
 requested timestamptz NOT NULL DEFAULT now(),
 issued timestamptz,
 digest text,
 attempts int NOT NULL DEFAULT 0
);
REVOKE ALL ON job_alerts.mail_codes FROM PUBLIC;
