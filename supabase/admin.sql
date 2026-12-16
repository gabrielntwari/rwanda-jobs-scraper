-- Keep historical accounts undated. "since" changes whenever preferences are saved.
ALTER TABLE job_alerts.accounts ADD COLUMN IF NOT EXISTS registered_at timestamptz;
ALTER TABLE job_alerts.accounts ALTER COLUMN registered_at SET DEFAULT now();
