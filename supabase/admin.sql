-- Keep historical accounts undated. "since" changes whenever preferences are saved.
ALTER TABLE job_alerts.accounts ADD COLUMN IF NOT EXISTS registered_at timestamptz;
ALTER TABLE job_alerts.accounts ALTER COLUMN registered_at SET DEFAULT now();

CREATE TABLE IF NOT EXISTS job_alerts.reports (
  kind text PRIMARY KEY CHECK(kind IN ('archive','sources','insights')),
  payload text NOT NULL
);
ALTER TABLE job_alerts.reports ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON job_alerts.reports FROM PUBLIC, anon, authenticated;
ALTER TABLE job_alerts.accounts ADD COLUMN IF NOT EXISTS planner jsonb NOT NULL DEFAULT '{}'::jsonb;
