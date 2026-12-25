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

CREATE TABLE IF NOT EXISTS job_alerts.submissions(
 id bigserial PRIMARY KEY, owner_id bigint NOT NULL REFERENCES job_alerts.accounts(id) ON DELETE CASCADE,
 company text NOT NULL, title text NOT NULL, district text NOT NULL, url text NOT NULL,
 deadline date NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 status text NOT NULL DEFAULT 'Pending' CHECK(status IN ('Pending','Approved','Declined','Withdrawn')),
 UNIQUE(owner_id,url)
);
ALTER TABLE job_alerts.submissions ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON job_alerts.submissions FROM PUBLIC, anon, authenticated;

-- Optional private profile. No row is created at signup or while browsing.
CREATE TABLE IF NOT EXISTS job_alerts.talent_profiles (
  owner_id bigint PRIMARY KEY REFERENCES job_alerts.accounts(id) ON DELETE CASCADE,
  profile jsonb NOT NULL CHECK (jsonb_typeof(profile)='object'),
  revision uuid NOT NULL DEFAULT gen_random_uuid(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE job_alerts.talent_profiles ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON job_alerts.talent_profiles FROM PUBLIC, anon, authenticated;

-- Only an explicit, reviewed snapshot may be shared.
ALTER TABLE job_alerts.talent_profiles ADD COLUMN IF NOT EXISTS shared_cv jsonb;
ALTER TABLE job_alerts.talent_profiles ADD COLUMN IF NOT EXISTS link_hash text;
ALTER TABLE job_alerts.talent_profiles ADD COLUMN IF NOT EXISTS discoverable boolean NOT NULL DEFAULT false;
CREATE UNIQUE INDEX IF NOT EXISTS talent_link ON job_alerts.talent_profiles(link_hash) WHERE link_hash IS NOT NULL;
CREATE TABLE IF NOT EXISTS job_alerts.recruiters (
  owner_id bigint PRIMARY KEY REFERENCES job_alerts.accounts(id) ON DELETE CASCADE,
  granted_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE job_alerts.recruiters ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON job_alerts.recruiters FROM PUBLIC, anon, authenticated;

-- Record access without copying CV content into logs.
CREATE TABLE IF NOT EXISTS job_alerts.profile_views (
  admin_id bigint NOT NULL REFERENCES job_alerts.accounts(id) ON DELETE CASCADE,
  owner_id bigint NOT NULL REFERENCES job_alerts.talent_profiles(owner_id) ON DELETE CASCADE,
  viewed_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE job_alerts.profile_views ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON job_alerts.profile_views FROM PUBLIC, anon, authenticated;

-- Keep only internal references and action types. Do not copy profile contents.
CREATE TABLE IF NOT EXISTS job_alerts.review_events(
 admin_id bigint NOT NULL REFERENCES job_alerts.accounts(id) ON DELETE CASCADE,
 action text NOT NULL,
 subject_id bigint NOT NULL,
 recorded_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE job_alerts.review_events ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON job_alerts.review_events FROM PUBLIC, anon, authenticated;
CREATE INDEX IF NOT EXISTS recent_reviews ON job_alerts.review_events(recorded_at DESC);
