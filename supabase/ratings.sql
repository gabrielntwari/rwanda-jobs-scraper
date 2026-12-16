ALTER TABLE job_alerts.accounts
    ADD COLUMN IF NOT EXISTS platform_rating smallint
    CHECK (platform_rating BETWEEN 1 AND 5);

ALTER TABLE job_alerts.accounts
  ADD COLUMN IF NOT EXISTS rating_note text CHECK(char_length(rating_note)<=500),
  ADD COLUMN IF NOT EXISTS rated_at timestamptz;
CREATE TABLE IF NOT EXISTS job_alerts.guest_ratings (
  browser_hash text PRIMARY KEY,
  stars smallint NOT NULL CHECK(stars BETWEEN 1 AND 5),
  note text CHECK(char_length(note)<=500),
  rated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS job_alerts.rating_limits (
  bucket text PRIMARY KEY, hits integer NOT NULL, started timestamptz NOT NULL DEFAULT now()
);
CREATE OR REPLACE VIEW job_alerts.ratings AS
 SELECT platform_rating AS stars, rating_note AS note, rated_at,
   CASE WHEN verified THEN 'Verified account' ELSE 'Unverified account' END AS kind
 FROM job_alerts.accounts WHERE platform_rating IS NOT NULL
 UNION ALL SELECT stars,note,rated_at,'Guest' FROM job_alerts.guest_ratings;
REVOKE ALL ON job_alerts.guest_ratings,job_alerts.rating_limits,job_alerts.ratings FROM PUBLIC;
