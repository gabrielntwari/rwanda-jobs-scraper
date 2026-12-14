CREATE SCHEMA IF NOT EXISTS job_alerts;
REVOKE ALL ON SCHEMA job_alerts FROM PUBLIC;
CREATE TABLE IF NOT EXISTS job_alerts.accounts (
    id bigserial PRIMARY KEY,
    email text UNIQUE NOT NULL,
    prefs jsonb,
    enabled boolean NOT NULL DEFAULT false,
    since timestamptz NOT NULL DEFAULT now(),
    session_hash text UNIQUE,
    expires timestamptz,
    stop_key text UNIQUE NOT NULL
);
CREATE TABLE IF NOT EXISTS job_alerts.codes (
    address_hash text PRIMARY KEY,
    digest text NOT NULL,
    issued timestamptz NOT NULL DEFAULT now(),
    attempts int NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS job_alerts.deliveries (
    account bigint REFERENCES job_alerts.accounts ON DELETE CASCADE,
    fingerprint text NOT NULL,
    sent_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(account, fingerprint)
);
REVOKE ALL ON ALL TABLES IN SCHEMA job_alerts FROM PUBLIC;
CREATE TABLE IF NOT EXISTS job_alerts.worker (
    singleton boolean PRIMARY KEY CHECK(singleton),
    configured boolean NOT NULL
);
REVOKE ALL ON job_alerts.worker FROM PUBLIC;

-- Existing subscribers were all verified by code before registration.
ALTER TABLE job_alerts.accounts
    ADD COLUMN IF NOT EXISTS verified boolean NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS password_hash text,
    ADD COLUMN IF NOT EXISTS failures integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS retry_after timestamptz;
ALTER TABLE job_alerts.accounts ALTER COLUMN verified SET DEFAULT false;

ALTER TABLE job_alerts.worker
    ADD COLUMN IF NOT EXISTS push_public text,
    ADD COLUMN IF NOT EXISTS push_private text,
    ADD COLUMN IF NOT EXISTS bot_name text,
    ADD COLUMN IF NOT EXISTS bot_offset bigint NOT NULL DEFAULT 0;
ALTER TABLE job_alerts.accounts
    ADD COLUMN IF NOT EXISTS push_sub jsonb,
    ADD COLUMN IF NOT EXISTS push_since timestamptz,
    ADD COLUMN IF NOT EXISTS tg_chat bigint UNIQUE,
    ADD COLUMN IF NOT EXISTS tg_since timestamptz,
    ADD COLUMN IF NOT EXISTS tg_code text UNIQUE,
    ADD COLUMN IF NOT EXISTS tg_until timestamptz,
    ADD COLUMN IF NOT EXISTS last_digest timestamptz;
CREATE UNIQUE INDEX IF NOT EXISTS one_push_owner ON job_alerts.accounts ((push_sub->>'endpoint'));
