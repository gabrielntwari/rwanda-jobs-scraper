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
