-- Additive rollout. Existing versions can still insert income rows.
CREATE TABLE operation_sync (
    account_id text PRIMARY KEY,
    synced_through timestamptz NOT NULL,
    reconciled_at timestamptz
);

CREATE TABLE invest_notification_bootstraps (
    account_id text PRIMARY KEY,
    cutoff_at timestamptz NOT NULL
);

-- Accounts with a non-empty legacy ledger have already been initialized.
INSERT INTO invest_notification_bootstraps (account_id, cutoff_at)
SELECT DISTINCT account_id, TIMESTAMPTZ '1970-01-01 00:00:00+00'
FROM invest_notifications;

CREATE TABLE bot_intraday_push_bundles (
    report_date date PRIMARY KEY,
    account_id text NOT NULL,
    bot_id bigint NOT NULL,
    attempt_id text NOT NULL,
    message_text text NOT NULL,
    chart_png bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE income_events ADD COLUMN notification_suppressed boolean NOT NULL DEFAULT false;
CREATE INDEX ix_operations_account_date ON operations (account_id, date);
