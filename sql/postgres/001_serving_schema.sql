-- Serving layer: the operational tables analysts and PSP integrations query.
-- Idempotent DDL: safe to run on every deploy (docker-entrypoint-initdb.d, CI, `rastro`).

CREATE SCHEMA IF NOT EXISTS med;
CREATE SCHEMA IF NOT EXISTS risk;

-- One row per (claim, allocation rule, account): the infraction notification the
-- PSP holding the account must receive, ranked by the amount it should block.
CREATE TABLE IF NOT EXISTS med.infraction_notification (
    claim_id        text        NOT NULL,
    rule            text        NOT NULL,
    account_id      text        NOT NULL,
    ispb            char(8),
    rank            integer     NOT NULL CHECK (rank >= 1),
    hop             smallint    NOT NULL CHECK (hop BETWEEN 1 AND 50),
    action          text        NOT NULL CHECK (action IN ('BLOCK', 'ESCALATE')),
    amount_cents    bigint      NOT NULL CHECK (amount_cents > 0),
    balance_cents   bigint,
    run_id          text        NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (claim_id, rule, account_id)
);

-- Work queue of one PSP: "what must I block, biggest first?". The INCLUDE columns
-- make it an index-only scan (see docs/design.md, "Query plans").
CREATE INDEX IF NOT EXISTS infraction_notification_psp_queue
    ON med.infraction_notification (ispb, rule, amount_cents DESC)
    INCLUDE (claim_id, account_id, action);

-- Pass-through windows emitted by the streaming job (upserted: a window can be
-- refined by late events until the watermark closes it).
CREATE TABLE IF NOT EXISTS risk.mule_alert (
    account_id          text         NOT NULL,
    window_start        timestamptz  NOT NULL,
    window_end          timestamptz  NOT NULL,
    inflow_cents        bigint       NOT NULL CHECK (inflow_cents >= 0),
    outflow_cents       bigint       NOT NULL CHECK (outflow_cents >= 0),
    n_in                integer      NOT NULL,
    n_out               integer      NOT NULL,
    pass_through_ratio  numeric(8,4) NOT NULL,
    updated_at          timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, window_start)
);

-- Hot path for the fraud desk: recent near-perfect pipes. A partial index stays
-- small because only a fraction of windows qualify.
CREATE INDEX IF NOT EXISTS mule_alert_recent_pipes
    ON risk.mule_alert (window_start DESC)
    WHERE pass_through_ratio >= 0.95;

CREATE OR REPLACE VIEW med.claim_exposure AS
SELECT
    claim_id,
    rule,
    count(*)                                              AS notifications,
    coalesce(sum(amount_cents) FILTER (WHERE action = 'BLOCK'), 0)    AS blockable_cents,
    coalesce(sum(amount_cents) FILTER (WHERE action = 'ESCALATE'), 0) AS escalated_cents,
    max(hop)                                              AS deepest_hop,
    max(updated_at)                                       AS last_traced_at
FROM med.infraction_notification
GROUP BY claim_id, rule;
