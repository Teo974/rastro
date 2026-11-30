-- Facts at their natural grain.

-- One row per settled Pix transfer. Hours are Brasilia time (UTC-3, no DST since 2019);
-- "night" is the 20h-6h window in which Pix limits for individuals are lower.
CREATE OR REPLACE TABLE marts.fct_pix_transfer AS
WITH t AS (
    SELECT *, CAST(((ts_us // 3600000000) - 3) % 24 AS INTEGER) AS hour_brt
    FROM lake.silver_pix_transactions
)
SELECT
    e2e_id,
    event_ts,
    business_date,
    hour_brt,
    payer,
    payee,
    payer_ispb,
    payee_ispb,
    amount_cents,
    payer_ispb <> payee_ispb             AS is_cross_psp,
    hour_brt >= 20 OR hour_brt < 6       AS is_night
FROM t;

-- One row per MED claim, with the size of its tracking graph.
CREATE OR REPLACE TABLE marts.fct_med_claim AS
SELECT
    c.claim_id,
    c.root_e2e_id,
    c.victim_account_id,
    c.fraud_type,
    c.reported_at,
    c.business_date,
    c.claimed_amount_cents,
    t.event_ts                                   AS root_settled_at,
    round((c.reported_us - t.ts_us) / 60e6, 1)   AS reporting_delay_min,
    g.n_edges,
    g.n_accounts,
    g.depth,
    g.truncated
FROM lake.silver_med_claims c
JOIN lake.silver_pix_transactions t ON t.e2e_id = c.root_e2e_id
LEFT JOIN lake.gold_trace_graphs g USING (claim_id);

-- One row per (claim, rule, account) infraction notification.
CREATE OR REPLACE TABLE marts.fct_infraction_recommendation AS
SELECT
    r.claim_id,
    r.rule,
    r.rank,
    r.account AS account_id,
    r.ispb,
    p.psp_name,
    r.hop,
    r.action,
    r.amount_cents,
    r.balance_cents,
    r.run_id,
    r.traced_at
FROM lake.gold_infraction_recommendations r
LEFT JOIN marts.dim_psp p USING (ispb);
