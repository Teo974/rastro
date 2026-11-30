-- Business-facing marts.

-- How much of the claimed money each allocation rule can block, and at what
-- operational cost (each notification is a case a PSP must analyse within 7 days).
CREATE OR REPLACE TABLE marts.med_rule_comparison AS
WITH notifications AS (
    SELECT claim_id, rule, count(*) AS n
    FROM marts.fct_infraction_recommendation
    GROUP BY ALL
),
per_claim AS (
    SELECT
        s.rule,
        c.claimed_amount_cents,
        least(s.traced_cents, c.claimed_amount_cents)  AS blockable_cents,
        s.absorbed_cents                               AS escalated_cents,
        s.exited_cents,
        coalesce(n.n, 0)                               AS notifications
    FROM marts.fct_med_claim c
    JOIN lake.gold_trace_summary s USING (claim_id)
    LEFT JOIN notifications n ON n.claim_id = s.claim_id AND n.rule = s.rule
)
SELECT
    rule,
    count(*)                                                            AS claims,
    sum(claimed_amount_cents)                                           AS claimed_cents,
    sum(blockable_cents)                                                AS blockable_cents,
    round(sum(blockable_cents) / sum(claimed_amount_cents), 4)          AS blockable_share,
    round(sum(escalated_cents) / sum(claimed_amount_cents), 4)          AS escalated_share,
    round(avg(notifications), 1)                                        AS avg_notifications,
    quantile_cont(notifications, 0.95)                                  AS p95_notifications
FROM per_claim
GROUP BY rule
ORDER BY blockable_share DESC;

-- What each PSP receives: the inbox the MED 2.0 integration team must staff for.
CREATE OR REPLACE TABLE marts.psp_workload AS
SELECT
    rule,
    ispb,
    psp_name,
    count(*)                                                 AS notifications,
    count(DISTINCT claim_id)                                 AS claims,
    coalesce(sum(amount_cents) FILTER (WHERE action = 'BLOCK'), 0)     AS to_block_cents,
    coalesce(sum(amount_cents) FILTER (WHERE action = 'ESCALATE'), 0)  AS escalated_cents,
    round(avg(hop), 2)                                       AS avg_hop
FROM marts.fct_infraction_recommendation
GROUP BY ALL
ORDER BY rule, notifications DESC;

-- Speed matters: how much the trace still reaches, by how fast the victim reported.
CREATE OR REPLACE TABLE marts.claims_by_reporting_delay AS
SELECT
    CASE
        WHEN c.reporting_delay_min <= 30   THEN '1. up to 30 min'
        WHEN c.reporting_delay_min <= 240  THEN '2. 30 min to 4 h'
        WHEN c.reporting_delay_min <= 1440 THEN '3. 4 h to 24 h'
        ELSE                                    '4. over 24 h'
    END                                                                      AS reported_within,
    count(*)                                                                 AS claims,
    round(median(c.reporting_delay_min), 1)                                  AS median_delay_min,
    round(sum(least(s.traced_cents, c.claimed_amount_cents)) / sum(c.claimed_amount_cents), 4) AS blockable_share_libr,
    round(sum(s.absorbed_cents) / sum(c.claimed_amount_cents), 4)            AS reached_cash_out_share
FROM marts.fct_med_claim c
JOIN lake.gold_trace_summary s ON s.claim_id = c.claim_id AND s.rule = 'libr'
GROUP BY 1
ORDER BY 1;

-- Daily Pix KPIs.
CREATE OR REPLACE TABLE marts.pix_daily AS
SELECT
    business_date,
    count(*)                                  AS transfers,
    sum(amount_cents)                         AS volume_cents,
    round(avg(amount_cents))                  AS avg_ticket_cents,
    quantile_cont(amount_cents, 0.5)          AS p50_amount_cents,
    quantile_cont(amount_cents, 0.95)         AS p95_amount_cents,
    round(avg(is_night::INTEGER), 4)          AS night_share,
    round(avg(is_cross_psp::INTEGER), 4)      AS cross_psp_share
FROM marts.fct_pix_transfer
GROUP BY business_date
ORDER BY business_date;

-- Pass-through alerts per day and segment (who gets flagged as a "pipe").
CREATE OR REPLACE TABLE marts.mule_alerts_daily AS
SELECT
    m.business_date,
    a.segment,
    count(*)                         AS windows,
    count(DISTINCT m.account_id)     AS accounts,
    sum(m.inflow_cents)              AS inflow_cents
FROM lake.gold_mule_alerts m
JOIN marts.dim_account a USING (account_id)
GROUP BY ALL
ORDER BY 1, 2;
