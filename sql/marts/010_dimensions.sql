-- Conformed dimensions.

CREATE OR REPLACE TABLE marts.dim_psp AS
SELECT ispb, name AS psp_name FROM lake.reference_psps;

CREATE OR REPLACE TABLE marts.dim_account AS
SELECT
    a.account_id,
    a.ispb,
    p.psp_name,
    a.holder_type,
    a.segment,
    a.opened_at,
    date_diff('day', a.opened_at, (SELECT min(as_of) FROM lake.silver_opening_balances)) AS age_days_at_start
FROM lake.silver_accounts a
LEFT JOIN marts.dim_psp p USING (ispb);
