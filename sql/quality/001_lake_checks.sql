-- Data-quality gates over the lake. Each check returns the number of offending
-- rows: 0 passes. Severity "error" fails the pipeline (Airflow task fails);
-- "warn" is reported only. Format of a header:  -- check: name | severity | text

-- check: e2e_id_unique | error | every end-to-end id appears exactly once in silver
SELECT count(*) - count(DISTINCT e2e_id) FROM lake.silver_pix_transactions;

-- check: e2e_id_format | error | end-to-end ids follow the Pix format (E + ISPB + timestamp + 11 chars)
SELECT count(*) FROM lake.silver_pix_transactions
WHERE NOT regexp_full_match(e2e_id, '{{E2E_ID_PATTERN}}');

-- check: amount_positive | error | amounts are strictly positive integer centavos
SELECT count(*) FROM lake.silver_pix_transactions WHERE amount_cents IS NULL OR amount_cents <= 0;

-- check: no_self_transfer | error | payer and payee are different accounts
SELECT count(*) FROM lake.silver_pix_transactions WHERE payer = payee;

-- check: parties_registered | error | payer and payee exist in the account registry
SELECT count(*) FROM lake.silver_pix_transactions t
WHERE NOT EXISTS (SELECT 1 FROM lake.silver_accounts a WHERE a.account_id = t.payer)
   OR NOT EXISTS (SELECT 1 FROM lake.silver_accounts a WHERE a.account_id = t.payee);

-- check: ispb_matches_registry | error | the PSP on the message is the PSP that holds the account
SELECT count(*) FROM lake.silver_pix_transactions t
JOIN lake.silver_accounts a ON a.account_id = t.payer
WHERE a.ispb <> t.payer_ispb;

-- check: claim_root_exists | error | every MED claim points at a settled transfer
SELECT count(*) FROM lake.silver_med_claims c
WHERE NOT EXISTS (SELECT 1 FROM lake.silver_pix_transactions t WHERE t.e2e_id = c.root_e2e_id);

-- check: claim_after_root | error | a claim is reported after the transfer it contests
SELECT count(*) FROM lake.silver_med_claims c
JOIN lake.silver_pix_transactions t ON t.e2e_id = c.root_e2e_id
WHERE c.reported_us < t.ts_us;

-- check: claim_amount_bounded | error | a victim cannot claim more than the contested amount
SELECT count(*) FROM lake.silver_med_claims c
JOIN lake.silver_pix_transactions t ON t.e2e_id = c.root_e2e_id
WHERE c.claimed_amount_cents > t.amount_cents;

-- check: no_overdraft | error | no account closes a business day with a negative balance
SELECT count(*) FROM lake.gold_account_balances_daily WHERE closing_cents < 0;

-- check: snapshot_continuity | error | each day opens with the previous day's closing balance
SELECT count(*) FROM (
    SELECT opening_cents,
           lag(closing_cents) OVER (PARTITION BY account_id ORDER BY business_date) AS previous_close
    FROM lake.gold_account_balances_daily
) WHERE previous_close IS NOT NULL AND previous_close <> opening_cents;

-- check: money_is_conserved | error | transfers move money between accounts: the system total never changes
SELECT count(*) FROM (
    SELECT business_date, sum(closing_cents) AS total
    FROM lake.gold_account_balances_daily GROUP BY business_date
) WHERE total <> (SELECT sum(balance_cents) FROM lake.silver_opening_balances);

-- check: quarantine_rate | warn | less than 1% of the received records are quarantined
SELECT CASE WHEN (SELECT count(*) FROM lake.silver_quarantine)
                 > 0.01 * (SELECT count(*) FROM lake.bronze_pix_transactions) THEN 1 ELSE 0 END;

-- check: daily_volume_stable | warn | no business day is 50% away from the median daily volume
WITH daily AS (SELECT business_date, count(*) AS n FROM lake.silver_pix_transactions GROUP BY 1)
SELECT count(*) FROM daily
WHERE n NOT BETWEEN 0.5 * (SELECT median(n) FROM daily) AND 1.5 * (SELECT median(n) FROM daily);
