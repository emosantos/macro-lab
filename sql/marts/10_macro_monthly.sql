-- One row per month. month_end is added because releases refer to periods.
CREATE OR REPLACE TABLE mart_macro_monthly AS
SELECT
    month,
    CAST(month + INTERVAL 1 MONTH - INTERVAL 1 DAY AS DATE) AS month_end,
    ipca,
    ibc_br,
    selic,
    usd_brl_avg,
    pim,
    pmc,
    available_at
FROM gold_macro_monthly;
