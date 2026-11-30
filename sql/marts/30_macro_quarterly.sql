-- Quarterly GDP YoY, ready for as-of joins with monthly data.
CREATE OR REPLACE TABLE mart_macro_quarterly AS
SELECT
    quarter,
    CAST(quarter + INTERVAL 3 MONTH - INTERVAL 1 DAY AS DATE) AS quarter_end,
    gdp_yoy,
    available_at
FROM gold_macro_quarterly;
