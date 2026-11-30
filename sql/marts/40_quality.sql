-- Compact health table for dashboards and manual inspection.
CREATE OR REPLACE TABLE mart_data_quality AS
SELECT 'macro_monthly' AS mart, count(*) AS rows, min(available_at) AS first_available,
       max(available_at) AS last_available
FROM mart_macro_monthly
UNION ALL
SELECT 'macro_quarterly', count(*), min(available_at), max(available_at)
FROM mart_macro_quarterly
UNION ALL
SELECT 'focus_latest', count(*), min(available_at), max(available_at)
FROM mart_focus_latest;
