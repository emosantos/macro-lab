-- Latest published survey per expectation key (across endpoint/detail/meeting).
CREATE OR REPLACE TABLE mart_focus_latest AS
SELECT
    week_start,
    survey_date,
    endpoint,
    indicator,
    detail,
    reference,
    reference_year,
    meeting,
    base_calculation,
    median,
    mean,
    std_dev,
    min_value,
    max_value,
    respondents,
    smoothed,
    available_at,
    source
FROM gold_focus_weekly
QUALIFY row_number() OVER (
    PARTITION BY endpoint, indicator, detail, reference, meeting, base_calculation
    ORDER BY survey_date DESC
) = 1;
