-- Source views over Gold Parquet. @GOLD@ is replaced by the runner.
CREATE OR REPLACE VIEW gold_macro_monthly AS
SELECT * FROM read_parquet('@GOLD@/macro_monthly/*.parquet');

CREATE OR REPLACE VIEW gold_macro_quarterly AS
SELECT * FROM read_parquet('@GOLD@/macro_quarterly/*.parquet');

CREATE OR REPLACE VIEW gold_focus_weekly AS
SELECT * FROM read_parquet(
    '@GOLD@/focus_weekly/**/*.parquet',
    hive_partitioning = true
);

CREATE OR REPLACE VIEW gold_comex_snapshot AS
SELECT * FROM read_parquet('@GOLD@/comex_snapshot/*.parquet');
