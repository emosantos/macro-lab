"""DuckDB marts built from Gold Parquet.

SQL files under ``sql/marts`` are numbered and executed in order. ``@GOLD@`` is
replaced with the absolute Gold directory so models do not depend on the
caller's working directory. Reconciliation fails the build on duplicate keys or
empty marts; a mart that silently loses rows is worse than a failed run.
"""

from __future__ import annotations

import duckdb

from macro_lab.config import GOLD_DIR, MART_DB, SQL_MARTS_DIR

GOLD_TOKEN = "@GOLD@"


def render_sql(sql: str, gold_dir=GOLD_DIR) -> str:
    escaped = str(gold_dir).replace("'", "''")
    return sql.replace(GOLD_TOKEN, escaped)


def build_marts(gold_dir=GOLD_DIR, db_path=MART_DB, sql_dir=SQL_MARTS_DIR) -> dict[str, int]:
    """Execute SQL models in filename order and return row counts of marts."""
    if not gold_dir.exists():
        raise FileNotFoundError(f"Gold directory not found: {gold_dir}; run `make gold`")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(db_path))
    try:
        for path in sorted(sql_dir.glob("*.sql")):
            connection.execute(render_sql(path.read_text(), gold_dir))
        checks = reconcile(connection)
    finally:
        connection.close()
    return checks


def reconcile(connection: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Return mart row counts; raise if a key invariant is broken."""
    counts = {
        name: connection.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
        for name in ("mart_macro_monthly", "mart_macro_quarterly", "mart_focus_latest")
    }
    for name, rows in counts.items():
        if rows == 0:
            raise ValueError(f"{name} is empty")

    duplicate_months = connection.execute(
        """
        SELECT count(*) FROM (
            SELECT month, count(*) AS n FROM mart_macro_monthly GROUP BY 1 HAVING n > 1
        )
        """
    ).fetchone()[0]
    if duplicate_months:
        raise ValueError(f"mart_macro_monthly has {duplicate_months} duplicated months")

    duplicate_focus = connection.execute(
        """
        SELECT count(*) FROM (
            SELECT endpoint, indicator, coalesce(detail, ''), coalesce(reference, ''),
                   coalesce(meeting, ''), base_calculation, count(*) AS n
            FROM mart_focus_latest
            GROUP BY ALL
            HAVING n > 1
        )
        """
    ).fetchone()[0]
    if duplicate_focus:
        raise ValueError(f"mart_focus_latest has {duplicate_focus} duplicated keys")

    null_availability = connection.execute(
        """
        SELECT
            (SELECT count(*) FROM mart_macro_monthly WHERE available_at IS NULL)
          + (SELECT count(*) FROM mart_macro_quarterly WHERE available_at IS NULL)
          + (SELECT count(*) FROM mart_focus_latest WHERE available_at IS NULL)
        """
    ).fetchone()[0]
    if null_availability:
        raise ValueError(f"{null_availability} mart rows have null available_at")
    return counts
