"""Loading into the Oracle data warehouse (schema ACME_Flying_DW.sql).

Strategy: full refresh in ONE transaction. All rows are deleted (facts first,
then dimensions) and re-inserted (dimensions first, then facts). If anything
fails, the transaction is rolled back and the warehouse keeps its previous,
consistent content. Re-running the DAG is therefore always safe (idempotent).
"""
import polars as pl

from acme_lib import config as C

# Load order respects the foreign keys (parents before children)
TABLES = [
    ("dim_year", ["year_id"]),
    ("dim_month", ["year_month", "month_number", "month_name", "year_id"]),
    ("dim_day", ["day_date", "day_of_week", "year_month"]),
    ("dim_manufacturer", ["manufacturer_name"]),
    ("dim_model", ["model_name", "manufacturer_name"]),
    ("dim_aircraft", ["aircraft_reg", "manufacturer_serial_number", "model_name"]),
    ("dim_airport", ["airport_code"]),
    ("dim_report_kind", ["report_kind"]),
    ("dim_reporter", ["report_kind", "reporter_id", "airport_code"]),
    ("fact_aircraft_operation", ["aircraft_reg", "day_date", "fh", "takeoffs", "adoss", "adosu",
                                 "adis", "dy", "delay_minutes", "cn"]),
    ("fact_logbook_report", ["aircraft_reg", "day_date", "report_kind", "reporter_id",
                             "report_count"]),
]


def full_refresh(conn, frames: dict[str, pl.DataFrame], log=print) -> dict:
    counts = {}
    cur = conn.cursor()
    try:
        for table, _ in reversed(TABLES):
            cur.execute(f"DELETE FROM {table}")
            log(f"deleted {cur.rowcount} rows from {table}")
        for table, cols in TABLES:
            rows = frames[table].select(cols).rows()
            sql = (f"INSERT INTO {table} ({', '.join(cols)}) "
                   f"VALUES ({', '.join(f':{i + 1}' for i in range(len(cols)))})")
            for i in range(0, len(rows), C.ORACLE_BATCH_SIZE):
                cur.executemany(sql, rows[i:i + C.ORACLE_BATCH_SIZE])
            counts[table] = len(rows)
            log(f"inserted {len(rows)} rows into {table}")
        conn.commit()
    except Exception:
        conn.rollback()
        log("load failed: transaction rolled back, warehouse unchanged")
        raise
    finally:
        cur.close()
    return counts


def verify(conn, expected: dict, fact_ops: pl.DataFrame) -> list[str]:
    """Reconciliation: row counts per table and control totals of the main fact."""
    problems = []
    cur = conn.cursor()
    for table, n in expected.items():
        cur.execute(f"SELECT count(*) FROM {table}")
        got = cur.fetchone()[0]
        if got != n:
            problems.append(f"{table}: expected {n} rows, found {got}")
    cur.execute("SELECT NVL(SUM(fh),0), NVL(SUM(takeoffs),0), NVL(SUM(cn),0), NVL(SUM(dy),0) "
                "FROM fact_aircraft_operation")
    fh, to, cn, dy = cur.fetchone()
    exp = fact_ops.select(pl.col("fh").sum(), pl.col("takeoffs").sum(),
                          pl.col("cn").sum(), pl.col("dy").sum()).row(0)
    if abs(float(fh) - exp[0]) > 1e-3 + 1e-4 * fact_ops.height:  # rounding tolerance
        problems.append(f"SUM(fh): expected {exp[0]:.2f}, found {float(fh):.2f}")
    for label, got, want in (("takeoffs", to, exp[1]), ("cn", cn, exp[2]), ("dy", dy, exp[3])):
        if int(got) != int(want):
            problems.append(f"SUM({label}): expected {want}, found {got}")
    cur.close()
    return problems
