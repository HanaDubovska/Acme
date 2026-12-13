"""Step 3: checks that Airflow can reach AIMS, AMOS, Oracle and the CSV files,
and writes a short profile of each source to staging_area/report_*.txt"""
import os
import pendulum
from airflow.sdk import dag, task

SOURCE_DATA_PATH = os.environ.get("SOURCE_DATA_PATH", "./data_sources")
STAGING_AREA_PATH = os.environ.get("STAGING_AREA_PATH", "./staging_area")


def write_report(name, lines):
    path = f"{STAGING_AREA_PATH}/report_{name}.txt"
    with open(path, "w") as f:
        f.write("\n".join(str(l) for l in lines) + "\n")
    print("\n".join(str(l) for l in lines))
    return path


def profile_postgres(conn_id):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    hook = PostgresHook(postgres_conn_id=conn_id)
    lines = [f"===== {conn_id} ====="]
    with hook.get_conn() as conn:
        cur = conn.cursor()
        cur.execute("SELECT current_database(), current_user")
        lines.append(f"Connected as: {cur.fetchone()}")
        cur.execute("""
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_type = 'BASE TABLE'
              AND table_schema NOT IN ('pg_catalog', 'information_schema')
            ORDER BY 1, 2""")
        for schema, table in cur.fetchall():
            try:
                cur.execute(f'SELECT count(*) FROM ONLY "{schema}"."{table}"')
                n = cur.fetchone()[0]
            except Exception as e:
                conn.rollback()
                n = f"ERROR {e}"
            cur.execute("""
                SELECT column_name, data_type FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position""", (schema, table))
            cols = ", ".join(f"{c}:{t}" for c, t in cur.fetchall())
            lines.append(f"{schema}.{table}  rows={n}")
            lines.append(f"    {cols}")
    return write_report(conn_id, lines)


@dag(
    dag_id="acme_00_test_connections",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ETL", "test"],
    doc_md="Checks connectivity to every source and target of the ACME ETL.",
)
def test_connections():

    @task
    def test_aims():
        return profile_postgres("AIMS")

    @task
    def test_amos():
        return profile_postgres("AMOS")

    @task
    def test_oracle():
        from airflow.providers.oracle.hooks.oracle import OracleHook
        hook = OracleHook(oracle_conn_id="ORABD")
        lines = ["===== ORABD ====="]
        with hook.get_conn() as conn:
            cur = conn.cursor()
            cur.execute("SELECT user, sysdate FROM dual")
            lines.append(f"Connected as: {cur.fetchone()}")
            cur.execute("SELECT table_name FROM user_tables ORDER BY 1")
            lines.append("Existing tables: " + ", ".join(r[0] for r in cur.fetchall()))
        return write_report("ORABD", lines)

    @task
    def test_csv():
        import polars as pl
        files = {
            "aircraft-manufaturerinfo-lookup.csv": ",",
            "maintenance-personnel-airport-lookup.csv": ";",
            "aircraft_boeing_master.csv": ",",
            "aircraft_airbus_master.csv": ",",
        }
        lines = ["===== CSV ====="]
        for name, sep in files.items():
            df = pl.read_csv(f"{SOURCE_DATA_PATH}/{name}", separator=sep)
            lines.append(f"{name}: {df.height} rows, columns={df.columns}")
        return write_report("CSV", lines)

    test_aims()
    test_amos()
    test_oracle()
    test_csv()


test_connections()
