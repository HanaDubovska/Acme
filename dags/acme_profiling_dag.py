"""
# ACME-Flying source profiling

Measures how many records violate each business rule (BR1-BR18) in AIMS, AMOS and
the external files, before any cleaning. The numbers justify the cleaning rules of
the `acme_etl` DAG. Results: `staging_area/profiling/profile_*.txt`.
Run it whenever the sources change; it reads only and changes nothing.
"""
import os
import sys
import traceback

import pendulum
from airflow.sdk import dag, task

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from acme_lib import config as C  # noqa: E402

OUT = os.path.join(C.STAGING_AREA_PATH, "profiling")

AIMS_CHECKS = [
    ("Flights scheduledDeparture range",
     "SELECT min(scheduleddeparture), max(scheduleddeparture) FROM flights"),
    ("Flights per year",
     "SELECT extract(year FROM scheduleddeparture)::int, count(*) FROM flights GROUP BY 1 ORDER BY 1"),
    ("Flights by cancelled", "SELECT cancelled, count(*) FROM flights GROUP BY 1 ORDER BY 1"),
    ("Delay code by cancelled: cancelled | null | empty | rows",
     "SELECT cancelled, delaycode IS NULL, trim(delaycode) = '', count(*) FROM flights "
     "GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"),
    ("BR11 duplicate flightID (extra rows)",
     "SELECT count(*) - count(DISTINCT flightid) FROM flights"),
    ("BR12 flightID length <> 26", "SELECT count(*) FROM flights WHERE length(flightid) <> 26"),
    ("BR12 registration in flightID <> aircraftRegistration",
     "SELECT count(*) FROM flights WHERE substr(flightid, 21, 6) <> aircraftregistration"),
    ("BR12 date in flightID (DDMMYY) <> scheduledDeparture date",
     "SELECT count(*) FROM flights WHERE substr(flightid, 1, 6) <> to_char(scheduleddeparture, 'DDMMYY')"),
    ("BR13 flights scheduledArrival <= scheduledDeparture, by cancelled",
     "SELECT cancelled, count(*) FROM flights WHERE scheduledarrival <= scheduleddeparture "
     "GROUP BY 1 ORDER BY 1"),
    ("BR13 maintenance scheduledArrival <= scheduledDeparture",
     "SELECT count(*) FROM maintenance WHERE scheduledarrival <= scheduleddeparture"),
    ("BR14 actual flight longer than 24h",
     "SELECT count(*) FROM flights WHERE actualarrival - actualdeparture > interval '24 hours'"),
    ("BR16 overlapping scheduled slots of same aircraft, by kind", """
        WITH s AS (
            SELECT aircraftregistration AS reg, scheduleddeparture AS dep,
                   scheduledarrival AS arr, 'Flight' AS k
            FROM flights WHERE cancelled IS NOT TRUE
            UNION ALL
            SELECT aircraftregistration, scheduleddeparture, scheduledarrival, 'Maintenance'
            FROM maintenance
        ), o AS (
            SELECT k, dep < max(arr) OVER (PARTITION BY reg ORDER BY dep, arr
                       ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS ov
            FROM s)
        SELECT k, count(*) FROM o WHERE ov GROUP BY k ORDER BY k"""),
    ("BR17 airports differ from flightID",
     "SELECT count(*) FROM flights WHERE departureairport <> substr(flightid, 8, 3) "
     "OR arrivalairport <> substr(flightid, 12, 3)"),
    ("BR18 actualArrival <= actualDeparture",
     "SELECT count(*) FROM flights WHERE actualarrival <= actualdeparture"),
    ("Operated flight duration hours: min | avg | max",
     "SELECT min(extract(epoch FROM actualarrival - actualdeparture)/3600), "
     "avg(extract(epoch FROM actualarrival - actualdeparture)/3600), "
     "max(extract(epoch FROM actualarrival - actualdeparture)/3600) "
     "FROM flights WHERE actualarrival > actualdeparture"),
    ("Departure delay (min) of flights with a delay code: min | avg | max",
     "SELECT min(extract(epoch FROM actualdeparture - scheduleddeparture)/60), "
     "avg(extract(epoch FROM actualdeparture - scheduleddeparture)/60), "
     "max(extract(epoch FROM actualdeparture - scheduleddeparture)/60) "
     "FROM flights WHERE trim(delaycode) <> '' AND cancelled IS NOT TRUE"),
    ("Maintenance slot hours by programmed: programmed | min | avg | max",
     "SELECT programmed, min(extract(epoch FROM scheduledarrival - scheduleddeparture)/3600), "
     "avg(extract(epoch FROM scheduledarrival - scheduleddeparture)/3600), "
     "max(extract(epoch FROM scheduledarrival - scheduleddeparture)/3600) "
     "FROM maintenance GROUP BY 1 ORDER BY 1"),
]

AMOS_CHECKS = [
    ("MaintenanceEvents startTime range (incl. OI)",
     "SELECT min(starttime), max(starttime) FROM maintenanceevents"),
    ("Kinds in ONLY maintenanceevents",
     "SELECT kind::text, count(*) FROM ONLY maintenanceevents GROUP BY 1 ORDER BY 1"),
    ("Kinds in operationinterruption",
     "SELECT kind::text, count(*) FROM operationinterruption GROUP BY 1 ORDER BY 1"),
    ("BR1 duplicate workPackageID (extra rows)",
     "SELECT count(*) - count(DISTINCT workpackageid) FROM workpackages"),
    ("BR2 duplicate workOrderID across forecast+TLB (extra rows)",
     "SELECT count(*) - count(DISTINCT workorderid) FROM workorders"),
    ("BR2 duplicate workOrderID within TLB only (extra rows)",
     "SELECT count(*) - count(DISTINCT workorderid) FROM technicallogbookorders"),
    ("BR2 TLB orders whose ID is also a forecast order",
     "SELECT count(*) FROM technicallogbookorders t WHERE EXISTS "
     "(SELECT 1 FROM forecastedorders f WHERE f.workorderid = t.workorderid)"),
    ("BR3 duplicate maintenanceID: within ONLY ME | within OI | shared ME-OI", """
        SELECT (SELECT count(*) - count(DISTINCT maintenanceid) FROM ONLY maintenanceevents),
               (SELECT count(*) - count(DISTINCT maintenanceid) FROM operationinterruption),
               (SELECT count(*) FROM operationinterruption o WHERE EXISTS
                   (SELECT 1 FROM ONLY maintenanceevents m WHERE m.maintenanceid = o.maintenanceid))"""),
    ("BR4 duplicate attachment file (extra rows)",
     "SELECT count(*) - count(DISTINCT file) FROM attachments"),
    ("BR4 attachments pointing to a missing event",
     "SELECT count(*) FROM attachments a WHERE NOT EXISTS "
     "(SELECT 1 FROM maintenanceevents m WHERE m.maintenanceid = a.event)"),
    ("BR5 class | rows | distinct ids | min id | max id",
     "SELECT reporteurclass::text, count(*), count(DISTINCT reporteurid), min(reporteurid), "
     "max(reporteurid) FROM technicallogbookorders GROUP BY 1 ORDER BY 1"),
    ("BR5 ids used as both PIREP and MAREP",
     "SELECT count(*) FROM (SELECT reporteurid FROM technicallogbookorders GROUP BY 1 "
     "HAVING count(DISTINCT reporteurclass) > 1) t"),
    ("BR6 MEL | rows | min(due-reporting) | max(due-reporting) | rows not matching 3/10/30/120",
     "SELECT mel::text, count(*), min(due - reportingdate), max(due - reportingdate), "
     "count(*) FILTER (WHERE due - reportingdate <> CASE mel::text WHEN 'A' THEN 3 "
     "WHEN 'B' THEN 10 WHEN 'C' THEN 30 WHEN 'D' THEN 120 END) "
     "FROM technicallogbookorders GROUP BY 1 ORDER BY 1"),
    ("TLB reportingDate by year",
     "SELECT extract(year FROM reportingdate)::int, count(*) FROM technicallogbookorders "
     "GROUP BY 1 ORDER BY 1"),
    ("BR7 null/empty airport by kind",
     "SELECT kind::text, count(*) FROM maintenanceevents "
     "WHERE airport IS NULL OR trim(airport) = '' GROUP BY 1 ORDER BY 1"),
    ("BR8 OI departure <> date in flightID (DDMMYY)",
     "SELECT count(*) FROM operationinterruption WHERE to_char(departure, 'DDMMYY') <> substr(flightid, 1, 6)"),
    ("OI departure by year (top 12)",
     "SELECT extract(year FROM departure)::int, count(*) FROM operationinterruption "
     "GROUP BY 1 ORDER BY 2 DESC LIMIT 12"),
    ("OI with flight number 1234",
     "SELECT count(*) FROM operationinterruption WHERE substr(flightid, 16, 4) = '1234'"),
    ("BR10 kind | rows | min | avg | max",
     "SELECT kind::text, count(*), min(duration), avg(duration), max(duration) "
     "FROM maintenanceevents GROUP BY 1 ORDER BY 1"),
    ("BR10 negative or zero durations",
     "SELECT count(*) FROM maintenanceevents WHERE duration <= interval '0'"),
]


def _fmt(rows):
    if len(rows) == 1 and len(rows[0]) == 1:
        return str(rows[0][0])
    return "".join("\n    " + " | ".join(str(v) for v in r) for r in rows)


def _write(name, lines):
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, f"profile_{name}.txt")
    text = "\n".join(lines) + "\n"
    with open(path, "w") as f:
        f.write(text)
    print(text)
    return path


def _run_checks(conn_id, checks):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    lines = [f"===== {conn_id} ====="]
    with PostgresHook(postgres_conn_id=conn_id).get_conn() as conn:
        cur = conn.cursor()
        for label, sql in checks:
            try:
                cur.execute(sql)
                result = _fmt(cur.fetchall())
            except Exception as e:  # one failing check must not hide the others
                conn.rollback()
                result = "ERROR: " + str(e).splitlines()[0]
            lines.append(f"{label}: {result}")
    return lines


@dag(
    dag_id="acme_profiling",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ETL", "ACME", "profiling"],
    doc_md=__doc__,
)
def acme_profiling():

    @task
    def profile_aims():
        return _write("AIMS", _run_checks(C.AIMS_CONN, AIMS_CHECKS))

    @task
    def profile_amos():
        return _write("AMOS", _run_checks(C.AMOS_CONN, AMOS_CHECKS))

    @task
    def profile_cross():
        import polars as pl
        from acme_lib import sources
        S, I = pl.String, pl.Int64
        lines = ["===== CROSS-SOURCE ====="]

        def section(title, fn):
            try:
                fn()
            except Exception as e:
                tb = traceback.format_exc().strip().splitlines()
                lines.append(f"{title}: ERROR {type(e).__name__}: {str(e).splitlines()[0]}")
                lines.append("    at " + (tb[-3].strip() if len(tb) >= 3 else ""))

        def br9():
            flights = (sources.extract("flights")
                       .select("flightid", "delaycode", "cancelled")
                       .unique(subset="flightid", keep="first")
                       .with_columns(pl.lit(True).alias("found")))
            oi = sources.extract("interruptions").select("flightid", "delaycode", "kind")
            j = oi.join(flights, on="flightid", how="left", suffix="_aims")
            found = j.filter(pl.col("found").is_not_null())
            lines.append(f"BR9 OI rows: {oi.height}")
            lines.append(f"BR9 OI flight not found in AIMS: {j.height - found.height}")
            lines.append(f"BR9 found but not delayed in AIMS: "
                         f"{found.filter(pl.col('delaycode_aims').is_null()).height}")
            lines.append(f"BR9 found but delay codes differ: "
                         f"{found.filter(pl.col('delaycode_aims').is_not_null() & (pl.col('delaycode') != pl.col('delaycode_aims'))).height}")
            lines.append(f"BR9 found but flight is cancelled: "
                         f"{found.filter(pl.col('cancelled').fill_null(False)).height}")

        def coverage():
            lookup = sources.read_csv(C.AIRCRAFT_LOOKUP)
            known = set(lookup["aircraft_reg_code"].str.strip_chars().to_list())
            lines.append(f"Lookup: {lookup.height} rows, {len(known)} distinct registrations")
            for name in ("flights", "maintenance_events", "logbook"):
                regs = set(sources.extract(name)["aircraft_reg"].cast(S).to_list())
                lines.append(f"{name}: {len(regs)} aircraft, not in lookup: {sorted(regs - known)}")

        def masters():
            lookup = sources.read_csv(C.AIRCRAFT_LOOKUP)
            m_all = pl.concat([sources.read_csv(f).with_columns(pl.lit(m).alias("manufacturer"))
                               for m, f in C.MANUFACTURER_MASTERS.items()])
            m = lookup.join(m_all, on="manufacturer_serial_number", how="left", suffix="_master")
            lines.append(f"Lookup rows with no master record: "
                         f"{m.filter(pl.col('aircraft_model_master').is_null()).height}")
            lines.append(f"Lookup rows whose model/manufacturer differ from master: "
                         f"{m.filter((pl.col('aircraft_model') != pl.col('aircraft_model_master')) | (pl.col('manufacturer') != pl.col('manufacturer_master'))).height}")

        def reporters():
            pers = sources.read_csv(C.PERSONNEL_LOOKUP, C.PERSONNEL_SEPARATOR) \
                .with_columns(pl.col("reporteurid").cast(I, strict=False))
            lines.append(f"Personnel lookup: {pers.height} rows, non-numeric ids: "
                         f"{pers['reporteurid'].null_count()}, duplicate ids: "
                         f"{pers.height - pers['reporteurid'].n_unique()}")
            ids = set(pers["reporteurid"].drop_nulls().to_list())
            tlb = sources.extract("logbook").with_columns(pl.col("reporter_id").cast(I))
            marep = set(tlb.filter(pl.col("report_kind") == "MAREP")["reporter_id"].to_list())
            pirep = set(tlb.filter(pl.col("report_kind") == "PIREP")["reporter_id"].to_list())
            lines.append(f"MAREP reporters: {len(marep)}, not in personnel lookup: {len(marep - ids)}")
            lines.append(f"PIREP ids that also appear in personnel lookup: {len(pirep & ids)} of {len(pirep)}")

        for title, fn in (("BR9", br9), ("Coverage", coverage),
                          ("Masters", masters), ("Reporters", reporters)):
            section(title, fn)
        return _write("CROSS", lines)

    profile_aims()
    profile_amos()
    profile_cross()


acme_profiling()
