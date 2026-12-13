"""
# ACME-Flying ETL

Extracts AIMS, AMOS and the external CSV files, cleans them against the business
rules BR1-BR18, derives the KPI measures and loads the two star schemas
(`fact_aircraft_operation`, `fact_logbook_report`) and their dimensions in Oracle.

**Flow**
1. *Extract* (parallel): every source is copied to the staging area (Parquet).
2. *Clean* (parallel per source): rules applied in order; rejected rows are kept
   in `rejected/<run_id>/` with the rule and reason.
3. *Derive*: daily flight measures and daily out-of-service fractions.
4. *Build* dimensions and facts.
5. *Load* in one Oracle transaction (full refresh), then *verify* counts and totals.
6. *Report*: `rejected/<run_id>/QUALITY_REPORT.md` with every rule and row count.

Logic lives in `acme_lib/` (config, sources, transform, storage, warehouse);
this file only orchestrates.
"""
import logging
import os
import sys
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # make acme_lib importable
from acme_lib import config as C  # noqa: E402

log = logging.getLogger("acme_etl")


def notify_failure(context):
    ti = context.get("task_instance")
    log.error("ETL task %s failed (try %s): %s", getattr(ti, "task_id", "?"),
              getattr(ti, "try_number", "?"), context.get("exception"))


default_args = {
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="acme_etl",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ETL", "ACME"],
    doc_md=__doc__,
)
def acme_etl():

    # ------------------------------------------------------------------ helpers
    def finish(result: dict, name: str) -> dict:
        """Stage the clean data, save rejected/flagged rows, log and return stats."""
        from acme_lib import storage
        files = storage.save_quality_outputs(result, name)
        stats = result["stats"]
        log.info("%s: %s rows in, %s rows out", name, stats["input_rows"], stats["output_rows"])
        for r in stats["rules"]:
            if r["rows"]:
                log.info("  %-12s %-6s %6d  %s", r["action"], r["rule"], r["rows"], r["reason"])
        return {"path": storage.stage(result["clean"], f"{name}_clean"),
                "stats": stats, "files": files}

    def regs_of(aircraft: dict) -> list[str]:
        from acme_lib import storage
        return storage.read(aircraft["path"])["aircraft_reg"].to_list()

    # ------------------------------------------------------------------ 1. extract
    @task(retries=3)
    def extract_source(name: str) -> str:
        from acme_lib import sources, storage
        df = sources.extract(name)
        log.info("extracted %d rows from %s", df.height, name)
        if df.is_empty():
            raise ValueError(f"source {name} returned no rows")
        return storage.stage(df, f"raw_{name}")

    @task
    def prepare_aircraft_lookup() -> dict:
        from acme_lib import sources, transform as T
        lookup = sources.read_csv(C.AIRCRAFT_LOOKUP)
        masters = {m: sources.read_csv(f) for m, f in C.MANUFACTURER_MASTERS.items()}
        return finish(T.prepare_aircraft_lookup(lookup, masters), "aircraft_lookup")

    @task
    def prepare_personnel_lookup() -> dict:
        from acme_lib import sources, transform as T
        pers = sources.read_csv(C.PERSONNEL_LOOKUP, separator=C.PERSONNEL_SEPARATOR)
        return finish(T.prepare_personnel(pers), "personnel_lookup")

    @task
    def compute_period(flights_path: str) -> dict:
        from acme_lib import storage, transform as T
        period = T.compute_period(storage.read(flights_path))
        log.info("analysed period: %s", period)
        return period

    # ------------------------------------------------------------------ 2. clean
    @task
    def clean_flights(flights_path: str, aircraft: dict) -> dict:
        from acme_lib import storage, transform as T
        res = T.clean_flights(storage.read(flights_path), regs_of(aircraft))
        out = finish(res, "flights")
        out["daily_path"] = storage.stage(T.aggregate_flights_daily(res["clean"]), "flights_daily")
        return out

    @task
    def clean_maintenance(events_path: str, aircraft: dict, period: dict) -> dict:
        from acme_lib import storage, transform as T
        res = T.clean_maintenance(storage.read(events_path), regs_of(aircraft), period)
        return finish(res, "maintenance_events")

    @task
    def validate_interruptions(oi_path: str, flights_path: str, events_path: str) -> dict:
        from acme_lib import storage, transform as T
        me_ids = storage.read(events_path)["maintenanceid"].drop_nulls().to_list()
        res = T.validate_interruptions(storage.read(oi_path), storage.read(flights_path), me_ids)
        return finish(res, "operation_interruptions")

    @task
    def clean_logbook(tlb_path: str, aircraft: dict, personnel: dict,
                      forecast_path: str, period: dict) -> dict:
        from acme_lib import storage, transform as T
        res = T.clean_logbook(storage.read(tlb_path), regs_of(aircraft),
                              storage.read(personnel["path"]),
                              storage.read(forecast_path)["workorderid"].to_list(), period)
        return finish(res, "logbook")

    # ------------------------------------------------------------------ 3. derive
    @task
    def compute_out_of_service(maintenance: dict, period: dict) -> str:
        from acme_lib import storage, transform as T
        daily = T.daily_out_of_service(storage.read(maintenance["path"]), period)
        log.info("out-of-service fractions for %d aircraft-days", daily.height)
        return storage.stage(daily, "out_of_service_daily")

    # ------------------------------------------------------------------ 4. build
    @task
    def build_dimensions(aircraft: dict, personnel: dict, logbook: dict, period: dict) -> dict:
        from acme_lib import storage, transform as T
        dims = {**T.build_time_dimensions(period),
                **T.build_aircraft_dimensions(storage.read(aircraft["path"])),
                **T.build_reporter_dimensions(storage.read(logbook["path"]),
                                              storage.read(personnel["path"]))}
        return {name: storage.stage(df, name) for name, df in dims.items()}

    @task
    def build_facts(flights: dict, ados_path: str, aircraft: dict, logbook: dict,
                    dims: dict) -> dict:
        from acme_lib import storage, transform as T
        ops, checks = T.build_fact_operation(storage.read(flights["daily_path"]),
                                             storage.read(ados_path),
                                             storage.read(aircraft["path"]),
                                             storage.read(dims["dim_day"]))
        lb = T.build_fact_logbook(storage.read(logbook["path"]))
        log.info("fact checks: %s", checks)
        return {"fact_aircraft_operation": storage.stage(ops, "fact_aircraft_operation"),
                "fact_logbook_report": storage.stage(lb, "fact_logbook_report"),
                "checks": checks}

    # ------------------------------------------------------------------ 5. load
    @task(retries=2)
    def load_warehouse(dims: dict, facts: dict) -> dict:
        from airflow.providers.oracle.hooks.oracle import OracleHook
        from acme_lib import storage, warehouse
        frames = {name: storage.read(path) for name, path in {**dims, **facts}.items()
                  if name != "checks"}
        with OracleHook(oracle_conn_id=C.DW_CONN).get_conn() as conn:
            return warehouse.full_refresh(conn, frames, log=log.info)

    @task(retries=0)
    def verify_warehouse(counts: dict, facts: dict) -> str:
        from airflow.providers.oracle.hooks.oracle import OracleHook
        from acme_lib import storage, warehouse
        ops = storage.read(facts["fact_aircraft_operation"])
        with OracleHook(oracle_conn_id=C.DW_CONN).get_conn() as conn:
            problems = warehouse.verify(conn, counts, ops)
        if problems:
            raise ValueError("Warehouse reconciliation failed: " + "; ".join(problems))
        log.info("warehouse reconciled: %s", counts)
        return "ok"

    # ------------------------------------------------------------------ 6. report
    @task
    def quality_report(period: dict, facts: dict, aircraft: dict, personnel: dict, flights: dict,
                       maintenance: dict, interruptions: dict, logbook: dict) -> str:
        from acme_lib import storage
        lines = ["# ACME ETL - data quality report", "",
                 f"Analysed period: {period['start']} to {period['end']}", "",
                 "| Source | Rows in | Rows out | Rejected | Out of scope | Flagged |",
                 "|---|---:|---:|---:|---:|---:|"]
        detail = ["", "## Rules applied", "",
                  "| Source | Action | Rule | Rows | Reason |", "|---|---|---|---:|---|"]
        all_stats = []
        for res in (aircraft, personnel, flights, maintenance, interruptions, logbook):
            s = res["stats"]
            all_stats.append(s)
            tot = {a: sum(r["rows"] for r in s["rules"] if r["action"] == a)
                   for a in ("rejected", "out_of_scope", "flagged", "corrected")}
            lines.append(f"| {s['source']} | {s['input_rows']} | {s['output_rows']} | "
                         f"{tot['rejected']} | {tot['out_of_scope']} | "
                         f"{tot['flagged'] + tot['corrected']} |")
            detail += [f"| {s['source']} | {r['action']} | {r['rule']} | {r['rows']} | "
                       f"{r['reason']} |" for r in s["rules"] if r["rows"]]
        checks = ["", "## Cross-source checks", ""] + \
                 [f"- {k}: {v}" for k, v in facts["checks"].items()]
        text = "\n".join(lines + detail + checks) + "\n"
        path = storage.save_report(text, {"period": period, "sources": all_stats,
                                          "checks": facts["checks"]})
        log.info("quality report written to %s\n%s", path, text)
        return path

    # ------------------------------------------------------------------ orchestration
    raw_flights = extract_source.override(task_id="extract_flights")("flights")
    raw_events = extract_source.override(task_id="extract_maintenance_events")("maintenance_events")
    raw_oi = extract_source.override(task_id="extract_interruptions")("interruptions")
    raw_tlb = extract_source.override(task_id="extract_logbook")("logbook")
    raw_forecast = extract_source.override(task_id="extract_forecast_ids")("forecast_ids")
    aircraft = prepare_aircraft_lookup()
    personnel = prepare_personnel_lookup()

    period = compute_period(raw_flights)

    flights = clean_flights(raw_flights, aircraft)
    maintenance = clean_maintenance(raw_events, aircraft, period)
    interruptions = validate_interruptions(raw_oi, raw_flights, raw_events)
    logbook = clean_logbook(raw_tlb, aircraft, personnel, raw_forecast, period)

    ados = compute_out_of_service(maintenance, period)

    dims = build_dimensions(aircraft, personnel, logbook, period)
    facts = build_facts(flights, ados, aircraft, logbook, dims)

    counts = load_warehouse(dims, facts)
    verify_warehouse(counts, facts)

    quality_report(period, facts, aircraft, personnel, flights, maintenance,
                   interruptions, logbook)


acme_etl()
