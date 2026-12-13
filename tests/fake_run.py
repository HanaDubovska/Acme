"""End-to-end run of the real DAG with synthetic sources and a fake Oracle that
enforces the primary keys, foreign keys and CHECK constraints of ACME_Flying_DW.sql.
Used only to test the pipeline without the UPC databases."""
import os
import random
import sys
from datetime import date, datetime, timedelta

import polars as pl

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "dags"))

random.seed(7)
REGS = ["XY-ALV", "XY-CMJ", "XY-FBA", "XY-IOO"]
START = datetime(2015, 1, 1)


def synth_flights(n=4000):
    rows, t = [], {r: START for r in REGS}
    for i in range(n):
        r = random.choice(REGS)
        dep = t[r] + timedelta(minutes=random.randint(30, 600))
        arr = dep + timedelta(minutes=random.randint(40, 280))
        t[r] = arr
        canc = random.random() < 0.3
        delay = random.choice([0, 0, 5, 20, 45, 400])
        ad, aa = (None, None) if canc else (dep + timedelta(minutes=delay),
                                            arr + timedelta(minutes=delay))
        if not canc and random.random() < 0.02:
            ad, aa = aa, ad                                    # BR18
        code = None if canc or delay == 0 else f"{random.randint(1, 99):02d}"
        fid = f"{dep:%d%m%y}-BCN-MAD-{i:04d}-{r}"
        rows.append((fid, r, dep, arr, ad, aa, canc, code, "BCN", "MAD"))
    rows.append(rows[5])                                       # BR11 duplicate
    return pl.DataFrame(rows, orient="row", schema=[
        "flightid", "aircraft_reg", "scheduleddeparture", "scheduledarrival", "actualdeparture",
        "actualarrival", "cancelled", "delaycode", "departureairport", "arrivalairport"])


def synth_events(n=600):
    kinds = ["Maintenance", "Revision", "AircraftOnGround", "Delay", "Safety"]
    dur = {"Maintenance": 8 * 3600, "Revision": 5 * 86400, "AircraftOnGround": 10 * 3600,
           "Delay": 1700, "Safety": 3600}
    rows = []
    for i in range(n):
        k = random.choice(kinds)
        d = dur[k] * random.choice([1, 1, 1, -1])              # some BR10 violations
        rows.append((i, random.choice(REGS), random.choice(["BCN", None]),
                     START + timedelta(hours=random.randint(0, 24 * 400)), float(d), k))
    return pl.DataFrame(rows, orient="row", schema=["maintenanceid", "aircraft_reg", "airport",
                                                    "starttime", "duration_s", "kind"])


def synth_oi(flights):
    f = flights.head(300)
    return f.select(
        (pl.int_range(pl.len()) + 100_000).alias("maintenanceid"), "aircraft_reg", "flightid",
        pl.col("scheduleddeparture").dt.date().alias("departure"), "delaycode",
        pl.lit("Delay").alias("kind"), pl.col("scheduleddeparture").alias("starttime"),
        pl.lit(1700.0).alias("duration_s"))


def synth_logbook(n=1500):
    rows = []
    for i in range(n):
        kind = random.choice(["PIREP", "MAREP"])
        rid = random.choice([0, 4, 5, 7, 12]) if kind == "MAREP" else random.randint(1, 50) * 2 + 1
        rd = date(2015, 1, 1) + timedelta(days=random.randint(0, 300))
        rows.append((i, random.choice(REGS), kind, rid, rd, rd + timedelta(days=3), False, "A", rd))
    rows.append((5, REGS[0], "PIREP", 3, date(2015, 2, 1), None, False, None, None))  # BR2 dup
    rows.append((9999, REGS[0], "PIREP", 3, date(2107, 3, 21), None, False, None, None))
    return pl.DataFrame(rows, orient="row", schema=[
        "workorderid", "aircraft_reg", "report_kind", "reporter_id", "reportingdate", "due",
        "deferred", "mel", "executiondate"])


FLIGHTS = synth_flights()
SOURCES = {
    "flights": FLIGHTS,
    "maintenance_events": synth_events(),
    "interruptions": synth_oi(FLIGHTS),
    "logbook": synth_logbook(),
    "forecast_ids": pl.DataFrame({"workorderid": list(range(0, 200))}),
}


# ------------------------------------------------------------------ fake Oracle
PK = {"dim_year": [0], "dim_month": [0], "dim_day": [0], "dim_manufacturer": [0],
      "dim_model": [0], "dim_aircraft": [0], "dim_airport": [0], "dim_report_kind": [0],
      "dim_reporter": [0, 1], "fact_aircraft_operation": [0, 1],
      "fact_logbook_report": [0, 1, 2, 3]}
FK = {  # table: [(child cols, parent table, parent cols)]
    "dim_month": [([3], "dim_year", [0])],
    "dim_day": [([2], "dim_month", [0])],
    "dim_model": [([1], "dim_manufacturer", [0])],
    "dim_aircraft": [([2], "dim_model", [0])],
    "dim_reporter": [([0], "dim_report_kind", [0]), ([2], "dim_airport", [0])],
    "fact_aircraft_operation": [([0], "dim_aircraft", [0]), ([1], "dim_day", [0])],
    "fact_logbook_report": [([0], "dim_aircraft", [0]), ([1], "dim_day", [0]),
                            ([2, 3], "dim_reporter", [0, 1])],
}
DB: dict = {t: [] for t in PK}


class FakeCursor:
    rowcount = 0

    def execute(self, sql, *a):
        s = " ".join(sql.split())
        if s.startswith("DELETE FROM"):
            t = s.split()[2]
            self.rowcount = len(DB[t])
            DB[t] = []
        elif s.startswith("SELECT count(*) FROM"):
            self._one = (len(DB[s.split()[-1]]),)
        elif "SUM(fh)" in s:
            r = DB["fact_aircraft_operation"]
            self._one = (sum(x[2] for x in r), sum(x[3] for x in r),
                         sum(x[9] for x in r), sum(x[7] for x in r))
        else:
            raise NotImplementedError(s)

    def executemany(self, sql, rows):
        t = sql.split()[2]
        key = lambda r, cols: tuple(r[c] for c in cols)  # noqa: E731
        existing = {key(r, PK[t]) for r in DB[t]}
        for r in rows:
            k = key(r, PK[t])
            assert k not in existing, f"PK violation in {t}: {k}"
            existing.add(k)
            for ccols, parent, pcols in FK.get(t, []):
                assert key(r, ccols) in {key(p, pcols) for p in DB[parent]}, \
                    f"FK violation {t}{ccols} -> {parent}: {key(r, ccols)}"
            if t == "fact_aircraft_operation":
                fh, to, adoss, adosu, adis = r[2], r[3], r[4], r[5], r[6]
                assert min(adoss, adosu, adis) >= 0 and adoss + adosu + adis <= 1.0001, r
                assert fh >= 0 and to >= 0, r
            if t == "fact_logbook_report":
                assert r[4] > 0
        DB[t].extend(rows)

    def fetchone(self):
        return self._one

    def close(self):
        pass


class FakeConn:
    def cursor(self):
        return FakeCursor()

    def commit(self):
        print("FAKE ORACLE: commit")

    def rollback(self):
        print("FAKE ORACLE: rollback")

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class FakeOracleHook:
    def __init__(self, *a, **k):
        pass

    def get_conn(self):
        return FakeConn()


def main():
    import airflow.providers.oracle.hooks.oracle as ora
    from acme_lib import sources
    sources.extract = lambda name: SOURCES[name]
    ora.OracleHook = FakeOracleHook

    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "acme_etl_dag", os.path.join(HERE, "..", "dags", "acme_etl_dag.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    dag = mod.acme_etl()
    run = dag.test()
    print("RUN STATE:", run.state)
    for t, rows in DB.items():
        print(f"  {t}: {len(rows)} rows")


if __name__ == "__main__":
    main()
