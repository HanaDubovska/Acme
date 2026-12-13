"""Unit tests of the transformation logic (no Airflow, no database needed).
Run from the project root:   python -m pytest tests -q
"""
import os
import sys
from datetime import date, datetime

import polars as pl
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))
from acme_lib import transform as T  # noqa: E402

REGS = ["XY-AAA", "XY-BBB"]
PERIOD = {"start": "2016-01-01", "end": "2016-01-03"}


def dt(s):
    return datetime.fromisoformat(s)


def rules(res, action=None):
    return {(r["rule"], r["reason"]): r["rows"] for r in res["stats"]["rules"]
            if r["rows"] and (action is None or r["action"] == action)}


# ----------------------------------------------------------------------------- lookups
def test_aircraft_lookup_enriched_and_corrected_from_masters():
    lookup = pl.DataFrame({
        "aircraft_reg_code": ["XY-AAA", "XY-BBB", "XY-BBB", "", "XY-CCC"],
        "manufacturer_serial_number": ["MSN 1", "MSN 2", "MSN 2", "MSN 9", "MSN 3"],
        "aircraft_model": ["", "737", "737", "A320", "A330"],
        "manufacturer": ["Airbus", "Airbus", "Airbus", "Airbus", "Airbus"],
    })
    masters = {"Airbus": pl.DataFrame({"manufacturer_serial_number": ["MSN 1", "MSN 3"],
                                       "aircraft_model": ["A340", "A330"]}),
               "Boeing": pl.DataFrame({"manufacturer_serial_number": ["MSN 2"],
                                       "aircraft_model": ["737"]})}
    res = T.prepare_aircraft_lookup(lookup, masters)
    out = {r["aircraft_reg"]: r for r in res["clean"].to_dicts()}
    assert set(out) == {"XY-AAA", "XY-BBB", "XY-CCC"}
    assert out["XY-AAA"]["model_name"] == "A340"           # filled from master
    assert out["XY-BBB"]["manufacturer_name"] == "Boeing"  # corrected from master
    assert res["rejected"].height == 2                     # empty reg + identical duplicate


def test_personnel_lookup():
    pers = pl.DataFrame({"reporteurid": ["1", "2", "2", "x", "3"],
                         "airport": ["bcn", "MAD", "MAD", "BCN", "BARCELONA"]})
    res = T.prepare_personnel(pers)
    assert res["clean"].to_dicts() == [{"reporter_id": 1, "airport_code": "BCN"},
                                       {"reporter_id": 2, "airport_code": "MAD"}]
    assert res["rejected"].height == 3


# ----------------------------------------------------------------------------- flights
def flights_df():
    rows = [
        # flightid, reg, sched dep, sched arr, act dep, act arr, cancelled, delaycode
        ("010116-BCN-MAD-0001-XY-AAA", "XY-AAA", "2016-01-01 08:00", "2016-01-01 10:00",
         "2016-01-01 08:30", "2016-01-01 10:30", False, "62"),     # delayed 30 min
        ("010116-MAD-BCN-0002-XY-AAA", "XY-AAA", "2016-01-01 12:00", "2016-01-01 14:00",
         "2016-01-01 12:05", "2016-01-01 13:35", False, None),     # on time, 1.5 h
        ("010116-BCN-LIS-0003-XY-AAA", "XY-AAA", "2016-01-01 13:00", "2016-01-01 15:00",
         "2016-01-01 13:00", "2016-01-01 15:00", False, None),     # BR16 overlaps previous
        ("020116-BCN-MAD-0004-XY-AAA", "XY-AAA", "2016-01-02 08:00", "2016-01-02 10:00",
         "2016-01-02 09:00", "2016-01-02 08:50", False, None),     # BR18 reversed
        ("020116-BCN-MAD-0005-XY-BBB", "XY-BBB", "2016-01-02 08:00", "2016-01-02 10:00",
         None, None, True, ""),                                    # cancelled
        ("020116-BCN-MAD-0006-XY-ZZZ", "XY-ZZZ", "2016-01-02 08:00", "2016-01-02 10:00",
         "2016-01-02 08:00", "2016-01-02 10:00", False, None),     # unknown aircraft
        ("990116-BCN-MAD-0007-XY-BBB", "XY-BBB", "2016-01-03 23:30", "2016-01-04 01:00",
         "2016-01-04 00:00", "2016-01-04 01:30", False, "11"),     # BR12 flag; day = 3rd
    ]
    df = pl.DataFrame(rows, orient="row", schema=[
        "flightid", "aircraft_reg", "scheduleddeparture", "scheduledarrival",
        "actualdeparture", "actualarrival", "cancelled", "delaycode"])
    df = df.with_columns([pl.col(c).str.to_datetime("%Y-%m-%d %H:%M")
                          for c in ["scheduleddeparture", "scheduledarrival",
                                    "actualdeparture", "actualarrival"]])
    df = df.with_columns(
        pl.when(pl.col("delaycode") == "").then(None).otherwise(pl.col("delaycode")).alias("delaycode"),
        pl.col("flightid").str.slice(7, 3).alias("departureairport"),
        pl.col("flightid").str.slice(11, 3).alias("arrivalairport"))
    return df


def test_clean_flights_rules_and_measures():
    res = T.clean_flights(flights_df(), REGS)
    r = rules(res, "rejected")
    assert r[("BR18", "actualArrival not after actualDeparture")] == 1
    assert r[("BR16", "overlaps a previous flight of the same aircraft")] == 1
    assert r[("FK", "aircraft not in the manufacturer lookup")] == 1
    assert rules(res, "flagged")[("BR12", "date in flightID differs from scheduledDeparture "
                                          "(BR15 uses scheduledDeparture)")] == 1
    daily = T.aggregate_flights_daily(res["clean"]).sort("aircraft_reg", "day_date")
    d = {(x["aircraft_reg"], x["day_date"]): x for x in daily.to_dicts()}
    a1 = d[("XY-AAA", date(2016, 1, 1))]
    assert a1["takeoffs"] == 2 and a1["fh"] == pytest.approx(3.5)
    assert a1["dy"] == 1 and a1["delay_minutes"] == pytest.approx(30)
    b2 = d[("XY-BBB", date(2016, 1, 2))]
    assert b2["cn"] == 1 and b2["takeoffs"] == 0 and b2["fh"] == 0
    b3 = d[("XY-BBB", date(2016, 1, 3))]                     # BR15: scheduled day
    assert b3["takeoffs"] == 1 and b3["dy"] == 1


def test_compute_period():
    assert T.compute_period(flights_df()) == {"start": "2016-01-01", "end": "2016-01-03"}


# ----------------------------------------------------------------------------- maintenance
def me_df():
    rows = [
        (1, "XY-AAA", "BCN", "2016-01-01 06:00", 12 * 3600.0, "Maintenance"),
        (2, "XY-AAA", "BCN", "2016-01-01 12:00", 18 * 3600.0, "AircraftOnGround"),  # half inside #1
        (3, "XY-AAA", None, "2016-01-02 00:00", -5.0, "Revision"),                 # BR10
        (3, "XY-AAA", "BCN", "2016-01-02 00:00", 3600.0, "Maintenance"),           # BR3 dup id
        (4, "XY-BBB", "MAD", "2016-01-02 12:00", 3 * 86400.0, "Revision"),        # clipped at end
        (5, "XY-BBB", "MAD", "2016-01-01 10:00", 1800.0, "Delay"),                 # out of scope
        (6, "XY-BBB", "MAD", "2015-06-01 10:00", 3600.0, "Maintenance"),           # out of period
        (7, "XY-BBB", None, "2016-01-01 00:00", 3600.0, "AircraftOnGround"),       # BR7 flag
    ]
    df = pl.DataFrame(rows, orient="row", schema=["maintenanceid", "aircraft_reg", "airport",
                                                  "starttime", "duration_s", "kind"])
    return df.with_columns(pl.col("starttime").str.to_datetime("%Y-%m-%d %H:%M"))


def test_clean_maintenance_and_daily_out_of_service():
    res = T.clean_maintenance(me_df(), REGS, PERIOD)
    assert sorted(res["clean"]["maintenanceid"].to_list()) == [1, 2, 4, 7]
    assert rules(res, "rejected") == {
        ("BR3", "duplicate maintenanceID"): 1,
        ("BR10", "duration not valid for the kind of maintenance"): 1}
    assert res["out_of_scope"].height == 2
    assert rules(res, "flagged")[("BR7", "maintenance event without airport "
                                         "(airport is not used by the DW)")] == 1
    daily = T.daily_out_of_service(res["clean"], PERIOD)
    d = {(x["aircraft_reg"], x["day_date"]): x for x in daily.to_dicts()}
    a1 = d[("XY-AAA", date(2016, 1, 1))]
    assert a1["adoss"] == pytest.approx(0.5)            # 06:00-18:00 scheduled
    assert a1["adosu"] == pytest.approx(6 / 24)         # AOG 18:00-24:00 outside the scheduled part
    assert d[("XY-AAA", date(2016, 1, 2))]["adosu"] == pytest.approx(6 / 24)
    assert d[("XY-BBB", date(2016, 1, 2))]["adoss"] == pytest.approx(0.5)
    assert d[("XY-BBB", date(2016, 1, 3))]["adoss"] == pytest.approx(1.0)
    assert ("XY-BBB", date(2016, 1, 4)) not in d        # clipped to the period
    for v in d.values():
        assert v["adoss"] + v["adosu"] <= 1 + 1e-9


def test_interval_helpers():
    assert T._union([(5, 7), (1, 3), (2, 4)]) == [[1, 4], [5, 7]]
    assert T._subtract([[0, 10]], [[2, 3], [5, 12]]) == [[0, 2], [3, 5]]
    assert T._subtract([[0, 2], [4, 6]], [[1, 5]]) == [[0, 1], [5, 6]]


# ----------------------------------------------------------------------------- interruptions
def test_validate_interruptions():
    flights = flights_df()
    oi = pl.DataFrame([
        (100, "010116-BCN-MAD-0001-XY-AAA", "2016-01-01", "62", "Delay"),    # valid
        (101, "010116-MAD-BCN-0002-XY-AAA", "2016-01-01", "62", "Delay"),    # not delayed in AIMS
        (102, "010170-NYO-EDI-1234-XY-AAA", "1970-01-01", "62", "Delay"),    # not in AIMS
        (103, "010116-BCN-MAD-0001-XY-AAA", "2016-01-05", "62", "Delay"),    # BR8
        (104, "010116-BCN-MAD-0001-XY-AAA", "2016-01-01", "62", "Revision"), # wrong kind
        (1, "010116-BCN-MAD-0001-XY-AAA", "2016-01-01", "62", "Delay"),      # id used by ME
        (105, "010116-BCN-MAD-0001-XY-AAA", "2016-01-01", "99", "Safety"),   # code differs
    ], orient="row", schema=["maintenanceid", "flightid", "departure", "delaycode", "kind"]
    ).with_columns(pl.col("departure").str.to_date())
    res = T.validate_interruptions(oi, flights, maintenance_ids=[1, 2, 3])
    assert res["clean"]["maintenanceid"].to_list() == [100]
    assert res["rejected"].height == 6


# ----------------------------------------------------------------------------- logbook
def test_clean_logbook_and_fact():
    tlb = pl.DataFrame([
        (1, "XY-AAA", "PIREP", 10, "2016-01-01", "2016-01-04", "A"),
        (2, "XY-AAA", "PIREP", 10, "2016-01-01", "2016-01-20", "A"),   # BR6 flag
        (3, "XY-AAA", "MAREP", 20, "2016-01-02", None, None),
        (3, "XY-AAA", "MAREP", 20, "2016-01-03", None, None),          # BR2 dup -> rejected
        (4, "XY-BBB", "MAREP", 99, "2016-01-02", None, None),          # unknown staff -> flagged
        (5, "XY-BBB", "PIREP", 11, "2107-03-21", None, None),          # out of period
        (6, "XY-ZZZ", "PIREP", 11, "2016-01-02", None, None),          # unknown aircraft
    ], orient="row", schema=["workorderid", "aircraft_reg", "report_kind", "reporter_id",
                             "reportingdate", "due", "mel"]
    ).with_columns(pl.col("reportingdate").str.to_date(), pl.col("due").str.to_date(),
                   pl.col("reporter_id").cast(pl.Int16))
    personnel = pl.DataFrame({"reporter_id": [20, 21], "airport_code": ["BCN", "MAD"]})
    res = T.clean_logbook(tlb, REGS, personnel, forecast_ids=[4], period=PERIOD)
    assert sorted(res["clean"]["workorderid"].to_list()) == [1, 2, 3, 4]
    assert res["rejected"].height == 2 and res["out_of_scope"].height == 1
    fact = T.build_fact_logbook(res["clean"])
    assert fact.filter(pl.col("reporter_id") == 10)["report_count"].to_list() == [2]
    dims = T.build_reporter_dimensions(res["clean"], personnel)
    rep = {(r["report_kind"], r["reporter_id"]): r["airport_code"]
           for r in dims["dim_reporter"].to_dicts()}
    assert rep[("PIREP", 10)] == "UNK" and rep[("MAREP", 20)] == "BCN"
    assert rep[("MAREP", 99)] == "UNK" and rep[("MAREP", 21)] == "MAD"
    assert set(dims["dim_airport"]["airport_code"]) == {"UNK", "BCN", "MAD"}


# ----------------------------------------------------------------------------- facts
def test_fact_operation_grid_and_adis():
    days = T.build_time_dimensions(PERIOD)["dim_day"]
    aircraft = pl.DataFrame({"aircraft_reg": REGS})
    flights_daily = T.aggregate_flights_daily(T.clean_flights(flights_df(), REGS)["clean"])
    ados = T.daily_out_of_service(T.clean_maintenance(me_df(), REGS, PERIOD)["clean"], PERIOD)
    fact, checks = T.build_fact_operation(flights_daily, ados, aircraft, days)
    assert fact.height == 2 * 3                                   # every aircraft, every day
    assert fact.filter((pl.col("adoss") + pl.col("adosu") + pl.col("adis") - 1).abs() > 1e-4).is_empty()
    assert checks["aircraft_days"] == 6


def test_time_dimensions():
    dims = T.build_time_dimensions({"start": "2016-12-30", "end": "2017-01-02"})
    assert dims["dim_year"]["year_id"].to_list() == [2016, 2017]
    assert dims["dim_month"]["year_month"].to_list() == ["2016-12", "2017-01"]
    assert dims["dim_day"].height == 4
