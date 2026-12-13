"""Transformation logic of the ACME-Flying ETL.

Pure functions only: they take Polars DataFrames and return Polars DataFrames
(no Airflow, no database, no files). This keeps the business logic readable,
reusable and unit-testable (see tests/test_transform.py).

Cleaning follows one pattern (class Cleaner): rules are applied in order and
  * REJECTED rows leave the flow and are kept with the rule that removed them,
    for offline analysis (written to rejected/<run>/...);
  * FLAGGED rows stay in the flow, but are written out as warnings;
  * OUT_OF_SCOPE rows are valid but not needed (e.g. outside the analysed period).
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, time, timedelta

import polars as pl

from acme_lib import config as C


# =============================================================================
# Generic cleaning helper
# =============================================================================
class Cleaner:
    def __init__(self, df: pl.DataFrame, source: str):
        self.df = df
        self.source = source
        self.rejected: list[pl.DataFrame] = []
        self.flagged: list[pl.DataFrame] = []
        self.aside: list[pl.DataFrame] = []
        self.stats = {"source": source, "input_rows": df.height, "rules": []}

    def _record(self, rows, rule, reason, action, bucket):
        self.stats["rules"].append(
            {"rule": rule, "reason": reason, "action": action, "rows": rows.height})
        if rows.height:
            bucket.append(rows.with_columns(pl.lit(rule).alias("dq_rule"),
                                            pl.lit(reason).alias("dq_reason")))

    def reject(self, mask: pl.Expr, rule: str, reason: str) -> int:
        m = mask.fill_null(False)
        bad = self.df.filter(m)
        self.df = self.df.filter(~m)
        self._record(bad, rule, reason, "rejected", self.rejected)
        return bad.height

    def set_aside(self, mask: pl.Expr, rule: str, reason: str) -> int:
        m = mask.fill_null(False)
        out = self.df.filter(m)
        self.df = self.df.filter(~m)
        self._record(out, rule, reason, "out_of_scope", self.aside)
        return out.height

    def flag(self, mask: pl.Expr, rule: str, reason: str) -> int:
        rows = self.df.filter(mask.fill_null(False))
        self._record(rows, rule, reason, "flagged", self.flagged)
        return rows.height

    def correct(self, mask: pl.Expr, fix: list[pl.Expr], rule: str, reason: str) -> int:
        """Fix values in place; the ORIGINAL rows are kept in the flagged output."""
        m = mask.fill_null(False)
        rows = self.df.filter(m)
        self._record(rows, rule, reason, "corrected", self.flagged)
        self.df = self.df.with_columns(
            [pl.when(m).then(f).otherwise(pl.col(f.meta.output_name())).alias(f.meta.output_name())
             for f in fix])
        return rows.height

    def result(self) -> dict:
        def cat(frames):
            return pl.concat(frames, how="diagonal_relaxed") if frames else None
        self.stats["output_rows"] = self.df.height
        return {"clean": self.df, "rejected": cat(self.rejected),
                "flagged": cat(self.flagged), "out_of_scope": cat(self.aside),
                "stats": self.stats}


def _not_first(*keys: str) -> pl.Expr:
    """True for every row except the first one of each key group (frame order)."""
    return pl.int_range(pl.len()).over(list(keys)) > 0


def _blank_to_null(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(
        [pl.when(pl.col(c).str.strip_chars() == "").then(None)
         .otherwise(pl.col(c).str.strip_chars()).alias(c)
         for c, t in df.schema.items() if t == pl.String])


# =============================================================================
# External lookups
# =============================================================================
def prepare_aircraft_lookup(lookup: pl.DataFrame, masters: dict[str, pl.DataFrame]) -> dict:
    """Aircraft lookup completed and corrected with the trusted manufacturer
    master files (matched on manufacturer_serial_number)."""
    master = pl.concat([
        m.select(pl.col("manufacturer_serial_number").str.strip_chars(),
                 pl.col("aircraft_model").str.strip_chars().alias("master_model"),
                 pl.lit(name).alias("master_manufacturer"))
        for name, m in masters.items()
    ]).unique(subset="manufacturer_serial_number", keep="first")

    c = Cleaner(_blank_to_null(lookup), "aircraft_lookup")
    c.reject(pl.col("aircraft_reg_code").is_null(), "INCOMPLETE", "missing aircraft registration")
    c.reject(~pl.struct(pl.all()).is_first_distinct(), "DUPLICATE", "identical row repeated")
    c.df = c.df.join(master, on="manufacturer_serial_number", how="left")
    c.correct(pl.col("master_model").is_not_null()
              & (pl.col("aircraft_model").is_null()
                 | (pl.col("aircraft_model") != pl.col("master_model"))),
              [pl.col("master_model").alias("aircraft_model")],
              "MASTER", "model missing or different from manufacturer master file")
    c.correct(pl.col("master_manufacturer").is_not_null()
              & (pl.col("manufacturer").is_null()
                 | (pl.col("manufacturer") != pl.col("master_manufacturer"))),
              [pl.col("master_manufacturer").alias("manufacturer")],
              "MASTER", "manufacturer missing or different from manufacturer master file")
    c.flag(pl.col("master_model").is_null(), "MASTER", "aircraft not found in any master file")
    c.reject(pl.col("aircraft_model").is_null() | pl.col("manufacturer").is_null(),
             "INCOMPLETE", "model or manufacturer still unknown")
    c.df = c.df.sort("aircraft_reg_code", pl.col("master_model").is_null())
    c.reject(_not_first("aircraft_reg_code"), "DUPLICATE",
             "same registration with different data (kept the master-confirmed one)")
    c.reject(pl.col("manufacturer").n_unique().over("aircraft_model") > 1, "CONSISTENCY",
             "same model name assigned to several manufacturers")
    c.df = c.df.select(
        pl.col("aircraft_reg_code").alias("aircraft_reg"),
        "manufacturer_serial_number",
        pl.col("aircraft_model").alias("model_name"),
        pl.col("manufacturer").alias("manufacturer_name"))
    return c.result()


def prepare_personnel(personnel: pl.DataFrame) -> dict:
    c = Cleaner(_blank_to_null(personnel), "personnel_lookup")
    c.df = c.df.with_columns(
        pl.col("reporteurid").cast(pl.Int64, strict=False).alias("reporter_id"),
        pl.col("airport").str.to_uppercase().alias("airport_code"))
    c.reject(pl.col("reporter_id").is_null(), "INCOMPLETE", "missing or non-numeric reporter id")
    c.reject(~pl.col("airport_code").str.contains(r"^[A-Z]{3}$"), "DOMAIN",
             "airport is not a 3-letter IATA code")
    c.reject(_not_first("reporter_id"), "DUPLICATE", "reporter id listed more than once")
    c.df = c.df.select("reporter_id", "airport_code")
    return c.result()


# =============================================================================
# Period of analysis
# =============================================================================
def compute_period(flights: pl.DataFrame) -> dict:
    """Analysed period = days covered by the flights (BR15: day of scheduledDeparture)."""
    days = flights.select(pl.col("scheduleddeparture").dt.date().min().alias("start"),
                          pl.col("scheduleddeparture").dt.date().max().alias("end")).row(0)
    return {"start": days[0].isoformat(), "end": days[1].isoformat()}


def _window(period: dict) -> tuple[datetime, datetime]:
    start = datetime.combine(date.fromisoformat(period["start"]), time())
    end = datetime.combine(date.fromisoformat(period["end"]), time()) + timedelta(days=1)
    return start, end


# =============================================================================
# AIMS flights  ->  FH, TAKEOFFS, CN, DY, DELAY_MINUTES
# =============================================================================
def _overlapping_flights(df: pl.DataFrame) -> list[str]:
    """BR16 on actual times: a flight that starts before a previous flight of the
    same aircraft has landed. Repeated until no overlap remains (so that removing
    one flight cannot leave a wrong verdict on the next one)."""
    bad: list[str] = []
    cur = df.select("flightid", "aircraft_reg", "actualdeparture", "actualarrival")
    for _ in range(20):
        cur = cur.sort("aircraft_reg", "actualdeparture", "flightid").with_columns(
            pl.col("actualarrival").dt.epoch("us").shift(1).cum_max()
            .over("aircraft_reg").alias("_prev_end"))
        ov = cur.filter(pl.col("actualdeparture").dt.epoch("us") < pl.col("_prev_end"))
        if ov.is_empty():
            break
        ids = ov["flightid"].to_list()
        bad += ids
        cur = cur.filter(~pl.col("flightid").is_in(ids))
    return bad


def clean_flights(flights: pl.DataFrame, aircraft_regs: list[str]) -> dict:
    c = Cleaner(flights, "aims_flights")
    c.reject(pl.col("flightid").is_null() | pl.col("aircraft_reg").is_null()
             | pl.col("scheduleddeparture").is_null() | pl.col("cancelled").is_null(),
             "INCOMPLETE", "missing flightID, aircraft, scheduled departure or cancelled flag")
    c.df = c.df.sort("flightid", "scheduleddeparture")
    c.reject(_not_first("flightid"), "BR11", "duplicate flightID")
    c.reject(~pl.col("aircraft_reg").is_in(aircraft_regs), "FK",
             "aircraft not in the manufacturer lookup")
    flown = ~pl.col("cancelled")
    c.reject(flown & (pl.col("actualdeparture").is_null() | pl.col("actualarrival").is_null()),
             "INCOMPLETE", "operated flight without actual departure/arrival")
    c.reject(flown & (pl.col("actualarrival") <= pl.col("actualdeparture")),
             "BR18", "actualArrival not after actualDeparture")
    c.reject(flown & (pl.col("actualarrival") - pl.col("actualdeparture")
                      > pl.duration(hours=C.MAX_FLIGHT_HOURS)),
             "BR14", f"flight longer than {C.MAX_FLIGHT_HOURS} hours")
    overlapping = _overlapping_flights(c.df.filter(flown))
    c.reject(pl.col("flightid").is_in(overlapping), "BR16",
             "overlaps a previous flight of the same aircraft")
    # kept, only reported: these columns are not used to compute any measure
    c.flag(pl.col("flightid").str.slice(0, 6)
           != pl.col("scheduleddeparture").dt.strftime("%d%m%y"),
           "BR12", "date in flightID differs from scheduledDeparture (BR15 uses scheduledDeparture)")
    c.flag(pl.col("scheduledarrival") <= pl.col("scheduleddeparture"),
           "BR13", "scheduledArrival not after scheduledDeparture")
    c.flag((pl.col("departureairport") != pl.col("flightid").str.slice(7, 3))
           | (pl.col("arrivalairport") != pl.col("flightid").str.slice(11, 3)),
           "BR17", "airports differ from flightID (possibly diverted)")

    delay_min = ((pl.col("actualdeparture") - pl.col("scheduleddeparture"))
                 .dt.total_microseconds() / 60e6)
    c.df = c.df.with_columns(
        pl.col("scheduleddeparture").dt.date().alias("day_date"),                         # BR15
        pl.when(flown).then((pl.col("actualarrival") - pl.col("actualdeparture"))
                            .dt.total_microseconds() / 3_600e6).otherwise(0.0).alias("fh"),
        flown.cast(pl.Int32).alias("takeoffs"),
        pl.col("cancelled").cast(pl.Int32).alias("cn"),
        delay_min.alias("departure_delay_min"),
    ).with_columns(
        (flown & pl.col("delaycode").is_not_null()
         & (pl.col("departure_delay_min") > C.DELAY_MIN_MINUTES)
         & (pl.col("departure_delay_min") < C.DELAY_MAX_MINUTES)).fill_null(False).alias("is_delay"),
    ).with_columns(
        pl.col("is_delay").cast(pl.Int32).alias("dy"),
        pl.when(pl.col("is_delay")).then(pl.col("departure_delay_min"))
        .otherwise(0.0).alias("delay_minutes"),
    )
    return c.result()


def aggregate_flights_daily(flights_clean: pl.DataFrame) -> pl.DataFrame:
    return flights_clean.group_by("aircraft_reg", "day_date").agg(
        pl.col("fh").sum(), pl.col("takeoffs").sum(), pl.col("dy").sum(),
        pl.col("delay_minutes").sum(), pl.col("cn").sum())


# =============================================================================
# AMOS maintenance events  ->  ADOSS, ADOSU
# =============================================================================
def _duration_invalid() -> pl.Expr:
    expr = pl.lit(False)
    for kind, (lo, hi) in C.DURATION_RULES.items():
        ok = pl.col("duration_s") >= lo
        if hi is not None:
            ok = ok & (pl.col("duration_s") <= hi)
        expr = pl.when(pl.col("kind") == kind).then(~ok).otherwise(expr)
    return expr


def clean_maintenance(events: pl.DataFrame, aircraft_regs: list[str], period: dict) -> dict:
    w_start, w_end = _window(period)
    c = Cleaner(events, "amos_maintenance_events")
    c.reject(pl.col("maintenanceid").is_null() | pl.col("aircraft_reg").is_null()
             | pl.col("starttime").is_null() | pl.col("duration_s").is_null()
             | pl.col("kind").is_null(),
             "INCOMPLETE", "missing id, aircraft, start time, duration or kind")
    c.df = c.df.sort("maintenanceid", "starttime")
    c.reject(_not_first("maintenanceid"), "BR3", "duplicate maintenanceID")
    c.reject(~pl.col("aircraft_reg").is_in(aircraft_regs), "FK",
             "aircraft not in the manufacturer lookup")
    c.reject(_duration_invalid(), "BR10", "duration not valid for the kind of maintenance")
    c.set_aside(pl.col("kind").is_in(C.INTERRUPTION_KINDS), "SCOPE",
                "Delay/Safety are operation interruptions, not out-of-service time")
    c.df = c.df.with_columns(
        (pl.col("starttime") + pl.duration(microseconds=(pl.col("duration_s") * 1e6).cast(pl.Int64)))
        .alias("endtime"),
        pl.when(pl.col("kind").is_in(C.SCHEDULED_KINDS)).then(pl.lit("scheduled"))
        .otherwise(pl.lit("unscheduled")).alias("category"))
    c.set_aside((pl.col("endtime") <= w_start) | (pl.col("starttime") >= w_end), "PERIOD",
                "event entirely outside the analysed period")
    c.flag(pl.col("airport").is_null(), "BR7",
           "maintenance event without airport (airport is not used by the DW)")
    return c.result()


def _union(intervals):
    out = []
    for s, e in sorted(intervals):
        if out and s <= out[-1][1]:
            out[-1][1] = max(out[-1][1], e)
        else:
            out.append([s, e])
    return out


def _subtract(a, b):
    """Parts of the (sorted, disjoint) intervals a that are not covered by b."""
    res, j = [], 0
    for s, e in a:
        cur = s
        while j < len(b) and b[j][1] <= cur:
            j += 1
        k = j
        while k < len(b) and b[k][0] < e:
            if b[k][0] > cur:
                res.append([cur, b[k][0]])
            cur = max(cur, b[k][1])
            if cur >= e:
                break
            k += 1
        if cur < e:
            res.append([cur, e])
    return res


def daily_out_of_service(events_clean: pl.DataFrame, period: dict) -> pl.DataFrame:
    """Fraction of each day an aircraft is out of service.
    Overlapping events are merged (a day never counts more than once); unscheduled
    time that falls inside scheduled maintenance counts as scheduled. Events are
    clipped to the analysed period and split at midnight."""
    w_start, w_end = _window(period)
    acc = defaultdict(lambda: [0.0, 0.0])
    for (reg,), g in events_clean.group_by("aircraft_reg"):
        iv = {"scheduled": [], "unscheduled": []}
        for s, e, cat in g.select("starttime", "endtime", "category").iter_rows():
            s, e = max(s, w_start), min(e, w_end)
            if s < e:
                iv[cat].append((s, e))
        sched = _union(iv["scheduled"])
        unsched = _subtract(_union(iv["unscheduled"]), sched)
        for col, intervals in ((0, sched), (1, unsched)):
            for s, e in intervals:
                while s < e:
                    nxt = datetime.combine(s.date(), time()) + timedelta(days=1)
                    seg = min(e, nxt)
                    acc[(reg, s.date())][col] += (seg - s).total_seconds() / C.DAY
                    s = seg
    rows = [(r, d, v[0], v[1]) for (r, d), v in acc.items()]
    return pl.DataFrame(rows, schema={"aircraft_reg": pl.String, "day_date": pl.Date,
                                      "adoss": pl.Float64, "adosu": pl.Float64}, orient="row")


# =============================================================================
# AMOS operation interruptions  ->  validated against AIMS (integration by flightID)
# =============================================================================
def validate_interruptions(oi: pl.DataFrame, flights: pl.DataFrame,
                           maintenance_ids: list[int]) -> dict:
    """OperationInterruption is integrated with AIMS through flightID. It feeds no
    measure (delays come from AIMS), but every record is checked against BR3, BR8,
    BR9 and the kind domain, and the failures are made available offline."""
    f = (flights.select("flightid", pl.col("delaycode").alias("aims_delaycode"), "cancelled")
         .unique(subset="flightid", keep="first").with_columns(pl.lit(True).alias("in_aims")))
    c = Cleaner(oi, "amos_operation_interruptions")
    c.reject(pl.col("flightid").is_null() | pl.col("maintenanceid").is_null(),
             "INCOMPLETE", "missing flightID or maintenanceID")
    c.df = c.df.sort("maintenanceid")
    c.reject(_not_first("maintenanceid"), "BR3", "duplicate maintenanceID")
    c.reject(pl.col("maintenanceid").is_in(maintenance_ids), "BR3",
             "maintenanceID also used by a MaintenanceEvent")
    c.reject(~pl.col("kind").is_in(C.INTERRUPTION_KINDS), "DOMAIN",
             "kind is not an operation interruption (Delay/Safety)")
    c.reject(pl.col("flightid").str.slice(0, 6) != pl.col("departure").dt.strftime("%d%m%y"),
             "BR8", "departure differs from the date in flightID")
    c.df = c.df.join(f, on="flightid", how="left")
    c.reject(pl.col("in_aims").is_null(), "BR9", "flight does not exist in AIMS")
    c.reject(pl.col("aims_delaycode").is_null(), "BR9", "flight is not delayed in AIMS")
    c.reject(pl.col("delaycode").ne_missing(pl.col("aims_delaycode")), "BR9",
             "IATA delay code differs from AIMS")
    return c.result()


# =============================================================================
# AMOS technical logbook  ->  report counts
# =============================================================================
def clean_logbook(tlb: pl.DataFrame, aircraft_regs: list[str], personnel: pl.DataFrame,
                  forecast_ids: list[int], period: dict) -> dict:
    start, end = date.fromisoformat(period["start"]), date.fromisoformat(period["end"])
    mel_days = pl.col("mel").replace_strict(C.MEL_DAYS, default=None, return_dtype=pl.Int64)
    c = Cleaner(tlb.with_columns(pl.col("reporter_id").cast(pl.Int64)), "amos_logbook")
    c.reject(pl.col("workorderid").is_null() | pl.col("aircraft_reg").is_null()
             | pl.col("report_kind").is_null() | pl.col("reporter_id").is_null()
             | pl.col("reportingdate").is_null(),
             "INCOMPLETE", "missing id, aircraft, reporter or reporting date")
    c.df = c.df.sort("workorderid", "reportingdate")
    c.reject(_not_first("workorderid"), "BR2",
             "duplicate workOrderID in the logbook (kept the earliest report)")
    c.reject(~pl.col("report_kind").is_in(C.REPORT_KINDS), "BR5", "unknown reporter class")
    c.reject(~pl.col("aircraft_reg").is_in(aircraft_regs), "FK",
             "aircraft not in the manufacturer lookup")
    c.set_aside((pl.col("reportingdate") < start) | (pl.col("reportingdate") > end), "PERIOD",
                "reporting date outside the analysed period")
    c.flag(pl.col("workorderid").is_in(forecast_ids), "BR2",
           "workOrderID also used by a ForecastedOrder (ID clash in AMOS, entry kept)")
    c.flag(pl.col("due").is_not_null() & mel_days.is_not_null()
           & ((pl.col("due") - pl.col("reportingdate")).dt.total_days() != mel_days),
           "BR6", "due date does not match the MEL category (not used by the DW)")
    c.flag((pl.col("report_kind") == "MAREP")
           & ~pl.col("reporter_id").is_in(personnel["reporter_id"].to_list()),
           "LOOKUP", "MAREP reporter not in personnel lookup (airport set to UNK)")
    return c.result()


# =============================================================================
# Dimensions and facts
# =============================================================================
def build_time_dimensions(period: dict) -> dict[str, pl.DataFrame]:
    days = pl.DataFrame({"day_date": pl.date_range(date.fromisoformat(period["start"]),
                                                   date.fromisoformat(period["end"]),
                                                   interval="1d", eager=True)})
    day = days.with_columns(
        pl.col("day_date").dt.strftime("%A").alias("day_of_week"),
        pl.col("day_date").dt.strftime("%Y-%m").alias("year_month"),
        pl.col("day_date").dt.month().cast(pl.Int32).alias("month_number"),
        pl.col("day_date").dt.strftime("%B").alias("month_name"),
        pl.col("day_date").dt.year().cast(pl.Int32).alias("year_id"))
    return {
        "dim_year": day.select("year_id").unique().sort("year_id"),
        "dim_month": day.select("year_month", "month_number", "month_name", "year_id")
                        .unique().sort("year_month"),
        "dim_day": day.select("day_date", "day_of_week", "year_month"),
    }


def build_aircraft_dimensions(aircraft: pl.DataFrame) -> dict[str, pl.DataFrame]:
    return {
        "dim_manufacturer": aircraft.select("manufacturer_name").unique().sort("manufacturer_name"),
        "dim_model": aircraft.select("model_name", "manufacturer_name").unique().sort("model_name"),
        "dim_aircraft": aircraft.select("aircraft_reg", "manufacturer_serial_number", "model_name")
                                .sort("aircraft_reg"),
    }


def build_reporter_dimensions(logbook_clean: pl.DataFrame,
                              personnel: pl.DataFrame) -> dict[str, pl.DataFrame]:
    """Every maintenance person of the lookup plus every reporter seen in the logbook.
    Pilots (PIREP) and unknown maintenance staff get airport UNK (no NULL members)."""
    seen = logbook_clean.select("report_kind", "reporter_id").unique()
    staff = personnel.select(pl.lit("MAREP").alias("report_kind"), "reporter_id")
    reporters = (pl.concat([seen, staff], how="vertical_relaxed").unique()
                 .join(personnel, on="reporter_id", how="left")
                 .with_columns(pl.when(pl.col("report_kind") == "MAREP")
                               .then(pl.col("airport_code"))
                               .otherwise(None).fill_null(C.UNKNOWN_AIRPORT).alias("airport_code"))
                 .sort("report_kind", "reporter_id"))
    airports = (pl.concat([reporters.select("airport_code"),
                           pl.DataFrame({"airport_code": [C.UNKNOWN_AIRPORT]})])
                .unique().sort("airport_code"))
    return {
        "dim_airport": airports,
        "dim_report_kind": pl.DataFrame({"report_kind": C.REPORT_KINDS}),
        "dim_reporter": reporters,
    }


def build_fact_operation(flights_daily: pl.DataFrame, ados_daily: pl.DataFrame,
                         aircraft: pl.DataFrame, days: pl.DataFrame) -> tuple[pl.DataFrame, dict]:
    """One row per aircraft and day of the period (also days without flights),
    so that ADIS is additive and rolls up to month and year."""
    grid = aircraft.select("aircraft_reg").join(days.select("day_date"), how="cross")
    f = (grid.join(flights_daily, on=["aircraft_reg", "day_date"], how="left")
             .join(ados_daily, on=["aircraft_reg", "day_date"], how="left")
             .fill_null(0))
    f = f.with_columns(
        pl.col("adoss").clip(0, 1).round(4),
    ).with_columns(
        pl.min_horizontal(pl.col("adosu").clip(0, 1), 1 - pl.col("adoss")).round(4).alias("adosu"),
    ).with_columns(
        (1 - pl.col("adoss") - pl.col("adosu")).clip(0, 1).round(4).alias("adis"),
        pl.col("fh").round(4),
        pl.col("delay_minutes").round(2),
    ).select("aircraft_reg", "day_date", "fh", "takeoffs", "adoss", "adosu", "adis",
             "dy", "delay_minutes", "cn").sort("aircraft_reg", "day_date")
    checks = {
        "aircraft_days": f.height,
        "aircraft_days_with_flights_but_fully_out_of_service":
            f.filter((pl.col("takeoffs") > 0) & (pl.col("adis") == 0)).height,
    }
    return f, checks


def build_fact_logbook(logbook_clean: pl.DataFrame) -> pl.DataFrame:
    return (logbook_clean
            .group_by("aircraft_reg", pl.col("reportingdate").alias("day_date"),
                      "report_kind", "reporter_id")
            .agg(pl.len().cast(pl.Int64).alias("report_count"))
            .sort("aircraft_reg", "day_date", "report_kind", "reporter_id"))
