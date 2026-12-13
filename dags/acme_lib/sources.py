"""Extraction from the operational databases and the external CSV files.

The SQL only selects and renames the needed columns and normalises the physical
format (trimming CHAR padding, enum -> text, interval -> seconds, '' -> NULL).
All business rules are applied later in transform.py, so nothing is silently
dropped at extraction time.
"""
import os

import polars as pl

from acme_lib import config as C

QUERIES = {
    "flights": (C.AIMS_CONN, """
        SELECT trim(flightid)                    AS flightid,
               trim(aircraftregistration)        AS aircraft_reg,
               scheduleddeparture, scheduledarrival,
               actualdeparture, actualarrival,
               cancelled,
               NULLIF(trim(delaycode), '')       AS delaycode,
               trim(departureairport)            AS departureairport,
               trim(arrivalairport)              AS arrivalairport
        FROM flights"""),
    "maintenance_events": (C.AMOS_CONN, """
        SELECT maintenanceid,
               trim(aircraftregistration)        AS aircraft_reg,
               NULLIF(trim(airport), '')         AS airport,
               starttime,
               extract(epoch FROM duration)::float8 AS duration_s,
               kind::text                        AS kind
        FROM ONLY maintenanceevents"""),
    "interruptions": (C.AMOS_CONN, """
        SELECT maintenanceid,
               trim(aircraftregistration)        AS aircraft_reg,
               trim(flightid)                    AS flightid,
               departure,
               NULLIF(trim(delaycode), '')       AS delaycode,
               kind::text                        AS kind,
               starttime,
               extract(epoch FROM duration)::float8 AS duration_s
        FROM operationinterruption"""),
    "logbook": (C.AMOS_CONN, """
        SELECT workorderid,
               trim(aircraftregistration)        AS aircraft_reg,
               reporteurclass::text              AS report_kind,
               reporteurid::int                  AS reporter_id,
               reportingdate, due, deferred,
               mel::text                         AS mel,
               executiondate
        FROM technicallogbookorders"""),
    "forecast_ids": (C.AMOS_CONN, "SELECT DISTINCT workorderid FROM forecastedorders"),
}


def extract(name: str) -> pl.DataFrame:
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    conn_id, sql = QUERIES[name]
    hook = PostgresHook(postgres_conn_id=conn_id)
    with hook.get_conn() as conn:
        return pl.read_database(sql, connection=conn, infer_schema_length=None)


def read_csv(file_name: str, separator: str = ",") -> pl.DataFrame:
    """External files are read as text; types are validated in transform.py."""
    return pl.read_csv(os.path.join(C.SOURCE_DATA_PATH, file_name),
                       separator=separator, infer_schema_length=0)
