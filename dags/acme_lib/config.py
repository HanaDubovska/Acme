"""Central configuration of the ACME-Flying ETL.

Everything that may change (paths, connection ids, business thresholds, source
files) lives here, so the DAG and the transformation code contain no hard-coded
values. Adding a new manufacturer master file only needs one line in
MANUFACTURER_MASTERS.
"""
import os

# ---------------------------------------------------------------- paths
SOURCE_DATA_PATH = os.environ.get("SOURCE_DATA_PATH", "./data_sources")
STAGING_AREA_PATH = os.environ.get("STAGING_AREA_PATH", "./staging_area")
REJECTED_PATH = os.environ.get("REJECTED_PATH", "./rejected")

# ---------------------------------------------------------------- connections (Airflow ids)
AIMS_CONN = "AIMS"
AMOS_CONN = "AMOS"
DW_CONN = "ORABD"

# ---------------------------------------------------------------- external files
AIRCRAFT_LOOKUP = "aircraft-manufaturerinfo-lookup.csv"
PERSONNEL_LOOKUP = "maintenance-personnel-airport-lookup.csv"
PERSONNEL_SEPARATOR = ";"
# Trusted manufacturer master files (manufacturer name -> file)
MANUFACTURER_MASTERS = {
    "Boeing": "aircraft_boeing_master.csv",
    "Airbus": "aircraft_airbus_master.csv",
}

# ---------------------------------------------------------------- business rules
# Delay KPI (DY, ADD): departure delay strictly between 15 minutes and 6 hours
DELAY_MIN_MINUTES = 15
DELAY_MAX_MINUTES = 360
# BR14: a flight is not longer than 24 hours
MAX_FLIGHT_HOURS = 24

# Maintenance event kinds (AMOS) and their meaning for the KPIs
SCHEDULED_KINDS = ["Maintenance", "Revision"]          # -> ADOSS
UNSCHEDULED_KINDS = ["AircraftOnGround"]               # -> ADOSU
INTERRUPTION_KINDS = ["Delay", "Safety"]               # operation interruptions, not out of service

# BR10: valid duration per kind, in seconds (min, max), both inclusive.
# Delay = minutes, AOG = hours, Maintenance = hours up to 1 day,
# Revision = days up to 1 month, Safety = undetermined (any positive value).
DAY = 86_400
DURATION_RULES = {
    "Delay": (1, 6 * 3_600),
    "AircraftOnGround": (1, DAY),
    "Maintenance": (1, DAY),
    "Revision": (DAY, 31 * DAY),
    "Safety": (1, None),
}

# BR6: allowed repair delay per MEL category, in days
MEL_DAYS = {"A": 3, "B": 10, "C": 30, "D": 120}

REPORT_KINDS = ["PIREP", "MAREP"]
UNKNOWN_AIRPORT = "UNK"

# ---------------------------------------------------------------- loading
ORACLE_BATCH_SIZE = 5_000
