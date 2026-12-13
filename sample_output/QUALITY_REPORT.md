# ACME ETL - data quality report

Analysed period: 2010-01-01 to 2017-01-07

| Source | Rows in | Rows out | Rejected | Out of scope | Flagged |
|---|---:|---:|---:|---:|---:|
| aircraft_lookup | 20 | 20 | 0 | 0 | 0 |
| personnel_lookup | 4229 | 4229 | 0 | 0 | 0 |
| aims_flights | 47514 | 45790 | 1724 | 0 | 3936 |
| amos_maintenance_events | 100000 | 51971 | 6018 | 42011 | 663 |
| amos_operation_interruptions | 50000 | 5414 | 44586 | 0 | 0 |
| amos_logbook | 49954 | 49881 | 70 | 3 | 76106 |

## Rules applied

| Source | Action | Rule | Rows | Reason |
|---|---|---|---:|---|
| aims_flights | rejected | BR18 | 876 | actualArrival not after actualDeparture |
| aims_flights | rejected | BR16 | 848 | overlaps a previous flight of the same aircraft |
| aims_flights | flagged | BR12 | 3038 | date in flightID differs from scheduledDeparture (BR15 uses scheduledDeparture) |
| aims_flights | flagged | BR13 | 898 | scheduledArrival not after scheduledDeparture |
| amos_maintenance_events | rejected | BR10 | 6018 | duration not valid for the kind of maintenance |
| amos_maintenance_events | out_of_scope | SCOPE | 39925 | Delay/Safety are operation interruptions, not out-of-service time |
| amos_maintenance_events | out_of_scope | PERIOD | 2086 | event entirely outside the analysed period |
| amos_maintenance_events | flagged | BR7 | 663 | maintenance event without airport (airport is not used by the DW) |
| amos_operation_interruptions | rejected | BR3 | 10238 | maintenanceID also used by a MaintenanceEvent |
| amos_operation_interruptions | rejected | DOMAIN | 23812 | kind is not an operation interruption (Delay/Safety) |
| amos_operation_interruptions | rejected | BR8 | 41 | departure differs from the date in flightID |
| amos_operation_interruptions | rejected | BR9 | 1394 | flight does not exist in AIMS |
| amos_operation_interruptions | rejected | BR9 | 9101 | flight is not delayed in AIMS |
| amos_logbook | rejected | BR2 | 70 | duplicate workOrderID in the logbook (kept the earliest report) |
| amos_logbook | out_of_scope | PERIOD | 3 | reporting date outside the analysed period |
| amos_logbook | flagged | BR2 | 27125 | workOrderID also used by a ForecastedOrder (ID clash in AMOS, entry kept) |
| amos_logbook | flagged | BR6 | 48981 | due date does not match the MEL category (not used by the DW) |

## Cross-source checks

- aircraft_days: 51280
- aircraft_days_with_flights_but_fully_out_of_service: 17961
