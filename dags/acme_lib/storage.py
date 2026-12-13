"""Staging area and rejected-records storage.

* Every task writes its result as a Parquet file in staging_area/<run_id>/ and
  passes only the file path to the next task (XCom stays small). These files are
  the recovery points: a retried or re-run task restarts from its inputs instead
  of re-running the whole pipeline. Parquet keeps the data types (dates,
  timestamps) and is much faster than CSV.
* Files are written atomically (temporary file + rename), so a crash never leaves
  a half-written checkpoint behind.
* Rejected / flagged / out-of-scope records go to rejected/<run_id>/ as CSV, so
  they can be opened in any tool for offline analysis.
"""
import json
import os
import re

import polars as pl

from acme_lib import config as C


def _run_folder(base: str) -> str:
    from airflow.sdk import get_current_context
    run_id = re.sub(r"[^A-Za-z0-9_.-]", "_", get_current_context()["run_id"])
    path = os.path.join(base, run_id)
    os.makedirs(path, exist_ok=True)
    return path


def _atomic(path: str, writer) -> str:
    tmp = path + ".tmp"
    writer(tmp)
    os.replace(tmp, path)
    return path


def stage(df: pl.DataFrame, name: str) -> str:
    path = os.path.join(_run_folder(C.STAGING_AREA_PATH), f"{name}.parquet")
    return _atomic(path, df.write_parquet)


def read(path: str) -> pl.DataFrame:
    return pl.read_parquet(path)


def save_quality_outputs(result: dict, name: str) -> dict:
    """Writes the rejected / flagged / out-of-scope rows of a Cleaner result."""
    folder = _run_folder(C.REJECTED_PATH)
    files = {}
    for kind in ("rejected", "flagged", "out_of_scope"):
        df = result.get(kind)
        if df is not None and df.height:
            path = os.path.join(folder, f"{name}__{kind}.csv")
            files[kind] = _atomic(path, df.write_csv)
    return files


def save_report(text: str, stats: dict) -> str:
    folder = _run_folder(C.REJECTED_PATH)
    _atomic(os.path.join(folder, "quality_report.json"),
            lambda p: open(p, "w").write(json.dumps(stats, indent=2, default=str)))
    return _atomic(os.path.join(folder, "QUALITY_REPORT.md"), lambda p: open(p, "w").write(text))
