#!/bin/bash
# Builds the hand-in zip: code, data sources, tests, docs and the latest quality report.
# Excludes the Airflow home (contains passwords and the metadata DB), the virtual
# environment and the staging / rejected data of all runs.
set -e
cd "$(dirname "$0")"
rm -rf sample_output && mkdir -p sample_output
latest=$(ls -td rejected/*/ 2>/dev/null | head -1)
if [ -n "$latest" ]; then cp "$latest"QUALITY_REPORT.md "$latest"quality_report.json sample_output/; fi
rm -f ../acme_etl_project.zip
zip -r ../acme_etl_project.zip \
  dags/acme_etl_dag.py dags/acme_profiling_dag.py dags/acme_00_test_connections.py \
  dags/.airflowignore dags/acme_lib data_sources tests sample_output \
  README.md requirements.txt make_submission.sh \
  -x '*__pycache__*' '*.DS_Store'
echo "Created $(cd .. && pwd)/acme_etl_project.zip"
