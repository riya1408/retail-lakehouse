"""CI check: every DAG in airflow/dags imports without errors and has the expected tasks."""
import os
import sys

from airflow.models.dagbag import DagBag

DAGS = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "dags"))
sys.path.insert(0, DAGS)   # like Airflow itself: lets the DAG import its helper module (scd2_sql.py)
EXPECTED_TASKS = {"check_raw_file", "bronze", "upload_to_databricks", "silver_replace_where",
                  "scd2_merge", "dbt_build"}

bag = DagBag(dag_folder=DAGS, include_examples=False)
if bag.import_errors:
    for path, err in bag.import_errors.items():
        print(f"IMPORT ERROR in {path}:\n{err}")
    sys.exit(1)

dag = bag.get_dag("retail_monthly_load")
if dag is None:
    sys.exit("DAG 'retail_monthly_load' not found")
missing = EXPECTED_TASKS - set(dag.task_ids)
if missing:
    sys.exit(f"Missing tasks: {sorted(missing)}")
print(f"OK: {len(bag.dags)} DAG(s) imported, retail_monthly_load has {len(dag.task_ids)} tasks")
