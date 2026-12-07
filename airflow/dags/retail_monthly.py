"""
Retail lakehouse - monthly load, orchestrated by Airflow.

One DAG run = one month of data (the run's logical date says which month it owns).
Every task is idempotent, so retries, reruns and backfills are safe.

  check_raw_file -> bronze (DuckDB) -> upload_to_databricks -> silver_replace_where -> scd2_merge -> dbt_build

All six tasks are live. dbt's tests (incl. the SCD2 rules) run last and act as the gate.

Databricks credentials come from environment variables set when the container starts
(DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_HTTP_PATH). Nothing secret is in this file.
"""
import calendar
import glob
import os
from datetime import datetime, timedelta

from airflow.exceptions import AirflowFailException
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

from scd2_sql import merge_sql, staged_view_sql

PROJECT = os.environ.get("RETAIL_PROJECT_DIR", "/opt/project")    # the repo, mounted into the container
MONTH_FILE = "{{ data_interval_start.strftime('%Y-%b') }}.csv"   # e.g. 2019-Oct.csv
VOLUME_EVENTS = "/Volumes/workspace/retail/landing/bronze/events"
SILVER = "workspace.retail.silver_events"
DIM = "workspace.retail.dim_product_price"
DBT_VENV = "/tmp/dbt-venv"   # dbt gets its own environment so its packages can't clash with Airflow's


def month_range(day):
    """First and last date of the month that this run owns, as 'YYYY-MM-DD' strings."""
    last = calendar.monthrange(day.year, day.month)[1]
    return day.strftime("%Y-%m-01"), day.strftime(f"%Y-%m-{last:02d}")


def warehouse_connection():
    from databricks import sql
    return sql.connect(server_hostname=os.environ["DATABRICKS_HOST"].replace("https://", ""),
                       http_path=os.environ["DATABRICKS_HTTP_PATH"],
                       access_token=os.environ["DATABRICKS_TOKEN"])


@dag(
    dag_id="retail_monthly_load",
    schedule="@monthly",
    start_date=datetime(2019, 10, 1),
    end_date=datetime(2019, 11, 30),
    catchup=False,                      # months are loaded on purpose, via backfill
    max_active_runs=1,                  # one month at a time (SCD2 must go in date order)
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["retail", "lakehouse"],
)
def retail_monthly_load():

    @task
    def check_raw_file(data_interval_start=None):
        """Fail fast with a clear message if this month's CSV isn't there."""
        name = data_interval_start.strftime("%Y-%b") + ".csv"
        path = os.path.join(PROJECT, "data", "raw", name)
        if not os.path.exists(path):
            raise AirflowFailException(f"Raw file missing: {path}")   # no point retrying
        print(f"Found {name}: {os.path.getsize(path) / 1e9:.2f} GB")
        return name

    bronze = BashOperator(
        task_id="bronze",
        bash_command=f"python to_bronze.py data/raw/{MONTH_FILE}",
        cwd=PROJECT,
    )

    @task
    def upload_to_databricks(data_interval_start=None):
        """Copy this month's day-folders to the Unity Catalog volume. overwrite=True -> idempotent."""
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()                                    # reads DATABRICKS_HOST / DATABRICKS_TOKEN
        month = data_interval_start.strftime("%Y-%m")
        local_dirs = sorted(glob.glob(os.path.join(PROJECT, "data", "bronze", "events", f"event_date={month}-*")))
        if not local_dirs:
            raise AirflowFailException(f"No bronze folders for {month}: did the bronze task run?")
        files = 0
        for d in local_dirs:
            for f in sorted(glob.glob(os.path.join(d, "*.parquet"))):
                remote = f"{VOLUME_EVENTS}/{os.path.basename(d)}/{os.path.basename(f)}"
                with open(f, "rb") as fh:
                    w.files.upload(remote, fh, overwrite=True)
                files += 1
        print(f"Uploaded {files} files for {len(local_dirs)} days of {month}")

    @task
    def silver_replace_where(data_interval_start=None):
        """Bronze -> silver for this month only, on the SQL warehouse, with the same 5 cleaning rules.
        INSERT ... REPLACE WHERE owns the month's slice: a rerun replaces it instead of appending."""
        start, end = month_range(data_interval_start)
        load_sql = f"""
            INSERT INTO {SILVER}
            REPLACE WHERE event_date BETWEEN '{start}' AND '{end}'
            SELECT
                to_timestamp(event_time, "yyyy-MM-dd HH:mm:ss 'UTC'")      AS event_ts,
                event_date,
                event_type,
                user_id,
                user_session,
                product_id,
                category_id,
                coalesce(split(category_code, '[.]')[0], 'unknown')          AS category,
                coalesce(element_at(split(category_code, '[.]'), -1), 'unknown') AS subcategory,
                coalesce(brand, 'unknown')                                   AS brand,
                price,
                price > 0                                                    AS is_valid_price,
                _source_file
            FROM (
                SELECT DISTINCT event_time, event_type, product_id, category_id, category_code,
                                brand, price, user_id, user_session, event_date, _source_file
                FROM parquet.`{VOLUME_EVENTS}`
                WHERE event_date BETWEEN '{start}' AND '{end}'
            )
        """
        check_sql = f"""
            SELECT count(*)                  AS n,
                   count_if(event_ts IS NULL) AS null_ts,
                   count(DISTINCT event_date) AS days
            FROM {SILVER} WHERE event_date BETWEEN '{start}' AND '{end}'
        """
        with warehouse_connection() as conn, conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute(load_sql)
            cur.execute(check_sql)
            n, null_ts, days = cur.fetchone()
        expected_days = int(end[-2:])                  # last day of the month = number of days
        print(f"Silver rows for {start}..{end}: {n:,}   null timestamps: {null_ts}   "
              f"days present: {days}/{expected_days}")
        problems = []
        if n == 0:
            problems.append("no rows")
        if null_ts > 0:
            problems.append(f"{null_ts} null timestamps")
        if days != expected_days:                      # completeness: every day of the month must be there
            problems.append(f"only {days} of {expected_days} days present")
        if problems:
            raise AirflowFailException("Silver quality gate failed: " + "; ".join(problems))

    @task
    def scd2_merge(data_interval_start=None):
        """Merge this month's price changes into the SCD2 dimension (staged-updates MERGE).
        Guard: if the dimension already has versions starting in or after this month, the month
        is already merged (or a later one is), so skip instead of creating duplicate versions."""
        start, end = month_range(data_interval_start)
        with warehouse_connection() as conn, conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {DIM} WHERE valid_from >= '{start}'")
            already = cur.fetchone()[0]
            if already > 0:
                print(f"SCD2: {already:,} versions already start on/after {start} - skipping (rerun-safe)")
                return
            cur.execute(staged_view_sql(DIM, SILVER, start, end))
            cur.execute("SELECT count_if(merge_key IS NOT NULL), count_if(merge_key IS NULL) FROM staged")
            closes, inserts = cur.fetchone()
            print(f"SCD2 staged: {closes:,} versions to close, {inserts:,} to insert")
            cur.execute(merge_sql(DIM))
            print(f"SCD2 MERGE result: {cur.fetchall()}")

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "set -e; "
            f"if [ ! -x {DBT_VENV}/bin/dbt ]; then python -m venv {DBT_VENV} "
            f"&& {DBT_VENV}/bin/pip install -q dbt-databricks; fi; "
            f"{DBT_VENV}/bin/dbt build --project-dir dbt --profiles-dir dbt/airflow_profile --target airflow"
        ),
        cwd=PROJECT,
        retries=1,                     # a failing dbt test won't fix itself; one retry covers network blips
    )

    (check_raw_file() >> bronze >> upload_to_databricks() >> silver_replace_where()
     >> scd2_merge() >> dbt_build)


retail_monthly_load()
