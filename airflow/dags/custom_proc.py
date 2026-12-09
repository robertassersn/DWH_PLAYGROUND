from airflow.operators.python import PythonOperator
import sys
from datetime import datetime, timedelta
from airflow.sdk import dag

PROC_DIR = "/opt/airflow/dwh/proc"


@dag(
    dag_id="proc_5min",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["proc"],
    default_args={"retries": 0},
)
def proc_5min():

    def _run_new_file():
        if PROC_DIR not in sys.path:
            sys.path.insert(0, PROC_DIR)
        import new_file
        new_file.main()

    run_new_file = PythonOperator(
        task_id="run_new_file",
        python_callable=_run_new_file,
        execution_timeout=timedelta(minutes=10),
    )


proc_5min()