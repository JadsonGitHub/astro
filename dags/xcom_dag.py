from datetime import datetime

from airflow.sdk import DAG, chain, task

default_args = {
    "retries": 3,
}


with DAG(
    dag_id="xcom_dag",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    description="This dags does...",
    tags=["team_b", "source_b"],
    default_args=default_args,
    max_consecutive_failed_dag_runs=3,
):

    @task
    def task_a() -> str:
        val = "Hello from task A!"
        print(val)
        return val  # XCOM Push

    a = task_a()

    @task
    def task_b(input_value: str) -> None:
        print("Hello from task B! and: ", input_value)

    b = task_b(a)  # XCOM Pull

    chain(a, b)
