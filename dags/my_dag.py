from datetime import datetime

from airflow.sdk import DAG, chain, dag, task

default_args = {
    "retries": 3,
}


# One Way
@dag(
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    description="This dags does...",
    tags=["team_a", "source_a"],
    max_consecutive_failed_dag_runs=3,
    default_args=default_args,
)
def my_dag():
    @task  # PythonOperator
    def task_a():
        print("Hello from task A!")

    task_a()


my_dag()


# Other Way
with DAG(
    dag_id="my_dags",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    description="This dags does...",
    tags=["team_b", "source_b"],
    default_args=default_args,
    max_consecutive_failed_dag_runs=3,
):

    @task
    def task_b():
        print("Hello from task B!")

    b = task_b()

    @task
    def task_c():
        print("Hello from task C!")

    c = task_c()

    @task
    def task_d():
        print("Hello from task D!")

    d = task_d()

    @task
    def task_e():
        print("Hello from task E!")

    e = task_e()

    @task
    def task_f():
        print("Hello from task F!")

    f = task_f()

    @task
    def task_g():
        print("Hello from task G!")

    g = task_g()

    chain(f, [b, c], [d, e], g)
