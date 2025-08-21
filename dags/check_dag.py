from datetime import datetime

from airflow.sdk import DAG, chain, task

default_args = {
    "retries": 3,
}

with DAG(
    dag_id="check_dag",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    description="DAG to Check Data",
    tags=["data_engineering"],
    default_args=default_args,
    max_consecutive_failed_dag_runs=3,
):

    @task.bash
    def create_file() -> str:
        return "echo 'Hi There!' > /tmp/dummy"

    create_file_task = create_file()

    @task.bash
    def check_file() -> str:
        return "test -f /tmp/dummy"

    check_file_task = check_file()

    @task
    def read_file() -> str:
        print(open("/tmp/dummy", "rb").read())
        return "success!"

    read_file_task = read_file()

    # create_file_task >> check_file_task >> read_file_task

    chain(create_file_task, check_file_task, read_file_task)
