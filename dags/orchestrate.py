from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
from test import trigger_databricks_job
import pendulum


@dag(
    dag_id="orchestrate",
    schedule="0 11 * * *",
    catchup=False,
    start_date=pendulum.datetime(year=2026, month=12, day=15, tz="UTC"),
)
def orchestrate():

    @task
    def ingest_cdc():
        # Ingest CDC data from source systems
        trigger_databricks_job()
        return "CDC data ingested"

    @task.bash
    def clean_target():
        # Clean the target directory before running dbt source freshness
        return "rm -rf /opt/airflow/walmart_project/target && rm -rf /opt/airflow/walmart_project/logs"

    @task.bash
    def source_freshness():
        # setting manual directory  using the 'cd' command to run the dbt source freshness command
        return "cd /opt/airflow/walmart_project && dbt source freshness"

    silver_technical = BashOperator(
        task_id="silver_technical",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt run --select silver_t",
    )

    silver_technical_tests = BashOperator(
        task_id="silver_technical_tests",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt test --select silver_t",
    )

    silver_bussiness = BashOperator(
        task_id="silver_bussiness",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt run --select silver_b",
    )

    silver_bussiness_tests = BashOperator(
        task_id="silver_bussiness_tests",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt test --select silver_b",
    )

    gold_ephimeral = BashOperator(
        task_id="gold_ephimeral",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt run --select gold/ephimeral",
    )

    gold_dimensions = BashOperator(
        task_id="gold_dimensions",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt snapshot",
    )

    gold_facts = BashOperator(
        task_id="gold_facts",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt run --select gold/fact",
    )
    (
        ingest_cdc()
        >> clean_target()
        >> source_freshness()
        >> silver_technical
        >> silver_technical_tests
        >> silver_bussiness
        >> silver_bussiness_tests
        >> gold_ephimeral
        >> gold_dimensions
        >> gold_facts
    )  # shift operator


orchestrate_dag = orchestrate()
