from datetime import datetime, timezone
from airflow.sdk import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from operators.pipeline_config import docker_config

with DAG(dag_id="test_docker_etl", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
         schedule=None, catchup=False, tags=["news-pipeline", "docker-test"]):
    DockerOperator(task_id="test_etl_container",
                   command=["python", "/app/src/test_silver_docker.py"], **docker_config())
