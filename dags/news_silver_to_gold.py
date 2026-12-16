from datetime import datetime, timezone
from airflow.sdk import DAG, Param
from airflow.providers.docker.operators.docker import DockerOperator
from operators.gold_docker_operator import GoldDockerOperator
from operators.s3_docker_operator import S3DockerOperator
from operators.pipeline_config import docker_config

with DAG(
    dag_id="news_silver_to_gold",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "batch_id": Param("20260101", type="string", pattern="^[0-9]{8}$"),
        "ingestion_mode": Param("local", enum=["local", "s3"]),
    },
    tags=["news-pipeline", "etl"],
) as dag:
    stage = S3DockerOperator(
        task_id="stage_bronze",
        command=["python", "/app/src/ingestion/stage_batch.py", "--batch-id",
                 "{{ params.batch_id }}", "--mode", "{{ params.ingestion_mode }}"],
        **docker_config(),
    )
    transform = DockerOperator(
        task_id="transform_silver",
        command=["python", "/app/src/transformation/transform.py", "{{ params.batch_id }}"],
        **docker_config(),
    )
    load = GoldDockerOperator(
        task_id="load_gold",
        command=["python", "/app/src/loading/load_gold.py", "--batch-id", "{{ params.batch_id }}"],
        **docker_config(),
    )
    stage >> transform >> load
