from datetime import datetime, timezone
from airflow.sdk import DAG
from operators.gold_docker_operator import GoldDockerOperator
from operators.pipeline_config import docker_config

with DAG(dag_id="news_gold_loader", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
         schedule=None, catchup=False, max_active_runs=1, tags=["news-pipeline", "gold"]):
    GoldDockerOperator(task_id="load_gold", command=["python", "/app/src/loading/load_gold.py"],
                       **docker_config())
