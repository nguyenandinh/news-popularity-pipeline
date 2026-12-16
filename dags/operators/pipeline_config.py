import os
from pathlib import Path
from docker.types import Mount


def docker_config():
    root = os.environ.get("NEWS_PROJECT_ROOT", str(Path.cwd()))
    # Docker daemon resolves these host paths, not the Airflow container.
    root = root.rstrip("/\\")
    return {
        "image": "news-popularity-pipeline-etl:latest",
        "api_version": "auto",
        "auto_remove": "success",
        "docker_url": "unix://var/run/docker.sock",
        "network_mode": os.getenv("NEWS_DOCKER_NETWORK", "news-popularity-pipeline_default"),
        "mount_tmp_dir": False,
        "mounts": [
            Mount(source=f"{root}/{name}", target=f"/app/{name}", type="bind",
                  read_only=name != "data")
            for name in ("src", "data", "sql")
        ],
    }
