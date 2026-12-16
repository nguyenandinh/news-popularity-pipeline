from airflow.sdk import Connection
from airflow.providers.docker.operators.docker import DockerOperator


class S3DockerOperator(DockerOperator):
    def execute(self, context):
        if context["params"]["ingestion_mode"] == "s3":
            conn = Connection.get("news_s3")
            extra = conn.extra_dejson
            env = {
                "NEWS_S3_BUCKET": extra["bucket"],
                "AWS_DEFAULT_REGION": extra.get("region_name", "ap-southeast-2"),
            }
            if conn.login and conn.password:
                env.update(AWS_ACCESS_KEY_ID=conn.login, AWS_SECRET_ACCESS_KEY=conn.password)
            if extra.get("aws_session_token"):
                env["AWS_SESSION_TOKEN"] = extra["aws_session_token"]
            self._private_environment = {**self._private_environment, **env}
        return super().execute(context)
