import boto3
from dagster import ConfigurableResource


class MinioResource(ConfigurableResource):
    endpoint: str = "http://localhost:9000"
    access_key: str = "nordhem"
    secret_key: str = "nordhem_secret"
    bucket: str = "nordhem-lake"

    def get_client(self):
        return boto3.client(
            "s3",
            endpoint_url=self.endpoint,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
            region_name="us-east-1",
        )

    def get_s3_path(self, schema: str, table: str) -> str:
        return f"s3://{self.bucket}/{schema}/{table}"
