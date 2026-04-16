import os
from sqlalchemy import create_engine, Engine
from dagster import ConfigurableResource


class PostgresResource(ConfigurableResource):
    host: str = "localhost"
    port: int = 5432
    user: str = "nordhem"
    password: str = "nordhem_secret"
    database: str = "nordhem_source"

    def get_engine(self) -> Engine:
        url = f"postgresql+psycopg2://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"
        return create_engine(url)
