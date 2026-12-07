import os

from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import create_async_engine

from core.db.postgres.base import DBMSManager


class PGManager(DBMSManager):
    HOST: str = os.environ.get("PG_HOST", "localhost")
    PORT: int = os.environ.get("PG_PORT", 5432)
    USER: str = os.environ.get("PG_USER", "postgres")
    PASS: str = os.environ.get("PG_PASS", "postgres")
    NAME: str = os.environ.get("PG_NAME", "demo")

    def __init__(self, use_async: bool = False):
        if use_async:
            self.engine = create_async_engine(
                f"postgresql+asyncpg://{self.USER}:{self.PASS}@{self.HOST}:{self.PORT}/{self.NAME}"
            )
        else:
            self.engine = create_engine(
                f"postgresql+psycopg://{self.USER}:{self.PASS}@{self.HOST}:{self.PORT}/{self.NAME}"
            )

        super().__init__(engine=self.engine)
