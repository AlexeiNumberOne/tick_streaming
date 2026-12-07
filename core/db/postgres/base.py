import logging

from typing import Callable
from sqlalchemy import Table, MetaData
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncEngine


TableFactory = Callable[..., Table]

logger = logging.getLogger(__name__)


class DBMSManager:
    def __init__(self, engine):
        self.engine = engine
        self.metadata = MetaData()
        self.models: dict[str, Table] = {}

    def execute_sync(self, stmt):
        if isinstance(self.engine, Engine):
            with self.engine.begin() as conn:
                conn.execute(stmt)
        else:
            raise TypeError(
                f"Экземпляр класса имеет не верный тип атрибута engine: {type(self.engine)}"
            )

    async def execute_async(self, stmt):
        if isinstance(self.engine, AsyncEngine):
            async with self.engine.begin() as conn:
                await conn.execute(stmt)
        else:
            raise TypeError(
                f"Экземпляр класса имеет не верный тип атрибута engine: {type(self.engine)}"
            )