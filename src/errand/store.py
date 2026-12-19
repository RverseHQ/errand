from datetime import UTC, datetime
from typing import Any, Self

from sqlalchemy import select, text, update
from sqlalchemy.exc import StatementError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, async_sessionmaker

from errand.job import Job, Status
from errand.model import Base, JobRecord

LOCK_KEY = "hashtext('errand.' || current_schema())"
"""按 schema 区分的会话级锁"""


class Store:
    """差事在服务数据库中的持久化"""

    def __init__(self, engine: AsyncEngine, lock: AsyncConnection | None) -> None:
        self.sessions = async_sessionmaker(engine)
        self.lock = lock
        """PostgreSQL 上持锁的专用连接"""

    @classmethod
    async def open(cls, engine: AsyncEngine) -> Self:
        """建表, PostgreSQL 上另占一个连接用于持锁"""

        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        return cls(engine, await engine.connect() if engine.dialect.name == "postgresql" else None)

    async def try_take(self) -> bool:
        """尝试接管库, 已被其他活着的进程接管时返回 False, SQLite 上总是成功"""

        if self.lock is None:
            return True

        taken = await self.lock.scalar(text(f"SELECT pg_try_advisory_lock({LOCK_KEY})"))
        await self.lock.commit()
        return bool(taken)

    async def take(self) -> None:
        """等待上一个 PostgreSQL 会话释放锁并接管"""

        if self.lock is not None:
            await self.lock.execute(text("SET lock_timeout = 0"))
            await self.lock.execute(text("SET statement_timeout = 0"))
            await self.lock.execute(text(f"SELECT pg_advisory_lock({LOCK_KEY})"))
            await self.lock.commit()

    async def close(self) -> None:
        """废弃持锁的连接, 还回连接池的话锁会留在那个连接上"""

        if self.lock is not None:
            await self.lock.invalidate()
            await self.lock.close()

    async def insert(self, job: Job) -> None:
        record = JobRecord(id=job.id, kind=job.kind, payload=job.payload, status=job.status, created_at=job.created_at)
        async with self.sessions.begin() as session:
            session.add(record)

    async def get(self, id: str) -> Job | None:
        async with self.sessions() as session:
            record = await session.scalar(select(JobRecord).where(JobRecord.id == id))
        return None if record is None else record.snapshot()

    async def running(self) -> list[Job]:
        query = select(JobRecord).where(JobRecord.status == Status.RUNNING).order_by(JobRecord.seq)
        async with self.sessions() as session:
            records = (await session.scalars(query)).all()
        return [record.snapshot() for record in records]

    async def finish(self, id: str, result: Any) -> None:
        """结果无法编码成 JSON 时抛出原始的编码异常"""

        query = update(JobRecord).where(JobRecord.id == id)
        try:
            async with self.sessions.begin() as session:
                await session.execute(query.values(status=Status.DONE, result=result, finished_at=datetime.now(UTC)))
        except StatementError as error:
            if isinstance(error.orig, TypeError | ValueError):
                raise error.orig from error
            raise

    async def fail(self, id: str, error: str) -> None:
        query = update(JobRecord).where(JobRecord.id == id)
        async with self.sessions.begin() as session:
            await session.execute(query.values(status=Status.FAILED, error=error, finished_at=datetime.now(UTC)))

    async def count_failure(self, id: str) -> int:
        """记一次失败, 返回累计次数"""

        failures = JobRecord.failures + 1
        query = update(JobRecord).where(JobRecord.id == id).values(failures=failures).returning(JobRecord.failures)
        async with self.sessions.begin() as session:
            return (await session.execute(query)).scalar_one()
