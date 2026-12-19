from datetime import UTC, datetime
from typing import Any, Self

from sqlalchemy import insert, select, text, update
from sqlalchemy.engine import Row
from sqlalchemy.exc import StatementError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from errand.job import Job, Status
from errand.model import jobs, metadata

LOCK = text("SELECT pg_try_advisory_lock(hashtext('errand.' || current_schema()))")
"""按 schema 区分的会话级锁"""

COLUMNS = (
    jobs.c.id,
    jobs.c.kind,
    jobs.c.payload,
    jobs.c.status,
    jobs.c.result,
    jobs.c.error,
    jobs.c.created_at,
    jobs.c.finished_at,
)


class Store:
    """差事在服务数据库中的持久化"""

    def __init__(self, engine: AsyncEngine, lock: AsyncConnection | None) -> None:
        self.engine = engine
        self.lock = lock
        """PostgreSQL 上持锁的专用连接"""

    @classmethod
    async def open(cls, engine: AsyncEngine) -> Self:
        """建表, PostgreSQL 上另占一个连接用于持锁"""

        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        return cls(engine, await engine.connect() if engine.dialect.name == "postgresql" else None)

    async def take(self) -> bool:
        """尝试接管库, 已被其他活着的进程接管时返回 False, SQLite 上总是成功"""

        if self.lock is None:
            return True

        taken = await self.lock.scalar(LOCK)
        await self.lock.commit()
        return bool(taken)

    async def close(self) -> None:
        """废弃持锁的连接, 还回连接池的话锁会留在那个连接上"""

        if self.lock is not None:
            await self.lock.invalidate()
            await self.lock.close()

    async def insert(self, job: Job) -> None:
        async with self.engine.begin() as conn:
            await conn.execute(
                insert(jobs).values(id=job.id, kind=job.kind, payload=job.payload, status=job.status, created_at=job.created_at)
            )

    async def get(self, id: str) -> Job | None:
        async with self.engine.connect() as conn:
            row = (await conn.execute(select(*COLUMNS).where(jobs.c.id == id))).one_or_none()
        return None if row is None else restore(row)

    async def running(self) -> list[Job]:
        query = select(*COLUMNS).where(jobs.c.status == Status.RUNNING).order_by(jobs.c.seq)
        async with self.engine.connect() as conn:
            rows = (await conn.execute(query)).all()
        return [restore(row) for row in rows]

    async def finish(self, id: str, result: Any) -> None:
        """结果无法编码成 JSON 时抛出原始的编码异常"""

        query = update(jobs).where(jobs.c.id == id)
        try:
            async with self.engine.begin() as conn:
                await conn.execute(query.values(status=Status.DONE, result=result, finished_at=datetime.now(UTC)))
        except StatementError as error:
            if isinstance(error.orig, TypeError | ValueError):
                raise error.orig from error
            raise

    async def fail(self, id: str, error: str) -> None:
        query = update(jobs).where(jobs.c.id == id)
        async with self.engine.begin() as conn:
            await conn.execute(query.values(status=Status.FAILED, error=error, finished_at=datetime.now(UTC)))

    async def count_failure(self, id: str) -> int:
        """记一次失败, 返回累计次数"""

        query = update(jobs).where(jobs.c.id == id).values(failures=jobs.c.failures + 1).returning(jobs.c.failures)
        async with self.engine.begin() as conn:
            return (await conn.execute(query)).scalar_one()


def restore(row: Row[Any, Any, Any, Any, Any, Any, Any, Any]) -> Job:
    id, kind, payload, status, result, error, created_at, finished_at = row
    return Job(id, kind, payload, Status(status), result, error, created_at, finished_at)
