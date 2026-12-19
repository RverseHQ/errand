from datetime import UTC, datetime
from typing import Any, Self

from sqlalchemy import (
    JSON,
    Column,
    DateTime,
    Dialect,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    TypeDecorator,
    insert,
    select,
    text,
    update,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import Row
from sqlalchemy.exc import StatementError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.types import TypeEngine

from errand.job import Job, Status

LOCK = text("SELECT pg_try_advisory_lock(hashtext('errand.' || current_schema()))")
"""按 schema 区分的会话级锁, 同一个 schema 里的 errand_jobs 同一时刻只归一个进程恢复"""


class Moment(TypeDecorator[datetime]):
    """UTC 时间, SQLite 上存为 ISO 8601 文本以兼容早期版本"""

    impl = DateTime(timezone=True)
    cache_ok = True

    def load_dialect_impl(self, dialect: Dialect) -> TypeEngine[Any]:
        if dialect.name == "sqlite":
            return dialect.type_descriptor(String())
        return dialect.type_descriptor(DateTime(timezone=True))

    def process_bind_param(self, value: datetime | None, dialect: Dialect) -> Any:
        if value is None or dialect.name != "sqlite":
            return value
        return value.isoformat()

    def process_result_value(self, value: Any, dialect: Dialect) -> datetime | None:
        if value is None:
            return None
        at = datetime.fromisoformat(value) if isinstance(value, str) else value
        return at.astimezone(UTC)


Json = JSON().with_variant(JSONB(), "postgresql")

metadata = MetaData()

jobs = Table(
    "errand_jobs",
    metadata,
    Column("seq", Integer, primary_key=True),
    Column("id", String, nullable=False, unique=True),
    Column("kind", String, nullable=False),
    Column("payload", Json, nullable=False),
    Column("status", String, nullable=False),
    Column("result", Json),
    Column("error", Text),
    Column("created_at", Moment),
    Column("finished_at", Moment),
    Column("failures", Integer, nullable=False, server_default="0"),
)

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
        """PostgreSQL 上持锁的专用连接, 进程死后由 pg 随会话释放锁"""

    @classmethod
    async def open(cls, engine: AsyncEngine) -> Self:
        """建表, PostgreSQL 上还要占用一个连接用于持锁

        参数
        - engine: 服务自己的异步 engine
        """

        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        return cls(engine, await engine.connect() if engine.dialect.name == "postgresql" else None)

    async def take(self) -> bool:
        """尝试接管库里未办完的差事, 其他活着的进程已经接管时返回 False, SQLite 上总是成功"""

        if self.lock is None:
            return True

        taken = await self.lock.scalar(LOCK)
        await self.lock.commit()
        return bool(taken)

    async def close(self) -> None:
        """废弃持锁的连接让 pg 释放锁, 不能还回连接池, 那样锁会留在池里的连接上"""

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
        """未到终态的差事, 按提交顺序"""

        query = select(*COLUMNS).where(jobs.c.status == Status.RUNNING).order_by(jobs.c.seq)
        async with self.engine.connect() as conn:
            rows = (await conn.execute(query)).all()
        return [restore(row) for row in rows]

    async def finish(self, id: str, result: Any) -> None:
        """记下结果, 结果无法编码成 JSON 时抛出编码时的原始异常"""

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
        """记下一次失败的尝试, 返回累计失败次数"""

        query = update(jobs).where(jobs.c.id == id).values(failures=jobs.c.failures + 1).returning(jobs.c.failures)
        async with self.engine.begin() as conn:
            return (await conn.execute(query)).scalar_one()


def restore(row: Row[Any, Any, Any, Any, Any, Any, Any, Any]) -> Job:
    """把一行记录还原成差事"""

    id, kind, payload, status, result, error, created_at, finished_at = row
    return Job(id, kind, payload, Status(status), result, error, created_at, finished_at)
