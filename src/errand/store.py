from datetime import UTC, datetime
from typing import Any, Self

from sqlalchemy import (
    JSON,
    BigInteger,
    Column,
    Connection,
    DateTime,
    Dialect,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    TypeDecorator,
    insert,
    inspect,
    select,
    text,
    update,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import Row
from sqlalchemy.exc import StatementError
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.types import TypeEngine

from errand.job import Job, Status

SCHEMA_VERSION = 1
"""当前表结构版本, 改动表结构时递增并在 migrate 中补上升级步骤"""

DIALECTS = ("sqlite", "postgresql")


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
    Column("seq", BigInteger().with_variant(Integer(), "sqlite"), primary_key=True, autoincrement=True),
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
Index(
    "errand_jobs_running",
    jobs.c.seq,
    postgresql_where=jobs.c.status == Status.RUNNING.value,
    sqlite_where=jobs.c.status == Status.RUNNING.value,
)

schema = Table("errand_schema", metadata, Column("version", Integer, nullable=False))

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

    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine

    @classmethod
    async def open(cls, engine: AsyncEngine) -> Self:
        """建表或升级表结构

        参数
        - engine: 服务自己的异步 engine
        """

        if engine.dialect.name not in DIALECTS:
            raise ValueError(f"不支持的数据库: {engine.dialect.name}, 仅支持 {', '.join(DIALECTS)}")
        async with engine.begin() as conn:
            await conn.run_sync(migrate)
        return cls(engine)

    async def insert(self, job: Job) -> None:
        async with self.engine.begin() as conn:
            await conn.execute(
                insert(jobs).values(
                    id=job.id, kind=job.kind, payload=job.payload, status=job.status.value, created_at=job.created_at
                )
            )

    async def get(self, id: str) -> Job | None:
        async with self.engine.connect() as conn:
            row = (await conn.execute(select(*COLUMNS).where(jobs.c.id == id))).one_or_none()
        return None if row is None else restore(row)

    async def running(self) -> list[Job]:
        """未到终态的差事, 按提交顺序"""

        query = select(*COLUMNS).where(jobs.c.status == Status.RUNNING.value).order_by(jobs.c.seq)
        async with self.engine.connect() as conn:
            rows = (await conn.execute(query)).all()
        return [restore(row) for row in rows]

    async def finish(self, id: str, result: Any) -> None:
        """记下结果, 结果无法编码成 JSON 时抛出编码时的原始异常"""

        query = update(jobs).where(jobs.c.id == id)
        try:
            async with self.engine.begin() as conn:
                await conn.execute(query.values(status=Status.DONE.value, result=result, finished_at=datetime.now(UTC)))
        except StatementError as error:
            if isinstance(error.orig, TypeError | ValueError):
                raise error.orig from error
            raise

    async def fail(self, id: str, error: str) -> None:
        query = update(jobs).where(jobs.c.id == id)
        async with self.engine.begin() as conn:
            await conn.execute(query.values(status=Status.FAILED.value, error=error, finished_at=datetime.now(UTC)))

    async def count_failure(self, id: str) -> int:
        """记下一次失败的尝试, 返回累计失败次数"""

        query = update(jobs).where(jobs.c.id == id).values(failures=jobs.c.failures + 1).returning(jobs.c.failures)
        async with self.engine.begin() as conn:
            return (await conn.execute(query)).scalar_one()


def migrate(conn: Connection) -> None:
    """建表或升级表结构, 在打开时的事务中执行"""

    tables = set(inspect(conn).get_table_names())
    version = conn.scalar(select(schema.c.version)) if schema.name in tables else None
    if version is not None:
        if version > SCHEMA_VERSION:
            raise RuntimeError(f"表结构版本 {version} 高于当前 errand 支持的 {SCHEMA_VERSION}, 请升级 errand")
        return
    metadata.create_all(conn)
    if conn.dialect.name == "sqlite" and "jobs" in tables:
        adopt(conn)
    conn.execute(insert(schema).values(version=SCHEMA_VERSION))


def adopt(conn: Connection) -> None:
    """把 0.5 及更早版本 SQLite 文件里的 jobs 表迁入 errand_jobs, 保留提交顺序"""

    columns = {column["name"] for column in inspect(conn).get_columns("jobs")}
    if not {"id", "kind", "payload", "status", "result", "error"} <= columns:
        return
    created_at = "created_at" if "created_at" in columns else "NULL"
    finished_at = "finished_at" if "finished_at" in columns else "NULL"
    failures = "failures" if "failures" in columns else "0"
    conn.execute(
        text(
            "INSERT INTO errand_jobs (id, kind, payload, status, result, error, created_at, finished_at, failures)"
            f" SELECT id, kind, payload, status, result, error, {created_at}, {finished_at}, {failures}"
            " FROM jobs ORDER BY rowid"
        )
    )
    conn.execute(text("DROP TABLE jobs"))


def restore(row: Row[Any, Any, Any, Any, Any, Any, Any, Any]) -> Job:
    """把一行记录还原成差事"""

    id, kind, payload, status, result, error, created_at, finished_at = row
    return Job(id, kind, payload, Status(status), result, error, created_at, finished_at)
