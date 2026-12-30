from datetime import UTC, datetime
from typing import Any, Self

from sqlalchemy import JSON, DateTime, Dialect, String, Text, TypeDecorator
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, MappedAsDataclass, mapped_column
from sqlalchemy.types import TypeEngine

from errand.job import Job, Status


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


class Base(MappedAsDataclass, DeclarativeBase):
    """errand 自己的表, 不进服务的 metadata"""


class JobRecord(Base):
    """errand_jobs 表里的一件差事"""

    __tablename__ = "errand_jobs"

    seq: Mapped[int] = mapped_column(primary_key=True, init=False)
    """自增主键, 即提交顺序"""
    id: Mapped[str] = mapped_column(unique=True)
    """对外的差事标识"""
    kind: Mapped[str]
    """差事类型, 决定由哪个处理函数办理"""
    payload: Mapped[Any] = mapped_column(Json, nullable=False)
    """提交时的 JSON 输入"""
    status: Mapped[str]
    """Status 的取值"""
    result: Mapped[Any] = mapped_column(Json, nullable=True, init=False)
    """办成后处理函数的 JSON 返回值"""
    error: Mapped[str | None] = mapped_column(Text, init=False)
    """失败时的异常描述"""
    created_at: Mapped[datetime | None] = mapped_column(Moment)
    """受理时间, 加入时间戳之前的旧差事为空"""
    finished_at: Mapped[datetime | None] = mapped_column(Moment, init=False)
    """进入终态的时间"""
    failures: Mapped[int] = mapped_column(server_default="0", init=False)
    """累计失败的尝试次数"""

    @classmethod
    def of(cls, job: Job) -> Self:
        return cls(id=job.id, kind=job.kind, payload=job.payload, status=job.status, created_at=job.created_at)

    def snapshot(self) -> Job:
        return Job(
            self.id, self.kind, self.payload, Status(self.status), self.result, self.error, self.created_at, self.finished_at
        )
