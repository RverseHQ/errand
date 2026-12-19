import asyncio
import os
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

POSTGRES_URL = os.environ.get("ERRAND_TEST_POSTGRES_URL")
"""测试用 PostgreSQL 地址, 如 postgresql+asyncpg://postgres@127.0.0.1:5432/postgres, 未设置时跳过"""


async def reset(engine: AsyncEngine) -> None:
    """删掉上一个测试留下的表"""

    async with engine.begin() as conn:
        await conn.execute(text("DROP TABLE IF EXISTS errand_jobs"))


@pytest.fixture
def postgres_url() -> str:
    """清空后的测试用 PostgreSQL 地址"""

    if POSTGRES_URL is None:
        pytest.skip("未设置 ERRAND_TEST_POSTGRES_URL")

    asyncio.run(reset(create_async_engine(POSTGRES_URL, poolclass=NullPool)))
    return POSTGRES_URL


@pytest.fixture(params=["sqlite", "postgresql"])
def engine(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncEngine:
    """每个测试一个空库, 不用连接池, 以便跨多个 asyncio.run 模拟重启"""

    url = f"sqlite+aiosqlite:///{tmp_path / 'q.db'}" if request.param == "sqlite" else request.getfixturevalue("postgres_url")
    return create_async_engine(url, poolclass=NullPool)
