import asyncio
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import UTC
from pathlib import Path

from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from errand import Job, Queue, Status

SCRIPT = Path(__file__).parent.parent / "scripts" / "adopt_jobs.py"

OLDEST = (
    "CREATE TABLE jobs (id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload TEXT NOT NULL,"
    " status TEXT NOT NULL, result TEXT, error TEXT)"
)
"""加入时间戳和失败计数之前的表结构"""


def adopt(path: Path) -> subprocess.CompletedProcess[bytes]:
    """像运维那样对一个文件执行迁移脚本"""

    return subprocess.run([sys.executable, str(SCRIPT), str(path)], capture_output=True)


def tables(path: Path) -> set[str]:
    with closing(sqlite3.connect(path)) as db:
        return {name for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}


def test_adopts_jobs_table_without_timestamps(tmp_path: Path) -> None:
    path = tmp_path / "q.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute(OLDEST)
        db.execute("INSERT INTO jobs VALUES ('old', 'echo', '1', 'done', '1', NULL)")
        db.commit()

    assert adopt(path).returncode == 0
    assert adopt(path).returncode == 0
    assert tables(path) == {"errand_jobs"}
    queue = Queue(create_async_engine(f"sqlite+aiosqlite:///{path}", poolclass=NullPool))

    async def main() -> None:
        async with queue:
            assert await queue.get("old") == Job("old", "echo", 1, Status.DONE, 1)

    asyncio.run(main())


def test_adopts_jobs_table_in_submission_order(tmp_path: Path) -> None:
    path = tmp_path / "q.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute(
            "CREATE TABLE jobs (id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload TEXT NOT NULL, status TEXT NOT NULL,"
            " result TEXT, error TEXT, created_at TEXT, finished_at TEXT, failures INTEGER NOT NULL DEFAULT 0)"
        )
        for id in ("c", "a", "b"):
            db.execute(
                "INSERT INTO jobs VALUES (?, 'wait', '\"你好\"', 'running', NULL, NULL, '2026-01-01T00:00:00+00:00', NULL, 1)",
                (id,),
            )
        db.commit()

    assert adopt(path).returncode == 0
    queue = Queue(create_async_engine(f"sqlite+aiosqlite:///{path}", poolclass=NullPool))
    gate = asyncio.Event()

    @queue.handler("wait")
    async def wait(job: Job) -> None:
        await gate.wait()

    async def main() -> None:
        async with queue:
            jobs = await queue.running()
            assert [(job.id, job.payload) for job in jobs] == [("c", "你好"), ("a", "你好"), ("b", "你好")]
            assert jobs[0].created_at is not None
            assert jobs[0].created_at.tzinfo is UTC

    asyncio.run(main())


def test_adopts_again_after_a_run_that_only_created_the_table(tmp_path: Path) -> None:
    path = tmp_path / "q.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute(OLDEST)
        db.execute("INSERT INTO jobs VALUES ('old', 'echo', '1', 'done', '1', NULL)")
        db.execute(
            "CREATE TABLE errand_jobs (seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, kind TEXT NOT NULL,"
            " payload JSON NOT NULL, status TEXT NOT NULL, result JSON, error TEXT, created_at TEXT,"
            " finished_at TEXT, failures INTEGER DEFAULT 0 NOT NULL)"
        )
        db.commit()

    assert adopt(path).returncode == 0
    queue = Queue(create_async_engine(f"sqlite+aiosqlite:///{path}", poolclass=NullPool))

    async def main() -> None:
        async with queue:
            assert await queue.get("old") == Job("old", "echo", 1, Status.DONE, 1)

    asyncio.run(main())


def test_leaves_unrelated_jobs_table_alone(tmp_path: Path) -> None:
    path = tmp_path / "q.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE jobs (id INTEGER PRIMARY KEY, title TEXT)")
        db.execute("INSERT INTO jobs VALUES (1, 'engineer')")
        db.commit()

    assert adopt(path).returncode != 0
    assert tables(path) == {"jobs"}
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT * FROM jobs").fetchall() == [(1, "engineer")]


def test_refuses_a_missing_file_instead_of_creating_one(tmp_path: Path) -> None:
    path = tmp_path / "missing.db"

    assert adopt(path).returncode != 0
    assert not path.exists()


def test_queue_does_not_touch_an_old_jobs_table(tmp_path: Path) -> None:
    path = tmp_path / "q.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute(OLDEST)
        db.execute("INSERT INTO jobs VALUES ('old', 'echo', '1', 'done', '1', NULL)")
        db.commit()
    queue = Queue(create_async_engine(f"sqlite+aiosqlite:///{path}", poolclass=NullPool))

    async def main() -> None:
        async with queue:
            assert await queue.get("old") is None

    asyncio.run(main())
    assert tables(path) == {"jobs", "errand_jobs"}
