import asyncio
import sqlite3
from contextlib import closing
from datetime import UTC
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from errand import Job, Queue, Status


async def settle(queue: Queue, id: str) -> Job:
    """等到差事进入终态"""

    async with asyncio.timeout(5):
        while True:
            job = await queue.get(id)
            assert job is not None
            if job.status is not Status.RUNNING:
                return job
            await asyncio.sleep(0.01)


def test_runs_and_keeps_result(engine: AsyncEngine) -> None:
    queue = Queue(engine)

    @queue.handler("echo")
    async def echo(job: Job) -> dict:
        return {"id": job.id, "text": job.payload["text"]}

    async def main() -> None:
        async with queue:
            id = await queue.submit("echo", {"text": "你好"})
            job = await settle(queue, id)
            assert (job.status, job.result) == (Status.DONE, {"id": id, "text": "你好"})

    asyncio.run(main())


def test_records_failure(engine: AsyncEngine) -> None:
    queue = Queue(engine)

    @queue.handler("boom")
    async def boom(job: Job) -> None:
        raise RuntimeError("boom")

    async def main() -> None:
        async with queue:
            job = await settle(queue, await queue.submit("boom", None))
            assert (job.status, job.error) == (Status.FAILED, "RuntimeError: boom")

    asyncio.run(main())


def test_unencodable_result_fails_instead_of_hanging(engine: AsyncEngine) -> None:
    queue = Queue(engine)

    @queue.handler("odd")
    async def odd(job: Job) -> object:
        return object()

    async def main() -> None:
        async with queue:
            job = await settle(queue, await queue.submit("odd", None))
            assert job.status is Status.FAILED
            assert job.error is not None
            assert job.error.startswith("TypeError")

    asyncio.run(main())


def test_records_timestamps_in_utc(engine: AsyncEngine) -> None:
    queue = Queue(engine)

    @queue.handler("echo")
    async def echo(job: Job) -> object:
        assert job.created_at is not None
        assert job.finished_at is None
        return job.payload

    async def main() -> None:
        async with queue:
            job = await settle(queue, await queue.submit("echo", 1))
            assert job.created_at is not None
            assert job.finished_at is not None
            assert job.created_at.tzinfo is UTC
            assert job.created_at <= job.finished_at

    asyncio.run(main())


def test_adopts_jobs_table_without_timestamps(tmp_path: Path) -> None:
    path = tmp_path / "q.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute(
            "CREATE TABLE jobs (id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload TEXT NOT NULL,"
            " status TEXT NOT NULL, result TEXT, error TEXT)"
        )
        db.execute("INSERT INTO jobs VALUES ('old', 'echo', '1', 'done', '1', NULL)")
        db.commit()
    queue = Queue(create_async_engine(f"sqlite+aiosqlite:///{path}", poolclass=NullPool))

    @queue.handler("echo")
    async def echo(job: Job) -> object:
        return job.payload

    async def main() -> None:
        async with queue:
            assert await queue.get("old") == Job("old", "echo", 1, Status.DONE, 1)
            assert (await settle(queue, await queue.submit("echo", 2))).created_at is not None

    asyncio.run(main())
    with closing(sqlite3.connect(path)) as db:
        tables = {name for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert tables == {"errand_jobs"}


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


def test_adopts_jobs_table_after_crash_between_create_and_copy(tmp_path: Path) -> None:
    path = tmp_path / "q.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute(
            "CREATE TABLE jobs (id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload TEXT NOT NULL,"
            " status TEXT NOT NULL, result TEXT, error TEXT)"
        )
        db.execute("INSERT INTO jobs VALUES ('old', 'echo', '1', 'done', '1', NULL)")
        db.execute(
            "CREATE TABLE errand_jobs (seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, kind TEXT NOT NULL,"
            " payload JSON NOT NULL, status TEXT NOT NULL, result JSON, error TEXT, created_at TEXT,"
            " finished_at TEXT, failures INTEGER DEFAULT 0 NOT NULL)"
        )
        db.commit()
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
    queue = Queue(create_async_engine(f"sqlite+aiosqlite:///{path}", poolclass=NullPool))

    async def main() -> None:
        async with queue:
            assert await queue.running() == []

    asyncio.run(main())
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT * FROM jobs").fetchall() == [(1, "engineer")]


def test_interrupted_job_reruns_after_restart(engine: AsyncEngine) -> None:
    runs: list[str] = []
    started = asyncio.Event()

    def build(block: bool) -> Queue:
        queue = Queue(engine)

        @queue.handler("long")
        async def long(job: Job) -> str:
            runs.append(job.id)
            started.set()
            if block:
                await asyncio.sleep(3600)
            return "ok"

        return queue

    async def first() -> str:
        queue = build(block=True)
        async with queue:
            id = await queue.submit("long", None)
            await started.wait()
            job = await queue.get(id)
            assert job is not None
            assert job.status is Status.RUNNING
        return id

    async def second(id: str) -> None:
        queue = build(block=False)
        async with queue:
            assert (await settle(queue, id)).result == "ok"

    id = asyncio.run(first())
    asyncio.run(second(id))
    assert runs == [id, id]


def test_lists_unfinished_jobs(engine: AsyncEngine) -> None:
    queue = Queue(engine)
    gate = asyncio.Event()

    @queue.handler("wait")
    async def wait(job: Job) -> None:
        await gate.wait()

    @queue.handler("echo")
    async def echo(job: Job) -> object:
        return job.payload

    async def main() -> None:
        async with queue:
            first = await queue.submit("wait", {"n": 1})
            done = await queue.submit("echo", None)
            second = await queue.submit("wait", {"n": 2})
            await settle(queue, done)
            assert [(job.id, job.payload) for job in await queue.running()] == [(first, {"n": 1}), (second, {"n": 2})]
            gate.set()
            await settle(queue, second)
            await settle(queue, first)
            assert await queue.running() == []

    asyncio.run(main())


def test_rejects_submit_outside_lifespan_and_unknown_kind(engine: AsyncEngine) -> None:
    queue = Queue(engine)

    @queue.handler("echo")
    async def echo(job: Job) -> object:
        return job.payload

    async def main() -> None:
        with pytest.raises(RuntimeError):
            await queue.submit("echo", None)
        async with queue:
            with pytest.raises(KeyError):
                await queue.submit("nope", None)

    asyncio.run(main())


def test_closes_on_exit_and_reopens_on_enter(engine: AsyncEngine) -> None:
    queue = Queue(engine)

    @queue.handler("echo")
    async def echo(job: Job) -> object:
        return job.payload

    async def main() -> None:
        async with queue:
            id = await queue.submit("echo", 1)
            await settle(queue, id)
            with pytest.raises(RuntimeError):
                async with queue:
                    pass
        with pytest.raises(RuntimeError):
            await queue.get(id)
        async with queue:
            job = await queue.get(id)
            assert job is not None
            assert job.result == 1
            await settle(queue, await queue.submit("echo", 2))

    asyncio.run(main())


def test_limits_concurrency_per_kind_in_submission_order(engine: AsyncEngine) -> None:
    queue = Queue(engine)
    gate = asyncio.Event()
    active: list[int] = []
    order: list[int] = []
    peak = 0

    @queue.handler("limited", concurrency=2)
    async def limited(job: Job) -> None:
        nonlocal peak
        active.append(job.payload)
        order.append(job.payload)
        peak = max(peak, len(active))
        await gate.wait()
        active.remove(job.payload)

    @queue.handler("free")
    async def free(job: Job) -> object:
        return job.payload

    async def main() -> None:
        async with queue:
            ids = [await queue.submit("limited", n) for n in range(5)]
            await asyncio.sleep(0.05)
            assert order == [0, 1]
            assert (await settle(queue, await queue.submit("free", 1))).result == 1
            gate.set()
            for id in ids:
                await settle(queue, id)
        assert (peak, order) == (2, [0, 1, 2, 3, 4])

    asyncio.run(main())


def test_recovery_respects_concurrency(engine: AsyncEngine) -> None:
    active = 0
    peak = 0

    def build(block: bool) -> Queue:
        queue = Queue(engine)

        @queue.handler("long", concurrency=1 if not block else None)
        async def long(job: Job) -> None:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(3600 if block else 0.01)
            active -= 1

        return queue

    async def first() -> list[str]:
        queue = build(block=True)
        async with queue:
            ids = [await queue.submit("long", n) for n in range(3)]
            await asyncio.sleep(0)
        return ids

    async def second(ids: list[str]) -> None:
        nonlocal active, peak
        active, peak = 0, 0
        queue = build(block=False)
        async with queue:
            for id in ids:
                await settle(queue, id)
        assert peak == 1

    asyncio.run(second(asyncio.run(first())))


def test_rejects_concurrency_below_one(engine: AsyncEngine) -> None:
    with pytest.raises(ValueError, match="并发上限至少为 1"):
        Queue(engine).handler("bad", concurrency=0)


def test_retries_until_success(engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("errand.queue.backoff", lambda failures: 0)
    queue = Queue(engine)
    calls = 0

    @queue.handler("flaky", attempts=3)
    async def flaky(job: Job) -> int:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise RuntimeError(calls)
        return calls

    async def main() -> None:
        async with queue:
            job = await settle(queue, await queue.submit("flaky", None))
            assert (job.status, job.result, job.error) == (Status.DONE, 3, None)

    asyncio.run(main())


def test_fails_with_last_error_when_attempts_run_out(engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("errand.queue.backoff", lambda failures: 0)
    queue = Queue(engine)
    calls = 0

    @queue.handler("boom", attempts=3)
    async def boom(job: Job) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError(calls)

    async def main() -> None:
        async with queue:
            job = await settle(queue, await queue.submit("boom", None))
            assert (job.status, job.error) == (Status.FAILED, "RuntimeError: 3")
        assert calls == 3

    asyncio.run(main())


def test_backoff_releases_concurrency_slot(engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("errand.queue.backoff", lambda failures: 3600)
    queue = Queue(engine)

    @queue.handler("call", concurrency=1, attempts=2)
    async def call(job: Job) -> object:
        if job.payload == "down":
            raise RuntimeError("down")
        return job.payload

    async def main() -> None:
        async with queue:
            down = await queue.submit("call", "down")
            assert (await settle(queue, await queue.submit("call", "up"))).result == "up"
            job = await queue.get(down)
            assert job is not None
            assert job.status is Status.RUNNING

    asyncio.run(main())


def test_attempts_survive_restart(engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0
    second_failed = asyncio.Event()

    def backoff(failures: int) -> float:
        if failures < 2:
            return 0
        second_failed.set()
        return 3600

    monkeypatch.setattr("errand.queue.backoff", backoff)

    def build() -> Queue:
        queue = Queue(engine)

        @queue.handler("boom", attempts=3)
        async def boom(job: Job) -> None:
            nonlocal calls
            calls += 1
            raise RuntimeError(calls)

        return queue

    async def first() -> str:
        queue = build()
        async with queue:
            id = await queue.submit("boom", None)
            await second_failed.wait()
        return id

    async def second(id: str) -> None:
        queue = build()
        async with queue:
            assert (await settle(queue, id)).error == "RuntimeError: 3"

    asyncio.run(second(asyncio.run(first())))
    assert calls == 3


def test_interrupted_run_does_not_use_up_attempts(engine: AsyncEngine) -> None:
    started = asyncio.Event()

    def build(block: bool) -> Queue:
        queue = Queue(engine)

        @queue.handler("long")
        async def long(job: Job) -> str:
            started.set()
            if block:
                await asyncio.sleep(3600)
            return "ok"

        return queue

    async def first() -> str:
        queue = build(block=True)
        async with queue:
            id = await queue.submit("long", None)
            await started.wait()
        return id

    async def second(id: str) -> None:
        async with build(block=False) as queue:
            assert (await settle(queue, id)).result == "ok"

    asyncio.run(second(asyncio.run(first())))


def test_backoff_doubles_up_to_an_hour() -> None:
    from errand.queue import backoff

    assert [backoff(n) for n in (1, 2, 3, 12, 13, 100)] == [1, 2, 4, 2048, 3600, 3600]


def test_rejects_attempts_below_one(engine: AsyncEngine) -> None:
    with pytest.raises(ValueError, match="尝试次数至少为 1"):
        Queue(engine).handler("bad", attempts=0)


def test_takes_over_after_previous_process_exits(postgres_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("errand.queue.TAKEOVER_INTERVAL", 0.01)
    runs: list[tuple[str, str]] = []
    started = asyncio.Event()
    rerun = asyncio.Event()
    gate = asyncio.Event()

    def build(name: str) -> Queue:
        queue = Queue(create_async_engine(postgres_url, poolclass=NullPool))

        @queue.handler("long")
        async def long(job: Job) -> str:
            runs.append((name, job.payload))
            started.set()
            if (name, job.payload) == ("new", "left"):
                rerun.set()
            if name == "old":
                await asyncio.sleep(3600)
            await gate.wait()
            return name

        return queue

    async def main() -> None:
        old, new = build("old"), build("new")
        await old.__aenter__()
        left = await old.submit("long", "left")
        await started.wait()
        async with new:
            own = await new.submit("long", "own")
            await asyncio.sleep(0.1)
            assert runs == [("old", "left"), ("new", "own")]
            await old.__aexit__(None, None, None)
            async with asyncio.timeout(5):
                await rerun.wait()
            gate.set()
            assert (await settle(new, left)).result == "new"
            assert (await settle(new, own)).result == "new"
        assert runs == [("old", "left"), ("new", "own"), ("new", "left")]

    asyncio.run(main())


def test_releases_lock_on_exit_with_a_pooled_engine(postgres_url: str) -> None:
    async def main() -> None:
        pooled = create_async_engine(postgres_url)
        try:
            async with Queue(pooled):
                pass
            async with pooled.connect() as conn:
                held = await conn.scalar(text("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'"))
            assert held == 0
        finally:
            await pooled.dispose()

    asyncio.run(main())
