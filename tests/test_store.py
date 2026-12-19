import asyncio
from collections.abc import Awaitable, Callable

from sqlalchemy.ext.asyncio import AsyncEngine

from errand import Job, Status
from errand.store import Store


def run(engine: AsyncEngine, body: Callable[[Store], Awaitable[None]]) -> None:
    """打开一次存储, 执行完毕后关闭, 每次调用相当于一次进程生命周期"""

    async def main() -> None:
        store = await Store.open(engine)
        try:
            await body(store)
        finally:
            await store.close()

    asyncio.run(main())


def test_round_trips_a_job(engine: AsyncEngine) -> None:
    async def body(store: Store) -> None:
        await store.insert(Job("a", "echo", {"text": "你好", "n": [1, 2.5, None, True]}))

        assert await store.get("a") == Job("a", "echo", {"text": "你好", "n": [1, 2.5, None, True]})
        assert await store.get("missing") is None

    run(engine, body)


def test_running_lists_unfinished_in_submission_order(engine: AsyncEngine) -> None:
    async def body(store: Store) -> None:
        for id in ("c", "a", "b"):
            await store.insert(Job(id, "echo", None))
        await store.finish("a", [1, 2])
        await store.fail("b", "RuntimeError: boom")

        assert [job.id for job in await store.running()] == ["c"]
        a, b = await store.get("a"), await store.get("b")
        assert a is not None
        assert b is not None
        assert (a.status, a.result, a.error) == (Status.DONE, [1, 2], None)
        assert (b.status, b.result, b.error) == (Status.FAILED, None, "RuntimeError: boom")
        assert a.finished_at is not None
        assert b.finished_at is not None

    run(engine, body)


def test_persists_across_lifespans(engine: AsyncEngine) -> None:
    async def write(store: Store) -> None:
        await store.insert(Job("a", "echo", 1))

    async def read(store: Store) -> None:
        assert await store.get("a") == Job("a", "echo", 1)

    run(engine, write)
    run(engine, read)


def test_counts_failures_across_lifespans(engine: AsyncEngine) -> None:
    async def first(store: Store) -> None:
        await store.insert(Job("a", "echo", 1))
        assert await store.count_failure("a") == 1

    async def second(store: Store) -> None:
        assert await store.count_failure("a") == 2

    run(engine, first)
    run(engine, second)
