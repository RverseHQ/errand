import asyncio
import logging
from collections.abc import Callable, Coroutine
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Self
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from errand.job import Handler, Job
from errand.store import Store

logger = logging.getLogger("errand")


def backoff(failures: int) -> float:
    """累计失败 n 次后, 重试前等待的秒数"""

    return min(2 ** (failures - 1), 3600)


@dataclass(frozen=True, slots=True)
class Kind:
    """一种差事的办理方式"""

    handler: Handler
    concurrency: int | None
    attempts: int


class Queue:
    """单进程内的持久化异步任务队列

    提交即落盘并立刻起跑, 进程重启后未办完的差事从头重跑, 处理函数需要容忍重跑.
    PostgreSQL 上要等上一个进程退出, 接管了库才重跑, 所以最多容许新旧两个进程并存.
    只能在 async with 中, 在事件循环所在线程使用

    参数
    - engine: 服务自己的 SQLAlchemy 异步 engine, 支持 SQLite 和 PostgreSQL, 由服务负责释放
    """

    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        self._store: Store | None = None
        self._kinds: dict[str, Kind] = {}
        self._slots: dict[str, asyncio.Semaphore] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._mine: set[str] | None = None
        """等待接管期间本进程提交的差事, 接管时不重跑它们"""
        self._open = False

    def handler(self, kind: str, concurrency: int | None = None, attempts: int = 1) -> Callable[[Handler], Handler]:
        """注册一种差事的处理函数, 抛出异常即失败, 返回值按 JSON 保存为结果

        参数
        - kind: 差事类型
        - concurrency: 同类型最多同时办理的件数, 超出的按提交顺序等待, 为空时不限制
        - attempts: 总尝试次数, 含第一次, 失败后退避再从头重跑, 重启后的重跑不计入
        """

        if concurrency is not None and concurrency < 1:
            raise ValueError(f"并发上限至少为 1: {concurrency}")

        if attempts < 1:
            raise ValueError(f"尝试次数至少为 1: {attempts}")

        def register(handler: Handler) -> Handler:
            self._kinds[kind] = Kind(handler, concurrency, attempts)
            return handler

        return register

    async def submit(self, kind: str, payload: Any, session: AsyncSession | None = None) -> str:
        """提交一件差事并返回它的标识

        参数
        - kind: 已注册的差事类型
        - payload: 可 JSON 序列化的输入
        - session: 连着同一个库的业务会话, 差事写进它的事务, 提交后才起跑, 回滚则不存在, 为空时立刻落盘起跑
        """

        if not self._open:
            raise RuntimeError("队列未启动")

        if kind not in self._kinds:
            raise KeyError(f"未注册的差事类型: {kind}")

        job = Job(uuid4().hex, kind, payload, created_at=datetime.now(UTC))
        if self._mine is not None:
            self._mine.add(job.id)

        if session is None:
            await self._connected().insert(job)
            self._start(job)
        else:
            self._connected().insert_in(session, job, on_commit=self._start_committed)

        return job.id

    async def get(self, id: str) -> Job | None:
        """查询一件差事的当前快照"""

        return await self._connected().get(id)

    async def running(self) -> list[Job]:
        """未到终态的差事快照, 按提交顺序, 其中排队和等待重跑的并未在执行"""

        return await self._connected().running()

    async def __aenter__(self) -> Self:
        if self._store is not None:
            raise RuntimeError("队列已启动")

        store = await Store.open(self.engine)
        self._store = store
        self._slots = {
            name: asyncio.Semaphore(kind.concurrency) for name, kind in self._kinds.items() if kind.concurrency is not None
        }

        try:
            if await store.try_take():
                await self._recover()
            else:
                self._wait_for_takeover()
        except BaseException:
            self._store = None
            await store.close()
            raise

        self._open = True
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        """取消在办的差事, 它们保持 running, 等下次启动重跑"""

        self._open = False
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            store, self._store, self._mine = self._connected(), None, None
            await store.close()

    def _connected(self) -> Store:
        if self._store is None:
            raise RuntimeError("队列未启动")
        return self._store

    def _start_committed(self, job: Job) -> None:
        """业务事务提交时队列可能已关闭, 那就留给下次启动"""

        if self._open:
            self._start(job)

    def _start(self, job: Job) -> None:
        self._spawn(self._run(job), f"errand-{job.kind}-{job.id}")

    def _spawn(self, coroutine: Coroutine[Any, Any, None], name: str) -> None:
        """起一个随队列关闭而取消的任务"""

        task = asyncio.create_task(coroutine, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _recover(self) -> None:
        """接管后重跑其他进程留下的差事"""

        interrupted = await self._connected().running()
        mine, self._mine = self._mine or set(), None
        for job in interrupted:
            if job.id not in mine:
                self._start(job)

    def _wait_for_takeover(self) -> None:
        """在后台等到接管, 期间提交的差事记下来, 接管时不重跑"""

        logger.info("库正被其他进程使用, 等它退出后接管未办完的差事")
        self._mine = set()
        self._spawn(self._take_over(), "errand-takeover")

    async def _take_over(self) -> None:
        try:
            await self._connected().take()
            await self._recover()
        except Exception:
            logger.exception("接管失败, 未办完的差事要等下次启动才会重跑")
            self._mine = None
            return
        logger.info("已接管, 重跑未办完的差事")

    async def _run(self, job: Job) -> None:
        """办理一件差事直到终态, 退避期间不占并发名额"""

        attempts = self._kinds[job.kind].attempts
        while True:
            try:
                await self._attempt(job)
                return
            except Exception as error:
                failures = await self._connected().count_failure(job.id)
                if failures >= attempts:
                    await self._give_up(job, error, failures)
                    return

                logger.warning("差事失败, 稍后重试: id=%s kind=%s failures=%d", job.id, job.kind, failures, exc_info=True)
            await asyncio.sleep(backoff(failures))

    async def _attempt(self, job: Job) -> None:
        """办理一次并落下结果"""

        async with self._slots.get(job.kind) or nullcontext():
            result = await self._kinds[job.kind].handler(job)
        await self._connected().finish(job.id, result)

    async def _give_up(self, job: Job, error: Exception, failures: int) -> None:
        logger.error("差事失败: id=%s kind=%s failures=%d", job.id, job.kind, failures, exc_info=error)
        await self._connected().fail(job.id, f"{type(error).__name__}: {error}")
