import asyncio
import logging
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime
from typing import Any, Self
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncEngine

from errand.job import Handler, Job
from errand.store import Store

logger = logging.getLogger("errand")

TAKEOVER_INTERVAL = 1
"""没能接管时重试的间隔秒数"""


def backoff(failures: int) -> float:
    """累计失败 n 次后重试前等待的秒数, 从 1 秒起逐次翻倍, 最长 1 小时"""

    return min(2 ** (failures - 1), 3600)


class Queue:
    """单进程内的持久化异步任务队列

    提交即落盘并立刻起跑, 进程重启后未办完的差事从头重跑, 处理函数需要容忍重跑.
    差事记录在服务自己的库里的 errand_jobs 表, 随 async with 打开和关闭, 提交与查询都要在其中进行.
    重跑发生在接管时: 打开后立即可以提交, 等上一个进程退出, 接管了库, 才重跑它留下的差事,
    所以同一时刻最多容许一个旧进程和一个新进程. 只能在事件循环所在线程使用

    参数
    - engine: 服务自己的 SQLAlchemy 异步 engine, 支持 SQLite 和 PostgreSQL, 由服务负责释放
    """

    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        self._store: Store | None = None
        self._handlers: dict[str, Handler] = {}
        self._concurrency: dict[str, int] = {}
        self._attempts: dict[str, int] = {}
        self._slots: dict[str, asyncio.Semaphore] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._mine: set[str] | None = None
        """接管前本进程提交的差事, 接管时不重跑它们, 不在等待接管时为空"""
        self._open = False

    def handler(self, kind: str, concurrency: int | None = None, attempts: int = 1) -> Callable[[Handler], Handler]:
        """注册一种差事的处理函数, 抛出异常即失败, 返回值按 JSON 保存为结果

        参数
        - kind: 差事类型
        - concurrency: 同类型最多同时办理的件数, 超出的保持 running 按提交顺序等待, 为空时不限制
        - attempts: 总尝试次数, 含第一次, 还有剩余时失败后保持 running, 退避后从头重跑,
          重启后的重跑不计入次数
        """

        if concurrency is not None and concurrency < 1:
            raise ValueError(f"并发上限至少为 1: {concurrency}")

        if attempts < 1:
            raise ValueError(f"尝试次数至少为 1: {attempts}")

        def register(handler: Handler) -> Handler:
            self._handlers[kind] = handler
            self._attempts[kind] = attempts
            if concurrency is None:
                self._concurrency.pop(kind, None)
            else:
                self._concurrency[kind] = concurrency
            return handler

        return register

    async def submit(self, kind: str, payload: Any) -> str:
        """提交一件差事并返回它的标识

        参数
        - kind: 已注册的差事类型
        - payload: 可 JSON 序列化的输入
        """

        if not self._open:
            raise RuntimeError("队列未启动")
        if kind not in self._handlers:
            raise KeyError(f"未注册的差事类型: {kind}")
        job = Job(uuid4().hex, kind, payload, created_at=datetime.now(UTC))
        if self._mine is not None:
            self._mine.add(job.id)
        await self._connected().insert(job)
        self._start(job)
        return job.id

    async def get(self, id: str) -> Job | None:
        """查询一件差事的当前快照"""

        return await self._connected().get(id)

    async def running(self) -> list[Job]:
        """未到终态的差事快照, 按提交顺序

        包括被中断后等待下次启动重跑的差事, 不保证每件都正在执行
        """

        return await self._connected().running()

    async def __aenter__(self) -> Self:
        """准备好表结构并开放提交, 能接管就立即重跑未办完的差事, 否则在后台等到接管再重跑"""

        if self._store is not None:
            raise RuntimeError("队列已启动")
        store = await Store.open(self.engine)
        try:
            taken = await store.take()
            interrupted = await store.running() if taken else []
        except BaseException:
            await store.close()
            raise
        self._store = store
        self._slots = {kind: asyncio.Semaphore(limit) for kind, limit in self._concurrency.items()}
        self._open = True
        for job in interrupted:
            self._start(job)
        if not taken:
            logger.info("库正被其他进程使用, 等它退出后接管未办完的差事")
            self._mine = set()
            self._spawn(self._take_over(), "errand-takeover")
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        """取消在办的差事, 这些差事保持 running 状态等待下次启动重跑"""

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
        """当前打开的存储, 不在 async with 中时报错"""

        if self._store is None:
            raise RuntimeError("队列未启动")
        return self._store

    def _start(self, job: Job) -> None:
        self._spawn(self._run(job), f"errand-{job.kind}-{job.id}")

    def _spawn(self, coroutine: Coroutine[Any, Any, None], name: str) -> None:
        """起一个随队列关闭而取消的任务"""

        task = asyncio.create_task(coroutine, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _take_over(self) -> None:
        """等占着库的进程退出, 接管后重跑它留下的差事, 跳过本进程提交的"""

        store = self._connected()
        try:
            while True:
                if await store.take():
                    break
                await asyncio.sleep(TAKEOVER_INTERVAL)
            interrupted = await store.running()
        except Exception:
            logger.exception("接管失败, 未办完的差事要等下次启动才会重跑")
            return
        mine, self._mine = self._mine or set(), None
        logger.info("已接管, 重跑未办完的差事")
        for job in interrupted:
            if job.id not in mine:
                self._start(job)

    async def _run(self, job: Job) -> None:
        """办理一件差事并落下结果, 失败且还有剩余次数时退避重试, 退避期间不占并发名额"""

        handler = self._handlers[job.kind]
        slot = self._slots.get(job.kind)
        while True:
            try:
                if slot is None:
                    result = await handler(job)
                else:
                    async with slot:
                        result = await handler(job)
                await self._connected().finish(job.id, result)
                return
            except Exception as error:
                failures = await self._connected().count_failure(job.id)
                if failures >= self._attempts[job.kind]:
                    logger.exception("差事失败: id=%s kind=%s failures=%d", job.id, job.kind, failures)
                    await self._connected().fail(job.id, f"{type(error).__name__}: {error}")
                    return
                logger.warning("差事失败, 稍后重试: id=%s kind=%s failures=%d", job.id, job.kind, failures, exc_info=True)
            await asyncio.sleep(backoff(failures))
