<p align="center">
  <img src="assets/icon.svg" alt="errand" width="128" height="128">
</p>

<h1 align="center">errand</h1>

<p align="center">Minimal durable task queue for Python.</p>

## Design

A job is a coroutine that leaves a record: found by name, written before it runs,
ending done or failed, and rerun from the start if it never ended. `errand`
remembers it; it does not schedule it.

`errand` is built around a small idea: work that was accepted should not disappear
when the process does. A job is written to your service's own database before it
starts, runs as a task on the event loop you already have, and runs again from the
beginning if the process stops first.

The runtime favors a short list of guarantees over a large feature surface. There
is no broker, no worker process, and no configuration. Capabilities are added when
a real workload needs them, and the code is refactored then, not prepared in advance.

- Small core. The only runtime dependency is SQLAlchemy, which the service already uses.
- Your database, one owner. Jobs live in an `errand_jobs` table in the database the
  service already has, SQLite or PostgreSQL, behind the service's own `AsyncEngine`.
  A process reruns the jobs another left unfinished only once it has taken over the
  database, so a rolling update never runs a job twice.
- At-least-once. Interrupted jobs rerun from the start once the next process takes over. Side effects
  a handler made before the interruption, such as a callback, happen again, so make
  them idempotent downstream, for example by keying them on the job id.
- Failure is a result. A raised exception ends the job as `failed` once the attempts its
  handler allows run out, one by default. A retry reruns the job from the start after
  waiting 1s, 2s, 4s and so on, at most an hour. The count of failed attempts survives
  restarts, and a rerun after an interruption does not use one up.
- JSON in, JSON out. Payloads and results are stored as JSON.
- Event loop only. Call the queue from the thread that runs the loop, and await it.
- Lifespan owns the queue. It is open only inside `async with queue`.

### Scope

`errand` is a durable task queue and nothing else. Its primitives are the ones task
queues broadly agree on: register a handler by name, enqueue durably, execute and
record the outcome, redeliver what never finished, inspect jobs, and start and stop
cleanly. It stays minimal and grows only with real need.

Every addition starts from a real need of a service, and the core takes the smallest
shape that meets it. A need is judged in this order:

1. If it is task queue design consensus, and the reason queues share it holds for
   errand, it goes into the core.
2. Otherwise, if the existing API or primitives can express it, the service composes
   it, as in [Composing primitives](#composing-primitives).
3. Otherwise, if only one service needs it, it stays in that service.
4. Otherwise, when several services share it, its leverage is weighed case by case,
   and it may go into the core.

Being composable is not a reason to reject a consensus primitive whose reason holds.
Per-kind concurrency limits can be written as a semaphore in each handler, but every
task queue offers them, and recovery is what releases a backlog all at once, so the
queue bounds it. Timeouts are consensus too, but other queues offer them because a
handler running in a worker process or thread cannot stop itself. A handler on the
event loop can, so timeouts are composed.

## API

| API | Purpose |
| --- | --- |
| `Queue(engine)` | Create a queue that keeps its jobs in the database behind a SQLAlchemy `AsyncEngine`, SQLite or PostgreSQL, opened on enter. |
| `queue.engine` | The engine the queue was created with. The service owns it and disposes of it. |
| `@queue.handler(kind, concurrency=None, attempts=1)` | Register an async handler for a kind of job. With a limit, at most that many jobs of the kind run at once and the rest wait in submission order. With more than one attempt, a failed job stays `running`, backs off without holding its slot, and runs again until it succeeds or the attempts run out. |
| `await queue.submit(kind, payload, session=None)` | Persist a job, start it, and return its id. With an `AsyncSession`, the job is written in that session's transaction and starts once it commits. |
| `await queue.get(id)` | Read a snapshot of a job, or `None`. |
| `await queue.running()` | List snapshots of unfinished jobs in submission order, including interrupted ones awaiting rerun. |
| `async with queue` | Create the table if missing and accept jobs on enter. Rerun interrupted jobs once the process takes over the database, at once or, on PostgreSQL, after the previous process exits. Cancel running jobs on exit. |
| `Job` | `id`, `kind`, `payload`, `status`, `result`, `error`, `created_at`, `finished_at`. Times are UTC. |
| `Status` | `running`, `done`, `failed`. |

## Usage

### Submitting jobs

```python
import asyncio

from errand import Job, Queue, Status
from sqlalchemy.ext.asyncio import create_async_engine

queue = Queue(create_async_engine("sqlite+aiosqlite:///app.db"))


@queue.handler("greet")
async def greet(job: Job) -> str:
    return f"hello {job.payload['name']}"


async def main() -> None:
    async with queue:
        id = await queue.submit("greet", {"name": "errand"})
        await asyncio.sleep(0.1)

        job = await queue.get(id)

        assert job.status is Status.DONE
        assert job.result == "hello errand"


asyncio.run(main())
```

### Failures

```python
import asyncio

from errand import Job, Queue, Status
from sqlalchemy.ext.asyncio import create_async_engine

queue = Queue(create_async_engine("sqlite+aiosqlite:///app.db"))


@queue.handler("divide")
async def divide(job: Job) -> float:
    return job.payload["a"] / job.payload["b"]


async def main() -> None:
    async with queue:
        id = await queue.submit("divide", {"a": 1, "b": 0})
        await asyncio.sleep(0.1)

        job = await queue.get(id)

        assert job.status is Status.FAILED
        assert job.error == "ZeroDivisionError: division by zero"


asyncio.run(main())
```

### Retries

A retry reruns the whole job, so give a side effect that needs retrying, such as a
callback, its own kind, and submit it from the handler that produced the result. A
failed callback then does not redo the work before it, and one that never got through
stays in the database as a `failed` job.

```python
import asyncio

from errand import Job, Queue, Status
from sqlalchemy.ext.asyncio import create_async_engine

queue = Queue(create_async_engine("sqlite+aiosqlite:///app.db"))
calls = 0


@queue.handler("notify", attempts=3)
async def notify(job: Job) -> None:
    global calls
    calls += 1
    if calls == 1:
        raise ConnectionError("peer is restarting")


async def main() -> None:
    async with queue:
        id = await queue.submit("notify", {"answer": 42})
        await asyncio.sleep(1.1)

        job = await queue.get(id)

        assert job.status is Status.DONE
        assert calls == 2


asyncio.run(main())
```

### Fallbacks

```python
import asyncio

from errand import Job, Queue, Status
from sqlalchemy.ext.asyncio import create_async_engine

queue = Queue(create_async_engine("sqlite+aiosqlite:///app.db"))


@queue.handler("divide")
async def divide(job: Job) -> float | None:
    try:
        return job.payload["a"] / job.payload["b"]
    except ZeroDivisionError:
        return None


async def main() -> None:
    async with queue:
        id = await queue.submit("divide", {"a": 1, "b": 0})
        await asyncio.sleep(0.1)

        job = await queue.get(id)

        assert job.status is Status.DONE
        assert job.result is None


asyncio.run(main())
```

### Submitting in a transaction

Pass the service's own `AsyncSession` to write a job together with the business rows
that refer to it. The job starts only after the outermost transaction commits, so its
handler always finds those rows, and a rollback, including one to a savepoint, leaves
no job behind.

```python
import asyncio

from errand import Job, Queue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

engine = create_async_engine("sqlite+aiosqlite:///app.db")
queue = Queue(engine)


@queue.handler("analyze")
async def analyze(job: Job) -> None:
    async with AsyncSession(engine) as session, session.begin():
        await session.execute(
            text("UPDATE tickets SET result = 'ok' WHERE id = :id AND job_id = :job_id"),
            {"id": job.payload["ticket"], "job_id": job.id},
        )


async def main() -> None:
    async with engine.begin() as conn:
        await conn.execute(text("CREATE TABLE tickets (id INTEGER, job_id TEXT, result TEXT)"))

    async with queue:
        async with AsyncSession(engine) as session, session.begin():
            id = await queue.submit("analyze", {"ticket": 1}, session=session)
            await session.execute(text("INSERT INTO tickets VALUES (1, :id, NULL)"), {"id": id})
        await asyncio.sleep(0.1)

        async with AsyncSession(engine) as session:
            assert await session.scalar(text("SELECT result FROM tickets")) == "ok"


asyncio.run(main())
```

The session must connect to the queue's database, and the service commits it. Until
then `queue.get(id)` returns `None`. The job is written when the session flushes, so a
payload that is not JSON fails there rather than in `submit`.

### Composing primitives

Requirements of one service are built from the primitives. This reuses an unfinished
job for an identical request instead of starting another. What counts as identical
is the service's decision.

```python
import asyncio

from errand import Job, Queue
from sqlalchemy.ext.asyncio import create_async_engine

queue = Queue(create_async_engine("sqlite+aiosqlite:///app.db"))


@queue.handler("summarize")
async def summarize(job: Job) -> str:
    await asyncio.sleep(1)
    return job.payload["text"][:10]


async def submit_once(payload: dict) -> str:
    for job in await queue.running():
        if job.kind == "summarize" and job.payload == payload:
            return job.id
    return await queue.submit("summarize", payload)


async def main() -> None:
    async with queue:
        first = await submit_once({"text": "a long document"})
        second = await submit_once({"text": "a long document"})

        assert first == second


asyncio.run(main())
```

A timeout is composed the same way. The handler bounds itself with `asyncio.timeout`,
and the `TimeoutError` it raises is an ordinary failure, so `attempts` and the backoff
apply to it, and the limit covers each attempt.

```python
import asyncio

from errand import Job, Queue, Status
from sqlalchemy.ext.asyncio import create_async_engine

queue = Queue(create_async_engine("sqlite+aiosqlite:///app.db"))


@queue.handler("summarize")
async def summarize(job: Job) -> str:
    async with asyncio.timeout(0.1):
        await asyncio.sleep(3600)
        return job.payload["text"][:10]


async def main() -> None:
    async with queue:
        id = await queue.submit("summarize", {"text": "a long document"})
        await asyncio.sleep(0.2)

        assert (await queue.get(id)).status is Status.FAILED


asyncio.run(main())
```

### Recovery

```python
import asyncio

from errand import Job, Queue, Status
from sqlalchemy.ext.asyncio import create_async_engine


async def crash() -> str:
    queue = Queue(create_async_engine("sqlite+aiosqlite:///app.db"))

    @queue.handler("work")
    async def work(job: Job) -> None:
        await asyncio.sleep(3600)

    async with queue:
        id = await queue.submit("work", None)
        await asyncio.sleep(0.1)

        assert (await queue.get(id)).status is Status.RUNNING

    return id


async def restart(id: str) -> None:
    queue = Queue(create_async_engine("sqlite+aiosqlite:///app.db"))

    @queue.handler("work")
    async def work(job: Job) -> str:
        return "finished"

    async with queue:
        await asyncio.sleep(0.1)

        assert (await queue.get(id)).result == "finished"


asyncio.run(restart(asyncio.run(crash())))
```

### Web services

```python
from contextlib import asynccontextmanager

from errand import Job, Queue
from fastapi import FastAPI, HTTPException
from sqlalchemy.ext.asyncio import create_async_engine

engine = create_async_engine("postgresql+asyncpg://app@db/app")
queue = Queue(engine)


@queue.handler("summarize")
async def summarize(job: Job) -> str:
    return await llm(job.payload["text"])


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with queue:
        yield
    await engine.dispose()


app = FastAPI(lifespan=lifespan)


@app.post("/tasks")
async def create(text: str) -> str:
    return await queue.submit("summarize", {"text": text})


@app.get("/tasks/{id}")
async def read(id: str) -> Job:
    job = await queue.get(id)
    if job is None:
        raise HTTPException(404)
    return job
```

### Databases

The queue lives in the service's database and shares its connection pool. Hand it the
engine the service already has; switching from SQLite to PostgreSQL is a new engine and
no other change. The driver is the service's choice, such as `aiosqlite`, `asyncpg` or
`psycopg`.

- Table. On enter, `errand` creates `errand_jobs` if it is missing. It is not part of
  the service's migrations, so leave it out of Alembic autogenerate:

  ```python
  def include_object(object, name, type_, reflected, compare_to):
      return not (type_ == "table" and name.startswith("errand_"))
  ```

- Takeover. Unfinished jobs are rerun only when no other process can still be running
  them. On PostgreSQL a process takes over the database by holding a session-level
  advisory lock, on a connection of its own from the pool, and pg releases it when that
  connection closes, even on a crash. A process that starts while the previous one is
  still alive, as in a rolling update, accepts and runs new jobs at once, waits for the
  lock in the background, and reruns unfinished jobs from the previous process once
  it acquires the lock. During the overlap each process applies the concurrency
  limits on its own.
- At most two processes. A takeover reruns every unfinished job that is not its own, so
  at most an old and a new process may overlap. More replicas would need jobs owned one
  by one, which `errand` does not have.
- Session pooling. The lock lives in a session, so connect directly or through a
  session-mode pooler, not a transaction-mode one such as PgBouncer in that mode.
- SQLite. A process takes over on enter, so run one process per file.
- Upgrading from 0.5. Stop the service and run `uv run scripts/adopt_jobs.py errand.db`
  from a checkout of this repository once. It moves the `jobs` table of the old file into
  `errand_jobs`. Then point an engine at the file, for example
  `sqlite+aiosqlite:///errand.db`. The queue itself does not read the old table.

## Roadmap

Added when a real workload needs them, not before.

Execution:

- a file lock that enforces one process per SQLite database

Submission:

- idempotent ids
- delayed jobs
- submission from other threads

Storage:

- retention of finished jobs
