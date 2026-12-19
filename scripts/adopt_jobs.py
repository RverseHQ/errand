"""把 0.5 及更早版本 SQLite 文件里的 jobs 表迁入 errand_jobs

升级前停掉服务, 对旧文件执行一次, 之后再让新版本的服务指向它:

    uv run scripts/adopt_jobs.py errand.db
"""

import sys
from pathlib import Path

from sqlalchemy import create_engine, inspect, text

from errand.store import metadata


def adopt(path: Path) -> int:
    """迁入旧表并删掉它, 保留提交顺序, 返回迁入的件数

    在一个事务里完成, 中途失败时旧表原样保留, 可以重新执行, 已经迁完的文件再执行时什么都不做

    参数
    - path: 0.5 及更早版本的 SQLite 文件
    """

    if not path.is_file():
        raise SystemExit(f"文件不存在: {path}")

    engine = create_engine(f"sqlite:///{path}")
    with engine.begin() as conn:
        inspector = inspect(conn)
        if "jobs" not in inspector.get_table_names():
            return 0
        columns = {column["name"] for column in inspector.get_columns("jobs")}
        if not {"id", "kind", "payload", "status", "result", "error"} <= columns:
            raise SystemExit("jobs 表不是 errand 的, 未做改动")

        metadata.create_all(conn)
        created_at = "created_at" if "created_at" in columns else "NULL"
        finished_at = "finished_at" if "finished_at" in columns else "NULL"
        failures = "failures" if "failures" in columns else "0"
        copied = conn.execute(
            text(
                "INSERT INTO errand_jobs (id, kind, payload, status, result, error, created_at, finished_at, failures)"
                f" SELECT id, kind, payload, status, result, error, {created_at}, {finished_at}, {failures}"
                " FROM jobs ORDER BY rowid"
            )
        ).rowcount
        conn.execute(text("DROP TABLE jobs"))
    engine.dispose()
    return copied


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("用法: uv run scripts/adopt_jobs.py <SQLite 文件>")
    print(f"已迁入 {adopt(Path(sys.argv[1]))} 件差事")
