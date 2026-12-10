from __future__ import annotations

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from typing import Any, Callable

import anyio

from .config import resolve_target
from .models import DbError, Session, Statement, Target
from .policy import atomic_tables, query_sql, single_sql


class _Operation:
    def __init__(self):
        self.reason: str | None = None
        self.session: Session | None = None
        self.lock = threading.Lock()

    def attach(self, session: Session) -> None:
        with self.lock:
            self.session = session

    def detach(self) -> None:
        with self.lock:
            self.session = None

    def cancel(self, reason: str) -> None:
        with self.lock:
            if self.reason is not None:
                return
            self.reason = reason
            session = self.session
        if session is not None:
            def stop():
                with suppress(Exception):
                    session.cancel()

            threading.Thread(target=stop, name="mcp-db-cancel", daemon=True).start()

    def check(self) -> None:
        if self.reason is not None:
            raise DbError(
                "数据库请求超时" if self.reason == "timeout" else "数据库请求已取消",
                code=self.reason,
            )


def _open(target: Target, readonly: bool, timeout: int, database: str | None) -> Session:
    if target.engine == "dm":
        from .adapters.dm import open_session
    else:
        from .adapters.dbapi import open_session
    return open_session(target, readonly=readonly, timeout=timeout, database=database)


def _message(exc: Exception, target: Target) -> str:
    text = str(exc)
    with suppress(Exception):
        password = target.read_password()
        if password:
            text = text.replace(password, "[已隐藏]")
    return text[:1200]


class Runtime:
    def __init__(
        self,
        engine: str,
        targets: dict[str, Target],
        *,
        opener: Callable[..., Session] | None = None,
    ):
        self.engine = engine
        self.targets = targets
        self._open = opener or _open
        self._executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="mcp-db")
        self._slots = asyncio.Semaphore(4)
        self._active: set[_Operation] = set()

    async def invoke(self, action: str, **values: Any) -> dict[str, Any]:
        async with self._slots:
            operation = _Operation()
            self._active.add(operation)
            future = asyncio.get_running_loop().run_in_executor(
                self._executor, self._work, operation, action, values
            )
            try:
                return await asyncio.shield(future)
            except asyncio.CancelledError:
                operation.cancel("cancelled")
                # MCP 使用 AnyIO 取消域，清理等待必须屏蔽重复取消。
                with anyio.CancelScope(shield=True):
                    with suppress(Exception):
                        await asyncio.shield(future)
                raise
            finally:
                self._active.discard(operation)

    async def aclose(self) -> None:
        for operation in tuple(self._active):
            operation.cancel("shutdown")
        with anyio.CancelScope(shield=True):
            await asyncio.to_thread(self._executor.shutdown, wait=True, cancel_futures=True)

    def _work(self, operation: _Operation, action: str, values: dict[str, Any]) -> dict[str, Any]:
        target = resolve_target(self.targets, values.get("connection"))
        limit = values.get("limit", 100)
        timeout = values.get("timeout_seconds")
        if timeout is None:
            timeout = target.statement_timeout
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 1000:
            raise DbError("limit必须为1到1000", code="invalid_limit")
        if not isinstance(timeout, int) or isinstance(timeout, bool) or not 1 <= timeout <= 120:
            raise DbError("timeout_seconds必须为1到120", code="invalid_timeout")
        readonly = action != "execute"
        atomic = False
        tables = ()
        statements: tuple[Statement, ...] = ()
        sql = values.get("sql")
        params = tuple(values.get("params") or ())
        if action == "query":
            sql = query_sql(sql, self.engine, limit, params)
        elif action == "execute":
            batch = values.get("statements")
            if (sql is None) == (batch is None):
                raise DbError("sql与statements必须二选一", code="invalid_request")
            if batch is not None:
                if values.get("params") is not None or not batch:
                    raise DbError("原子批次需非空，每条SQL分别提供params", code="invalid_request")
                statements = tuple(
                    Statement(item["sql"], tuple(item.get("params") or ())) for item in batch
                )
                tables = atomic_tables(statements, self.engine)
                atomic = True
            else:
                single_sql(sql, self.engine)
        session = None
        timer = None
        result = None
        error = None
        started = False
        committing = False
        outcome = "not_started"
        try:
            operation.check()
            session = self._open(target, readonly, timeout, values.get("database"))
            operation.attach(session)
            timer = threading.Timer(timeout, operation.cancel, args=("timeout",))
            timer.daemon = True
            timer.start()
            operation.check()
            if atomic:
                session.ensure_atomic(tables)
                results = []
                for statement in statements:
                    operation.check()
                    started = True
                    results.append(session.execute(statement.sql, statement.params, limit))
                result = {
                    "columns": [], "rows": [], "row_count": 0, "truncated": False,
                    "statements": results,
                    "affected_rows": sum(row.get("affected_rows", 0) for row in results),
                }
            elif action in {"query", "execute"}:
                started = True
                method = session.query if readonly else session.execute
                result = method(sql, params, limit)
            else:
                result = session.metadata(
                    action,
                    database=values.get("database"),
                    schema=values.get("schema"),
                    table=values.get("table"),
                    limit=limit,
                )
            operation.check()
            if readonly:
                session.rollback()
                outcome = "read_only"
            else:
                committing = True
                session.commit()
                outcome = "committed"
        except Exception as exc:
            rolled_back = False
            if session is not None:
                with suppress(Exception):
                    session.rollback()
                    rolled_back = True
            if committing:
                outcome = "unknown"
            elif readonly:
                outcome = "read_only" if session is not None else "not_started"
            elif atomic and started and rolled_back:
                outcome = "rolled_back"
            elif started:
                outcome = "unknown"
            else:
                outcome = "not_started"
            native_timeout = any(
                word in str(exc).lower()
                for word in ("statement timeout", "timed out", "timeout", "超时")
            )
            code = operation.reason or (
                "timeout" if native_timeout else getattr(exc, "code", "database_error")
            )
            message = _message(exc, target)
            if operation.reason == "timeout":
                message = "数据库请求超时，已尝试取消并释放连接"
            error = DbError(message, code=code, outcome=outcome)
        finally:
            if timer is not None:
                timer.cancel()
            operation.detach()
            if session is not None:
                try:
                    session.close()
                except Exception as exc:
                    if error is None:
                        error = DbError(
                            f"SQL结果为{outcome}，连接关闭失败：{_message(exc, target)}",
                            code="cleanup_failed",
                            outcome=outcome,
                        )
        if error is not None:
            raise error
        return {
            "success": True,
            "engine": self.engine,
            "connection": target.name,
            "database": values.get("database") or target.database,
            "outcome": outcome,
            "atomic": atomic,
            **result,
        }
