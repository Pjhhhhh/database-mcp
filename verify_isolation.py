#!/usr/bin/env python3
"""@author Pjh
以真实 stdio MCP 验证慢查询期间协议响应、取消与超时后的连接释放及四入口进程隔离。
只提交只读 SQL；数据库探测只记录本测试随机标记对应的会话编号与计数。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
import uuid
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from mcp import ClientSession, StdioServerParameters, types
from mcp.client.stdio import stdio_client

from local_db_mcp.config import DEFAULT_CONFIG, load_targets
from local_db_mcp.models import Target

ROOT = Path(__file__).resolve().parent
CONNECTIONS = {"dm": "dm8-local", "mysql": "mysql-local",
               "opengauss": "opengauss-local", "postgresql": "postgresql-local"}
RESPONSE_DEADLINE = 10
RELEASE_DEADLINE = 12


class _ObservedSend:
    """@author Pjh
    记录实际送入 stdio transport 的方法与编号，用真实 tools/call ID 发送取消通知。
    """

    def __init__(self, stream: Any, trace: dict[str, Any]):
        """@author Pjh 保留底层流及本测试请求的编号，不记录无关 SQL。"""
        self._stream = stream
        self._trace = trace
        self.request_ids: dict[str, int | str] = {}

    async def send(self, message: Any) -> None:
        """@author Pjh 仅在底层流接受消息后记录通知或请求，避免把本地取消视为已发送。"""
        await self._stream.send(message)
        root = message.message.root
        if isinstance(root, types.JSONRPCRequest):
            event: dict[str, Any] = {"method": root.method, "request_id": root.id}
            if root.method == "tools/call":
                params = root.params or {}
                event["tool"] = params.get("name")
                sql = params.get("arguments", {}).get("sql", "")
                for marker in self._trace["markers"]:
                    if marker in sql:
                        self.request_ids[marker] = root.id
                        event["marker"] = marker
            self._trace["protocol_sent"].append(event)
        elif isinstance(root, types.JSONRPCNotification):
            event = {"method": root.method}
            if root.method == "notifications/cancelled":
                event["request_id"] = (root.params or {}).get("requestId")
            self._trace["protocol_sent"].append(event)

    async def __aenter__(self) -> "_ObservedSend":
        """@author Pjh 由 SDK 在自身 receive loop 中拥有底层发送流的上下文。"""
        await self._stream.__aenter__()
        return self

    async def __aexit__(self, *args: Any) -> Any:
        """@author Pjh 随 SDK 退出释放底层发送流。"""
        return await self._stream.__aexit__(*args)

    def __getattr__(self, name: str) -> Any:
        """@author Pjh 保留 SDK 对原始发送流的其它既有操作。"""
        return getattr(self._stream, name)


@dataclass
class _Entry:
    """@author Pjh 一个独立任务拥有一个 stdio 进程上下文，允许任意入口单独退出。"""

    engine: str
    trace: dict[str, Any]
    ready: asyncio.Future = field(default_factory=lambda: asyncio.get_running_loop().create_future())
    stop: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task | None = None
    session: ClientSession | None = None
    writer: _ObservedSend | None = None


def _check(trace: dict[str, Any], name: str, condition: bool) -> None:
    """@author Pjh 保存可重复核验的布尔断言，失败立即进入本轮清理。"""
    trace["checks"].append({"name": name, "passed": bool(condition)})
    if not condition:
        raise AssertionError(name)


async def _serve(entry: _Entry, args: argparse.Namespace) -> None:
    """@author Pjh
    在同一个拥有者任务中进入及退出 SDK 上下文，避免跨入口退出 AnyIO cancel scope。
    """
    base = ROOT
    params = StdioServerParameters(
        command=str(base / ".venv/bin/python"),
        args=[str(base / "server.py"), "--engine", entry.engine, "--config", str(args.config)],
        cwd=str(base),
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1",
             "TMPDIR": str(args.tmp), "TMP": str(args.tmp), "TEMP": str(args.tmp)},
    )
    try:
        with (args.out / f"{entry.engine}-stderr.log").open("w", encoding="utf-8") as log:
            async with stdio_client(params, errlog=log) as (read, write):
                entry.writer = _ObservedSend(write, entry.trace)
                async with ClientSession(read, entry.writer) as session:
                    await asyncio.wait_for(session.initialize(), timeout=60)
                    entry.session = session
                    entry.ready.set_result(None)
                    await entry.stop.wait()
        entry.trace["stdio_closed"] = True
    except BaseException as error:
        if not entry.ready.done():
            entry.ready.set_exception(error)
        raise


async def _call(entry: _Entry, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
    """@author Pjh 通过 SDK 等待真实工具响应，响应期限只作为活性断言而非性能测量。"""
    assert entry.session is not None
    result = await asyncio.wait_for(
        entry.session.call_tool(name, arguments or {}), timeout=RESPONSE_DEADLINE,
    )
    payload = result.structuredContent
    if not isinstance(payload, dict):
        texts = [part.text for part in result.content if getattr(part, "type", "") == "text"]
        payload = json.loads(texts[0]) if texts else {}
    entry.trace["calls"].append({"tool": name, "isError": bool(result.isError), "result": payload})
    _check(entry.trace, f"{name} responds successfully", not result.isError and payload.get("success") is True)
    return payload


def _probe(target: Target, *, marker: str | None = None,
           connection_ids: tuple[int, ...] = (), config: Path = DEFAULT_CONFIG,
           _in_dm_process: bool = False) -> list[int]:
    """@author Pjh
    用独立只读连接查询本测试会话；绑定随机标记或已捕获编号，不读取或输出其它 SQL。
    """
    if target.engine == "dm" and not _in_dm_process:
        result = subprocess.run(
            [str(ROOT / ".venv/bin/python"), str(Path(__file__).resolve()), "--dm-probe"],
            input=json.dumps({"config": str(config), "marker": marker,
                              "connection_ids": list(connection_ids)}),
            text=True, capture_output=True, timeout=10, cwd=str(ROOT),
            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
        )
        if result.returncode:
            raise RuntimeError(f"DM 会话探测失败：{result.stderr.strip()}")
        return [int(value) for value in json.loads(result.stdout)]
    if target.engine == "dm":
        from local_db_mcp.adapters.dm import open_session
    else:
        from local_db_mcp.adapters.dbapi import open_session
    session = open_session(target, readonly=True, timeout=5)
    try:
        dm = target.engine == "dm"
        mysql = target.engine == "mysql"
        source = "SYS.V$SESSIONS" if dm else (
            "information_schema.processlist" if mysql else "pg_catalog.pg_stat_activity"
        )
        # DM 的 SESS_SEQ 随连接创建递增，避免将已释放的 SESS_ID 地址复用误判为残留。
        column = "SESS_SEQ" if dm else ("ID" if mysql else "pid")
        exclude_own = "SESS_ID <> SESSID" if dm else (
            "ID <> CONNECTION_ID()" if mysql else "pid <> pg_backend_pid()"
        )
        placeholder = "?" if dm else "%s"
        if marker is not None:
            sql_column = "SQL_TEXT" if dm else ("INFO" if mysql else "query")
            active = "STATE = 'ACTIVE'" if dm else (
                "COMMAND = 'Query'" if mysql else "state = 'active'"
            )
            condition = f"{sql_column} LIKE {placeholder} AND {active}"
            params = (f"%{marker}%",)
        elif connection_ids:
            condition = f"{column} IN ({', '.join([placeholder] * len(connection_ids))})"
            params = connection_ids
        else:
            return []
        result = session.query(
            f"SELECT {column} FROM {source} WHERE {exclude_own} AND {condition}",
            params, 32,
        )
        if result["truncated"]:
            raise AssertionError("本测试会话探测超出预期数量")
        return sorted(int(row[0]) for row in result["rows"])
    finally:
        try:
            session.rollback()
        finally:
            session.close()


async def _wait_probe(target: Target, *, marker: str | None = None,
                      connection_ids: tuple[int, ...] = (),
                      config: Path = DEFAULT_CONFIG) -> list[int]:
    """@author Pjh 等待本测试会话出现或释放，期限用于防止验证无限挂起。"""
    async def poll() -> list[int]:
        while True:
            ids = await asyncio.to_thread(_probe, target, marker=marker,
                                          connection_ids=connection_ids, config=config)
            if (marker is not None and ids) or (marker is None and not ids):
                return ids
            await asyncio.sleep(0.1)

    return await asyncio.wait_for(poll(), timeout=RELEASE_DEADLINE)


async def _notify_cancel(entry: _Entry, request_id: int | str) -> None:
    """@author Pjh
    使用 SDK 支持的通知明确取消真实请求；当前 SDK 的本地任务取消不会代发此通知。
    """
    assert entry.session is not None
    await asyncio.wait_for(entry.session.send_notification(types.ClientNotification(
        types.CancelledNotification(params=types.CancelledNotificationParams(
            requestId=request_id, reason="verify_isolation 的专用慢查询取消",
        )),
    )), timeout=RESPONSE_DEADLINE)


def _slow_sql(engine: str, marker: str) -> str:
    """@author Pjh 用无持久化副作用的查询提供足够长的取消和超时观察窗口。"""
    if engine == "dm":
        return (
            f"SELECT SUM(SIN(A.N + B.N)) AS TOTAL, '{marker}' AS isolation_tag "
            "FROM (SELECT LEVEL AS N FROM DUAL CONNECT BY LEVEL <= 100000) A "
            "CROSS JOIN (SELECT LEVEL AS N FROM DUAL CONNECT BY LEVEL <= 100000) B "
            f"/* {marker} */"
        )
    sleeper = "SLEEP(40)" if engine == "mysql" else "pg_sleep(40)"
    return f"SELECT {sleeper}, '{marker}' AS isolation_tag /* {marker} */"


async def _verify_cancel(entry: _Entry, target: Target, config: Path) -> None:
    """@author Pjh
    先从数据库观察慢请求，再验证同入口响应与真实取消，最后核验其连接编号彻底消失。
    """
    assert entry.session is not None and entry.writer is not None
    marker = "mcp_iso_" + uuid.uuid4().hex
    entry.trace["markers"].append(marker)
    sql = _slow_sql(entry.engine, marker)
    slow = asyncio.create_task(entry.session.call_tool(
        "db_query", {"sql": sql, "timeout_seconds": 60, "limit": 1},
    ))
    request_id: int | str | None = None
    notification_sent = False
    try:
        ids = await _wait_probe(target, marker=marker, config=config)
        entry.trace["database_observations"].append({"phase": "running", "ids": ids, "count": len(ids)})
        _check(entry.trace, "exactly one tagged database query is active", len(ids) == 1)
        _check(entry.trace, "slow call remains pending", not slow.done())
        request_id = entry.writer.request_ids[marker]
        info = await _call(entry, "db_info")
        _check(entry.trace, "same engine remains responsive", info.get("engine") == entry.engine)
        _check(entry.trace, "db_info responded while slow call was pending", not slow.done())
        still_active = await asyncio.to_thread(_probe, target, marker=marker, config=config)
        _check(entry.trace, "tagged SQL remains active until explicit cancellation", still_active == ids)

        slow.cancel()
        cancelled = False
        try:
            await slow
        except asyncio.CancelledError:
            cancelled = True
        _check(entry.trace, "local call_tool task was cancelled", cancelled)
        await _notify_cancel(entry, request_id)
        notification_sent = True
        _check(entry.trace, "matching cancellation notification reached transport", any(
            event.get("method") == "notifications/cancelled" and event.get("request_id") == request_id
            for event in entry.trace["protocol_sent"]
        ))
        remaining = await _wait_probe(target, connection_ids=tuple(ids), config=config)
        entry.trace["database_observations"].append(
            {"phase": "after_cancel", "ids": remaining, "count": len(remaining)},
        )
        _check(entry.trace, "cancelled database connection was released", remaining == [])
        await _call(entry, "db_info")
    finally:
        if request_id is None:
            request_id = entry.writer.request_ids.get(marker)
        if request_id is not None and not notification_sent:
            with suppress(Exception):
                await _notify_cancel(entry, request_id)
        if not slow.done():
            slow.cancel()
        with suppress(asyncio.CancelledError, Exception):
            await slow


async def _verify_timeout(entry: _Entry, target: Target, config: Path) -> None:
    """@author Pjh 核验真实 MCP 超时错误，并确认捕获的数据库会话已释放且入口健康。"""
    assert entry.session is not None and entry.writer is not None
    marker = "mcp_iso_" + uuid.uuid4().hex
    entry.trace["markers"].append(marker)
    slow = asyncio.create_task(entry.session.call_tool(
        "db_query", {"sql": _slow_sql(entry.engine, marker), "timeout_seconds": 3, "limit": 1},
    ))
    response_received = False
    try:
        ids = await _wait_probe(target, marker=marker, config=config)
        entry.trace["database_observations"].append(
            {"phase": "before_timeout", "ids": ids, "count": len(ids)},
        )
        _check(entry.trace, "exactly one tagged timeout query is active", len(ids) == 1)
        _check(entry.trace, "timeout call remains pending while observed", not slow.done())
        result = await asyncio.wait_for(asyncio.shield(slow), timeout=RESPONSE_DEADLINE)
        response_received = True
        payload = result.structuredContent
        if not isinstance(payload, dict):
            texts = [part.text for part in result.content if getattr(part, "type", "") == "text"]
            payload = json.loads(texts[0]) if texts else {}
        entry.trace["calls"].append({"tool": "db_query", "phase": "timeout",
                                     "isError": bool(result.isError), "result": payload})
        _check(entry.trace, "MCP timeout responds with a structured error",
               bool(result.isError) and payload.get("success") is False
               and payload.get("code") == "timeout")
        _check(entry.trace, "timeout preserves read-only outcome", payload.get("outcome") == "read_only")
        remaining = await _wait_probe(target, connection_ids=tuple(ids), config=config)
        entry.trace["database_observations"].append(
            {"phase": "after_timeout", "ids": remaining, "count": len(remaining)},
        )
        _check(entry.trace, "timed out database connection was released", remaining == [])
        await _call(entry, "db_info")
    finally:
        if not response_received:
            request_id = entry.writer.request_ids.get(marker)
            if request_id is not None:
                with suppress(Exception):
                    await _notify_cancel(entry, request_id)
        if not slow.done():
            slow.cancel()
        with suppress(asyncio.CancelledError, Exception):
            await slow


async def main(args: argparse.Namespace) -> int:
    """@author Pjh
    运行四个必要的临时 stdio 入口，关闭一类后核验其余入口，保存每轮真实证据。
    """
    args.out.mkdir(parents=True, exist_ok=True)
    args.tmp.mkdir(parents=True, exist_ok=True)
    for name in ("TMPDIR", "TMP", "TEMP"):
        os.environ[name] = str(args.tmp)
    os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
    entries = [_Entry(engine, {"engine": engine, "calls": [], "checks": [], "markers": [],
                              "protocol_sent": [], "database_observations": [], "stdio_closed": False,
                              "database_id_column": "SESS_SEQ" if engine == "dm" else (
                                  "ID" if engine == "mysql" else "pid")})
               for engine in args.engines]
    summary: dict[str, Any] = {"success": False, "checks": [], "sdk_cancellation": "explicit notification"}
    try:
        for entry in entries:
            entry.task = asyncio.create_task(_serve(entry, args))
            await asyncio.wait_for(asyncio.shield(entry.ready), timeout=65)
            info = await _call(entry, "db_info")
            _check(entry.trace, "entry is fixed to its engine", info.get("engine") == entry.engine)
        for entry in entries:
            targets = load_targets(args.config, entry.engine)
            target = targets[CONNECTIONS[entry.engine]]
            await _verify_cancel(entry, target, args.config)
            print(json.dumps({"engine": entry.engine, "phase": "cancel_verified"}), flush=True)
            await _verify_timeout(entry, target, args.config)
            print(json.dumps({"engine": entry.engine, "phase": "timeout_verified"}), flush=True)
        if len(entries) > 1 and any(entry.engine == "mysql" for entry in entries):
            victim = next(entry for entry in entries if entry.engine == "mysql")
            victim.stop.set()
            await asyncio.wait_for(asyncio.shield(victim.task), timeout=15)
            _check(summary, "one stdio process has exited", victim.trace["stdio_closed"])
            for entry in entries:
                if entry is not victim:
                    info = await _call(entry, "db_info")
                    _check(summary, f"{entry.engine} remains available after MySQL entry exits",
                           info.get("engine") == entry.engine)
        summary["success"] = True
    except Exception as error:
        summary["error"] = f"{type(error).__name__}: {error}"
    finally:
        for entry in entries:
            entry.stop.set()
        for entry in entries:
            if entry.task is not None:
                try:
                    await asyncio.wait_for(asyncio.shield(entry.task), timeout=15)
                except BaseException as error:
                    if not entry.task.done():
                        entry.task.cancel()
                        with suppress(asyncio.CancelledError, Exception):
                            await entry.task
                    summary["success"] = False
                    entry.trace["cleanup_error"] = f"{type(error).__name__}: {error}"
            (args.out / f"{entry.engine}-isolation.json").write_text(
                json.dumps(entry.trace, ensure_ascii=False, indent=2, default=str), encoding="utf-8",
            )
        (args.out / "isolation-summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8",
        )
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    return 0 if summary["success"] else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dm-probe", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--tmp", type=Path)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--engines", nargs="+", choices=list(CONNECTIONS), default=list(CONNECTIONS))
    options = parser.parse_args()
    if options.dm_probe:
        request = json.load(sys.stdin)
        config = Path(request["config"]).expanduser().resolve()
        target = load_targets(config, "dm")[CONNECTIONS["dm"]]
        ids = _probe(target, marker=request.get("marker"),
                     connection_ids=tuple(int(value) for value in request.get("connection_ids", ())),
                     config=config, _in_dm_process=True)
        print(json.dumps(ids), flush=True)
        sys.exit(0)
    if options.out is None or options.tmp is None:
        parser.error("需要提供 --out 和 --tmp")
    options.out = options.out.resolve()
    options.tmp = options.tmp.resolve()
    options.config = options.config.expanduser().resolve()
    sys.exit(asyncio.run(main(options)))
