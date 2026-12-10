"""按固定数据库类型启动本地受控数据库 MCP 服务。"""

from __future__ import annotations

import argparse
import base64
import datetime
import decimal
import json
import math
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.server import Settings
from mcp.types import CallToolResult, TextContent
from pydantic import BaseModel, ConfigDict, Field

from .config import DEFAULT_CONFIG, ENGINES, load_targets
from .core import Runtime
from .models import DbError, Scalar


class SqlItem(BaseModel):
    """原子批次的一条语句及绑定参数，不接受额外执行选项。"""

    model_config = ConfigDict(extra="forbid")
    sql: str = Field(min_length=1)
    params: list[Scalar] = Field(default_factory=list)


def _json_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode("ascii")
    return value


def create_server(engine: str, config: Path) -> FastMCP:
    targets = load_targets(config, engine)
    runtime = Runtime(engine, targets)

    @asynccontextmanager
    async def lifespan(app):
        try:
            yield runtime
        finally:
            await runtime.aclose()

    placeholder = "?" if engine == "dm" else "%s"
    instructions = (
        f"本入口固定数据库类型为{engine}，仅接受连接目标：{', '.join(targets)}。"
        "只有一个目标时可省略connection。database是数据库，schema是模式/owner，二者不可混用。"
        f"SQL参数用params绑定，原生占位符为{placeholder}。"
        "rows是按columns顺序排列的二维数组；truncated=true表示结果截断。"
        "db_query使用真实只读事务和语法校验，无法确认的扩展函数请使用db_execute。"
        "db_execute的sql用于单条原生SQL；statements用于同连接原子DML批次，二者二选一。"
        "原子批次保证同连接本地事务内的表数据统一提交或回滚，序列计数和外部副作用除外。"
        "原子批次不接受无法证明可回滚的表、DDL或事务控制；DDL保留单条执行能力。"
        "不保留跨调用事务，写入结果unknown时核对数据库，不自动重放。"
        + ("达梦模式及表名按存储中的原始大小写传入。" if engine == "dm" else "")
    )
    # SDK的Settings在FastMCP声明前引用它；导入完成后解析，避免Python3.13的未完成字段警告。
    Settings.model_rebuild()
    mcp = FastMCP(f"{engine}-mcp", instructions=instructions, lifespan=lifespan, log_level="WARNING")
    read = {
        "readOnlyHint": True, "destructiveHint": False,
        "idempotentHint": True, "openWorldHint": False,
    }
    write = {
        "readOnlyHint": False, "destructiveHint": True,
        "idempotentHint": False, "openWorldHint": False,
    }

    async def invoke(action: str, **values) -> CallToolResult:
        try:
            payload = await runtime.invoke(action, **values)
        except DbError as exc:
            payload = {
                "success": False, "engine": engine, "code": exc.code,
                "outcome": exc.outcome, "error": str(exc),
            }
        except Exception as exc:
            payload = {
                "success": False, "engine": engine, "code": "invalid_request",
                "outcome": "not_started", "error": str(exc),
            }
        payload = _json_value(payload)
        return CallToolResult(
            isError=not payload["success"],
            content=[TextContent(type="text", text=json.dumps(payload, ensure_ascii=False))],
            structuredContent=payload,
        )

    @mcp.tool(name="db_info", annotations=read, structured_output=False)
    async def db_info(connection: str | None = None, database: str | None = None) -> CallToolResult:
        """获取指定连接目标的数据库版本、当前身份与命名空间信息。"""
        return await invoke("info", connection=connection, database=database)

    @mcp.tool(name="db_list_schemas", annotations=read, structured_output=False)
    async def db_list_schemas(
        connection: str | None = None, database: str | None = None, limit: int = 1000,
    ) -> CallToolResult:
        """列出命名空间；MySQL返回database，其他引擎返回schema及owner语义。"""
        return await invoke("schemas", connection=connection, database=database, limit=limit)

    @mcp.tool(name="db_list_tables", annotations=read, structured_output=False)
    async def db_list_tables(
        schema: str | None = None, connection: str | None = None,
        database: str | None = None, limit: int = 1000,
    ) -> CallToolResult:
        """按数据库原名列出指定命名空间的表与视图。"""
        return await invoke("tables", schema=schema, connection=connection, database=database, limit=limit)

    @mcp.tool(name="db_describe_table", annotations=read, structured_output=False)
    async def db_describe_table(
        table: str, schema: str | None = None, connection: str | None = None,
        database: str | None = None, limit: int = 1000,
    ) -> CallToolResult:
        """读取一个表的列定义、列注释、表注释、约束与索引摘要；schema和table分别传入。"""
        return await invoke(
            "columns", table=table, schema=schema, connection=connection,
            database=database, limit=limit,
        )

    @mcp.tool(name="db_query", annotations=read, structured_output=False)
    async def db_query(
        sql: str, params: list[Scalar] | None = None, connection: str | None = None,
        database: str | None = None, limit: int = 100, timeout_seconds: int | None = None,
    ) -> CallToolResult:
        """在真实只读事务内执行单条可确认查询，返回有限结果并支持驱动取消。"""
        return await invoke(
            "query", sql=sql, params=params, connection=connection,
            database=database, limit=limit, timeout_seconds=timeout_seconds,
        )

    @mcp.tool(name="db_execute", annotations=write, structured_output=False)
    async def db_execute(
        sql: str | None = None, params: list[Scalar] | None = None,
        statements: list[SqlItem] | None = None, connection: str | None = None,
        database: str | None = None, limit: int = 100, timeout_seconds: int | None = None,
    ) -> CallToolResult:
        """执行单条原生写SQL或同连接原子DML批次；单条DDL按引擎行为，不承诺DDL整体回滚。"""
        batch = None if statements is None else [item.model_dump() for item in statements]
        return await invoke(
            "execute", sql=sql, params=params, statements=batch,
            connection=connection, database=database, limit=limit,
            timeout_seconds=timeout_seconds,
        )

    return mcp


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=ENGINES, required=True)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    args = parser.parse_args()
    create_server(args.engine, args.config).run(transport="stdio")
