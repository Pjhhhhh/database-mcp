"""@author Pjh
连接目标、SQL 请求及驱动适配约定；凭据只在建立连接时从私有文件读取。
"""

from __future__ import annotations

import stat
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

Scalar = str | int | float | bool | None
Result = dict[str, Any]


@dataclass(frozen=True)
class Target:
    """@author Pjh
    一个数据库访问目标，保存身份和凭据引用，不保存明文口令。
    """

    name: str
    engine: str
    host: str
    port: int
    user: str
    password_file: Path
    database: str | None = None
    connect_timeout: int = 5
    statement_timeout: int = 30
    options: dict[str, Any] = field(default_factory=dict, repr=False)

    def read_password(self) -> str:
        """@author Pjh
        按次读取仅拥有者可访问的凭据，错误只说明文件条件。
        """
        mode = stat.S_IMODE(self.password_file.stat().st_mode)
        if mode & 0o077:
            raise PermissionError(f"凭据文件不得允许组或其他用户访问：{self.password_file}")
        value = self.password_file.read_text(encoding="utf-8").strip()
        if not value:
            raise ValueError(f"凭据文件为空：{self.password_file}")
        return value


@dataclass(frozen=True)
class Statement:
    """@author Pjh
    单条 SQL 及原生驱动占位符对应的绑定参数。
    """

    sql: str
    params: tuple[Scalar, ...] = ()


@dataclass(frozen=True)
class TableRef:
    """@author Pjh
    语句引用的真实表标识；名称已按引擎对未引用标识符的规则归一。
    """

    name: str
    namespace: str | None = None
    catalog: str | None = None


class Session(Protocol):
    """@author Pjh
    一次请求内的驱动会话，公共执行逻辑统一拥有提交、回滚、取消与关闭时机。
    """

    def query(self, sql: str, params: tuple[Scalar, ...], limit: int) -> Result: ...
    def execute(self, sql: str, params: tuple[Scalar, ...], limit: int) -> Result: ...
    def metadata(self, kind: str, *, database: str | None = None,
                 schema: str | None = None, table: str | None = None,
                 limit: int = 1000) -> Result: ...
    def ensure_atomic(self, tables: tuple[TableRef, ...]) -> None: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def cancel(self) -> None: ...
    def close(self) -> None: ...


class DbError(RuntimeError):
    """@author Pjh
    保留执行结果含义的错误，防止将提交结果不明误报为已经回滚。
    """

    def __init__(self, message: str, *, code: str = "database_error",
                 outcome: str = "not_started"):
        super().__init__(message)
        self.code = code
        self.outcome = outcome
