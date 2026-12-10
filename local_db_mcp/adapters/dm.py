"""@author Pjh
使用官方 JDBC 驱动执行 DM8 会话；公共执行层负责一次调用的事务和连接生命周期。
"""

from __future__ import annotations

import base64
import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import jpype

from ..models import DbError, Result, Scalar, TableRef, Target

_JVM_LOCK = threading.Lock()
_DEFAULT_JAVA_HOME = Path("/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home")
_DEFAULT_JDBC_JAR = Path.home() / ".config/blit/database-mcp/drivers/DmJdbcDriver8.jar"
_DM_CONSTRAINT_TYPES = {
    "P": "PRIMARY KEY",
    "U": "UNIQUE",
    "R": "FOREIGN KEY",
    "C": "CHECK",
}


@dataclass(frozen=True)
class Config:
    """@author Pjh
    保留 DM 初始化入口的环境变量和私有凭据配置。
    """

    host: str
    port: int
    password_file: Path
    jdbc_jar: Path
    java_home: Path
    user: str = "SYSDBA"

    @classmethod
    def from_env(cls) -> Config:
        """@author Pjh 按现有 DM8 环境变量构造初始化配置。"""
        return cls(
            host=os.getenv("DM8_HOST", "127.0.0.1"),
            port=int(os.getenv("DM8_PORT", "25236")),
            user=os.getenv("DM8_USER", "SYSDBA"),
            password_file=Path(os.getenv(
                "DM8_PASSWORD_FILE", "~/.config/blit/dm-mcp/dm8-sysdba.password"
            )).expanduser(),
            jdbc_jar=Path(os.getenv("DM8_JDBC_JAR", str(_DEFAULT_JDBC_JAR))).expanduser(),
            java_home=Path(os.getenv("DM8_JAVA_HOME", str(_DEFAULT_JAVA_HOME))).expanduser(),
        )

    @property
    def jdbc_url(self) -> str:
        """@author Pjh 返回兼容初始化配置的 JDBC 地址。"""
        return f"jdbc:dm://{self.host}:{self.port}"

    def to_target(self, password_file: Path | None = None) -> Target:
        """@author Pjh 初始化和运行入口共用同一个驱动适配器。"""
        return Target(
            name="dm", engine="dm", host=self.host, port=self.port, user=self.user,
            password_file=self.password_file if password_file is None else password_file,
            options={"jdbc_jar": str(self.jdbc_jar), "java_home": str(self.java_home)},
        )

    def read_password(self) -> str:
        """@author Pjh 复用公共目标的凭据文件权限检查。"""
        return self.to_target().read_password()


def _validate_scalar(value: Any) -> Scalar:
    """@author Pjh 仅将已支持的标量交给 JDBC 参数绑定。"""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise ValueError(f"只支持字符串、数字、布尔值和 null，收到：{type(value).__name__}")


def _ensure_jvm(jar: Path, java_home: Path) -> None:
    """@author Pjh 用进程锁及显式 Java 17 动态库启动唯一 JVM。"""
    if jpype.isJVMStarted():
        return
    with _JVM_LOCK:
        if jpype.isJVMStarted():
            return
        if not jar.is_file():
            raise FileNotFoundError(f"未找到 DM JDBC 驱动：{jar}")
        jvm = java_home / "lib/libjli.dylib"
        if not jvm.is_file():
            raise FileNotFoundError(f"未找到 Java 17 JVM 动态库：{jvm}")
        jpype.startJVM(str(jvm), classpath=[str(jar)], convertStrings=True)


def _bind(statement: Any, params: tuple[Scalar, ...]) -> None:
    """@author Pjh 用 JDBC 原生占位符传递参数，避免拼接输入值。"""
    types = jpype.JClass("java.sql.Types")
    for index, raw in enumerate(params, start=1):
        value = _validate_scalar(raw)
        if value is None:
            statement.setNull(index, types.NULL)
        elif isinstance(value, bool):
            statement.setBoolean(index, value)
        elif isinstance(value, int):
            if -(2 ** 63) <= value < 2 ** 63:
                statement.setLong(index, value)
            else:
                statement.setBigDecimal(index, jpype.JClass("java.math.BigDecimal")(str(value)))
        elif isinstance(value, float):
            statement.setDouble(index, value)
        else:
            statement.setString(index, value)


def _value(result: Any, index: int, kind: int) -> Any:
    """@author Pjh 在关闭结果集前把 JDBC 值转换成可交付的 Python 值。"""
    if kind in (-7, 16):
        value = bool(result.getBoolean(index))
    elif kind in (-6, 5, 4, -5):
        value = int(result.getLong(index))
    elif kind in (6, 7, 8):
        value = float(result.getDouble(index))
    elif kind in (-2, -3, -4, 2004):
        binary = result.getBytes(index)
        value = None if binary is None else base64.b64encode(bytes(binary)).decode("ascii")
    else:
        # DECIMAL 和时间类型保留数据库文本精度，CLOB 也在结果集存活时读取。
        value = result.getString(index)
        value = None if value is None else str(value)
    return None if result.wasNull() else value


def _fetch(result: Any, limit: int) -> Result:
    """@author Pjh 保留重复列名的列序，并多读一行判断结果是否截断。"""
    metadata = result.getMetaData()
    count = int(metadata.getColumnCount())
    columns = [str(metadata.getColumnLabel(index)) for index in range(1, count + 1)]
    kinds = [int(metadata.getColumnType(index)) for index in range(1, count + 1)]
    rows = []
    while len(rows) < limit and result.next():
        rows.append([_value(result, index, kind) for index, kind in enumerate(kinds, start=1)])
    return {
        "columns": columns, "rows": rows, "row_count": len(rows),
        "truncated": bool(result.next()),
    }


def _name(value: str, kind: str) -> str:
    """@author Pjh 检查字典名称边界；名称查询始终使用绑定参数。"""
    if not isinstance(value, str) or not value or len(value) > 128 or "\x00" in value:
        raise ValueError(f"{kind}必须是 1 到 128 个字符的数据库原名")
    return value


class DmSession:
    """@author Pjh
    一个工作线程拥有连接，取消线程只取消当前 JDBC Statement。
    """

    def __init__(self, connection: Any, timeout: int):
        """@author Pjh 保存调用超时和可跨线程取消的当前语句引用。"""
        self.connection = connection
        self.timeout = timeout
        self._active_statement: Any = None
        self._statement_lock = threading.Lock()
        self._cancelled = threading.Event()

    def _run(self, sql: str, params: tuple[Scalar, ...], limit: int, *, query: bool) -> Result:
        """@author Pjh 执行单条语句并在所有路径上关闭结果集和语句。"""
        if self._cancelled.is_set():
            raise DbError("DM 调用已取消", code="cancelled")
        statement = None
        result = None
        try:
            statement = self.connection.prepareStatement(sql)
            statement.setQueryTimeout(self.timeout)
            statement.setMaxRows(limit + 1)
            _bind(statement, params)
            with self._statement_lock:
                if self._cancelled.is_set():
                    raise DbError("DM 调用已取消", code="cancelled")
                self._active_statement = statement
            if statement.execute():
                result = statement.getResultSet()
                response = _fetch(result, limit)
                if not query:
                    response["affected_rows"] = 0
                return response
            if query:
                raise DbError("查询语句没有返回结果集", code="no_result_set")
            return {
                "columns": [], "rows": [], "row_count": 0, "truncated": False,
                "affected_rows": max(0, int(statement.getUpdateCount())),
            }
        finally:
            with self._statement_lock:
                self._active_statement = None
            try:
                if result is not None:
                    result.close()
            finally:
                if statement is not None:
                    statement.close()

    def query(self, sql: str, params: tuple[Scalar, ...], limit: int) -> Result:
        """@author Pjh 读取结果，查询会话的只读权限由数据库事务强制执行。"""
        return self._run(sql, params, limit, query=True)

    def execute(self, sql: str, params: tuple[Scalar, ...], limit: int) -> Result:
        """@author Pjh 同时支持更新计数和具有结果集的 SQL。"""
        return self._run(sql, params, limit, query=False)

    def _check_database(self, database: str | None) -> None:
        """@author Pjh DM 连接固定一个实例，拒绝将数据库名误当模式切换。"""
        if database is None:
            return
        _name(database, "database")
        try:
            current = self.query("SELECT NAME FROM SYS.V$DATABASE", (), 1)["rows"][0][0]
        except Exception as exc:
            raise ValueError("当前 DM 账号无权查询 SYS.V$DATABASE，请省略 database 参数") from exc
        if database != current:
            raise ValueError(f"DM 当前连接的数据库为 {current}，无法切换到 {database}")

    def metadata(self, kind: str, *, database: str | None = None,
                 schema: str | None = None, table: str | None = None,
                 limit: int = 1000) -> Result:
        """@author Pjh 通过字典绑定精确模式名，分别返回模式和所属用户。"""
        self._check_database(database)
        if schema is not None:
            _name(schema, "schema")
        if table is not None:
            _name(table, "table")
        if kind == "info":
            try:
                return self.query(
                    "SELECT NAME AS DATABASE_NAME, USER AS USER_NAME, "
                    "SF_GET_SCHEMA_NAME_BY_ID(CURRENT_SCHID) AS SCHEMA_NAME FROM SYS.V$DATABASE",
                    (), limit,
                )
            except DbError:
                raise
            except Exception:
                return self.query(
                    "SELECT NULL AS DATABASE_NAME, USER AS USER_NAME, "
                    "SF_GET_SCHEMA_NAME_BY_ID(CURRENT_SCHID) AS SCHEMA_NAME FROM DUAL",
                    (), limit,
                )
        if kind == "schemas":
            sql = (
                "SELECT S.NAME AS SCHEMA_NAME, U.NAME AS OWNER FROM SYS.SYSOBJECTS S "
                "JOIN SYS.SYSOBJECTS U ON U.ID = S.PID "
                "WHERE S.TYPE$ = 'SCH' AND U.TYPE$ = 'UR' AND U.SUBTYPE$ = 'USER'"
            )
            params = () if schema is None else (schema,)
            if schema is not None:
                sql += " AND S.NAME = ?"
            return self.query(sql + " ORDER BY S.NAME", params, limit)
        if kind not in ("tables", "columns"):
            raise ValueError("DM metadata kind 必须为 info、schemas、tables 或 columns")
        if schema is None:
            schema = self.query(
                "SELECT SF_GET_SCHEMA_NAME_BY_ID(CURRENT_SCHID) FROM DUAL", (), 1
            )["rows"][0][0]
        if kind == "tables":
            sql = (
                "SELECT S.NAME AS SCHEMA_NAME, U.NAME AS OWNER, O.NAME AS TABLE_NAME, "
                "CASE O.SUBTYPE$ WHEN 'VIEW' THEN 'VIEW' ELSE 'TABLE' END AS TABLE_TYPE "
                "FROM SYS.SYSOBJECTS O JOIN SYS.SYSOBJECTS S ON S.ID = O.SCHID "
                "JOIN SYS.SYSOBJECTS U ON U.ID = S.PID "
                "WHERE S.TYPE$ = 'SCH' AND O.TYPE$ = 'SCHOBJ' "
                "AND O.SUBTYPE$ IN ('UTAB', 'STAB', 'VIEW') AND S.NAME = ?"
            )
            params = (schema,) if table is None else (schema, table)
            if table is not None:
                sql += " AND O.NAME = ?"
            return self.query(sql + " ORDER BY O.NAME", params, limit)
        if table is None:
            raise ValueError("DM columns 元数据需要 table")
        result = self.query(
            "SELECT C.OWNER AS SCHEMA_NAME, U.NAME AS OWNER, C.TABLE_NAME, C.COLUMN_ID, "
            "C.COLUMN_NAME, C.DATA_TYPE, C.DATA_LENGTH, C.DATA_PRECISION, C.DATA_SCALE, "
            "C.NULLABLE, C.DATA_DEFAULT, CC.COMMENTS AS COLUMN_COMMENT FROM SYS.ALL_TAB_COLUMNS C "
            "JOIN SYS.SYSOBJECTS S ON S.TYPE$ = 'SCH' AND S.NAME = C.OWNER "
            "JOIN SYS.SYSOBJECTS U ON U.ID = S.PID "
            "LEFT JOIN SYS.ALL_COL_COMMENTS CC ON CC.SCHEMA_NAME = C.OWNER "
            "AND CC.TABLE_NAME = C.TABLE_NAME AND CC.COLUMN_NAME = C.COLUMN_NAME "
            "WHERE C.OWNER = ? AND C.TABLE_NAME = ? ORDER BY C.COLUMN_ID",
            (schema, table), limit,
        )
        tab_comments = self.query(
            "SELECT COMMENTS FROM SYS.ALL_TAB_COMMENTS WHERE OWNER = ? AND TABLE_NAME = ?",
            (schema, table), 1,
        )["rows"]
        raw_comment = tab_comments[0][0] if tab_comments else None
        result["table_comment"] = raw_comment if isinstance(raw_comment, str) and raw_comment != "" else None
        constraint_rows = self.query(
            "SELECT C.CONSTRAINT_NAME, C.CONSTRAINT_TYPE, CC.COLUMN_NAME "
            "FROM SYS.ALL_CONSTRAINTS C "
            "LEFT JOIN SYS.ALL_CONS_COLUMNS CC ON CC.OWNER = C.OWNER "
            "AND CC.CONSTRAINT_NAME = C.CONSTRAINT_NAME AND CC.TABLE_NAME = C.TABLE_NAME "
            "WHERE C.OWNER = ? AND C.TABLE_NAME = ? AND C.CONSTRAINT_TYPE IN ('P', 'U', 'R', 'C') "
            "ORDER BY C.CONSTRAINT_NAME, CC.POSITION",
            (schema, table), limit,
        )["rows"]
        constraints_map: dict[str, dict[str, Any]] = {}
        for con_name, con_type, col_name in constraint_rows:
            entry = constraints_map.setdefault(
                str(con_name),
                {"name": str(con_name), "type": _DM_CONSTRAINT_TYPES.get(str(con_type), str(con_type)), "columns": []},
            )
            if col_name is not None:
                entry["columns"].append(str(col_name))
        result["constraints"] = list(constraints_map.values())
        index_rows = self.query(
            "SELECT I.INDEX_NAME, I.UNIQUENESS, IC.COLUMN_NAME "
            "FROM SYS.ALL_INDEXES I "
            "LEFT JOIN SYS.ALL_IND_COLUMNS IC ON IC.INDEX_OWNER = I.OWNER "
            "AND IC.INDEX_NAME = I.INDEX_NAME AND IC.TABLE_OWNER = I.TABLE_OWNER "
            "AND IC.TABLE_NAME = I.TABLE_NAME "
            "WHERE I.TABLE_OWNER = ? AND I.TABLE_NAME = ? "
            "ORDER BY I.INDEX_NAME, IC.COLUMN_POSITION",
            (schema, table), limit,
        )["rows"]
        indexes_map: dict[str, dict[str, Any]] = {}
        for idx_name, uniqueness, col_name in index_rows:
            entry = indexes_map.setdefault(
                str(idx_name),
                {"name": str(idx_name), "unique": str(uniqueness).upper() == "UNIQUE", "columns": []},
            )
            if col_name is not None:
                entry["columns"].append(str(col_name))
        result["indexes"] = list(indexes_map.values())
        return result

    def ensure_atomic(self, tables: tuple[TableRef, ...]) -> None:
        """@author Pjh 只接受字典可证明的普通本地表，排除视图、特殊表和触发器。"""
        current_schema = None
        for table in tables:
            _name(table.name, "table")
            if table.catalog is not None:
                raise DbError("DM 原子批次不支持跨数据库表名", code="not_atomic")
            schema = table.namespace
            if schema is None:
                if current_schema is None:
                    current_schema = self.query(
                        "SELECT SF_GET_SCHEMA_NAME_BY_ID(CURRENT_SCHID) FROM DUAL", (), 1
                    )["rows"][0][0]
                schema = current_schema
            _name(schema, "schema")
            result = self.query(
                "SELECT O.SUBTYPE$, (O.INFO3 & 255) AS TABLE_KIND, O.VALID "
                "FROM SYS.SYSOBJECTS O JOIN SYS.SYSOBJECTS S ON S.ID = O.SCHID "
                "WHERE S.TYPE$ = 'SCH' AND S.NAME = ? AND O.NAME = ? "
                "AND O.TYPE$ = 'SCHOBJ'",
                (schema, table.name), 2,
            )
            rows = result["rows"]
            if len(rows) != 1 or rows[0] != ["UTAB", 0, "Y"]:
                raise DbError(f"DM 原子批次仅支持普通本地表：{schema}.{table.name}", code="not_atomic")
            triggers = self.query(
                "SELECT COUNT(*) FROM SYS.ALL_TRIGGERS WHERE TABLE_OWNER = ? AND TABLE_NAME = ?",
                (schema, table.name), 1,
            )["rows"][0][0]
            if int(triggers):
                raise DbError(f"DM 原子批次不支持带触发器的表：{schema}.{table.name}", code="not_atomic")

    def commit(self) -> None:
        """@author Pjh 由公共执行层在整次调用成功后提交。"""
        if self._cancelled.is_set():
            raise DbError("DM 调用已取消，尚未提交", code="cancelled")
        self.connection.commit()

    def rollback(self) -> None:
        """@author Pjh 由公共执行层回滚本次调用。"""
        self.connection.rollback()

    def cancel(self) -> None:
        """@author Pjh 记录取消状态并中断当前 JDBC 语句。"""
        self._cancelled.set()
        with self._statement_lock:
            if self._active_statement is not None:
                self._active_statement.cancel()

    def close(self) -> None:
        """@author Pjh 仅由拥有会话生命周期的执行线程关闭连接。"""
        self.connection.close()


def open_session(target: Target, *, readonly: bool, timeout: int,
                 database: str | None = None) -> DmSession:
    """@author Pjh
    关闭自动提交，并在任何业务 SQL 之前设置真实只读事务。
    """
    jar = Path(target.options.get("jdbc_jar", _DEFAULT_JDBC_JAR)).expanduser()
    java_home = Path(target.options.get("java_home", _DEFAULT_JAVA_HOME)).expanduser()
    _ensure_jvm(jar, java_home)
    if str(jpype.JClass("java.lang.System").getProperty("java.specification.version")) != "17":
        raise RuntimeError("DM JDBC 会话需要 Java 17 JVM")
    jpype.JClass("dm.jdbc.driver.DmDriver")
    host = f"[{target.host}]" if ":" in target.host and not target.host.startswith("[") else target.host
    # 网络兜底晚于语句超时，给取消和显式回滚保留有限的通信时间。
    url = (
        f"jdbc:dm://{host}:{target.port}?connectTimeout={min(target.connect_timeout, timeout) * 1000}"
        f"&socketTimeout={(timeout + target.connect_timeout) * 1000}"
    )
    manager = jpype.JClass("java.sql.DriverManager")
    connection = manager.getConnection(url, target.user, target.read_password())
    session = DmSession(connection, timeout)
    try:
        connection.setAutoCommit(False)
        if readonly:
            session.execute("SET TRANSACTION READ ONLY", (), 1)
        session._check_database(target.database if database is None else database)
        return session
    except BaseException:
        try:
            connection.rollback()
        finally:
            connection.close()
        raise
