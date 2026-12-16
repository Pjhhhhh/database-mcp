from __future__ import annotations

import base64
import os
import threading
from pathlib import Path
from typing import Any

import jpype

from . import group_named, normalize_comment
from ..models import DbError, Result, Scalar, TableRef, Target

_JVM_LOCK = threading.Lock()
_DEFAULT_MACOS_JAVA_HOME = Path("/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home")
_DEFAULT_JDBC_JAR = Path.home() / ".config/database-mcp/drivers/DmJdbcDriver8.jar"
_JVM_CANDIDATES = (
    "lib/libjli.dylib",
    "lib/server/libjvm.dylib",
    "lib/server/libjvm.so",
    "bin/server/jvm.dll",
)
_DM_CONSTRAINT_TYPES = {
    "P": "PRIMARY KEY",
    "U": "UNIQUE",
    "R": "FOREIGN KEY",
    "C": "CHECK",
}


def _validate_scalar(value: Any) -> Scalar:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise ValueError(f"只支持字符串、数字、布尔值和 null，收到：{type(value).__name__}")


def _find_jvm_library(java_home: Path) -> Path:
    for rel in _JVM_CANDIDATES:
        candidate = java_home / rel
        if candidate.is_file():
            return candidate
    raise FileNotFoundError(f"未在 {java_home} 中找到 Java 17 JVM 动态库")


def _resolve_java_home(target: Target) -> Path:
    configured = target.options.get("java_home") or os.getenv("JAVA_HOME")
    if configured:
        return Path(configured).expanduser()
    if _DEFAULT_MACOS_JAVA_HOME.is_dir():
        return _DEFAULT_MACOS_JAVA_HOME
    raise FileNotFoundError("未配置 Java 17 路径，请设置 options.java_home 或 JAVA_HOME")


def _ensure_jvm(jar: Path, java_home: Path) -> None:
    if jpype.isJVMStarted():
        return
    with _JVM_LOCK:
        if jpype.isJVMStarted():
            return
        if not jar.is_file():
            raise FileNotFoundError(f"未找到 DM JDBC 驱动：{jar}")
        jvm = _find_jvm_library(java_home)
        jpype.startJVM(str(jvm), classpath=[str(jar)], convertStrings=True)


def _bind(statement: Any, params: tuple[Scalar, ...]) -> None:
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
    metadata = result.getMetaData()
    count = int(metadata.getColumnCount())
    columns = [str(metadata.getColumnLabel(index)) for index in range(1, count + 1)]
    kinds = [int(metadata.getColumnType(index)) for index in range(1, count + 1)]
    rows = []
    while len(rows) < limit and result.next():
        rows.append([_value(result, index, kind) for index, kind in enumerate(kinds, start=1)])
    return {
        "columns": columns,
        "rows": rows,
        "row_count": len(rows),
        "truncated": bool(result.next()),
    }


def _name(value: str, kind: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 128 or "\x00" in value:
        raise DbError(f"{kind}必须是 1 到 128 个字符的数据库原名", code="invalid_identifier")
    return value


class DmSession:
    def __init__(self, connection: Any, timeout: int):
        self.connection = connection
        self.timeout = timeout
        self._active_statement: Any = None
        self._statement_lock = threading.Lock()
        self._cancelled = threading.Event()

    def _run(self, sql: str, params: tuple[Scalar, ...], limit: int, *, query: bool) -> Result:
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
        return self._run(sql, params, limit, query=True)

    def execute(self, sql: str, params: tuple[Scalar, ...], limit: int) -> Result:
        return self._run(sql, params, limit, query=False)

    def _check_database(self, database: str | None) -> None:
        if database is None:
            return
        _name(database, "database")
        try:
            current = self.query("SELECT NAME FROM SYS.V$DATABASE", (), 1)["rows"][0][0]
        except DbError:
            raise
        except Exception as exc:
            raise DbError("当前 DM 账号无权查询 SYS.V$DATABASE，请省略 database 参数", code="database_mismatch") from exc
        if database != current:
            raise DbError(f"DM 当前连接的数据库为 {current}，无法切换到 {database}", code="database_mismatch")

    def _query_with_fallback(
        self,
        primary_sql: str,
        primary_params: tuple[Scalar, ...],
        fallback_sql: str,
        fallback_params: tuple[Scalar, ...],
        limit: int,
    ) -> tuple[Result, bool]:
        try:
            return self.query(primary_sql, primary_params, limit), False
        except DbError:
            raise
        except Exception:
            return self.query(fallback_sql, fallback_params, limit), True

    def metadata(
        self,
        kind: str,
        *,
        database: str | None = None,
        schema: str | None = None,
        table: str | None = None,
        limit: int = 1000,
    ) -> Result:
        self._check_database(database)
        if schema is not None:
            _name(schema, "schema")
        if table is not None:
            _name(table, "table")
        if kind == "info":
            result, _ = self._query_with_fallback(
                "SELECT NAME AS DATABASE_NAME, USER AS USER_NAME, "
                "SF_GET_SCHEMA_NAME_BY_ID(CURRENT_SCHID) AS SCHEMA_NAME FROM SYS.V$DATABASE",
                (),
                "SELECT NULL AS DATABASE_NAME, USER AS USER_NAME, "
                "SF_GET_SCHEMA_NAME_BY_ID(CURRENT_SCHID) AS SCHEMA_NAME FROM DUAL",
                (),
                limit,
            )
            result["namespace_kind"] = "schema"
            return result
        if kind == "schemas":
            sql = (
                "SELECT S.NAME AS SCHEMA_NAME, U.NAME AS OWNER FROM SYS.SYSOBJECTS S "
                "JOIN SYS.SYSOBJECTS U ON U.ID = S.PID "
                "WHERE S.TYPE$ = 'SCH' AND U.TYPE$ = 'UR' AND U.SUBTYPE$ = 'USER'"
            )
            fallback = "SELECT USERNAME AS SCHEMA_NAME, USERNAME AS OWNER FROM SYS.ALL_USERS"
            params = () if schema is None else (schema,)
            if schema is not None:
                sql += " AND S.NAME = ?"
                fallback += " WHERE USERNAME = ?"
            result, _ = self._query_with_fallback(
                sql + " ORDER BY S.NAME",
                params,
                fallback + " ORDER BY USERNAME",
                params,
                limit,
            )
            result["namespace_kind"] = "schema"
            return result
        if kind not in ("tables", "columns"):
            raise DbError("不支持的元数据种类", code="invalid_metadata_kind")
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
            fallback = (
                "SELECT OWNER AS SCHEMA_NAME, OWNER AS OWNER, OBJECT_NAME AS TABLE_NAME, "
                "OBJECT_TYPE AS TABLE_TYPE FROM SYS.ALL_OBJECTS "
                "WHERE OBJECT_TYPE IN ('TABLE', 'VIEW') AND OWNER = ?"
            )
            params = (schema,) if table is None else (schema, table)
            if table is not None:
                sql += " AND O.NAME = ?"
                fallback += " AND OBJECT_NAME = ?"
            result, _ = self._query_with_fallback(
                sql + " ORDER BY O.NAME",
                params,
                fallback + " ORDER BY OBJECT_NAME",
                params,
                limit,
            )
            result["namespace_kind"] = "schema"
            return result
        if not table:
            raise DbError("字段浏览需要表名", code="table_required")
        result, _ = self._query_with_fallback(
            "SELECT C.OWNER AS SCHEMA_NAME, U.NAME AS OWNER, C.TABLE_NAME, C.COLUMN_ID, "
            "C.COLUMN_NAME, C.DATA_TYPE, C.DATA_LENGTH, C.DATA_PRECISION, C.DATA_SCALE, "
            "C.NULLABLE, C.DATA_DEFAULT, CC.COMMENTS AS COLUMN_COMMENT FROM SYS.ALL_TAB_COLUMNS C "
            "JOIN SYS.SYSOBJECTS S ON S.TYPE$ = 'SCH' AND S.NAME = C.OWNER "
            "JOIN SYS.SYSOBJECTS U ON U.ID = S.PID "
            "LEFT JOIN SYS.ALL_COL_COMMENTS CC ON CC.SCHEMA_NAME = C.OWNER "
            "AND CC.TABLE_NAME = C.TABLE_NAME AND CC.COLUMN_NAME = C.COLUMN_NAME "
            "WHERE C.OWNER = ? AND C.TABLE_NAME = ? ORDER BY C.COLUMN_ID",
            (schema, table),
            "SELECT C.OWNER AS SCHEMA_NAME, C.OWNER AS OWNER, C.TABLE_NAME, C.COLUMN_ID, "
            "C.COLUMN_NAME, C.DATA_TYPE, C.DATA_LENGTH, C.DATA_PRECISION, C.DATA_SCALE, "
            "C.NULLABLE, C.DATA_DEFAULT, CC.COMMENTS AS COLUMN_COMMENT FROM SYS.ALL_TAB_COLUMNS C "
            "LEFT JOIN SYS.ALL_COL_COMMENTS CC ON CC.SCHEMA_NAME = C.OWNER "
            "AND CC.TABLE_NAME = C.TABLE_NAME AND CC.COLUMN_NAME = C.COLUMN_NAME "
            "WHERE C.OWNER = ? AND C.TABLE_NAME = ? ORDER BY C.COLUMN_ID",
            (schema, table),
            limit,
        )
        tab_comments = self.query(
            "SELECT COMMENTS FROM SYS.ALL_TAB_COMMENTS WHERE OWNER = ? AND TABLE_NAME = ?",
            (schema, table), 1,
        )["rows"]
        result["table_comment"] = normalize_comment(tab_comments[0][0] if tab_comments else None)
        constraint_rows = self.query(
            "SELECT C.CONSTRAINT_NAME, C.CONSTRAINT_TYPE, CC.COLUMN_NAME "
            "FROM SYS.ALL_CONSTRAINTS C "
            "LEFT JOIN SYS.ALL_CONS_COLUMNS CC ON CC.OWNER = C.OWNER "
            "AND CC.CONSTRAINT_NAME = C.CONSTRAINT_NAME AND CC.TABLE_NAME = C.TABLE_NAME "
            "WHERE C.OWNER = ? AND C.TABLE_NAME = ? AND C.CONSTRAINT_TYPE IN ('P', 'U', 'R', 'C') "
            "ORDER BY C.CONSTRAINT_NAME, CC.POSITION",
            (schema, table), limit,
        )["rows"]
        result["constraints"] = group_named(
            constraint_rows,
            flag_key="type",
            flag_fn=lambda v: _DM_CONSTRAINT_TYPES.get(str(v), str(v)),
        )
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
        result["indexes"] = group_named(
            index_rows,
            flag_key="unique",
            flag_fn=lambda v: str(v).upper() == "UNIQUE",
        )
        result["namespace_kind"] = "schema"
        return result

    def ensure_atomic(self, tables: tuple[TableRef, ...]) -> None:
        current_schema = None
        for table in tables:
            _name(table.name, "table")
            if table.catalog is not None:
                raise DbError("DM 原子批次不支持跨数据库表名", code="atomic_unsupported")
            schema = table.namespace
            if schema is None:
                if current_schema is None:
                    current_schema = self.query(
                        "SELECT SF_GET_SCHEMA_NAME_BY_ID(CURRENT_SCHID) FROM DUAL", (), 1
                    )["rows"][0][0]
                schema = current_schema
            _name(schema, "schema")
            result, used_fallback = self._query_with_fallback(
                "SELECT O.SUBTYPE$, (O.INFO3 & 255) AS TABLE_KIND, O.VALID "
                "FROM SYS.SYSOBJECTS O JOIN SYS.SYSOBJECTS S ON S.ID = O.SCHID "
                "WHERE S.TYPE$ = 'SCH' AND S.NAME = ? AND O.NAME = ? "
                "AND O.TYPE$ = 'SCHOBJ'",
                (schema, table.name),
                "SELECT TEMPORARY, PARTITIONED, READ_ONLY, STATUS, TABLESPACE_NAME "
                "FROM SYS.ALL_TABLES WHERE OWNER = ? AND TABLE_NAME = ?",
                (schema, table.name),
                2,
            )
            rows = result["rows"]
            valid_table = (
                len(rows) == 1
                and rows[0][:4] == ["N", "NO", "NO", "VALID"]
                and rows[0][4] is not None
                if used_fallback
                else len(rows) == 1 and rows[0] == ["UTAB", 0, "Y"]
            )
            if not valid_table:
                raise DbError(f"DM 原子批次仅支持普通本地表：{schema}.{table.name}", code="atomic_unsupported")
            triggers = self.query(
                "SELECT COUNT(*) FROM SYS.ALL_TRIGGERS WHERE TABLE_OWNER = ? AND TABLE_NAME = ?",
                (schema, table.name), 1,
            )["rows"][0][0]
            if int(triggers):
                raise DbError(f"DM 原子批次不支持带触发器的表：{schema}.{table.name}", code="atomic_unsupported")

    def commit(self) -> None:
        if self._cancelled.is_set():
            raise DbError("DM 调用已取消，尚未提交", code="cancelled")
        self.connection.commit()

    def rollback(self) -> None:
        self.connection.rollback()

    def cancel(self) -> None:
        self._cancelled.set()
        with self._statement_lock:
            if self._active_statement is not None:
                self._active_statement.cancel()

    def close(self) -> None:
        self.connection.close()


def open_session(
    target: Target, *, readonly: bool, timeout: int, database: str | None = None,
) -> DmSession:
    jar = Path(target.options.get("jdbc_jar", _DEFAULT_JDBC_JAR)).expanduser()
    java_home = _resolve_java_home(target)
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
