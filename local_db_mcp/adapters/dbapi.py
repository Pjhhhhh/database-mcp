"""@author Pjh
MySQL 与 psycopg2 的请求会话：限定结果读取量，保留真实事务和取消语义。
"""

from __future__ import annotations

from contextlib import contextmanager
from threading import Lock
from typing import Any, Iterator

from ..models import DbError, Result, Scalar, Session, TableRef, Target


_PG_CONSTRAINT_TYPES = {
    "p": "PRIMARY KEY",
    "u": "UNIQUE",
    "f": "FOREIGN KEY",
    "c": "CHECK",
}


def _group_named(rows: list[list[Any]], *, flag_key: str,
                 flag_fn: Any) -> list[dict[str, Any]]:
    """@author Pjh 按名称聚合约束或索引及其有序列名。"""
    grouped: dict[str, dict[str, Any]] = {}
    for name, flag, col in rows:
        entry = grouped.setdefault(
            str(name),
            {"name": str(name), flag_key: flag_fn(flag), "columns": []},
        )
        if col is not None:
            entry["columns"].append(str(col))
    return list(grouped.values())


def _mysql_options(target: Target, timeout: int, database: str | None) -> dict[str, Any]:
    """@author Pjh
    只从已支持配置构造连接参数；网络超时留出取消清理时间，SQL 期限由公共计时器控制。
    """
    return {
        "host": target.host,
        "port": target.port,
        "user": target.user,
        "password": target.read_password(),
        "database": database,
        "charset": target.options.get("charset", "utf8mb4"),
        "connection_timeout": min(target.connect_timeout, timeout),
        "read_timeout": timeout + target.connect_timeout,
        "write_timeout": timeout + target.connect_timeout,
        "autocommit": False,
        "buffered": False,
        "consume_results": False,
    }


def _identifier(value: str, *, mysql: bool) -> str:
    """@author Pjh
    引用已经归一的目录名称，避免元数据与锁表 SQL 将名称当成语句。
    """
    quote = "`" if mysql else '"'
    return quote + value.replace(quote, quote * 2) + quote


class _DbApiSession:
    """@author Pjh
    拥有单次请求的驱动会话；父级统一决定提交、回滚及关闭，取消只针对本连接。
    """

    def __init__(self, target: Target, connection: Any, *, readonly: bool,
                 timeout: int, database: str | None):
        """@author Pjh 保存本请求的连接身份，关闭与取消共享锁以防连接编号被复用。"""
        self._target = target
        self._connection = connection
        self._mysql = target.engine == "mysql"
        self._readonly = readonly
        self._timeout = timeout
        self._database = database
        self._closed = False
        self._lifecycle_lock = Lock()
        self._connection_id = connection.connection_id if self._mysql else None

    @contextmanager
    def _cursor(self) -> Iterator[Any]:
        """@author Pjh 确保游标关闭，清理错误不覆盖原始执行失败。"""
        cursor = self._connection.cursor()
        failed = False
        try:
            yield cursor
        except BaseException:
            failed = True
            raise
        finally:
            try:
                cursor.close()
            except Exception:
                if not failed:
                    raise

    def _run(self, sql: str, params: tuple[Scalar, ...], limit: int,
             *, write: bool = False) -> Result:
        """@author Pjh
        最多保留 limit 行；MySQL 其余数据分块消费，避免未读结果阻塞后续语句或提交。
        """
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise DbError("结果行数限制必须为正整数", code="invalid_limit")
        with self._cursor() as cursor:
            cursor.execute(sql, params or None)
            columns = [column[0] for column in cursor.description] if cursor.description else []
            sample = cursor.fetchmany(limit + 1) if columns else []
            rows = [list(row) for row in sample[:limit]]
            truncated = len(sample) > limit
            if self._mysql:
                if columns:
                    while cursor.fetchmany(1000):
                        pass
                affected_rows = max(cursor.rowcount, 0)
                # CALL 等语句可能返回后续结果，逐块消费后再关闭同一个游标。
                while cursor.nextset():
                    if cursor.description:
                        while cursor.fetchmany(1000):
                            truncated = True
            else:
                affected_rows = max(cursor.rowcount, 0)
            result: Result = {
                "columns": columns,
                "rows": rows,
                "row_count": len(rows),
                "truncated": truncated,
            }
            if write:
                result["affected_rows"] = affected_rows
            return result

    def query(self, sql: str, params: tuple[Scalar, ...], limit: int) -> Result:
        """@author Pjh 在当前真实事务中执行父级已校验的查询，保留重复列名与列顺序。"""
        return self._run(sql, params, limit)

    def execute(self, sql: str, params: tuple[Scalar, ...], limit: int) -> Result:
        """@author Pjh 执行单条 DDL/DML 或返回结果的语句，提交由父级控制。"""
        return self._run(sql, params, limit, write=True)

    def metadata(self, kind: str, *, database: str | None = None,
                 schema: str | None = None, table: str | None = None,
                 limit: int = 1000) -> Result:
        """@author Pjh
        在只读会话中浏览目录；MySQL 的命名空间是 database，PG/openGauss 是 schema。
        """
        if not self._readonly:
            raise DbError("元数据浏览必须使用只读会话", code="readonly_required")
        if not self._mysql and database is not None and database != self._database:
            raise DbError("切换数据库需要新建目标会话", code="database_mismatch")
        params: tuple[Scalar, ...] = ()
        if kind == "info":
            sql = (
                "SELECT VERSION() AS version, DATABASE() AS database_name, "
                "CURRENT_USER() AS user_name, CONNECTION_ID() AS connection_id"
                if self._mysql else
                "SELECT version() AS version, current_database() AS database_name, "
                "current_user AS user_name, current_schema() AS schema_name, "
                "pg_backend_pid() AS connection_id"
            )
        elif kind == "schemas":
            sql = (
                "SELECT SCHEMA_NAME AS database_name FROM information_schema.SCHEMATA "
                "ORDER BY SCHEMA_NAME" if self._mysql else
                "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name"
            )
        elif kind in {"tables", "columns"}:
            namespace = (database or schema or self._database) if self._mysql else schema
            namespace_sql = "%s" if namespace is not None else (
                "DATABASE()" if self._mysql else "current_schema()"
            )
            if namespace is not None:
                params = (namespace,)
            if kind == "tables":
                sql = (
                    "SELECT table_schema AS table_schema, table_name AS table_name, "
                    "table_type AS table_type "
                    f"FROM information_schema.tables WHERE table_schema = {namespace_sql} "
                    "ORDER BY table_name"
                )
            else:
                if not table:
                    raise DbError("字段浏览需要表名", code="table_required")
                if self._mysql:
                    sql = (
                        "SELECT column_name AS column_name, data_type AS data_type, "
                        "character_maximum_length AS character_maximum_length, "
                        "numeric_precision AS numeric_precision, numeric_scale AS numeric_scale, "
                        "is_nullable AS is_nullable, column_default AS column_default, "
                        "ordinal_position AS ordinal_position, column_comment AS column_comment "
                        "FROM information_schema.columns "
                        f"WHERE table_schema = {namespace_sql} AND table_name = %s "
                        "ORDER BY ordinal_position"
                    )
                else:
                    sql = (
                        "SELECT col.column_name AS column_name, col.data_type AS data_type, "
                        "col.character_maximum_length AS character_maximum_length, "
                        "col.numeric_precision AS numeric_precision, "
                        "col.numeric_scale AS numeric_scale, "
                        "col.is_nullable AS is_nullable, col.column_default AS column_default, "
                        "col.ordinal_position AS ordinal_position, "
                        "pg_catalog.col_description(c.oid, a.attnum) AS column_comment "
                        "FROM information_schema.columns col "
                        "LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = col.table_schema "
                        "LEFT JOIN pg_catalog.pg_class c "
                        "ON c.relnamespace = n.oid AND c.relname = col.table_name "
                        "LEFT JOIN pg_catalog.pg_attribute a "
                        "ON a.attrelid = c.oid AND a.attname = col.column_name "
                        "AND a.attnum > 0 AND NOT a.attisdropped "
                        f"WHERE col.table_schema = {namespace_sql} AND col.table_name = %s "
                        "ORDER BY col.ordinal_position"
                    )
                params += (table,)
        else:
            raise DbError("不支持的元数据种类", code="invalid_metadata_kind")
        result = self.query(sql, params, limit)
        if kind == "columns":
            self._enrich_columns(result, namespace_sql=namespace_sql, params=params, limit=limit)
        result["namespace_kind"] = "database" if self._mysql else "schema"
        return result

    def _enrich_columns(self, result: Result, *, namespace_sql: str,
                        params: tuple[Scalar, ...], limit: int) -> None:
        """@author Pjh 补充表注释、约束与索引摘要，保持兼容原列结果集结构。"""
        if self._mysql:
            tab_rows = self.query(
                "SELECT TABLE_COMMENT FROM information_schema.TABLES "
                f"WHERE TABLE_SCHEMA = {namespace_sql} AND TABLE_NAME = %s",
                params, 1,
            )["rows"]
            raw = tab_rows[0][0] if tab_rows else None
            result["table_comment"] = raw if isinstance(raw, str) and raw.strip() else None
            con_rows = self.query(
                "SELECT tc.CONSTRAINT_NAME, tc.CONSTRAINT_TYPE, kcu.COLUMN_NAME "
                "FROM information_schema.TABLE_CONSTRAINTS tc "
                "LEFT JOIN information_schema.KEY_COLUMN_USAGE kcu "
                "ON tc.CONSTRAINT_SCHEMA = kcu.CONSTRAINT_SCHEMA "
                "AND tc.TABLE_NAME = kcu.TABLE_NAME "
                "AND tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME "
                f"WHERE tc.TABLE_SCHEMA = {namespace_sql} AND tc.TABLE_NAME = %s "
                "ORDER BY tc.CONSTRAINT_NAME, kcu.ORDINAL_POSITION",
                params, limit,
            )["rows"]
            result["constraints"] = _group_named(con_rows, flag_key="type", flag_fn=str)
            idx_rows = self.query(
                "SELECT INDEX_NAME, NON_UNIQUE, COLUMN_NAME "
                "FROM information_schema.STATISTICS "
                f"WHERE TABLE_SCHEMA = {namespace_sql} AND TABLE_NAME = %s "
                "ORDER BY INDEX_NAME, SEQ_IN_INDEX",
                params, limit,
            )["rows"]
            result["indexes"] = _group_named(
                idx_rows, flag_key="unique", flag_fn=lambda v: v is not None and int(v) == 0,
            )
            return

        rel_rows = self.query(
            "SELECT c.oid, pg_catalog.obj_description(c.oid, 'pg_class') "
            "FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = {namespace_sql} AND c.relname = %s",
            params, 1,
        )["rows"]
        if not rel_rows:
            result["table_comment"] = None
            result["constraints"] = []
            result["indexes"] = []
            return
        oid, raw_comment = rel_rows[0]
        result["table_comment"] = raw_comment if isinstance(raw_comment, str) and raw_comment != "" else None
        att_rows = self.query(
            "SELECT attnum, attname FROM pg_catalog.pg_attribute "
            "WHERE attrelid = %s AND attnum > 0 AND NOT attisdropped",
            (oid,), limit,
        )["rows"]
        att_map = {int(num): str(name) for num, name in att_rows}
        con_rows = self.query(
            "SELECT conname, contype, conkey::text FROM pg_catalog.pg_constraint "
            "WHERE conrelid = %s AND contype IN ('p', 'u', 'f', 'c') ORDER BY conname",
            (oid,), limit,
        )["rows"]
        constraints: list[dict[str, Any]] = []
        for con_name, con_type, conkey in con_rows:
            cols: list[str] = []
            if isinstance(conkey, str) and conkey.strip("{}"):
                for token in conkey.strip("{}").split(","):
                    if token.strip():
                        cols.append(att_map.get(int(token), token.strip()))
            constraints.append({
                "name": str(con_name),
                "type": _PG_CONSTRAINT_TYPES.get(str(con_type), str(con_type)),
                "columns": cols,
            })
        result["constraints"] = constraints
        idx_rows = self.query(
            "SELECT ic.relname, ix.indisunique, ix.indkey::text "
            "FROM pg_catalog.pg_index ix "
            "JOIN pg_catalog.pg_class ic ON ic.oid = ix.indexrelid "
            "WHERE ix.indrelid = %s ORDER BY ic.relname",
            (oid,), limit,
        )["rows"]
        indexes: list[dict[str, Any]] = []
        for idx_name, is_unique, indkey in idx_rows:
            cols = []
            if isinstance(indkey, str):
                for token in indkey.split():
                    num = int(token)
                    cols.append("(expr)" if num == 0 else att_map.get(num, str(num)))
            indexes.append({
                "name": str(idx_name),
                "unique": bool(is_unique),
                "columns": cols,
            })
        result["indexes"] = indexes

    def ensure_atomic(self, tables: tuple[TableRef, ...]) -> None:
        """@author Pjh
        执行批次前核验真实表并持有对象锁；不把 view、外部表或非事务存储当作可回滚表。
        """
        for table in dict.fromkeys(tables):
            if self._mysql:
                self._ensure_mysql_table(table)
            else:
                self._ensure_pg_table(table)

    def _ensure_mysql_table(self, table: TableRef) -> None:
        """@author Pjh
        仅接纳 InnoDB 基表；持有元数据锁后核验引擎，触发器的隐含写入不作原子保证。
        """
        if table.catalog is not None:
            raise DbError("MySQL 原子批次不支持三段表标识", code="atomic_unsupported")
        namespace = table.namespace or self._database
        if not namespace:
            raise DbError("原子批次需要明确数据库或完整表名", code="atomic_unsupported")
        name = ".".join(_identifier(part, mysql=True) for part in (namespace, table.name))
        lookup = (
            "SELECT TABLE_TYPE, ENGINE FROM information_schema.TABLES "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s"
        )
        params = (namespace, table.name)
        result = self.query(lookup, params, 2)
        if len(result["rows"]) != 1 or result["rows"][0] != ["BASE TABLE", "InnoDB"]:
            raise DbError("原子批次只支持已确认的 InnoDB 基表", code="atomic_unsupported")
        self.query(f"SELECT 1 FROM {name} LIMIT 0", (), 1)
        if self.query(lookup, params, 2)["rows"] != result["rows"]:
            raise DbError("对象在原子核验期间发生变化", code="atomic_unsupported")
        # 无 TRIGGER 权限时目录会隐藏触发器，不能把空目录当作不存在。
        privileges = self.query(
            "SELECT 1 FROM information_schema.USER_PRIVILEGES "
            "WHERE PRIVILEGE_TYPE = 'TRIGGER' AND NOT @@global.partial_revokes "
            "AND BINARY REPLACE(GRANTEE, CHAR(39), '') = BINARY CURRENT_USER() "
            "UNION ALL SELECT 1 FROM information_schema.SCHEMA_PRIVILEGES "
            "WHERE PRIVILEGE_TYPE = 'TRIGGER' AND TABLE_SCHEMA = %s "
            "AND BINARY REPLACE(GRANTEE, CHAR(39), '') = BINARY CURRENT_USER() "
            "UNION ALL SELECT 1 FROM information_schema.TABLE_PRIVILEGES "
            "WHERE PRIVILEGE_TYPE = 'TRIGGER' AND TABLE_SCHEMA = %s AND TABLE_NAME = %s "
            "AND BINARY REPLACE(GRANTEE, CHAR(39), '') = BINARY CURRENT_USER() LIMIT 1",
            (namespace, namespace, table.name), 1,
        )
        if not privileges["rows"]:
            raise DbError("无法证明目标表触发器目录完整可见", code="atomic_unsupported")
        triggers = self.query(
            "SELECT TRIGGER_NAME FROM information_schema.TRIGGERS "
            "WHERE EVENT_OBJECT_SCHEMA = %s AND EVENT_OBJECT_TABLE = %s",
            (namespace, table.name), 1,
        )
        if triggers["rows"]:
            raise DbError("带触发器表的隐含写入尚不能保证回滚", code="atomic_unsupported")

    def _ensure_pg_table(self, table: TableRef) -> None:
        """@author Pjh
        PG 检查普通表与分区继承链，openGauss 的本地分区属于普通表；外部对象拒绝进入批次。
        """
        if table.catalog is not None and table.catalog != self._database:
            raise DbError("原子批次不支持跨数据库对象", code="atomic_unsupported")
        condition = "n.nspname = %s" if table.namespace is not None else "pg_table_is_visible(c.oid)"
        params = (table.name, table.namespace) if table.namespace is not None else (table.name,)
        lookup = (
            "SELECT c.oid, n.nspname, c.relkind FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE c.relname = %s AND {condition}"
        )
        result = self.query(lookup, params, 2)
        if len(result["rows"]) != 1 or result["rows"][0][2] not in {"r", "p"}:
            raise DbError("原子批次只支持已确认的普通表或本地分区表", code="atomic_unsupported")
        oid, namespace, _ = result["rows"][0]
        name = ".".join(_identifier(part, mysql=False) for part in (namespace, table.name))
        self.query(f"LOCK TABLE {name} IN ACCESS SHARE MODE", (), 1)
        if self.query(lookup, params, 2)["rows"] != result["rows"]:
            raise DbError("对象在原子核验期间发生变化", code="atomic_unsupported")
        descendants = self.query(
            "WITH RECURSIVE relations(oid) AS ("
            "SELECT %s::oid UNION SELECT i.inhrelid FROM pg_catalog.pg_inherits i "
            "JOIN relations r ON i.inhparent = r.oid) "
            "SELECT c.relkind FROM relations r JOIN pg_catalog.pg_class c ON c.oid = r.oid "
            "WHERE c.relkind NOT IN ('r', 'p')", (oid,), 1,
        )
        if descendants["rows"]:
            raise DbError("分区或继承链包含不支持原子回滚的对象", code="atomic_unsupported")

    def commit(self) -> None:
        """@author Pjh 提交当前请求，连接异常原样交由父级判定提交结果不明。"""
        self._connection.commit()

    def rollback(self) -> None:
        """@author Pjh 回滚当前请求，失败继续向父级呈现而不宣称已回滚。"""
        self._connection.rollback()

    def cancel(self) -> None:
        """@author Pjh
        PG 使用独立取消通道；MySQL 通过另一条短连接终止本会话查询，不在忙连接上发命令。
        """
        with self._lifecycle_lock:
            if self._closed:
                return
            if not self._mysql:
                self._connection.cancel()
                return
            import mysql.connector

            timeout = min(self._timeout, 5)
            options = _mysql_options(self._target, timeout, None)
            options["autocommit"] = True
            control = mysql.connector.connect(**options)
            cursor = None
            failed = False
            try:
                cursor = control.cursor()
                cursor.execute(f"KILL QUERY {int(self._connection_id)}")
            except BaseException:
                failed = True
                raise
            finally:
                try:
                    if cursor is not None:
                        cursor.close()
                except Exception:
                    if not failed:
                        raise
                finally:
                    control.close()

    def close(self) -> None:
        """@author Pjh 关闭请求连接，等待正在发送的取消完成以防编号被其他会话复用。"""
        with self._lifecycle_lock:
            if not self._closed:
                self._closed = True
                self._connection.close()


def open_session(target: Target, *, readonly: bool, timeout: int,
                 database: str | None = None) -> Session:
    """@author Pjh
    延迟装载驱动，在首条业务 SQL 前设置真实事务和超时；初始化失败关闭已建连接。
    """
    if target.engine not in {"mysql", "opengauss", "postgresql"}:
        raise DbError("DB-API adapter 不支持该数据库类型", code="unsupported_engine")
    if timeout < 1 or target.connect_timeout < 1:
        raise DbError("数据库超时必须为正整数秒", code="invalid_timeout")
    selected_database = database if database is not None else target.database
    connection = None
    try:
        if target.engine == "mysql":
            import mysql.connector

            connection = mysql.connector.connect(**_mysql_options(target, timeout, selected_database))
            connection.start_transaction(readonly=readonly)
        else:
            import psycopg2

            connection = psycopg2.connect(
                host=target.host, port=target.port, user=target.user,
                password=target.read_password(), database=selected_database,
                connect_timeout=min(target.connect_timeout, timeout),
                application_name=target.options.get("application_name", f"local-db-mcp:{target.engine}"),
            )
            selected_database = connection.info.dbname
            connection.set_session(readonly=readonly, autocommit=False)
            cursor = connection.cursor()
            try:
                cursor.execute("SET LOCAL statement_timeout = %s", (timeout * 1000,))
            finally:
                cursor.close()
        return _DbApiSession(target, connection, readonly=readonly,
                             timeout=timeout, database=selected_database)
    except BaseException:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
        raise
