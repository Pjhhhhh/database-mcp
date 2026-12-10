from __future__ import annotations

import asyncio
import json
import os
import tempfile
import threading
import time
import unittest
from contextlib import contextmanager
from pathlib import Path

from local_db_mcp.config import load_targets, resolve_target
from local_db_mcp.core import Runtime
from local_db_mcp.models import DbError, Result, Scalar, Statement, TableRef, Target
from local_db_mcp.policy import atomic_tables, query_sql, single_sql

_REPO_ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def _outside_temp_dir():
    sys_tmp = Path(tempfile.gettempdir()).resolve()
    base = None if not sys_tmp.is_relative_to(_REPO_ROOT) else Path("/tmp")
    with tempfile.TemporaryDirectory(dir=base) as temp_dir:
        yield Path(temp_dir)


class FakeSession:
    def __init__(
        self,
        *,
        on_query=None,
        on_execute=None,
        on_commit=None,
        on_close=None,
        on_ensure_atomic=None,
    ):
        self.on_query = on_query
        self.on_execute = on_execute
        self.on_commit = on_commit
        self.on_close = on_close
        self.committed = False
        self.rolled_back = False
        self.cancelled = False
        self.closed = False
        self.on_ensure_atomic = on_ensure_atomic

    def query(self, sql: str, params: tuple[Scalar, ...], limit: int) -> Result:
        if self.on_query is not None:
            return self.on_query(self, sql, params, limit)
        return {"columns": ["ok"], "rows": [[1]], "row_count": 1, "truncated": False}

    def execute(self, sql: str, params: tuple[Scalar, ...], limit: int) -> Result:
        if self.on_execute is not None:
            return self.on_execute(self, sql, params, limit)
        return {"columns": [], "rows": [], "row_count": 0, "truncated": False, "affected_rows": 1}

    def metadata(self, kind: str, *, database=None, schema=None, table=None, limit=1000) -> Result:
        return {"columns": ["kind"], "rows": [[kind]], "row_count": 1, "truncated": False}

    def ensure_atomic(self, tables: tuple[TableRef, ...]) -> None:
        if self.on_ensure_atomic is not None:
            self.on_ensure_atomic(tables)

    def commit(self) -> None:
        if self.on_commit is not None:
            self.on_commit()
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def cancel(self) -> None:
        self.cancelled = True

    def close(self) -> None:
        self.closed = True
        if self.on_close is not None:
            self.on_close()


class PolicyTest(unittest.TestCase):
    def test_single_sql_allows_transaction_word_inside_string_literal(self) -> None:
        single_sql("SET @msg = 'transaction ok'", "mysql")
        single_sql("SET SESSION my_var = 'autocommit value'", "postgresql")

    def test_single_sql_rejects_transaction_control_statements(self) -> None:
        for sql in ("SET TRANSACTION READ ONLY", "SET AUTOCOMMIT = 0", "PREPARE TRANSACTION 'tx1'"):
            with self.assertRaises(DbError) as ctx:
                single_sql(sql, "postgresql")
            self.assertEqual("transaction_control", ctx.exception.code)

    def test_executable_comment_reports_exact_error_code(self) -> None:
        with self.assertRaises(DbError) as ctx:
            query_sql("SELECT 1 /*! SELECT 2 */", "mysql", 10)
        self.assertEqual("unsafe_executable_comment", ctx.exception.code)

        with self.assertRaises(DbError) as ctx_batch:
            atomic_tables((Statement("INSERT INTO t (id) VALUES (1) /*! , (2) */"),), "mysql")
        self.assertEqual("unsafe_executable_comment", ctx_batch.exception.code)

    def test_atomic_tables_skips_cte_reads_but_keeps_same_name_insert_target(self) -> None:
        refs = atomic_tables(
            (Statement("INSERT INTO demo WITH demo AS (SELECT 1 AS id) SELECT id FROM src"),),
            "postgresql",
        )
        self.assertEqual((TableRef("demo"), TableRef("src")), refs)

    def test_query_sql_rejects_modifying_cte_and_explain_delete(self) -> None:
        for sql in (
            "WITH x AS (DELETE FROM t RETURNING id) SELECT * FROM x",
            "EXPLAIN ANALYZE DELETE FROM t",
            "SELECT 1; DELETE FROM t",
        ):
            with self.assertRaises(DbError):
                query_sql(sql, "postgresql", 10)


class ConfigTest(unittest.TestCase):
    def test_load_targets_enforces_credentials_and_allows_any_dm_user(self) -> None:
        with _outside_temp_dir() as root:
            pwd = root / "secret.password"
            pwd.write_text("top-secret", encoding="utf-8")
            os.chmod(pwd, 0o600)
            cfg = root / "connections.json"
            cfg.write_text(json.dumps({
                "version": 1,
                "connections": {
                    "dm-ro": {
                        "engine": "dm", "host": "127.0.0.1", "port": 5236,
                        "user": "APP_READER", "password_file": str(pwd),
                    },
                    "pg-1": {
                        "engine": "postgresql", "host": "127.0.0.1", "port": 5432,
                        "user": "pguser", "database": "app", "password_file": str(pwd),
                    },
                },
            }), encoding="utf-8")
            dm_targets = load_targets(cfg, "dm")
            self.assertEqual("APP_READER", resolve_target(dm_targets, None).user)

            cfg.write_text(json.dumps({
                "version": 1,
                "connections": {
                    "bad": {
                        "engine": "mysql", "host": "127.0.0.1", "port": 3306,
                        "user": "u", "password": "plaintext-password",
                    }
                },
            }), encoding="utf-8")
            with self.assertRaises(DbError) as ctx:
                load_targets(cfg, "mysql")
            self.assertEqual("invalid_config", ctx.exception.code)


class RuntimeInterfaceTest(unittest.IsolatedAsyncioTestCase):
    def _make_target(self, root: Path, secret: str = "s3cr3t!") -> Target:
        pwd = root / "db.password"
        pwd.write_text(secret, encoding="utf-8")
        os.chmod(pwd, 0o600)
        return Target(
            name="pg-test", engine="postgresql", host="127.0.0.1",
            port=5432, user="tester", password_file=pwd, database="app",
        )

    async def test_five_outcomes_and_secret_redaction(self) -> None:
        with _outside_temp_dir() as root:
            target = self._make_target(root, secret="SuperSecretPwd99")
            targets = {"pg-test": target}

            # 1. read_only
            sess_ro = FakeSession()
            rt = Runtime("postgresql", targets, opener=lambda *a, **k: sess_ro)
            try:
                res = await rt.invoke("query", sql="SELECT 1")
                self.assertEqual("read_only", res["outcome"])
                self.assertTrue(sess_ro.rolled_back and sess_ro.closed and not sess_ro.committed)
            finally:
                await rt.aclose()

            # 2. committed
            sess_ok = FakeSession()
            rt = Runtime("postgresql", targets, opener=lambda *a, **k: sess_ok)
            try:
                res = await rt.invoke("execute", sql="INSERT INTO t(id) VALUES (1)")
                self.assertEqual("committed", res["outcome"])
                self.assertTrue(sess_ok.committed and sess_ok.closed)
            finally:
                await rt.aclose()

            # 3. rolled_back (atomic batch mid-failure)
            calls = []

            def fail_second(sess, sql, params, limit):
                calls.append(sql)
                if len(calls) == 2:
                    raise RuntimeError("duplicate key SuperSecretPwd99")
                return {"columns": [], "rows": [], "row_count": 0, "truncated": False, "affected_rows": 1}

            sess_rb = FakeSession(on_execute=fail_second)
            rt = Runtime("postgresql", targets, opener=lambda *a, **k: sess_rb)
            try:
                with self.assertRaises(DbError) as ctx:
                    await rt.invoke(
                        "execute",
                        statements=[
                            {"sql": "INSERT INTO t(id) VALUES (1)"},
                            {"sql": "INSERT INTO t(id) VALUES (1)"},
                        ],
                    )
                self.assertEqual("rolled_back", ctx.exception.outcome)
                self.assertNotIn("SuperSecretPwd99", str(ctx.exception))
                self.assertIn("[已隐藏]", str(ctx.exception))
            finally:
                await rt.aclose()

            # 4. unknown (commit fails after single write)
            sess_unk = FakeSession(on_commit=lambda: (_ for _ in ()).throw(RuntimeError("lost conn")))
            rt = Runtime("postgresql", targets, opener=lambda *a, **k: sess_unk)
            try:
                with self.assertRaises(DbError) as ctx_unk:
                    await rt.invoke("execute", sql="DELETE FROM t WHERE id = 1")
                self.assertEqual("unknown", ctx_unk.exception.outcome)
            finally:
                await rt.aclose()

            # 5. not_started (invalid limit)
            rt = Runtime("postgresql", targets, opener=lambda *a, **k: FakeSession())
            try:
                with self.assertRaises(DbError) as ctx_ns:
                    await rt.invoke("query", sql="SELECT 1", limit=9999)
                self.assertEqual("not_started", ctx_ns.exception.outcome)
                self.assertEqual("invalid_limit", ctx_ns.exception.code)
            finally:
                await rt.aclose()

    async def test_timeout_and_cancellation_trigger_session_cancel(self) -> None:
        with _outside_temp_dir() as root:
            target = self._make_target(root)
            cancel_event = threading.Event()

            def slow_query(sess, sql, params, limit):
                cancel_event.wait(timeout=3)
                raise RuntimeError("cancelled by driver")

            class CancelAwareSession(FakeSession):
                def cancel(self) -> None:
                    super().cancel()
                    cancel_event.set()

            sess = CancelAwareSession(on_query=slow_query)
            rt = Runtime("postgresql", {"pg-test": target}, opener=lambda *a, **k: sess)
            try:
                with self.assertRaises(DbError) as ctx:
                    await rt.invoke("query", sql="SELECT 1", timeout_seconds=1)
                self.assertEqual("timeout", ctx.exception.code)
                self.assertTrue(sess.cancelled and sess.closed)
            finally:
                await rt.aclose()

            cancel_event.clear()
            sess2 = CancelAwareSession(on_query=slow_query)
            rt2 = Runtime("postgresql", {"pg-test": target}, opener=lambda *a, **k: sess2)
            try:
                task = asyncio.create_task(rt2.invoke("query", sql="SELECT 1", timeout_seconds=30))
                await asyncio.sleep(0.05)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                for _ in range(20):
                    if sess2.closed:
                        break
                    await asyncio.sleep(0.05)
                self.assertTrue(sess2.cancelled and sess2.closed)
            finally:
                await rt2.aclose()


if __name__ == "__main__":
    unittest.main()
