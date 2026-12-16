from __future__ import annotations

import os
import stat
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock, patch

from local_db_mcp.adapters import dm as dm_adapter
from local_db_mcp.dm_init import _write_pending_password, load_init_target
from local_db_mcp.models import DbError, TableRef, Target

_REPO_ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def _outside_temp_dir():
    sys_tmp = Path(tempfile.gettempdir()).resolve()
    base = None if not sys_tmp.is_relative_to(_REPO_ROOT) else Path("/tmp")
    with tempfile.TemporaryDirectory(dir=base) as temp_dir:
        yield Path(temp_dir)


class DmAdapterAndInitTest(unittest.TestCase):
    def test_password_file_must_be_private(self) -> None:
        with _outside_temp_dir() as root:
            path = root / "dm.password"
            path.write_text("test-secret", encoding="utf-8")
            target = Target(
                name="dm", engine="dm", host="127.0.0.1", port=5236,
                user="SYSDBA", password_file=path,
            )
            os.chmod(path, 0o644)
            with self.assertRaises(PermissionError):
                target.read_password()
            os.chmod(path, 0o600)
            self.assertEqual("test-secret", target.read_password())

    def test_complex_values_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            dm_adapter._validate_scalar(["not", "scalar"])

    def test_pending_password_file_is_private_and_outside_repo(self) -> None:
        with _outside_temp_dir() as root:
            pending = _write_pending_password(root / "dm.password", "test-secret")
            self.assertEqual(0o600, stat.S_IMODE(pending.stat().st_mode))
        with self.assertRaises(DbError) as ctx:
            _write_pending_password(_REPO_ROOT / "dm.password", "test-secret")
        self.assertEqual("invalid_config", ctx.exception.code)

    def test_find_jvm_library_supports_cross_platform_layouts(self) -> None:
        for rel in ("lib/libjli.dylib", "lib/server/libjvm.so", "bin/server/jvm.dll"):
            with _outside_temp_dir() as java_home:
                lib = java_home / rel
                lib.parent.mkdir(parents=True)
                lib.touch()
                self.assertEqual(lib, dm_adapter._find_jvm_library(java_home))

        with _outside_temp_dir() as empty_home:
            with self.assertRaises(FileNotFoundError):
                dm_adapter._find_jvm_library(empty_home)

    def test_jvm_uses_explicit_java_library(self) -> None:
        with _outside_temp_dir() as root:
            java_home = root / "jdk-17"
            jvm = java_home / "lib/server/libjvm.so"
            jar = root / "DmJdbcDriver8.jar"
            jvm.parent.mkdir(parents=True)
            jvm.touch()
            jar.touch()
            with (
                patch.object(dm_adapter.jpype, "isJVMStarted", return_value=False),
                patch.object(dm_adapter.jpype, "startJVM") as start_jvm,
            ):
                dm_adapter._ensure_jvm(jar, java_home)
            start_jvm.assert_called_once_with(str(jvm), classpath=[str(jar)], convertStrings=True)

    def test_load_init_target_reads_env_and_java_home(self) -> None:
        with _outside_temp_dir() as root:
            pwd = root / "custom.password"
            env = {
                "DM8_HOST": "10.0.0.2",
                "DM8_PORT": "15236",
                "DM8_USER": "APP_READER",
                "DM8_PASSWORD_FILE": str(pwd),
                "JAVA_HOME": str(root / "jdk17"),
            }
            with patch.dict(os.environ, env, clear=False):
                target = load_init_target()
            self.assertEqual("10.0.0.2", target.host)
            self.assertEqual(15236, target.port)
            self.assertEqual("APP_READER", target.user)
            self.assertEqual(pwd.resolve(), target.password_file)
            self.assertEqual(str(root / "jdk17"), target.options["java_home"])

    def test_open_session_passes_custom_dm_user(self) -> None:
        with _outside_temp_dir() as root:
            pwd = root / "dm_ro.password"
            pwd.write_text("secret-value", encoding="utf-8")
            os.chmod(pwd, 0o600)
            target = Target(
                name="dm-ro",
                engine="dm",
                host="127.0.0.1",
                port=5236,
                user="APP_READER",
                password_file=pwd,
                options={"jdbc_jar": str(root / "DmJdbcDriver8.jar"), "java_home": str(root)},
            )
            fake_conn = MagicMock()
            fake_manager = MagicMock()
            fake_manager.getConnection.return_value = fake_conn
            fake_system = MagicMock()
            fake_system.getProperty.return_value = "17"

            def jclass_side_effect(name: str):
                if name == "java.lang.System":
                    return fake_system
                if name == "java.sql.DriverManager":
                    return fake_manager
                return MagicMock()

            with (
                patch.object(dm_adapter, "_ensure_jvm"),
                patch.object(dm_adapter.jpype, "JClass", side_effect=jclass_side_effect),
            ):
                session = dm_adapter.open_session(target, readonly=True, timeout=5)
                try:
                    args = fake_manager.getConnection.call_args[0]
                    self.assertEqual("APP_READER", args[1])
                    self.assertEqual("secret-value", args[2])
                finally:
                    session.close()

    def test_dm_metadata_contract_and_info_fallback(self) -> None:
        session = dm_adapter.DmSession(MagicMock(), timeout=5)
        fallback_result = {
            "columns": ["DATABASE_NAME", "USER_NAME", "SCHEMA_NAME"],
            "rows": [[None, "APP_READER", "APP_READER"]],
            "row_count": 1,
            "truncated": False,
        }
        with patch.object(
            session,
            "query",
            side_effect=[RuntimeError("no privilege on SYS.V$DATABASE"), fallback_result],
        ) as mock_query:
            res = session.metadata("info")
        self.assertEqual("schema", res["namespace_kind"])
        self.assertEqual([[None, "APP_READER", "APP_READER"]], res["rows"])
        self.assertEqual(2, mock_query.call_count)
        self.assertIn("FROM DUAL", mock_query.call_args_list[1][0][0])

        with self.assertRaises(DbError) as ctx_kind:
            session.metadata("unknown")
        self.assertEqual("invalid_metadata_kind", ctx_kind.exception.code)

        with self.assertRaises(DbError) as ctx_table:
            session.metadata("columns", schema="SYSDBA")
        self.assertEqual("table_required", ctx_table.exception.code)

    def test_dm_ensure_atomic_uses_unified_error_code(self) -> None:
        session = dm_adapter.DmSession(MagicMock(), timeout=5)
        with patch.object(
            session,
            "query",
            return_value={"columns": [], "rows": [["VIEW", 0, "Y"]], "row_count": 1, "truncated": False},
        ):
            with self.assertRaises(DbError) as ctx:
                session.ensure_atomic((TableRef("MY_VIEW", "SYSDBA"),))
        self.assertEqual("atomic_unsupported", ctx.exception.code)

    def test_dm_columns_metadata_includes_comments_constraints_indexes(self) -> None:
        session = dm_adapter.DmSession(MagicMock(), timeout=5)
        cols_res = {
            "columns": [
                "SCHEMA_NAME", "OWNER", "TABLE_NAME", "COLUMN_ID", "COLUMN_NAME",
                "DATA_TYPE", "DATA_LENGTH", "DATA_PRECISION", "DATA_SCALE",
                "NULLABLE", "DATA_DEFAULT", "COLUMN_COMMENT",
            ],
            "rows": [
                ["SYSDBA", "SYSDBA", "DEMO", 1, "ID", "INT", 4, None, None, "N", None, "主键ID"],
                ["SYSDBA", "SYSDBA", "DEMO", 2, "CODE", "VARCHAR", 32, None, None, "N", None, "编码"],
            ],
            "row_count": 2,
            "truncated": False,
        }
        tab_comment_res = {"columns": ["COMMENTS"], "rows": [["测试表注释"]], "row_count": 1, "truncated": False}
        cons_res = {
            "columns": ["CONSTRAINT_NAME", "CONSTRAINT_TYPE", "COLUMN_NAME"],
            "rows": [["PK_DEMO", "P", "ID"], ["UQ_DEMO_CODE", "U", "CODE"]],
            "row_count": 2,
            "truncated": False,
        }
        idx_res = {
            "columns": ["INDEX_NAME", "UNIQUENESS", "COLUMN_NAME"],
            "rows": [["IDX_DEMO_CODE", "UNIQUE", "CODE"]],
            "row_count": 1,
            "truncated": False,
        }
        with patch.object(
            session,
            "query",
            side_effect=[cols_res, tab_comment_res, cons_res, idx_res],
        ):
            res = session.metadata("columns", schema="SYSDBA", table="DEMO")
        self.assertEqual("schema", res["namespace_kind"])
        self.assertEqual("测试表注释", res["table_comment"])
        self.assertEqual(
            [
                {"name": "PK_DEMO", "type": "PRIMARY KEY", "columns": ["ID"]},
                {"name": "UQ_DEMO_CODE", "type": "UNIQUE", "columns": ["CODE"]},
            ],
            res["constraints"],
        )
        self.assertEqual(
            [{"name": "IDX_DEMO_CODE", "unique": True, "columns": ["CODE"]}],
            res["indexes"],
        )

    def test_dm_metadata_and_atomic_fall_back_when_sysobjects_denied(self) -> None:
        session = dm_adapter.DmSession(MagicMock(), timeout=5)
        denied = RuntimeError("没有[SYS.SYSOBJECTS]对象的查询权限")

        with patch.object(
            session,
            "query",
            side_effect=[
                denied,
                {"columns": ["SCHEMA_NAME", "OWNER"], "rows": [["INFRA", "INFRA"]], "row_count": 1, "truncated": False},
            ],
        ) as mock_query:
            res = session.metadata("schemas", schema="INFRA")
        self.assertEqual([["INFRA", "INFRA"]], res["rows"])
        self.assertIn("SYS.ALL_USERS", mock_query.call_args_list[1][0][0])

        with patch.object(
            session,
            "query",
            side_effect=[
                denied,
                {
                    "columns": ["SCHEMA_NAME", "OWNER", "TABLE_NAME", "TABLE_TYPE"],
                    "rows": [["INFRA", "INFRA", "T1", "TABLE"]],
                    "row_count": 1,
                    "truncated": False,
                },
            ],
        ) as mock_query:
            res = session.metadata("tables", schema="INFRA", table="T1")
        self.assertEqual([["INFRA", "INFRA", "T1", "TABLE"]], res["rows"])
        self.assertIn("SYS.ALL_OBJECTS", mock_query.call_args_list[1][0][0])

        cols_res = {
            "columns": ["SCHEMA_NAME", "OWNER", "TABLE_NAME", "COLUMN_ID", "COLUMN_NAME",
                        "DATA_TYPE", "DATA_LENGTH", "DATA_PRECISION", "DATA_SCALE",
                        "NULLABLE", "DATA_DEFAULT", "COLUMN_COMMENT"],
            "rows": [["INFRA", "INFRA", "T1", 1, "ID", "INT", 4, None, None, "N", None, None]],
            "row_count": 1,
            "truncated": False,
        }
        empty = {"columns": [], "rows": [], "row_count": 0, "truncated": False}
        with patch.object(
            session,
            "query",
            side_effect=[denied, cols_res, empty, empty, empty],
        ) as mock_query:
            res = session.metadata("columns", schema="INFRA", table="T1")
        self.assertEqual("INFRA", res["rows"][0][1])
        self.assertNotIn("SYS.SYSOBJECTS", mock_query.call_args_list[1][0][0])

        with patch.object(
            session,
            "query",
            side_effect=[
                denied,
                {"columns": [], "rows": [["N", "NO", "NO", "VALID", "MAIN"]], "row_count": 1, "truncated": False},
                {"columns": [], "rows": [[0]], "row_count": 1, "truncated": False},
            ],
        ):
            session.ensure_atomic((TableRef("T1", "INFRA"),))

        with patch.object(
            session,
            "query",
            side_effect=[
                denied,
                {"columns": [], "rows": [["Y", "NO", "NO", "VALID", "MAIN"]], "row_count": 1, "truncated": False},
            ],
        ):
            with self.assertRaises(DbError) as ctx:
                session.ensure_atomic((TableRef("TMP_T", "INFRA"),))
        self.assertEqual("atomic_unsupported", ctx.exception.code)


if __name__ == "__main__":
    unittest.main()
