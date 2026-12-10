"""@author Pjh
覆盖 DM 凭据权限、标量校验、显式 JVM 启动、非 SYSDBA 账号兼容及表元数据组装的最小单元测试。
"""

from __future__ import annotations

import json
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from local_db_mcp.adapters import dm as dm_adapter
from local_db_mcp.config import load_targets
from local_db_mcp.dm_init import _write_pending_password


class DmSafetyAndMetadataTest(unittest.TestCase):
    def test_password_file_must_be_private(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "dm.password"
            path.write_text("test-secret", encoding="utf-8")
            config = dm_adapter.Config(
                host="127.0.0.1",
                port=25236,
                password_file=path,
                jdbc_jar=Path(temp_dir) / "DmJdbcDriver8.jar",
                java_home=Path(temp_dir),
            )
            os.chmod(path, 0o644)
            with self.assertRaises(PermissionError):
                config.read_password()
            os.chmod(path, 0o600)
            self.assertEqual("test-secret", config.read_password())

    def test_complex_values_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            dm_adapter._validate_scalar(["not", "scalar"])

    def test_pending_password_file_is_private(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temp_dir:
            pending = _write_pending_password(Path(temp_dir) / "dm.password", "test-secret")
            self.assertEqual(0o600, stat.S_IMODE(pending.stat().st_mode))
        with self.assertRaises(ValueError):
            _write_pending_password(Path(__file__).resolve().parent / "dm.password", "test-secret")

    def test_jvm_uses_explicit_java_library(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            java_home = root / "jdk-17"
            jvm = java_home / "lib/libjli.dylib"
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

    def test_load_targets_allows_non_sysdba_dm_user(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temp_dir:
            root = Path(temp_dir)
            pwd = root / "dm_ro.password"
            pwd.write_text("secret", encoding="utf-8")
            os.chmod(pwd, 0o600)
            cfg = root / "connections.json"
            cfg.write_text(json.dumps({
                "version": 1,
                "connections": {
                    "dm-ro": {
                        "engine": "dm",
                        "host": "127.0.0.1",
                        "port": 25236,
                        "user": "APP_READER",
                        "password_file": str(pwd),
                    }
                },
            }), encoding="utf-8")
            targets = load_targets(cfg, "dm")
            self.assertEqual("APP_READER", targets["dm-ro"].user)

    def test_open_session_passes_custom_dm_user(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temp_dir:
            root = Path(temp_dir)
            pwd = root / "dm_ro.password"
            pwd.write_text("secret-value", encoding="utf-8")
            os.chmod(pwd, 0o600)
            target = dm_adapter.Config(
                host="127.0.0.1",
                port=25236,
                user="APP_READER",
                password_file=pwd,
                jdbc_jar=root / "DmJdbcDriver8.jar",
                java_home=root,
            ).to_target()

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

    def test_dm_info_falls_back_when_v_database_denied(self) -> None:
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
        self.assertEqual([[None, "APP_READER", "APP_READER"]], res["rows"])
        self.assertEqual(2, mock_query.call_count)
        self.assertIn("FROM DUAL", mock_query.call_args_list[1][0][0])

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
            "rows": [
                ["PK_DEMO", "P", "ID"],
                ["UQ_DEMO_CODE", "U", "CODE"],
            ],
            "row_count": 2,
            "truncated": False,
        }
        idx_res = {
            "columns": ["INDEX_NAME", "UNIQUENESS", "COLUMN_NAME"],
            "rows": [
                ["IDX_DEMO_CODE", "UNIQUE", "CODE"],
            ],
            "row_count": 1,
            "truncated": False,
        }
        with patch.object(
            session,
            "query",
            side_effect=[cols_res, tab_comment_res, cons_res, idx_res],
        ):
            res = session.metadata("columns", schema="SYSDBA", table="DEMO")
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


if __name__ == "__main__":
    unittest.main()
