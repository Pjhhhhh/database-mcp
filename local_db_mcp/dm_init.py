from __future__ import annotations

import getpass
import os
import secrets
from pathlib import Path

from .adapters.dm import open_session
from .config import ensure_outside_repo
from .models import Target

_DEFAULT_MACOS_JAVA_HOME = "/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home"


def load_init_target(password_file: Path | None = None) -> Target:
    java_home = os.getenv("DM8_JAVA_HOME") or os.getenv("JAVA_HOME")
    if not java_home and Path(_DEFAULT_MACOS_JAVA_HOME).is_dir():
        java_home = _DEFAULT_MACOS_JAVA_HOME
    options = {
        "jdbc_jar": str(
            Path(
                os.getenv("DM8_JDBC_JAR", "~/.config/database-mcp/drivers/DmJdbcDriver8.jar")
            ).expanduser()
        ),
    }
    if java_home:
        options["java_home"] = str(Path(java_home).expanduser())
    resolved_pwd = (
        Path(os.getenv("DM8_PASSWORD_FILE", "~/.config/database-mcp/dm.password"))
        if password_file is None
        else password_file
    )
    return Target(
        name="dm",
        engine="dm",
        host=os.getenv("DM8_HOST", "127.0.0.1"),
        port=int(os.getenv("DM8_PORT", "5236")),
        user=os.getenv("DM8_USER", "SYSDBA"),
        password_file=ensure_outside_repo(resolved_pwd),
        options=options,
    )


def _write_pending_password(path: Path, password: str) -> Path:
    resolved = ensure_outside_repo(path)
    resolved.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(resolved.parent, 0o700)
    pending = resolved.with_suffix(resolved.suffix + ".pending")
    descriptor = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        os.fchmod(handle.fileno(), 0o600)
        handle.write(password)
    return pending


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _smoke_test(target: Target) -> None:
    session = open_session(target, readonly=False, timeout=target.statement_timeout)
    created = False
    table = ""
    try:
        rows = session.query(
            "SELECT USER, SF_GET_SCHEMA_NAME_BY_ID(CURRENT_SCHID) FROM DUAL", (), 1
        )["rows"]
        if not rows or rows[0][0] != target.user:
            raise RuntimeError(
                f"初始化连接身份与预期不符：{rows[0][0] if rows else None} != {target.user}"
            )
        schema = str(rows[0][1])
        table = f'{_quote_ident(schema)}."MCP_SMOKE_{secrets.token_hex(4).upper()}"'
        session.execute(f"CREATE TABLE {table} (ID INT PRIMARY KEY, NAME VARCHAR(64))", (), 1)
        created = True
        session.execute(f"INSERT INTO {table} (ID, NAME) VALUES (?, ?)", (1, "新增"), 1)
        session.execute(f"UPDATE {table} SET NAME = ? WHERE ID = ?", ("修改", 1), 1)
        rows = session.query(f"SELECT NAME FROM {table} WHERE ID = ?", (1,), 1)["rows"]
        if rows != [["修改"]]:
            raise RuntimeError("CRUD 冒烟查询结果不符合预期")
        session.execute(f"DELETE FROM {table} WHERE ID = ?", (1,), 1)
        if session.query(f"SELECT ID FROM {table}", (), 1)["rows"]:
            raise RuntimeError("CRUD 冒烟删除未生效")
        session.commit()
    except BaseException:
        session.rollback()
        raise
    finally:
        try:
            if created and table:
                try:
                    session.execute(f"DROP TABLE {table}", (), 1)
                    session.commit()
                except BaseException:
                    session.rollback()
                    raise
        finally:
            session.close()


def init_database() -> None:
    target = load_init_target()
    password = getpass.getpass(f"请输入 DM8 用户 {target.user} 的密码（不会回显或保存到日志）：")
    if not password:
        raise SystemExit("密码不能为空")
    pending = _write_pending_password(target.password_file, password)
    try:
        _smoke_test(load_init_target(pending))
        os.replace(pending, target.password_file)
        os.chmod(target.password_file, 0o600)
    except Exception:
        print(f"初始化未完成；待用密码保留在：{pending}")
        raise
    print(f"{target.user} 密码文件已就绪，权限为 600：{target.password_file}")
    print("真实新增、查询、修改、删除冒烟通过，临时表已清理。")
