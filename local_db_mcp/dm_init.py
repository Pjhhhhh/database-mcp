"""@author Pjh
达梦 MCP 初始化向导：验证账号、凭据与临时表 CRUD，并将口令写入仓库外 600 权限文件。
"""

from __future__ import annotations

import getpass
import os
import secrets
from pathlib import Path

from .adapters.dm import Config, open_session
from .models import Target


def _write_pending_password(path: Path, password: str) -> Path:
    """@author Pjh 将初始化凭据写入私有目录中的待用文件。"""
    path = path.expanduser().resolve()
    repo_root = Path(__file__).resolve().parents[1]
    if path.is_relative_to(repo_root):
        raise ValueError("凭据文件必须保存在代码仓库之外")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    pending = path.with_suffix(path.suffix + ".pending")
    descriptor = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        os.fchmod(handle.fileno(), 0o600)
        handle.write(password)
    return pending


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _smoke_test(target: Target) -> None:
    """@author Pjh 仅对随机自建表验证初始化所需 CRUD，并在结束时清理该表。"""
    session = open_session(target, readonly=False, timeout=target.statement_timeout)
    created = False
    table = ""
    try:
        rows = session.query("SELECT USER, SF_GET_SCHEMA_NAME_BY_ID(CURRENT_SCHID) FROM DUAL", (), 1)["rows"]
        if not rows or rows[0][0] != target.user:
            raise RuntimeError(f"初始化连接身份与预期不符：{rows[0][0] if rows else None} != {target.user}")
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
    """@author Pjh 隐藏读取 DM8 密码，验证后写入仓库外 600 权限文件。"""
    config = Config.from_env()
    password = getpass.getpass(f"请输入 DM8 用户 {config.user} 的密码（不会回显或保存到日志）：")
    if not password:
        raise SystemExit("密码不能为空")
    pending = _write_pending_password(config.password_file, password)
    try:
        _smoke_test(config.to_target(pending))
        os.replace(pending, config.password_file)
        os.chmod(config.password_file, 0o600)
    except Exception:
        print(f"初始化未完成；待用密码保留在：{pending}")
        raise
    print(f"{config.user} 密码文件已就绪，权限为 600：{config.password_file}")
    print("真实新增、查询、修改、删除冒烟通过，临时表已清理。")
