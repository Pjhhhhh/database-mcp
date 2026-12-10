"""@author Pjh
读取具名连接目标；入口只装载自身类型，凭据保留为私有文件引用。
"""

from __future__ import annotations

import json
from pathlib import Path

from .models import DbError, Target

ENGINES = ("dm", "mysql", "opengauss", "postgresql")
DEFAULT_CONFIG = Path.home() / ".config/blit/database-mcp/connections.json"
_OPTION_KEYS = {"dm": {"java_home", "jdbc_jar"}, "mysql": {"charset"},
                "opengauss": {"application_name"}, "postgresql": {"application_name"}}
_REPO_ROOT = Path(__file__).resolve().parents[1]
_PARENT_ROOT = _REPO_ROOT.parent


def load_targets(path: Path, engine: str | None = None) -> dict[str, Target]:
    """@author Pjh
    将选定引擎的配置转换成目标；无关引擎的驱动、凭据和路径不在此处打开。
    """
    if engine is not None and engine not in ENGINES:
        raise DbError("不支持的数据库类型", code="invalid_engine")
    data = json.loads(path.expanduser().read_text(encoding="utf-8"))
    if data.get("version") != 1 or not isinstance(data.get("connections"), dict):
        raise DbError("连接配置需要version=1和connections对象", code="invalid_config")
    result: dict[str, Target] = {}
    for name, value in data["connections"].items():
        if not isinstance(value, dict):
            raise DbError("连接目标配置必须为对象", code="invalid_config")
        kind = value.get("engine")
        if engine is not None and kind != engine:
            continue
        if kind not in ENGINES or not name or not isinstance(name, str):
            raise DbError("连接目标名称或类型无效", code="invalid_config")
        if "password" in value or "dsn" in value:
            raise DbError("连接配置只接受password_file，不接受明文口令或DSN", code="invalid_config")
        password_file = Path(value["password_file"]).expanduser().resolve()
        if any(password_file.is_relative_to(path)
               for path in (_REPO_ROOT, _PARENT_ROOT / "dm-mcp")):
            raise DbError("凭据文件必须位于MCP代码目录外", code="invalid_config")
        options = dict(value.get("options", {}))
        if options.keys() - _OPTION_KEYS[kind]:
            raise DbError(f"{name}含未支持的连接选项", code="invalid_config")
        host, user = value.get("host"), value.get("user")
        if not isinstance(host, str) or not host or not isinstance(user, str) or not user:
            raise DbError("连接目标需要host和user", code="invalid_config")
        port = int(value["port"])
        connect_timeout = int(value.get("connect_timeout", 5))
        statement_timeout = int(value.get("statement_timeout", 30))
        if not (1 <= port <= 65535 and 1 <= connect_timeout <= 30
                and 1 <= statement_timeout <= 120):
            raise DbError("端口或超时配置超出支持范围", code="invalid_config")
        result[name] = Target(name=name, engine=kind, host=host, port=port, user=user,
                              password_file=password_file, database=value.get("database"),
                              connect_timeout=connect_timeout, statement_timeout=statement_timeout,
                              options=options)
    if not result:
        raise DbError(f"没有为{engine or '入口'}配置连接目标", code="invalid_config")
    return result


def resolve_target(targets: dict[str, Target], name: str | None) -> Target:
    """@author Pjh
    单目标可省名称，多目标必须明确选择；不允许跨引擎回退。
    """
    if name is None and len(targets) == 1:
        return next(iter(targets.values()))
    if name not in targets:
        available = "、".join(sorted(targets))
        raise DbError(f"本入口只接受这些连接目标：{available}", code="target_type")
    return targets[name]
