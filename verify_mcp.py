#!/usr/bin/env python3
"""通过真实 stdio MCP 验证四引擎工具发现、只读约束、表元数据与单次调用事务。"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import uuid
from pathlib import Path

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from local_db_mcp.config import DEFAULT_CONFIG, ENGINES, load_targets

ROOT = Path(__file__).resolve().parent
TOOLS = {
    "db_info", "db_list_schemas", "db_list_tables",
    "db_describe_table", "db_query", "db_execute",
}


def first_value(payload: dict):
    return payload["rows"][0][0]


async def verify(engine: str, args: argparse.Namespace) -> dict:
    params = StdioServerParameters(
        command=sys.executable,
        args=[str(ROOT / "server.py"), "--engine", engine, "--config", str(args.config)],
        cwd=str(ROOT),
        env={
            **os.environ,
            "PYTHONDONTWRITEBYTECODE": "1",
            "TMPDIR": str(args.tmp),
            "TMP": str(args.tmp),
            "TEMP": str(args.tmp),
        },
    )
    trace = {"engine": engine, "calls": [], "checks": [], "success": False}

    def check(name: str, condition: bool) -> None:
        trace["checks"].append({"name": name, "passed": bool(condition)})
        if not condition:
            raise AssertionError(name)

    async def call(session, name, values=None, *, ok=True):
        result = await asyncio.wait_for(session.call_tool(name, values or {}), timeout=65)
        text = [x.text for x in result.content if getattr(x, "type", "") == "text"]
        payload = getattr(result, "structuredContent", None)
        if not isinstance(payload, dict):
            try:
                payload = json.loads(text[0]) if text else {}
            except json.JSONDecodeError:
                payload = {"message": text[0] if text else ""}
        trace["calls"].append({
            "tool": name, "arguments": values or {},
            "isError": bool(result.isError), "result": payload,
        })
        check(
            name + (" succeeds" if ok else " rejects"),
            (not result.isError and payload.get("success") is True)
            if ok
            else (result.isError and payload.get("success") is False),
        )
        return payload

    try:
        targets = load_targets(args.config, engine)
        target_name = next(iter(targets))
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await asyncio.wait_for(session.initialize(), timeout=60)
                discovered = await session.list_tools()
                trace["tools"] = sorted(t.name for t in discovered.tools)
                check("exact six tools", set(trace["tools"]) == TOOLS)
                annotations = {t.name: t.annotations.model_dump() for t in discovered.tools}
                check(
                    "write annotated",
                    annotations["db_execute"]["readOnlyHint"] is False
                    and annotations["db_execute"]["destructiveHint"] is True,
                )
                if args.discovery:
                    trace["success"] = True
                    return trace
                info = await call(session, "db_info", {"connection": target_name})
                check("engine fixed", info["engine"] == engine)
                await call(
                    session, "db_query",
                    {"sql": "SELECT 1", "connection": "__nonexistent_target__"},
                    ok=False,
                )
                await call(session, "db_list_schemas", {"connection": target_name})
                await call(
                    session, "db_query",
                    {
                        "connection": target_name,
                        "sql": "SELECT 1 AS n" + (" FROM DUAL" if engine == "dm" else ""),
                    },
                )
                if engine != "dm":
                    for sql, expected in (("SELECT '100%' AS value", "100%"), ("SELECT 5 % 2 AS value", 1)):
                        value = await call(session, "db_query", {"connection": target_name, "sql": sql})
                        check("unbound percent SQL returns expected result", first_value(value) == expected)
                tag = uuid.uuid4().hex[:10]
                name = "MCP_E2E_" + tag.upper() if engine == "dm" else "mcp_e2e_" + tag
                database = "mcp_e2e_" + tag if engine == "mysql" else None
                schema = (
                    info["rows"][0][2]
                    if engine == "dm"
                    else ("public" if engine != "mysql" else database)
                )
                quote = chr(96) if engine == "mysql" else '"'
                table = f"{quote}{schema}{quote}.{quote}{name}{quote}"
                bind = "?" if engine == "dm" else "%s"
                owned_database = False
                owned_table = False
                myisam_name = "mcp_myisam_" + tag
                myisam_table = f"{quote}{schema}{quote}.{quote}{myisam_name}{quote}"
                myisam_cleanup_pending = False
                routine_name = "mcp_proc_" + tag
                routine = f"{quote}{schema}{quote}.{quote}{routine_name}{quote}"
                owned_routine = False
                trace["test_objects"] = {"database": database, "table": table}
                if engine == "mysql":
                    trace["test_objects"].update(myisam_table=myisam_table, routine=routine)
                try:
                    if database:
                        await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": f"CREATE DATABASE {quote}{database}{quote}"},
                        )
                        owned_database = True
                    await call(
                        session, "db_execute",
                        {
                            "connection": target_name,
                            "sql": f"CREATE TABLE {table} (id INT PRIMARY KEY, name VARCHAR(64))"
                            + (" ENGINE=InnoDB" if engine == "mysql" else ""),
                        },
                    )
                    owned_table = True
                    idx_name = ("MCP_IDX_" if engine == "dm" else "mcp_idx_") + tag.upper()[:8]
                    if engine == "mysql":
                        await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": f"ALTER TABLE {table} COMMENT 'MCP测试表'"},
                        )
                        await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": f"ALTER TABLE {table} MODIFY COLUMN id INT COMMENT '主键ID'"},
                        )
                        await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": f"CREATE UNIQUE INDEX {idx_name} ON {table} (name)"},
                        )
                    else:
                        id_col = "ID" if engine == "dm" else "id"
                        name_col = "NAME" if engine == "dm" else "name"
                        await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": f"COMMENT ON TABLE {table} IS 'MCP测试表'"},
                        )
                        await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": f"COMMENT ON COLUMN {table}.{id_col} IS '主键ID'"},
                        )
                        await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": f"CREATE UNIQUE INDEX {idx_name} ON {table} ({name_col})"},
                        )
                    await call(
                        session, "db_execute",
                        {
                            "connection": target_name,
                            "sql": f"INSERT INTO {table} (id,name) VALUES ({bind},{bind})",
                            "params": [1, "alpha"],
                        },
                    )
                    listing = {"connection": target_name, "schema": schema}
                    if database:
                        listing["database"] = database
                    await call(session, "db_list_tables", listing)
                    described = await call(session, "db_describe_table", {**listing, "table": name})
                    comment_idx = next(
                        (i for i, col in enumerate(described["columns"]) if col.lower() == "column_comment"),
                        None,
                    )
                    check(
                        "describe_table includes column comment",
                        comment_idx is not None and any(row[comment_idx] == "主键ID" for row in described["rows"]),
                    )
                    check("describe_table includes table comment", described.get("table_comment") == "MCP测试表")
                    check(
                        "describe_table includes primary key constraint",
                        any(c.get("type") == "PRIMARY KEY" for c in described.get("constraints", [])),
                    )
                    check(
                        "describe_table includes unique index",
                        any(
                            idx.get("unique") is True and idx_name.upper() in idx.get("name", "").upper()
                            for idx in described.get("indexes", [])
                        ),
                    )
                    data = await call(
                        session, "db_query",
                        {
                            "connection": target_name,
                            "sql": f"SELECT name FROM {table} WHERE id={bind}",
                            "params": [1],
                        },
                    )
                    check("bound query", first_value(data) == "alpha")
                    failed = await call(
                        session, "db_execute",
                        {
                            "connection": target_name,
                            "statements": [
                                {"sql": f"INSERT INTO {table} (id,name) VALUES ({bind},{bind})", "params": [2, "rollback"]},
                                {"sql": f"INSERT INTO {table} (id,name) VALUES ({bind},{bind})", "params": [2, "duplicate"]},
                            ],
                        },
                        ok=False,
                    )
                    check("rollback outcome explicit", failed.get("outcome") == "rolled_back")
                    count = await call(
                        session, "db_query",
                        {"connection": target_name, "sql": f"SELECT COUNT(*) AS n FROM {table} WHERE id=2"},
                    )
                    check("atomic failure no partial row", int(first_value(count)) == 0)
                    await call(
                        session, "db_execute",
                        {
                            "connection": target_name,
                            "statements": [
                                {"sql": f"INSERT INTO {table} (id,name) VALUES ({bind},{bind})", "params": [2, "committed"]},
                                {"sql": f"UPDATE {table} SET name={bind} WHERE id={bind}", "params": ["beta", 1]},
                            ],
                        },
                    )
                    count = await call(
                        session, "db_query",
                        {"connection": target_name, "sql": f"SELECT COUNT(*) AS n FROM {table}"},
                    )
                    check("atomic success committed", int(first_value(count)) == 2)
                    await call(
                        session, "db_query",
                        {"connection": target_name, "sql": f"INSERT INTO {table} (id,name) VALUES (3,'blocked')"},
                        ok=False,
                    )
                    await call(
                        session, "db_query",
                        {"connection": target_name, "sql": f"SELECT 1; DELETE FROM {table}"},
                        ok=False,
                    )
                    await call(
                        session, "db_query",
                        {"connection": target_name, "sql": f"WITH x AS (DELETE FROM {table} RETURNING id) SELECT * FROM x"},
                        ok=False,
                    )
                    await call(
                        session, "db_query",
                        {"connection": target_name, "sql": f"EXPLAIN ANALYZE DELETE FROM {table}"},
                        ok=False,
                    )
                    await call(
                        session, "db_execute",
                        {
                            "connection": target_name,
                            "statements": [
                                {"sql": f"INSERT INTO {table} (id,name) VALUES (3,'must_not_start')"},
                                {"sql": f"TRUNCATE TABLE {table}"},
                            ],
                        },
                        ok=False,
                    )
                    count = await call(
                        session, "db_query",
                        {"connection": target_name, "sql": f"SELECT COUNT(*) AS n FROM {table}"},
                    )
                    check("DDL batch rejected before writes", int(first_value(count)) == 2)
                    limited = await call(
                        session, "db_query",
                        {"connection": target_name, "sql": f"SELECT id FROM {table} ORDER BY id", "limit": 1},
                    )
                    check("bounded result explicit", len(limited["rows"]) == 1 and limited["truncated"] is True)
                    literal = "SELECT 'DELETE FROM example' AS text" + (" FROM DUAL" if engine == "dm" else "")
                    await call(session, "db_query", {"connection": target_name, "sql": literal})
                    if engine == "mysql":
                        executable = await call(
                            session, "db_query",
                            {"connection": target_name, "sql": "SELECT 1 /*! , unsafe_function() */"},
                            ok=False,
                        )
                        check("executable query comment classified", executable.get("code") == "unsafe_executable_comment")
                        comment_text = "/*! , unsafe_function() */"
                        allowed = await call(
                            session, "db_query",
                            {"connection": target_name, "sql": f"SELECT '{comment_text}' AS text"},
                        )
                        check("executable comment text inside string is preserved", first_value(allowed) == comment_text)
                        allowed = await call(
                            session, "db_query",
                            {"connection": target_name, "sql": "SELECT 1 /* , unsafe_function() */ AS n"},
                        )
                        check("ordinary comment remains valid", first_value(allowed) == 1)
                        allowed = await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": "SELECT 1 /*! + 2 */ AS n"},
                        )
                        check("single execution comment preserves native SQL", first_value(allowed) == 3)
                        appended = await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": "SELECT 1 /*! ; SELECT 2 */"},
                            ok=False,
                        )
                        check(
                            "execution comment cannot append a second statement",
                            appended.get("code") == "multiple_statements" and appended.get("outcome") == "not_started",
                        )
                        rejected = await call(
                            session, "db_execute",
                            {
                                "connection": target_name,
                                "statements": [
                                    {"sql": f"INSERT INTO {table} (id,name) VALUES (3,'must_not_start')"},
                                    {"sql": f"INSERT INTO {table} (id,name) VALUES (4,'blocked') /*! , (5, unsafe_function()) */"},
                                ],
                            },
                            ok=False,
                        )
                        check(
                            "executable batch comment rejected before transaction starts",
                            rejected.get("code") == "unsafe_executable_comment"
                            and rejected.get("outcome") == "not_started",
                        )
                        count = await call(
                            session, "db_query",
                            {"connection": target_name, "sql": f"SELECT COUNT(*) AS n FROM {table} WHERE id=3"},
                        )
                        check("executable comment batch leaves no prefix write", int(first_value(count)) == 0)

                        # MyISAM 不可回滚，CREATE 前就登记精确清理目标。
                        myisam_cleanup_pending = True
                        await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": f"CREATE TABLE {myisam_table} (id INT) ENGINE=MyISAM"},
                        )
                        storage = await call(
                            session, "db_query",
                            {
                                "connection": target_name,
                                "sql": "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s",
                                "params": [database, myisam_name],
                            },
                        )
                        check("nontransactional fixture is actually MyISAM", first_value(storage) == "MyISAM")
                        rejected = await call(
                            session, "db_execute",
                            {
                                "connection": target_name,
                                "database": database,
                                "statements": [
                                    {"sql": f"INSERT INTO {table} (id,name) VALUES (3,'must_not_start')"},
                                    {
                                        "sql": f"INSERT INTO {quote}{myisam_name}{quote} "
                                        f"WITH {quote}{myisam_name}{quote} AS (SELECT 1 AS id) "
                                        f"SELECT id FROM {table}"
                                    },
                                ],
                            },
                            ok=False,
                        )
                        check(
                            "CTE name cannot hide nontransactional INSERT target",
                            rejected.get("code") == "atomic_unsupported" and rejected.get("outcome") == "not_started",
                        )
                        count = await call(
                            session, "db_query",
                            {"connection": target_name, "sql": f"SELECT COUNT(*) AS n FROM {table} WHERE id=3"},
                        )
                        check("nontransactional batch leaves no prefix write", int(first_value(count)) == 0)
                        count = await call(
                            session, "db_query",
                            {"connection": target_name, "sql": f"SELECT COUNT(*) AS n FROM {myisam_table}"},
                        )
                        check("nontransactional target remains empty", int(first_value(count)) == 0)

                        rejected = await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": f"CREATE PROCEDURE {routine}() BEGIN SELECT 1; END; SELECT 2"},
                            ok=False,
                        )
                        check("SQL appended after procedure block is rejected", rejected.get("code") == "multiple_statements")
                        routine_count = await call(
                            session, "db_query",
                            {
                                "connection": target_name,
                                "sql": "SELECT COUNT(*) AS n FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA=%s AND ROUTINE_NAME=%s",
                                "params": [database, routine_name],
                            },
                        )
                        check("rejected procedure was not created", int(first_value(routine_count)) == 0)
                        await call(
                            session, "db_execute",
                            {
                                "connection": target_name,
                                "sql": f"CREATE PROCEDURE {routine}() BEGIN DECLARE x INT DEFAULT 0; "
                                "WHILE x < 2 DO SET x = x + 1; END WHILE; "
                                "SELECT IF(x = 2, 2, 0) AS v1; SELECT 2 AS v2; END",
                            },
                        )
                        owned_routine = True
                        result = await call(
                            session, "db_execute",
                            {"connection": target_name, "sql": f"CALL {routine}()"},
                        )
                        check("normal procedure preserves WHILE and IF function", first_value(result) == 2)
                    if engine in {"postgresql", "opengauss"}:
                        for sql in (
                            "COMMIT", "ABORT", "START TRANSACTION", f"SAVEPOINT mcp_{tag}",
                            f"RELEASE SAVEPOINT mcp_{tag}",
                            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
                            f"PREPARE TRANSACTION 'mcp_{tag}'",
                            f"COMMIT PREPARED 'mcp_{tag}'", f"ROLLBACK PREPARED 'mcp_{tag}'",
                        ):
                            rejected = await call(
                                session, "db_execute",
                                {"connection": target_name, "sql": sql},
                                ok=False,
                            )
                            check("top-level transaction control is rejected", rejected.get("code") == "transaction_control")
                    await call(
                        session, "db_query",
                        {"connection": target_name, "sql": f"SELECT missing_column FROM {table}"},
                        ok=False,
                    )
                    await call(session, "db_info", {"connection": target_name})
                    if engine in {"mysql", "postgresql", "opengauss"}:
                        sleepy = "SELECT SLEEP(8)" if engine == "mysql" else "SELECT pg_sleep(8)"
                        timed = await call(
                            session, "db_query",
                            {"connection": target_name, "sql": sleepy, "timeout_seconds": 1},
                            ok=False,
                        )
                        check("timeout classified", timed.get("code") == "timeout")
                        await call(session, "db_info", {"connection": target_name})
                    trace["success"] = True
                finally:
                    cleanup_errors = []
                    for owned, sql in (
                        (owned_routine, f"DROP PROCEDURE {routine}"),
                        (myisam_cleanup_pending, f"DROP TABLE IF EXISTS {myisam_table}"),
                        (owned_table, f"DROP TABLE {table}"),
                        (owned_database, f"DROP DATABASE {quote}{database}{quote}"),
                    ):
                        if owned:
                            try:
                                await call(session, "db_execute", {"connection": target_name, "sql": sql})
                            except Exception as error:
                                cleanup_errors.append({"sql": sql, "error": str(error)})
                    if cleanup_errors:
                        trace["cleanup_errors"] = cleanup_errors
                        trace["success"] = False
                        raise RuntimeError("本轮专用测试对象清理失败，详见cleanup_errors")
    except Exception as exc:
        while nested := getattr(exc, "exceptions", None):
            exc = nested[0]
        trace["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        (args.out / f"{engine}.json").write_text(
            json.dumps(trace, ensure_ascii=False, indent=2, default=str),
            encoding="utf-8",
        )
    return trace


async def main(args):
    args.out.mkdir(parents=True, exist_ok=True)
    reports = []
    for engine in args.engines:
        result = await verify(engine, args)
        reports.append({
            "engine": engine,
            "success": result["success"],
            "checks": len(result["checks"]),
            "error": result.get("error"),
        })
        print(json.dumps(reports[-1], ensure_ascii=False), flush=True)
    (args.out / "summary.json").write_text(
        json.dumps(reports, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return 0 if all(r["success"] for r in reports) else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--tmp", type=Path, required=True)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--engines", nargs="+", choices=list(ENGINES), default=list(ENGINES))
    parser.add_argument("--discovery", action="store_true")
    options = parser.parse_args()
    options.out = options.out.resolve()
    options.tmp = options.tmp.resolve()
    options.config = options.config.expanduser().resolve()
    sys.exit(asyncio.run(main(options)))
