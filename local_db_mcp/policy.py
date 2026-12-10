"""@author Pjh
按SQL语法树校验查询与原子批次；单条原生写SQL保留引擎能力，不以首词冒充只读。
"""

from __future__ import annotations

import logging

import sqlglot
from sqlglot import Dialect, exp
from sqlglot.errors import ErrorLevel, ParseError, TokenError
from sqlglot.optimizer.scope import Scope, traverse_scope
from sqlglot.tokens import TokenType

from .models import DbError, Statement, TableRef

logging.getLogger("sqlglot").setLevel(logging.ERROR)
_DIALECT = {"dm": "oracle", "mysql": "mysql", "opengauss": "postgres", "postgresql": "postgres"}
_SAFE_FUNCTIONS = {
    "VERSION", "CURRENT_DATABASE", "CURRENT_SCHEMA", "CURRENT_SETTING", "PG_BACKEND_PID",
    "CONNECTION_ID", "DATABASE", "SCHEMA", "USER", "CURRENT_USER", "SESSION_USER",
    "NVL", "NVL2", "TO_CHAR", "TO_DATE", "TO_TIMESTAMP", "DECODE",
    "SLEEP", "PG_SLEEP", "IFNULL", "DATE_FORMAT", "STR_TO_DATE",
    "UNIX_TIMESTAMP", "FROM_UNIXTIME", "REGEXP_REPLACE", "REGEXP_SUBSTR",
    "INSTR", "SUBSTR", "LENGTH", "CHAR_LENGTH", "SYS_CONTEXT",
}
_BAD_QUERY_NODES = ("DML", "DDL", "Into", "Lock", "Command", "Transaction",
                    "Commit", "Rollback", "Set", "NextValueFor", "PropertyEQ")


def _tokens(sql: str, engine: str):
    """@author Pjh 词法分析保留引号与注释语义，错误不回显原始SQL。"""
    try:
        return Dialect.get_or_raise(_DIALECT[engine]).tokenize(sql)
    except (TokenError, ValueError):
        raise DbError("SQL词法不完整", code="invalid_sql") from None


def _mysql_placeholders(sql: str, *, render: bool = False) -> str:
    """@author Pjh 在词法边界转换DB-API占位符，字符串及注释不作为绑定位置。"""
    tokens = _tokens(sql, "mysql")
    replacements = []
    if render:
        replacements = [(t.start, t.end + 1, "%s") for t in tokens
                        if t.token_type == TokenType.PLACEHOLDER]
    else:
        for left, right in zip(tokens, tokens[1:]):
            if (left.text == "%" and right.text == "s"
                    and left.end + 1 == right.start):
                replacements.append((left.start, right.end + 1, "?"))
    for start, end, replacement in reversed(replacements):
        sql = sql[:start] + replacement + sql[end:]
    return sql


def _parse(sql: str, engine: str, params: tuple = ()):
    """@author Pjh 只接受一条可解析语句，失败不输出可能包含秘密的SQL片段。"""
    if not isinstance(sql, str) or not sql.strip():
        raise DbError("SQL不能为空", code="invalid_sql")
    parsed_sql = _mysql_placeholders(sql) if engine == "mysql" and params else sql
    try:
        trees = [x for x in sqlglot.parse(parsed_sql, read=_DIALECT[engine],
                                         error_level=ErrorLevel.RAISE) if x is not None]
    except (ParseError, TokenError, ValueError):
        raise DbError("该SQL语法无法安全分类", code="invalid_sql") from None
    if len(trees) != 1:
        raise DbError("一次SQL项只接受一条语句；多条写入请使用statements原子批次", code="multiple_statements")
    return trees[0]


def _execution_sql(sql: str, engine: str, *, reject_comments: bool) -> str:
    """@author Pjh
    MySQL执行注释不进入语法树；分类入口拒绝它，同时保留字符串和普通注释。
    """
    if engine != "mysql":
        return sql
    replacements = []
    index = 0
    while index < len(sql):
        char = sql[index]
        if char in {"'", '"', chr(96)}:
            quote = char
            index += 1
            while index < len(sql):
                if sql[index] == "\\":
                    index += 2
                elif sql[index] == quote:
                    index += 1
                    if index < len(sql) and sql[index] == quote:
                        index += 1
                    else:
                        break
                else:
                    index += 1
        elif char == "#" or (sql.startswith("--", index)
                              and (index + 2 == len(sql) or sql[index + 2].isspace())):
            end = sql.find("\n", index)
            index = len(sql) if end < 0 else end + 1
        elif sql.startswith("/*", index):
            if sql.startswith("/*!", index):
                if reject_comments:
                    raise DbError("查询及原子批次不接受MySQL可执行注释，请使用单条db_execute",
                                  code="unsafe_executable_comment")
                end = sql.find("*/", index + 3)
                if end < 0:
                    raise DbError("SQL注释不完整", code="invalid_sql")
                body = sql[index + 3:end]
                version_end = 0
                while version_end < len(body) and body[version_end].isdigit():
                    version_end += 1
                replacements.append((index, end + 2, " " + body[version_end:] + " "))
            end = sql.find("*/", index + 2)
            index = len(sql) if end < 0 else end + 2
        else:
            index += 1
    for start, end, body in reversed(replacements):
        sql = sql[:start] + body + sql[end:]
    return sql


def _functions(tree: exp.Expression) -> None:
    """@author Pjh
    对无法确认的扩展函数保守拒绝，只读工具不执行任意用户过程。
    """
    for function in tree.find_all(exp.Func):
        if isinstance(function, exp.Anonymous) and function.name.upper() not in _SAFE_FUNCTIONS:
            raise DbError("无法确认该扩展函数只读，请使用db_execute", code="readonly_required")
    for node in tree.find_all(exp.Dot):
        if isinstance(node.expression, exp.Func) and node.this.name.lower() != "pg_catalog":
            raise DbError("自定义命名空间的函数请使用db_execute", code="readonly_required")


def _query_tree(tree: exp.Expression) -> None:
    """@author Pjh 校验整个CTE和子查询，而不只检查最外层语句。"""
    if not isinstance(tree, (exp.Query, exp.Show, exp.Describe)):
        raise DbError("db_query只接受可确认的只读查询", code="readonly_required")
    forbidden = tuple(cls for name in _BAD_QUERY_NODES
                      if (cls := getattr(exp, name, None)) is not None)
    if any(isinstance(node, forbidden) for node in tree.walk()):
        raise DbError("该查询含写入、事务控制或锁定语义，请使用db_execute", code="readonly_required")
    _functions(tree)


def query_sql(sql: str, engine: str, limit: int, params: tuple = ()) -> str:
    """@author Pjh
    查询使用完整语法校验；可表达的SELECT同时在数据库侧限制返回行数。
    """
    tree = _parse(sql, engine, params)
    _execution_sql(sql, engine, reject_comments=True)
    if isinstance(tree, exp.Command) and str(tree.this).upper() == "EXPLAIN":
        tokens = _tokens(sql, engine)
        query_start = next((t for t in tokens[1:] if t.token_type in {
            TokenType.SELECT, TokenType.WITH, TokenType.INSERT,
            TokenType.UPDATE, TokenType.DELETE, TokenType.CREATE,
        }), None)
        if query_start is None:
            raise DbError("无法确认EXPLAIN的内部语句只读", code="readonly_required")
        _query_tree(_parse(sql[query_start.start:], engine, params))
        return sql
    _query_tree(tree)
    if engine != "dm" and isinstance(tree, exp.Query):
        current = tree.args.get("limit")
        if current is None:
            rendered = tree.copy().limit(limit + 1).sql(dialect=_DIALECT[engine])
            return _mysql_placeholders(rendered, render=True) if engine == "mysql" else rendered
        amount = current.expression
        if isinstance(amount, exp.Literal) and amount.is_int and int(amount.this) > limit + 1:
            rendered = tree.copy().limit(limit + 1).sql(dialect=_DIALECT[engine])
            return _mysql_placeholders(rendered, render=True) if engine == "mysql" else rendered
    return sql


def _native_single(sql: str, engine: str) -> bool:
    """@author Pjh
    为原生过程/匿名块保留写执行能力，阻断块外追加的第二条SQL。
    """
    tokens = _tokens(sql, engine)
    if not tokens:
        return False
    depth = 0
    statements = 0
    has_content = False
    previous = ""
    declaring = tokens[0].text.upper() == "DECLARE"
    for token in tokens:
        word = token.text.upper()
        if token.token_type in {TokenType.STRING, TokenType.IDENTIFIER}:
            has_content = True
            continue
        opens = word in {"BEGIN", "CASE", "LOOP", "WHILE", "REPEAT"}
        # IF函数属于表达式；过程IF只会在一个语句或分支的起点打开控制块。
        opens = opens or (word == "IF" and previous in {"BEGIN", ";", "THEN", "ELSE"})
        if opens and previous != "END":
            depth += 1
            if word == "BEGIN":
                declaring = False
        elif word == "END":
            depth = max(0, depth - 1)
        if token.token_type == TokenType.SEMICOLON and depth == 0 and not declaring:
            if has_content:
                statements += 1
            has_content = False
        else:
            has_content = True
        previous = word
    return depth == 0 and statements + int(has_content) == 1


def single_sql(sql: str, engine: str) -> None:
    """@author Pjh 保留单条原生管理语句，但事务控制由执行层持有。"""
    sql = _execution_sql(sql, engine, reject_comments=False)
    tokens = _tokens(sql, engine)
    words = [token.text.upper() for token in tokens
             if token.token_type != TokenType.STRING]
    prepare_transaction = False
    if words[:1] == ["PREPARE"]:
        # SQLGlot把PREPARE余部作为原生COMMAND载荷，必须重新分词才能识别TRANSACTION。
        remainder = _tokens(sql[tokens[0].end + 1:], engine)
        prepare_transaction = bool(remainder and remainder[0].text.upper() == "TRANSACTION"
                                   and remainder[0].token_type not in {TokenType.STRING, TokenType.IDENTIFIER})
    if words and (words[0] in {"ABORT", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "END", "START"}
                  or prepare_transaction
                  or (words[0] == "SET" and any(
                      word in {"AUTOCOMMIT", "TRANSACTION"} for word in words[1:]))):
        raise DbError("事务在单次调用内完成，请提交SQL或statements批次", code="transaction_control")
    try:
        tree = _parse(sql, engine)
    except DbError as exc:
        if exc.code != "invalid_sql" or not _native_single(sql, engine):
            raise
        return
    if isinstance(tree, (exp.Transaction, exp.Commit, exp.Rollback)):
        raise DbError("事务在单次调用内完成，请提交SQL或statements批次", code="transaction_control")
    if (isinstance(tree, exp.Command) or tree.find(exp.Block) is not None) and not _native_single(sql, engine):
        raise DbError("原生SQL项只能包含一条语句或一个完整过程块", code="multiple_statements")
    if isinstance(tree, exp.Set) and any(
        name in sql.upper() for name in ("AUTOCOMMIT", "TRANSACTION")
    ):
        raise DbError("事务模式由执行层管理", code="transaction_control")


def atomic_tables(statements: tuple[Statement, ...], engine: str) -> tuple[TableRef, ...]:
    """@author Pjh
    在任何业务语句执行前核验整批DML，返回需要由驱动确认可回滚的真实表。
    """
    refs: list[TableRef] = []
    for statement in statements:
        tree = _parse(statement.sql, engine, statement.params)
        _execution_sql(statement.sql, engine, reject_comments=True)
        if not isinstance(tree, (exp.Insert, exp.Update, exp.Delete)):
            raise DbError("原子批次只接受受支持的INSERT/UPDATE/DELETE", code="atomic_unsupported")
        changing = tuple(cls for name in ("Create", "Drop", "Alter", "TruncateTable",
                                          "Command", "Transaction", "Commit", "Rollback", "Set")
                         if (cls := getattr(exp, name, None)) is not None)
        if any(isinstance(node, changing)
               for node in tree.walk()):
            raise DbError("原子批次不能包含隐式提交或事务控制", code="atomic_unsupported")
        _functions(tree)
        # 只跳过读取作用域中实际解析为CTE的引用；同名INSERT目标仍是物理表。
        cte_reads = {id(table) for scope in traverse_scope(tree) for table in scope.tables
                     if isinstance(scope.sources.get(table.alias_or_name), Scope)}
        targets = set()
        for dml in tree.find_all(exp.Insert, exp.Update, exp.Delete):
            target = dml.this
            if isinstance(target, exp.Schema):
                target = target.this
            if isinstance(target, exp.Table):
                targets.add(id(target))
        for table in tree.find_all(exp.Table):
            if id(table) in cte_reads and id(table) not in targets:
                continue
            def name(identifier):
                if identifier is None:
                    return None
                value = identifier.name
                if not isinstance(identifier, exp.Identifier):
                    raise DbError("原子批次需要明确的表名", code="atomic_unsupported")
                if not identifier.args.get("quoted"):
                    if engine in {"postgresql", "opengauss"}:
                        value = value.lower()
                    elif engine == "dm":
                        value = value.upper()
                return value
            refs.append(TableRef(name(table.this), name(table.args.get("db")),
                                 name(table.args.get("catalog"))))
    if not refs:
        raise DbError("原子批次需要可核验的真实目标表", code="atomic_unsupported")
    return tuple(dict.fromkeys(refs))
