<!-- @author Pjh -->
# 本地数据库 MCP (`database-mcp`)

单一源码仓库承载四个按数据库类型独立注册的 stdio MCP 入口（`dm-mcp`、`mysql-mcp`、`opengauss-mcp`、`postgresql-mcp`），共用 [local_db_mcp](local_db_mcp) 的配置校验、SQL 语法树防线、事务生命周期与驱动取消能力；核心术语参见 [词汇表](GLOSSARY.md)。

| 客户端注册名 | 启动命令 | 固定类型参数 | 驱动栈 |
| --- | --- | --- | --- |
| `dm-mcp` | `.venv/bin/python server.py` | `--engine dm` | JPype + 外置 `DmJdbcDriver8.jar` + Java 17（仅 DM 请求时懒加载 JVM） |
| `mysql-mcp` | `.venv/bin/python server.py` | `--engine mysql` | `mysql-connector-python` |
| `opengauss-mcp` | `.venv/bin/python server.py` | `--engine opengauss` | `psycopg2-binary` |
| `postgresql-mcp` | `.venv/bin/python server.py` | `--engine postgresql` | `psycopg2-binary` |

---

## 环境安装与依赖同步

```bash
uv sync
```

仓库统一锁定 Python `>=3.10,<3.14` 与 `mcp==1.29.0`。非 DM 入口不会初始化 JVM，也不会触发 Java 17 或 JDBC JAR 检查。

---

## 达梦 DM8 驱动与账号准备

1. **外置 JDBC 驱动**：将官方 `DmJdbcDriver8.jar` 放到仓库外目录 `~/.config/blit/database-mcp/drivers/DmJdbcDriver8.jar`（权限建议 `600`），并在 `connections.json` 的 `options.jdbc_jar` 指向该路径；仓库内不提交二进制驱动 JAR。
2. **Java 17 JVM**：`options.java_home` 显式指向本机 JDK 17 目录（例如 `/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home`）。
3. **一次性密码初始化向导（可选）**：运行交互向导将 DM8 密码写入仓库外 `600` 权限文件并执行临时表 CRUD 冒烟：

```bash
./scripts/dm-setup.sh
```

向导默认连接 `127.0.0.1:25236` 与用户 `SYSDBA`，可通过 `DM8_HOST`、`DM8_PORT`、`DM8_USER`、`DM8_PASSWORD_FILE`、`DM8_JDBC_JAR`、`DM8_JAVA_HOME` 覆盖。运行期允许任意达梦普通账号或只读账号；当账号无 `SYS.V$DATABASE` 查询权限时，`db_info` 会自动降级查询 `DUAL` 返回当前身份与模式。

---

## 连接配置与客户端注册

默认配置路径为 `~/.config/blit/database-mcp/connections.json`（可用 `--config /绝对路径/connections.json` 覆盖），脱敏模板见 [connections.example.json](connections.example.json)。

- 口令必须保存在代码仓库之外的 `password_file` 中，且文件权限严格禁止组或其他用户访问（`chmod 600`）；配置中拒绝出现明文 `password` 或 `dsn`。
- `connect_timeout` 范围为 `1–30` 秒，`statement_timeout` 范围为 `1–120` 秒。
- 按引擎支持的 `options`：`dm` 支持 `java_home`、`jdbc_jar`；`mysql` 支持 `charset`；`opengauss`/`postgresql` 支持 `application_name`。

客户端（`mcp_config.json` 示例，请将 `/path/to/database-mcp` 与 `/path/to/connections.json` 替换为本机绝对路径）：

```json
{
  "mcpServers": {
    "dm-mcp": {
      "command": "/path/to/database-mcp/.venv/bin/python",
      "args": ["/path/to/database-mcp/server.py", "--engine", "dm", "--config", "/path/to/connections.json"],
      "cwd": "/path/to/database-mcp"
    },
    "mysql-mcp": {
      "command": "/path/to/database-mcp/.venv/bin/python",
      "args": ["/path/to/database-mcp/server.py", "--engine", "mysql", "--config", "/path/to/connections.json"],
      "cwd": "/path/to/database-mcp"
    },
    "opengauss-mcp": {
      "command": "/path/to/database-mcp/.venv/bin/python",
      "args": ["/path/to/database-mcp/server.py", "--engine", "opengauss", "--config", "/path/to/connections.json"],
      "cwd": "/path/to/database-mcp"
    },
    "postgresql-mcp": {
      "command": "/path/to/database-mcp/.venv/bin/python",
      "args": ["/path/to/database-mcp/server.py", "--engine", "postgresql", "--config", "/path/to/connections.json"],
      "cwd": "/path/to/database-mcp"
    }
  }
}
```

修改注册或连接目标后，需重新加载 MCP 或重启客户端生效。

---

## 工具面与返回结构

每个入口暴露同样 6 个工具，前 5 个标注只读（`readOnlyHint=true`），仅 `db_execute` 标注为写操作（`destructiveHint=true`）：

| 工具 | 用途与关键返回 |
| --- | --- |
| `db_info` | 数据库版本、当前身份与命名空间信息 |
| `db_list_schemas` | 列出命名空间；MySQL 返回 database，其余引擎返回 schema 与 owner |
| `db_list_tables` | 按原名列出指定命名空间的表与视图 |
| `db_describe_table` | 返回列定义（含 `column_comment` / `COLUMN_COMMENT`），并附带 `table_comment`、`constraints`（主键/唯一/外键/检查约束）与 `indexes`（索引名、是否唯一、有序列名） |
| `db_query` | 在真实只读事务与 AST 校验下执行单条只读 SQL，支持 `params`、`limit`（1–1000，默认 100）与 `timeout_seconds` |
| `db_execute` | 通过 `sql` 执行单条原生 SQL，或通过 `statements` 执行同连接原子 DML 批次 |

`rows` 为按 `columns` 顺序排列的二维数组；Decimal 转十进制字符串，日期时间转 ISO 字符串，二进制转 Base64，超出 `limit` 时 `truncated=true`。参数统一使用 `params` 绑定（DM 使用 `?`，其余引擎使用 `%s`）；DM 的模式与表名需保持数据库存储时的原始大小写。

---

## 查询防线与原子事务

- **双层只读**：`db_query` 先由 `sqlglot` 校验全语法树（含 CTE、子查询、`EXPLAIN` 内部语句、未知扩展函数及 MySQL `/*!` 可执行注释），再在数据库真实只读事务中执行并在结束时回滚。
- **单条执行与原子批次**：`db_execute` 中 `sql` 与 `statements` 二选一；`statements` 会在首条业务写入前核验全批 AST 并确认目标表为可回滚本地基表且无触发器（MySQL 校验 InnoDB 与触发器目录可见性；DM 校验 `UTAB` 且无触发器；PG/openGauss 校验普通表与本地分区继承链）。
- **明确 `outcome` 契约**：`not_started` / `read_only` / `committed` / `rolled_back` / `unknown`。写操作不自动重试；出现 `unknown` 时必须先核对数据库状态，不得盲目重放。
- **真实取消**：收到超时或 MCP `notifications/cancelled` 时向驱动发送取消请求（MySQL 通过独立短连接执行 `KILL QUERY`），并等待会话清理释放。

---

## 测试与验收

```bash
# 1. 单元测试（DM 凭据边界、非 SYSDBA 兼容与元数据组装）
.venv/bin/python -m unittest discover -s tests -v

# 2. 四入口真实 stdio 工具发现校验
.venv/bin/python verify_mcp.py --discovery --out /path/to/out --tmp /path/to/tmp

# 3. 单引擎或全引擎 E2E 验证（创建随机临时表并自动清理）
.venv/bin/python verify_mcp.py --engines dm --out /path/to/out --tmp /path/to/tmp

# 4. 慢查询响应活性、MCP 取消与超时连接释放验证
.venv/bin/python verify_isolation.py --engines dm --out /path/to/out --tmp /path/to/tmp
```
