# 本地数据库 MCP (`database-mcp`)

单一源码仓库承载四个按数据库类型独立注册的 stdio MCP 入口（`dm`、`mysql`、`opengauss`、`postgresql`）。各入口复用 [local_db_mcp](local_db_mcp) 中的配置校验、SQL 语法树检查、事务生命周期管理与驱动级取消；核心术语见 [GLOSSARY.md](GLOSSARY.md)。

| 引擎参数 | 驱动栈 | 说明 |
| --- | --- | --- |
| `--engine dm` | JPype + 外置 `DmJdbcDriver8.jar` + Java 17 | 仅在 `dm` 请求时懒加载 JVM，支持 macOS、Linux 与 Windows |
| `--engine mysql` | `mysql-connector-python` | 通过独立控制连接执行 `KILL QUERY` 取消慢查询 |
| `--engine opengauss` | `psycopg2-binary` | 本地分区表按普通表处理原子校验 |
| `--engine postgresql` | `psycopg2-binary` | 递归核验分区与继承链 |

## 快速开始

### 1. 安装依赖

需安装 Python `>=3.10,<3.14` 与 `uv`。

```bash
uv sync
```

### 2. 准备达梦驱动（仅使用 `dm` 引擎时需要）

1. 将官方 `DmJdbcDriver8.jar` 放到仓库外目录 `~/.config/database-mcp/drivers/DmJdbcDriver8.jar`，并执行 `chmod 600`。
2. 设置 `JAVA_HOME` 指向本机 JDK 17 目录，或在连接配置中设置 `options.java_home`（按平台探测 `libjli.dylib`、`libjvm.dylib`、`libjvm.so` 或 `jvm.dll`）。
3. 可选：运行交互向导写入密码文件并执行临时表 CRUD 冒烟。向导默认目标为 `127.0.0.1:5236` 与用户 `SYSDBA`，可用 `DM8_HOST`、`DM8_PORT`、`DM8_USER`、`DM8_PASSWORD_FILE`、`DM8_JDBC_JAR`、`DM8_JAVA_HOME` 覆盖。

```bash
./scripts/dm-setup.sh
```

### 3. 配置连接目标

默认读取 `~/.config/database-mcp/connections.json`，可通过 `DATABASE_MCP_CONFIG` 环境变量或 `--config` 参数覆盖。配置结构见 [connections.example.json](connections.example.json)。

- 口令必须写在代码仓库之外的 `password_file` 中，且文件权限禁止组或其他用户访问（`chmod 600`）。
- 配置文件拒绝包含明文 `password` 或 `dsn`。
- 按引擎支持的 `options`：`dm` 支持 `java_home`、`jdbc_jar`；`mysql` 支持 `charset`；`opengauss` 与 `postgresql` 支持 `application_name`。

### 4. 注册 MCP 客户端

在客户端配置中按需注册以下入口，将 `/path/to/database-mcp` 替换为仓库绝对路径，将 `--engine` 设为 `dm`、`mysql`、`opengauss` 或 `postgresql`：

```json
{
  "mcpServers": {
    "dm-mcp": {
      "command": "/path/to/database-mcp/.venv/bin/python",
      "args": ["/path/to/database-mcp/server.py", "--engine", "dm", "--config", "/path/to/connections.json"],
      "cwd": "/path/to/database-mcp"
    }
  }
}
```

## 参考

### 工具列表

每个入口固定提供以下 6 个工具，前 5 个标注只读（`readOnlyHint=true`），`db_execute` 标注写操作（`destructiveHint=true`）：

| 工具 | 用途与返回值 |
| --- | --- |
| `db_info` | 数据库版本、当前身份与命名空间；达梦普通账号无 `SYS.V$DATABASE` 或 `SYS.SYSOBJECTS` 权限时自动降级查询 `DUAL` 与 `SYS.ALL_*` 视图 |
| `db_list_schemas` | 列出命名空间；MySQL 返回 database，其余引擎返回 schema 与 owner |
| `db_list_tables` | 按原名列出指定命名空间的表与视图 |
| `db_describe_table` | 返回列定义与列注释，附带 `table_comment`、`constraints`（主键/唯一/外键/检查）与 `indexes`（索引名/是否唯一/列名） |
| `db_query` | 在真实只读事务与 AST 检查下执行单条只读 SQL，支持 `params`、`limit`（默认 100）与 `timeout_seconds` |
| `db_execute` | 通过 `sql` 执行单条原生 SQL，或通过 `statements` 执行同连接原子 DML 批次 |

返回结果中 `rows` 为按 `columns` 顺序排列的二维数组；Decimal 转为十进制字符串，日期时间转为 ISO 字符串，二进制转为 Base64，截断时 `truncated=true`。参数统一使用 `params` 绑定（`dm` 使用 `?`，其余引擎使用 `%s`）；`dm` 的模式与表名保持数据库存储时的原始大小写。

### 查询防线与原子事务

- `db_query` 通过 `sqlglot` 检查整棵语法树（含 CTE、子查询、`EXPLAIN` 内部语句、未知扩展函数及 MySQL `/*!` 可执行注释），并在真实只读事务中执行后回滚。
- `db_execute` 中 `sql` 与 `statements` 二选一。`statements` 在首条业务写入前检查全批 AST，并核验目标表为无触发器的本地事务基表。
- 每次调用返回 `outcome`：`not_started`、`read_only`、`committed`、`rolled_back` 或 `unknown`。写操作不自动重试，出现 `unknown` 时先核对数据库再决定后续动作。
- 收到超时或 MCP `notifications/cancelled` 通知时取消驱动语句并等待会话关闭。

## 开发与验证

```bash
# 离线单元测试（Runtime 状态机、SQL AST 策略、配置与 DM 适配器边界）
.venv/bin/python -m unittest discover -s tests -v

# 四入口真实 stdio 工具发现校验（需提供有效连接配置）
.venv/bin/python verify_mcp.py --discovery --config /path/to/connections.json --out /path/to/out --tmp /path/to/tmp

# 单引擎或多引擎在线 E2E（创建随机临时表并自动清理）
.venv/bin/python verify_mcp.py --engines dm --config /path/to/connections.json --out /path/to/out --tmp /path/to/tmp

# 慢查询响应活性、MCP 取消与超时连接释放验证
.venv/bin/python verify_isolation.py --engines dm --config /path/to/connections.json --out /path/to/out --tmp /path/to/tmp
```
