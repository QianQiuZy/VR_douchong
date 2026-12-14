# 准备工作与开发检查

本文说明环境准备、配置、启动与检查步骤。下载代码后的命令均在仓库根目录执行；代码修改约定见[开发规范](./development.md)，返回[项目首页](../readme.md)。

## 准备工作

1. 下载代码：

   ```bash
   git clone https://github.com/QianQiuZy/VR_douchong
   cd VR_douchong
   ```

2. 准备独立的 Python 环境。使用项目固定的 [uv](https://docs.astral.sh/uv/getting-started/installation/) `0.11.7` 时，执行以下命令。

   ```bash
   uv python install
   uv sync --locked --no-dev
   ```

   使用 pip 或宝塔部署时，在应用的 Python 3.13.11 虚拟环境中运行以下命令。pip 会在声明的兼容范围内选择版本。

   ```bash
   python -m pip install -r requirements.txt
   ```

   部署基准为 **OpenCloudOS 9.2 x86-64、Python 3.13.11、MySQL 9.7.4 LTS**。`.python-version` 固定 Python 补丁版本，`pyproject.toml` 集中管理运行依赖、开发依赖、pytest 和 Ruff 配置，`uv.lock` 固定依赖版本。WSL 使用 Ubuntu 24.04 x86-64，并保持相同 Python 和锁文件；Windows 原生环境单独安装，不复用 WSL 虚拟环境。

   **Brotli 兼容要求：** 新版 aiohttp 的 HTTP 解压要求 `Brotli>=1.2`，锁文件固定为 1.2.1。若房间初始化出现 `process() takes exactly 1 argument (2 given)` / `Can not decode content-encoding: br`，应在实际运行环境同步依赖并重启采集进程。宝塔使用自有解释器时，确认安装与启动使用同一环境；不要只更新系统 Python 的包。具体排查见[开发规范](./development.md#http-brotli-依赖兼容修复2026-10-24)。

3. 安装 MySQL 9.7.4 和 Redis，为项目创建独立数据库与用户。

   ```sql
   CREATE DATABASE db;
   CREATE USER 'user'@'localhost' IDENTIFIED WITH caching_sha2_password BY '<替换为自己的密码>';
   GRANT ALL PRIVILEGES ON db.* TO 'user'@'localhost';
   ```

   将示例库名、用户名和密码替换为实际部署配置。启动时需要创建表和补缺失列，已有金额列的类型迁移见[数据库升级说明](./runtime.md#启动归档与数据库升级)。部署前在实际 Python 环境中用应用账号验证首次 TLS 连接，详见[数据库部署基准](./runtime.md#数据库部署基准)。资源紧张的小型主机可另行评估[可选的服务内存优化](#可选的服务内存优化)。

4. 将仓库中的 `.env.example` 复制为 `.env`，配置数据库、Redis、B 站 Cookies、管理 API 密钥等。变量名与默认值可查模板、`app/config.py`、`app/bilibili_gateway.py`，不要复制其他项目的配置。

   业务 JSON 集中到 `config/`：`rooms.json` 为 VR 房间配置，`psp_rooms.json` 为 PSP 房间配置，`vup_rooms.json` 为 VUP 房间配置，`entry_users.json` 为独立访客名单。通过 `ROOMS_JSON_PATH` 选择房间文件；两类 JSON 相对路径都以实际使用的 `.env` 所在目录为基准，默认是 `config/rooms.json` 和 `config/entry_users.json`。也可通过带鉴权的 `POST /add/room`、`POST /delete/room` 管理房间。

   `POST /delete/room/temporary` 和 `POST /restore/room/temporary` 仅改变房间对外可见性，JSON payload 只需 `room_id`，密钥通过请求头传递。临时隐藏覆盖当前月、历史月和所有访客查询，MySQL 写入、blivedm 连接及归档照常运行；隐藏状态保存在 Redis DB2，不设过期时间。共用 Redis 的 VR/PSP/VUP 部署必须配置不同的 `API_CACHE_PREFIX`。

   **升级现有部署时**，先将原 JSON 文件原样移入 `config/`，保留线上房间和名单内容，并更新 `.env` 中的路径；原来的显式绝对路径仍可使用。若旧 `.venv` 继承了全局包，先新建独立环境验证，不覆盖正在使用的环境。

5. 从仓库根目录启动，使用上海时区：

   ```bash
   TZ=Asia/Shanghai uv run --locked --no-dev main.py
   ```

   启动路径是 `main.py → app.gift → app.bootstrap`，同一进程的后台线程提供 `APP_HOST:APP_PORT` 上的 Uvicorn API（默认端口 4666）。B 站采集和接口调用保持单实例，禁止通过多个进程、多 Uvicorn worker 或开发自动重载重复启动采集。

   宝塔继续收集采集控制台日志到原 `error.log`。API 日志独立写入项目根目录 `logs/api.log`，按 50 MiB 轮转到 `logs/api-history_logs/VR_douchong_日期_时间_log.log.gz`；归档默认保留 30 天，路径可通过 `API_LOG_PATH` 覆盖。目录权限、归档和请求耗时口径见[运行约定](./runtime.md#日志分离与归档)。

## 可选的服务内存优化

**本节全部可选。** 项目使用现有 Redis 和 MySQL 配置即可运行。升级代码后，SC 明细复用、15 分钟桶精简和历史分房间预热自动生效，无需修改服务参数、迁移数据或清理 Redis 键。下列参数属于服务端配置，应用不会写入，勿放入项目 `.env`。

示例面向 2 核、约 2 GiB 内存、单套采集服务与数据库同机运行的环境。共用实例要按所有应用合计负载评估。先备份现有配置，记录启动预热、日常刷新和晚高峰的可用内存、进程 RSS、CPU、请求延迟及缓存快照年龄。每次只改一组，用相近负载比较。出现连接失败、明显延迟升高或监控缺失时恢复该组原值。需要重启才能生效的设置以及对应回退均安排在维护窗口。

### Redis 主动碎片整理（可选）

仅在 `INFO memory` 中 `allocator_frag_bytes` 持续偏高、`used_memory_rss` 明显高于 `used_memory`，且 CPU 有余量时考虑。确认 Redis 构建支持随源码附带的 jemalloc 主动整理。Redis 8.0 的 [redis.conf 示例及限制](https://github.com/redis/redis/blob/8.0.6/redis.conf#L2100-L2155)说明了运行时调整方式。以下是低 CPU 预算的持久配置示例。

```conf
activedefrag yes
active-defrag-ignore-bytes 32mb
active-defrag-threshold-lower 10
active-defrag-threshold-upper 100
active-defrag-cycle-min 1
active-defrag-cycle-max 5
```

- 可先在测试环境试用 32～64 MiB 的触发门槛，整理周期的 CPU 目标上限先取 5%，有余量时再评估 10%。关注 `active_defrag_running`、`allocator_frag_bytes`、RSS、Redis 延迟及 `INFO stats` 的 `evicted_keys` 增量。碎片字节数不能直接折算为可释放的 RSS。指标含义见 [Redis INFO](https://redis.io/docs/latest/commands/info/)。
- 保留原持久化配置和 `noeviction`。同实例各逻辑库共用内存，淘汰键可能影响去重和排行。`API_CACHE_MAX_BYTES` 只是 API 分代预算上限，降低它可能阻止新快照发布。

### MySQL 监控与索引缓存（可选）

保留 Performance Schema。先看 `performance_schema` 中的 `accounts`、`users`、`hosts`、`threads` 在高峰期的实际行数，给后台线程、运维和重连留余量。仅在容量明显富余时考虑以下 MySQL 9.7 的 `my.cnf` 示例。统计容量参数需要在维护窗口重启 MySQL 后生效。示例保留已有的 1,000 个 SQL 摘要槽位。

```ini
[mysqld]
performance_schema=ON
performance_schema_accounts_size=32
performance_schema_users_size=32
performance_schema_hosts_size=32
performance_schema_max_thread_instances=128
performance_schema_digests_size=1000
```

用 `SHOW GLOBAL STATUS LIKE 'Performance_schema%lost'` 比较高峰前后的计数。账户、用户、主机或线程丢失计数持续增加时调回较大的容量。线程统计上限只限制监控覆盖，实际连接数由单独的连接参数控制。详见 [MySQL Performance Schema 系统变量](https://dev.mysql.com/doc/refman/9.7/en/performance-schema-system-variables.html)。

仅当该实例没有业务 MyISAM 表或其索引负载可忽略时，才考虑在同一 `[mysqld]` 段单独设置 `key_buffer_size=1M`。此项支持动态调整，关注 `Key_reads` 和读延迟。保留现有 InnoDB 缓冲池容量，示例环境为 128 MiB。参见 [MySQL Key Buffer](https://dev.mysql.com/doc/refman/9.7/en/server-system-variables.html#sysvar_key_buffer_size)。

### MySQL 峰值和表缓存（可选）

以下设置逐项评估。配置上限与常驻分配量不同，降低上限的主要作用是约束峰值。详见 [MySQL 服务端变量](https://dev.mysql.com/doc/refman/9.7/en/server-system-variables.html)和[内部临时表](https://dev.mysql.com/doc/refman/9.7/en/internal-temporary-tables.html)。

| 参数 | 小型主机参考值 | 适用条件和复核指标 |
| --- | --- | --- |
| `max_connections` | `64` | 检查 `Max_used_connections` 和连接失败数。每套采集进程的连接池可用 5 + 10 个连接，另需缓存读连接、健康检查、运维和其他客户端余量。 |
| `thread_cache_size` | `8` | 空闲线程较多时评估。若 `Threads_created` 相对连接数增长过快，恢复原值。 |
| `temptable_max_ram` | `128M`～`256M` | 约束 TempTable 引擎总体 RAM 使用，另有线程本地开销。观察预热耗时、磁盘 I/O 和 `Created_tmp_disk_tables` 增量。 |
| `table_open_cache_instances` | `1`～`2` | 小表缓存分片过多时再试，需重启。先保持 `table_open_cache` 原值（示例为 128），复核 `Opened_tables`、`Table_open_cache_overflows` 和并发查询延迟。 |

## 开发检查

本机与 GitHub Actions 使用同一检查入口：

```bash
uv python install
bash scripts/check.sh
git diff --check
```

默认测试隔离真实配置、MySQL 与 B 站连接；真实 MySQL/Redis 集成测试需要专用测试服务。环境隔离、按模块选取检查及集成测试配置见[开发规范](./development.md)。

[GitHub Actions](../.github/workflows/ci.yml) 在 main 分支 push、pull request 和手动触发时，默认只运行一个 Ubuntu 24.04 x86-64 任务：锁文件安装、依赖一致性、Ruff、Python 语法/JSON 校验、完整离线 pytest。手动触发并勾选 `integration` 后，会创建一次性 MySQL 9.7.4 / Redis 8.0.5 服务并执行集成测试。检查任务不启动真实采集器，也不需要线上凭据。
