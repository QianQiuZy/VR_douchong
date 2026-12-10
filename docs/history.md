# 历史问题与修复记录

原 README 中的历史问题、一次性修复和历史测量集中保存在这里。下列结论针对记录时的代码、日志或数据库快照；部署前应重新核对实际源码和数据，不能据此自动修改生产数据库。

## 1.2.1 弹幕批量暂存与付费入账容错（2026-12-10）

- 同轮多房间弹幕合并到一个 SQLite 事务。主日志写入在进程内串行协调，重试期间的新批次按房间顺序追加，停机时依序转入独立日志或直接补写。
- 付费金额提交后立即登记历史月份变更，并释放入账队列容量。Redis 指标由独立队列按房间补写，完成后再次登记月份。待补记录保留在本地日志，重启可继续处理，积压房间暂缓场次和鲸鱼指标归档。

[运行约定](./runtime.md)

## 1.2.0 上舰入账、付费礼物与采集容错（2026-12-09）

- 上舰继续由 `USER_TOAST_MSG_V2` 入账。3、6、12 个月套餐直接比较 WS 原价与现有标准价的一半，超过时采用整笔标准价，恰好达到、低于或缺少标准价时采用整笔原价。单月、红包及 `source=1` 的处理沿用原规则。
- 旧版和 V2 普通礼物仅在金瓜子金额为正时计入付费指标，免费灯牌、零元普通礼物和银瓜子礼物也跳过开播补录。付费盲盒继续按独立成本计算数量和盈亏。粉丝团接口失败或数量无效时保留快照，合法的零正常写入内存、日表及场次快照。
- 每日快照队列按任务、弹幕刷盘和轮询按房间隔离异常，记录任务、房间和异常类型。后续任务继续按原节奏处理，取消时仍调用 `task_done()`。
- 开播缓冲延长到 60 秒，每房最多 2048 条。事件和开播确认统一使用上海时间，补录范围从确认的开播时间到确认时刻加 2 秒。付费补录仅写场次和对应的 15 分钟桶，沿用批次重试和重启恢复机制。

回归覆盖抓包中的 12 个月提督套餐、半价阈值、盲盒成本、粉丝团真实零值、单房异常和开播补录边界。[当前解析](./parsing.md) · [运行约定](./runtime.md)

### 交易去重、停机补写和访客分片

- 普通礼物按可信 `tid`、礼物 ID 和包内子项序号去重。缺少 `tid` 时分别入账，由本地交易标识保证写入重试的幂等性。通知礼物统一记 `uid=0`，仅使用消息自带的可信订单号去重。红包舰长归因沿用当前逻辑。
- 正常停机先等待已接收的付费与弹幕批次进入本地 SQLite。付费数据库排空超时后，待写流水保留在恢复日志中，重启后按原顺序续写。
- 访客缓存分片缺少正文或校验值时返回 503。月份快照完整且对应房间或 UID 没有访客记录时返回空列表。历史归档数据按现有过期规则自然到期。

### 存量库列类型迁移

VR、PSP 和 VUP 分别在各自的 MySQL 库执行。维护窗口内暂停采集和归档写入，备份数据库，检查房间号无负值，再选中当前站点的库运行以下 SQL。它会为每张待迁移的主表和月归档表生成一条 `ALTER TABLE`，并保留列的空值约束、默认值和注释。MySQL 会话使用默认的字符串转义规则。

先预览查询结果，再逐表执行输出的 DDL。执行后重跑查询，结果应为空。迁移后的房间号支持超过有符号 32 位的值，礼物金额使用 `DECIMAL(20,1)`，上舰、SC 金额和 SC 明细单价使用 `DECIMAL(20,0)`。1.1.4 日表及其月归档中已符合目标精度的金额列会被跳过。超出目标小数位的历史金额在转换时会舍入。旧浮点列已经损失的精度需依靠原始交易记录核对。

```sql
SET SESSION group_concat_max_len = 16384;

WITH candidates AS (
    SELECT c.TABLE_NAME, c.COLUMN_NAME, c.ORDINAL_POSITION, c.IS_NULLABLE,
           c.COLUMN_DEFAULT, c.COLUMN_COMMENT,
           CASE
               WHEN c.COLUMN_NAME = 'room_id'
                    AND (c.DATA_TYPE <> 'bigint' OR c.COLUMN_TYPE NOT LIKE '%unsigned')
                   THEN 'BIGINT UNSIGNED'
               WHEN NOT (c.DATA_TYPE = 'decimal'
                         AND c.NUMERIC_PRECISION = 20 AND c.NUMERIC_SCALE = IF(c.COLUMN_NAME = 'gift', 1, 0))
                    AND (
                        (c.COLUMN_NAME IN ('gift', 'guard', 'super_chat')
                         AND (c.TABLE_NAME IN ('room_stats_monthly', 'room_live_stats',
                                              'live_session', 'live_session_15m_stats')
                              OR c.TABLE_NAME REGEXP
                                 '^(room_live_stats|live_session|live_session_15m_stats)_[0-9]{6}$'))
                        OR (c.COLUMN_NAME = 'price'
                            AND c.TABLE_NAME REGEXP '^super_chat_log(_[0-9]{6})?$')
                    )
                   THEN IF(c.COLUMN_NAME = 'gift', 'DECIMAL(20,1)', 'DECIMAL(20,0)')
           END AS target_type
    FROM information_schema.COLUMNS AS c
    JOIN information_schema.TABLES AS t
      ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME
    WHERE c.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE'
      AND (c.TABLE_NAME IN ('room_info', 'attention', 'room_stats_monthly',
                            'room_blind_box_monthly', 'room_live_stats', 'live_session',
                            'live_session_15m_stats', 'super_chat_log', 'room_entry_log')
           OR c.TABLE_NAME REGEXP
              '^(attention|room_live_stats|live_session|live_session_15m_stats|super_chat_log|room_entry_log)_[0-9]{6}$')
)
SELECT CONCAT('ALTER TABLE ', CHAR(96), TABLE_NAME, CHAR(96), ' ',
    GROUP_CONCAT(
        CONCAT('MODIFY COLUMN ', CHAR(96), COLUMN_NAME, CHAR(96), ' ', target_type,
               IF(IS_NULLABLE = 'YES', ' NULL', ' NOT NULL'),
               CASE WHEN COLUMN_DEFAULT IS NOT NULL THEN CONCAT(' DEFAULT ', QUOTE(COLUMN_DEFAULT))
                    WHEN IS_NULLABLE = 'YES' THEN ' DEFAULT NULL'
                    ELSE '' END,
               IF(COLUMN_COMMENT = '', '', CONCAT(' COMMENT ', QUOTE(COLUMN_COMMENT))))
        ORDER BY ORDINAL_POSITION SEPARATOR ', '
    ), ';') AS ddl
FROM candidates
WHERE target_type IS NOT NULL
GROUP BY TABLE_NAME
ORDER BY TABLE_NAME;
```

## 已有问题与当前处理

| 问题 | 当前处理与边界 | 相关实现 |
| --- | --- | --- |
| 重启时未开播房间抢先建立连接 | 状态轮询与连接并行，待连接房间中已确认在播的优先，首次连接保留 3 秒间隔 | `app/live_startup.py`、`app/live_client.py` |
| 跨月未结束场次过早归档或结束后留在主表 | 按开始月份归档，结束缓冲后补扫；区间先于场次归档，排空结束快照并重试待写弹幕 | `app/bootstrap.py`、`app/archive_service.py` |
| 旧数据库房间号宽度与金额精度不一致 | 启动只补缺失列。备份后在维护窗口手工迁移主表和归档表 | `app/models/aggregates.py`、[存量库列类型迁移](#存量库列类型迁移) |
| `ROOM_LOCK` 未处理，状态 API 仍显示在播 | 当前处理强制下播、锁定到期及旧开播时间保护；仍保留 180 秒宽限期 | `app/room_lock_events.py`、`app/monitoring_jobs.py` |
| 违规片段污染有效时长 | 实际直播时长保留违规片段。有效天按正常片段累计，缺少台账的历史数据需另行核对 | `app/repositories/session_duration.py` |
| V2 礼物重复字段被当作单个礼物 | field 10 按列表解码、整包验证后逐条回调；普通多数量礼物按当前归一化规则入账 | `app/blivedm/models/web.py`、[当前解析](./parsing.md) |
| HTTP 查询直接回源放大数据库负载 | 默认 GET 仅读 Redis DB2，缺失、超龄或故障返回 503；与 IP 429 限流区分 | `app/api_cache*.py`、[API 文档](./api.md) |
| 访客进房只需名单 UID 且应排除主播本人 | 老/V2 事件共用名单过滤与有界写入队列；房主未知也跳过；不回补断线或部署前事件 | `app/event_ingestion.py`、`app/repositories/entries.py` |

## 1.1.4 开播事件缓冲与月末日流水归档（2026-12-02）

等待 HTTP 确认开播或复播时，每房缓冲最近 30 秒内最多 2048 条非镜像弹幕、礼物（含盲盒）、上舰和 SC。确认后按原事件时间补写当前直播片段的场次和 15 分钟桶，日/月流水和 SC 明细只记一次。名单进房仍写访客明细，红包公告仍仅供 `/gift/entry?cache=1` 查询。[运行约定](./runtime.md)

月末归档遇到已有时长的同一房间日记录时，会合并可确认的礼物、上舰、SC、钢镚及付费人数。两侧同项流水均非零且来源无法区分时，保留原记录并记录冲突，供后续核对。

## 1.1.3 直播状态轮询与 412 回退（2026-12-02）

启动时，采集器并行轮询状态和连接直播间，优先连接已经确认在播的房间。主接口 `get_status_info_by_uids` 沿用原轮询间隔。某批返回 412 后，`getRoomBaseInfo` 每隔 15 秒查询一批，最多 100 个房间。该批再次返回 412 时，`get_info` 才逐房间查询，每次间隔 1 秒。上级接口恢复后，对应房间退出下级轮询，迟到的响应不会覆盖已恢复的状态。[运行约定](./runtime.md)

## 1.1.2 违规直播时长、有效天与开播日志（2026-12-01）

原先 `/gift` 的直播时长和有效天都取自每日有效秒数，`WARNING`、`CUT_OFF` 或 `ROOM_LOCK` 使违规片段的实际时长一并被扣除。现在月度和年度报表将这部分秒数计入 `live_duration`，`effective_days` 仍按每个自然日的正常片段累计满 7200 秒计算。违规后复播并沿用同一 `session_id` 时，实际时长按整场 `start_time` 到 `end_time` 计算，含场内停播间隔。跨日、跨月按自然日分摊。

确认开播和宽限期内复播时，采集日志各记录一次本次片段的开始时间。重复在播轮询或进程重启接续同一片段不会重复记录。以下为开播日志示例。

```text
2026-12-01 15:34:33,273 - INFO - [1820703922] 直播间开播，开播时间2026-12-01 15:34:33
```

历史直播时长回填工具位于 `app/backfill/`。在对应业务库完成补列后，用 `python -m app.backfill.backfill_live_duration` 预览，再加 `--apply` 写入确认的差额。旧台账无法判断的复播可用同库事件日志或已核实的场次 ID 补充。重复执行按已补秒数抵扣。已有离线和隔离数据库测试覆盖时长结算与回填，本次未执行生产回填。[回填说明](./runtime.md#历史直播时长回填)

## 1.1.1 直播间开下播判断与 WS 通知解析（2026-11-28）

已鉴权的房间通过 `LIVE` 和 `PREPARING` 判断普通开下播，开播时间取自 `LIVE.live_time`。批量接口 `get_status_info_by_uids` 继续提供标题，并在启动、断线或重连待同步时兜底。违规事件 `WARNING`、`CUT_OFF` 和 `ROOM_LOCK` 继续按原有规则处理。

后续修订恢复了 1.1.0 的批量状态 API 轮询，普通开下播以 API 确认为准。

内置 blivedm 升至 `1.0.5-VR_douchong`。生产日志中出现的 56 种房间通知通过 `_on_room_event` 分发，保留原始字段。离线回放全部 96 条样本均成功分发，未触发未知命令告警。此后首次遇到其他未知命令仍会告警。

## 1.1.0 数据库升级迁移里程碑（2026-11-26）

截至 2026-11-25，维护者确认宝塔环境已完成从 MySQL 5.7 系列的生产数据库迁移，最终稳定运行在 **MySQL 9.7.4 LTS**。本次数据库升级迁移记为 1.1.0 主要里程碑。生产部署和开发集成测试均以 9.7.4 为 MySQL 基准，测试使用 Redis 8.0.5。账号认证和部署配置见[数据库部署基准](./runtime.md#数据库部署基准)。

本地用生产备份 `hareigift.sql` 做了逻辑恢复和数据目录升级演练。从 8.4.13 升至 9.7.4 后，63 张表共 560,353 行的逐表行数、月度礼物／上舰／SC 汇总和现有 `caching_sha2_password` 账号登录均通过核对。

本地兼容性调整移除了归档 SQL 中已弃用的 `VALUES(列)`，并更新了健康探针参数和月报结果读取。MySQL 9.7.4 / Redis 8.0.5 隔离集成测试通过 38 项，覆盖归档、回滚、迟到写入和缓存预热。测试基准与运行方式见[开发规范](./development.md#最小验证与回归)。

## `/gift` 轻量月报（2026-11-24，1.0.14）

`GET /gift?light=1` 或 `light=true` 时省略弹幕分项、去重发言人数、弹幕前排占比和付费集中度。`GET /gift/by_month` 始终返回完整报表。Redis DB2 在同一份当月快照中预生成完整和轻量响应，关闭缓存时轻量请求跳过相关指标查询。参数见 [API 文档](./api.md#3-get-gift)。

## 弹幕发言人数、前排占比与平均同接精度（2026-11-23，1.0.13）

房间月度、整场直播和场内 15 分钟区间新增去重发言人数。Redis DB3 按三个范围分别去重，DB4 统计月度与整场发言条数的前排占比。场次确认结束后写入单场占比，月切时归档上月占比。接口字段见 [API 文档](./api.md)。

场次和区间的 `avg_concurrency` 统一保留两位小数。历史归档表沿用原结构，查询时兼容缺失字段。升级与结算细节见 [运行约定](./runtime.md#弹幕发言人数与前排占比)。

## 房间 UID 缓存与关注数启动顺序（2026-11-20，1.0.12）

采集器在房间配置旁保存房间号到主播 UID 的映射。启动时直接读取已有映射，并向 B 站查询缺失项。全部 UID 确认后按在播优先连接弹幕。

等待所有配置房间首次鉴权期间，关注数沿用 MySQL 记录。全部鉴权成功后开始首轮外部刷新，之后每 3 小时刷新一次。弹幕客户端仍通过 `get_info` 初始化规范房间号和主播 UID。缓存文件位置与启动细节见[运行约定](./runtime.md#启动归档与数据库升级)。

## 汇总比例精度与场次统计按需返回（2026-11-19，1.0.11）

`GET /gift` 和 `GET /gift/by_month` 的 `whale_dependency` 比例舍入至最多 4 位小数。`GET /gift/live_sessions` 默认省略 `stats_15m`，传入 `stats_15m=1` 或 `stats_15m=true` 时返回。Redis 预生成两种场次响应，升级重启时重新预热。请求参数与字段见 [API 文档](./api.md#5-get-giftlive_sessions)。

## 切月刷新与旧版重复分桶升级保护（2026-11-17，1.0.10 补充）

补充切月完整补读、历史年度缓存完整性自检、归档后迟到分桶写入和弹幕配置请求超时，版本保持 1.0.10。切月补读只针对刚结束的月份，年度自检只读取 Redis，不恢复每 10 秒读取历史月份。

补充旧版升级保护：旧写入路径可能在归档后创建只有迟到弹幕的主表同键桶；后续无条件覆盖归档会将原金额、付费人数及弹幕总数清零或变小。分桶归档现在先锁定并比较两侧兼容列，内容一致可正常去重，内容不同则保留两侧并暂缓本月这批归档，父场次也不删除。合法完整修正与残缺占位桶采用相同保护，不根据零金额推断来源，不自动相加。附带只读副本重叠检查 SQL，包含父场次已归档的孤立主表桶；核查与处理边界见[运行约定](./runtime.md#旧版重复分桶的升级检查)。生产是否存在存量冲突尚未核查。

验证：全量离线 **603 passed、27 skipped**；另在隔离 MySQL 5.7.44 / Redis 8.0.5 上运行全部 **27 项集成测试通过**，覆盖旧版占位桶、合法完整修正、NULL 差异、零金额一致桶、重复重试及只读审计的孤立桶/旧列兼容。Ruff、项目语法/JSON/版本及差异检查通过，未新增 MySQL 表或修改生产数据。

## 历史缓存增量刷新、年度汇总与跨月场次读取（2026-11-17，1.0.10）

历史数据改为启动全量预热，之后默认每 300 秒检查 Redis DB2 的变更月份，仅重读有变化的月份。历史写入、迟到重试、场次快照/时长修正及归档成功后按月记录变更；DB2 保存待处理月份、随机版本和最后变更时间。成功发布后仅确认读取前的版本，保留刷新期间的新变更；失败标记继续重试，Redis 通知失败时暂存于进程内。当前月约 10 秒刷新及共享 SQL 预算保持原有规则，不新增 MySQL 表或触发器。绕过应用修改历史明细仍需显式标记或重启预热，详见[运行约定](./runtime.md#api-redis-缓存与限流)。

新增 `GET /gift/by_month?year=YYYY`，复用现有月度汇总及内存中的时长/有效天数小计，后台生成 Redis DB2 年度缓存，查询不执行 SQL。收入、时长、有效天数及盲盒按月累加，`month` 替换为 `year`；`whale_dependency`、`steel_coin_count`、`payer_count` 固定为 `null`；弹幕分项存在统计缺失时返回 `null`。当年使用当前状态快照，历史年份使用历史状态空值；参数互斥、年度范围、就绪与新鲜度规则见[API 文档](./api.md#4-get-giftby_month)。

修复历史月已存在归档表时漏读仍在主表的跨月场次及 15 分钟分桶：在同一只读一致性事务内合并主表与归档表，分别按 `id`、`(session_id, bucket_index)` 去重，重复时以主表字段为准。即时检查新归档表，兼容旧归档缺少可选列；遇 MySQL 5.7 的 1412 错误时重新读取整个月份快照，最多尝试 3 次，失败不发布部分结果或清除月份标记。归档成功后继续通过变更标记刷新，当前月不增加 SQL。

版本文件、项目元数据、锁文件和当前版本文档同步至 1.0.10，依赖版本不变。验证：全量离线 **593 passed、15 skipped**，另在隔离 MySQL 5.7.44 / Redis 8.0.5 上运行全部 **15 项集成测试通过**；Ruff、项目元数据/语法/JSON、依赖兼容及差异检查通过。覆盖年度累计/跨年、参数校验、隐藏规则、增量失效、并发新变更保留、跨月未结束场次、归档后刷新、旧归档缺列及读取期间新建归档表。测试容器已清理，未验证生产部署；升级后需重启采集进程进行预热。

## 公开健康检查与十分钟红包缓存（2026-11-16，1.0.9）

新增公开 `GET /health/check`，无需鉴权，后台采样数据库可用性、业务数据库连接池、Redis 各用途、采集事件循环、HTTP 连接池、房间鉴权连接状态、队列及 API 缓存新鲜度。健康时返回 200，启动中、异常或采样过期时返回 503。按秒聚合最近一小时的房间断联、主动关闭、B 站上游 HTTP/业务/解析/读取失败、本服务业务 API 的 5xx/响应中断和 429，并提供最近 200 条脱敏事件；历史仅驻留当前进程，标注重启后的覆盖时长。请求健康接口只读取后台结果，不重复探测依赖。字段和外部网络不可达的观测边界见 [API 文档](./api.md#11-get-healthcheck)。

解析 `POPULARITY_RED_POCKET_V2_NEW`，仅在 `/gift/entry?cache=1` 增加 `red_pocket`，其他查询和接口不增加该字段。上舰红包按 `9805/19610/39220/98050 → 5/10/20/50` 映射舰长数量；电池、礼物红包直接返回原始 `price`。`event_time` 使用秒级 `start_time`，在 `start_time + 600 秒` 固定过期，按房间和 `lot_id` 去重且不续期；隐藏房间同样过滤。红包仅暂存进程内存，不写 MySQL、不进入 Redis 历史快照、不影响既有礼物和上舰统计，重启后清空。

红包协议解析、字段校验、类型与数量归一化内置于 blivedm 的 `PopularityRedPocketV2NewMessage`，由 `BaseHandler._on_red_pocket_v2_new` 分发，业务侧只消费模型并维护缓存。内置库升级为 `1.0.4-VR_douchong`，同步相邻独立库 `dev` 工作树；独立库保留 MIT 及已有修改，不包含业务缓存或数据库逻辑，不在本次主项目提交中提交独立库。

版本文件、锁文件及当前版本文档同步至 1.0.9，依赖版本不变。升级代码并重启采集进程后生效，无需新增环境变量。本地标准检查通过：**548 passed、7 skipped**，依赖兼容、Ruff、项目元数据/语法/JSON 检查通过；七项专用 MySQL/Redis 集成测试未配置服务而跳过。桌面日志中的 25 条实际红包 raw 离线回放全部通过（礼物 3、电池 14、上舰 8），未调用红包 SQL 写入路径。健康检查使用模拟依赖及真实本地 HTTP/WS 服务验证；独立 blivedm 在自身 Python 3.13.11 / aiohttp 3.9.5 环境通过全部 24 项 unittest，两份库的 12 个 Python 源码文件逐文件一致。尚未部署云端。

## 共享连接池耗尽修复（2026-11-15，1.0.8）

房间 WebSocket 与 B 站 HTTP 请求共用连接池，默认 100 个连接名额可能被长连接占满，导致直播状态、同接、守护、粉丝和关注数请求排队超时。共享 `TCPConnector` 改为 `limit=0`，兼顾启动时超过 100 个房间及运行期间新增房间；保留原有房间连接间隔、弹幕配置请求限速与退避、业务轮询间隔和 HTTP 请求超时。启动时记录连接池上限，运行文档区分 HTTP 连接池与数据库 `[pool]` 日志。升级后需重启采集进程，无需调整 `.env`。

随当前 VUP 房间配置变更一并交付，房间数由 80 增至 101；项目版本同步至 1.0.8，依赖版本不变。

新增真实本地 HTTP/WS 回归，覆盖 99、100、101、169 条长连接、运行期间增加连接及 HTTP 连接关闭后重新获取连接。修复前 100、101、169 条场景均超时，修复后全部通过。本地标准检查通过：**487 passed、7 skipped**，依赖兼容、Ruff、项目元数据/语法/JSON 检查通过；七项专用 MySQL/Redis 集成测试未配置服务而跳过。此前云端独立会话实测 99、100、101、120、169 个 UID 均完整返回，不能据此观测业务进程内部的连接池占用。本次修复尚未部署到云端。

## GUARD_API Cookies 失效告警补充（2026-11-08，版本保持 1.0.7）

无 Cookies 实测 `GUARD_API` 返回 HTTP 200、`code=-101`、`message=账号未登录`、`ttl=1`。现在将该业务错误视为 Cookies 失效，复用礼物 `uid=0` 的异步邮件通知与进程内去重机制；邮件包含触发来源。守护接口非零或缺失业务码时返回获取失败，避免将错误响应写成三个零值；其他错误码不触发失效邮件。

本地相关回归 **36 passed**，Ruff、项目元数据/语法/JSON 和差异检查通过。邮件生成与去重使用模拟 SMTP 验证，未发送真实邮件或部署线上服务；版本号及依赖保持不变。

## -352 退避重试与软件许可升级（2026-11-07，1.0.7）

内置 blivedm 升至 `1.0.3-VR_douchong`。获取弹幕服务器配置返回 `code=-352` 时，不再因该错误直接结束初始化任务；清空 WBI 签名缓存，按 3、6、12、24、48 秒退避，后续保持 48 秒重试，成功后继续连接和鉴权。增加同一事件循环内跨会话至少 3 秒的共享请求间隔、60 秒弹幕配置专用熔断和单请求恢复探测；连续风控只刷新一次 WBI，诊断日志记录接口、HTTP 状态、业务码与风控标记存在性。风控恢复期间的临时失败继续重试，停止客户端可取消所有等待。具体熔断条件及不同进程不共享额度的边界见 [运行约定](./runtime.md#弹幕连接的--352-退避重试)。同步独立 blivedm 仓库的 `dev` 工作树，不提交独立仓库。

主项目软件许可明确改为 `GPL-3.0-or-later`，根 `LICENSE` 使用 GNU 官方 GPLv3 全文，README 与项目元数据明确允许使用者选择后续版本。内置 blivedm 与独立库保留 MIT，官方数据集继续独立采用 CC BY-NC-SA 4.0；不追溯撤销旧版本已授予的许可。项目版本同步至 1.0.7，依赖版本不变。

README 的“准备工作”和“开发检查”移至 [准备工作与开发检查](./development-checks.md)，首页保留文档索引入口。

本地标准检查通过：**475 passed、7 skipped**，依赖兼容、Ruff、项目元数据/语法/JSON 检查通过；七项专用 MySQL/Redis 集成测试未配置服务而跳过。独立 blivedm 使用自己的 Python 3.13.11 / aiohttp 3.9.5 环境通过全部 **16 项 unittest**，两份库的 12 个 Python 源码文件逐文件一致。新增回归覆盖跨会话 3 秒间隔、慢 WBI 刷新、熔断与单请求探测、取消释放、失败窗口过期、签名代次与脱敏日志。另用真实本地 HTTP 服务并发发起 3 间房请求，验证相邻请求间隔均不小于 3 秒。退避测试使用本地 HTTP/WS 服务及合成数据，未连接真实 B 站或部署线上服务。

## VUP 数据源与配置（2026-11-06，1.0.6）

新增官方数据源 `https://vup.qianqiuzy.cn`，与 VR、PSP 一并纳入 `LICENSE-DATA.md` 的 CC BY-NC-SA 4.0 数据许可范围。同步 README、API 基础地址及运行配置说明。

随用户新增的 `config/vup_rooms.json` 一并交付，通过现有 `ROOMS_JSON_PATH` 选择 VUP 房间配置；项目 JSON 检查覆盖该文件。项目版本同步至 1.0.6，依赖版本不变。

## 下播结束快照提前采集（2026-10-31，1.0.5）

原实现等待 180 秒下播宽限期结束才将结束守护、粉丝团和关注数采集任务放入队列，导致结束快照混入宽限期内的变化。现改为首次发现下播时并发请求并缓存，确认场次结束后写入当次快照；重开取消并丢弃旧快照，再次下播重新采集，重复通知不重采。各字段采集失败留空，不延后补采；自动归档等待未完成的结束快照。普通下播仍由 HTTP 状态轮询发现，强制下播仍按 WS 事件处理，180 秒合并规则不变。内存快照的重启边界见[运行约定](./runtime.md)。

版本同步至 1.0.5，随用户调整的 `config/rooms.json` 一并交付；依赖版本不变。

本地 Python 3.13.11 独立环境验证：全量离线测试 **462 passed、7 skipped**；Ruff、项目元数据/语法/JSON、依赖兼容和固定 uv 0.11.7 锁文件检查通过。新增回归覆盖即时缓存与延迟写入、180 秒边界、重开与取消、重复下播、字段失败与零值、重启快照缺失和归档等待。七项专用 MySQL/Redis 集成测试未配置服务而跳过，未连接真实 B 站或部署线上服务。

## HTTP Brotli 断连与 PSP 一次性补录（2026-10-24，版本保持 1.0.4）

房间初始化在 `_init_host_server()` 读取 HTTP `Content-Encoding: br` 响应时失败，异常为 `TypeError: process() takes exactly 1 argument (2 given)`，随后包装成 `ContentEncodingError` / `ClientPayloadError`。新版 aiohttp 调用带输出长度限制的解压接口，旧 Brotli 不支持该参数；本地用真实 aiohttp 3.14.5 / Brotli 1.1.0 复现相同异常，Brotli 1.2.0 通过相同调用。线上实际包版本未取得，不能由锁文件推定。

本次依赖修复：Brotli 下限由 1.1 收紧为 1.2，锁定版本仍为 1.2.1，不改业务逻辑或内置 blivedm；项目版本保持 1.0.4。标准检查通过 **449 passed、7 skipped**，其中七项专用 MySQL/Redis 集成测试未配置服务而跳过。宝塔需在实际启动解释器中同步依赖并重启，若安装了优先加载的 brotlicffi，也需核对其兼容性。

用户提供 `Downloads/hareigift.sql`（2026-10-24 11:07 导出）用于核对 PSP 缺失数据。北京时间 **2026-10-23 06:00 至 2026-10-24 06:00** 涉及 **19 个 PSP 房间、23 场，场次 ID 6600–6622**：已有起止时间、有效时长、同接与开下播快照保留，但事件金额、弹幕、付费人数和对应区间数据均为零。VR 侧无此故障，不在补录范围。

对照 `config/psp_rooms.json`、`config/entry_users.json` 的名称/UID，查询 danmakus 频道和逐条记录；23 个来源均选择**非合并、已结束且标记完整**的版本，校验 UID、房间和时间，每场仅选一个版本。例如这是亦枝YY使用[用户指定的非合并版本](https://danmakus.com/live/cb74e906-5cd4-4b4e-9d9c-0e28dcc996ba)。场次统计按原起止时间截取，排除下播后 338 条弹幕，不把重复文本或同秒连送误作重复记录删除。

| 可恢复指标 | 本次来源核对量 |
| --- | ---: |
| 弹幕总数 | 95,569 |
| 礼物流水 | 23,756.8 元 |
| 上舰流水 | 10,266 元 |
| SC 流水 / 明细 | 5,418 元 / 483 条 |
| 总流水 | 39,440.8 元 |
| 盲盒数量 / 盈亏 | 1,097 / +1,696.4 元（16,964 角） |
| 名单访客入场 | 41 条 |

一次性工具和已下载数据位于本机 `Downloads/psp_backfill_20261023/`，服务端上传包为 `Downloads/psp_backfill_20261023.zip`，均在仓库外，不纳入常规采集或发布。`repair_psp.py` 默认只读预览；使用实际 PSP `.env`、停止 PSP 采集进程并备份后加 `--apply` 写入。修复现有场次、15 分钟区间、日/月金额与盲盒汇总、SC/名单入场；原时长、同接、快照及时间窗外数据保留。付费人数与原 Redis UID 集合求并集，SC 钢镚去重沿用按日集合；Redis DB1 追加缺失收入/UID 归属和鲸鱼统计原始值，保留 DB2 隐藏状态，重启后由启动预热刷新 API 缓存。

脚本检查目标场次仍为零、身份/边界吻合，以及日/月付费集合与 SQL 人数一致，发现冲突则中止。执行前保存行快照和必要 Redis 原值；MySQL 业务更新与 `psp_backfill_20261023` 台账同事务提交，Redis DB0/DB1 分别使用原子标记并记录进度，支持中断重跑，SQL 和 Redis 均不重复累加。台账 DDL 只在实际写入时创建辅助表，不改业务表结构；不提供跳过核对的强制补录。

**不可恢复边界：** danmakus 导出不含每条弹幕当时的舰长/提督/总督身份。只补总数，受影响场次/有记录区间的四类身份计数为 `NULL`，月分类保留原已采集部分，不能当作完整分类；不将未知身份全部算普通用户。来源自身漏记或开始录制前的消息也无法恢复。

本地对 SQL 副本使用运行时核验的 **MySQL 5.7.44 / Redis 8.0.5** 临时容器，通过 **8 类验证**：只读预览；已有统计/UID 集合冲突拒绝；SQL 中断回滚；Redis 中断续跑；逐条来源与场次/区间/日月/明细/鲸鱼一致；保护原字段、无关表、VR键及 DB2；重复执行幂等；Redis 已执行但 SQL 进度未保存时安全重试。旧 Redis UID 使用合成交集夹具，未读取线上 Redis。**未在生产执行补录**；实际服务器原集合是否完整仍须预览检查，不能将本地结果描述成线上数据已恢复。本次补充历史文档，版本不递增。

**2026-11-20 线上只读复核。** 分别下载原来选用的 23 个非合并版和对应合并版，统一按 PSP 原场次的 `[start_time, end_time)` 截取。23 场非合并版的弹幕、礼物、上舰和 SC 逐场与公开接口一致，合计 **95,569 条弹幕、39,440.80 元流水**。若改用合并版，4 场会发生变化，合计多 5 条弹幕和 0.10 元礼物，上舰和 SC 合计相同。汀汀汀 TTT 的线上值和非合并版均为 4,095 条，合并版为 4,098 条。该结论来自本次公开数据核对，10 月文档记录的执行状态仍对应当时的隔离验证。 [汀汀汀非合并版](https://danmakus.com/live/d75dcfde-dd05-44eb-a72c-7f55cf5a8f34) · [合并版](https://danmakus.com/live/d75dcfde-dd05-44eb-a72c-7f55225b8f34)

## 临时隐藏与依赖更新验证（2026-10-23，1.0.4）

新增两个只接收 JSON payload 房间号的管理 POST，隐藏状态存入独立 Redis 集合，所有公开 GET 在输出前统一过滤；当前月、历史月、未知月份空模板、访客 UID 和最近窗口均覆盖。完整缓存、房间配置和采集写入继续保留，恢复不重建连接或清除历史数据。

本次更新 FastAPI 0.161.0、Starlette 1.9.0 及兼容依赖；详细清单与剩余弃用警告见 [开发规范](./development.md)。在项目隔离环境中，标准 `scripts/check.sh` 通过依赖一致性、Ruff、元数据/语法与离线回归：**448 passed、7 skipped**。随后使用经过版本核验的临时 **MySQL 5.7.44 / Redis 8.0.5** 服务单独运行集成套件：**7 passed**，包括真实 MySQL 持续写入、Redis 完整缓存刷新与恢复后的数据展示。未启动真实 B 站采集连接或部署到线上主机。

全量运行发现旧离线测试没有默认隔离指标 Redis 客户端，新增礼物场景会影响后续查询测试。默认夹具现为每例隔离付费人数与鲸鱼指标客户端，显式集成夹具仍连接专用服务；已核对并清除本次写入本机 Redis 的三个合成测试键，未批量清库。新版 FastAPI 插入内部中间件后，旧容量测试改为按实际类型寻找限流中间件，原有容量与状态码断言保留。

## 文档整理时发现的限制（2026-10-13）

- 原协议参考曾将 `ROOM_LOCK` 写成“立即结束当前场次”，并遗漏 V2 普通多数量礼物的金额修正规则；现已按源码校正。协议列表中的 CMD 不代表全部已接入业务，实际范围见[当前解析说明](./parsing.md)。
- 原文引用的 `API.live_upgrade_events.md` 未包含在本仓库，协议文档已移除该失效链接；尚未实现的协议字段不能据此宣称已支持。
- 下方一次性修复引用的 `repair_live_sessions_202609.sql` 已于提交 `c6b3f2b` 删除，完整 Git 历史保留原文件。礼物补齐文档和工具也在任务结束后的多个提交中移除，来源见下表。本次没有恢复或执行这些一次性文件。
- 当前 WSL `.venv` 的 `include-system-site-packages = true`，全局包可能掩盖缺失的项目依赖。原有验证不能证明干净虚拟环境可复现；本次文档整理保留现有环境。

## 已删除文件的 Git 历史索引

本次执行 `git fetch --all --tags` 并确认当前仓库不是浅克隆。以下链接固定到保留相关文件的提交 `5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6`，不会随主分支更新而失效。

| 历史文件 | 用途 | 删除提交 |
| --- | --- | --- |
| [repair_live_sessions_202609.sql](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/repair_live_sessions_202609.sql) | 2026-09 场次、区间归档与锁房异常修复 | `c6b3f2b` |
| [GIFT_V2_REPAIR.md](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/GIFT_V2_REPAIR.md) | V2 批量礼物金额一次性历史补齐说明 | `d9545af` |
| [QUEUE_POOL_RECOVERY_RUNBOOK.md](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/QUEUE_POOL_RECOVERY_RUNBOOK.md) | 旧连接池恢复、部署核对与 EdgeOne 可选规则 | `c6b3f2b` |
| [app/repair_gifts.py](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/app/repair_gifts.py) | 礼物修复 CLI，需配套同版本模块 | `2139e9b` |
| [app/gift_repair_database.py](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/app/gift_repair_database.py)、[gift_repair_targets.py](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/app/gift_repair_targets.py) | SQL 修复目标与事务台账 | `7ef550c` |
| [app/gift_repair_redis.py](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/app/gift_repair_redis.py) | 鲸鱼收入差额、修复标记与历史指标重算 | `5e41061` |
| [app/gift_repair_audit.py](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/app/gift_repair_audit.py)、[gift_repair_log.py](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/app/gift_repair_log.py)、[gift_repair_types.py](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/app/gift_repair_types.py) | 离线日志审计、价格基准与修复明细 | `f8db6ce` |

无需恢复文件即可在仓库根目录只读查看：

```bash
git show 5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6:repair_live_sessions_202609.sql
git show 5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6:GIFT_V2_REPAIR.md
git log --all -- repair_live_sessions_202609.sql GIFT_V2_REPAIR.md
```

确需重新运行历史工具时，在独立检出环境使用同一提交的完整配套模块，先对隔离副本核对；不要仅恢复 CLI 到当前主分支。历史 SQL 即使默认 dry run 也有事务外 DDL，会创建备份表及调整存储过程，不能视为完全只读检查。

旧连接池手册中的 EdgeOne Force Cache/TTL 5 秒是当时的可选部署方案，不证明线上已部署，且早于当前 Redis DB2 与 `Cache-Control: no-store` 约定。开发与部署应以 [runtime.md](./runtime.md)、[api.md](./api.md) 的当前规则为准。

## SEND_GIFT_V2 批量金额一次性补齐（2026-10-02 历史资料）

当时部分非零多数量礼物的记录金额仍等于单个价格，当前解析器已修正后续事件；历史缺额曾由 `app.repair_gifts` 单独处理，不通过重放 `_on_gift` 修复。

- 以同房间同名礼物最近的非零 ×1 记录建立基准，必要时再查全日志同名礼物。免费 `0.00` 不补齐，也不作为单价基准；缺基准、基准冲突或其他金额不猜测。
- 只补 `(num - 1) × 单价` 的明确差额，已经记录整笔金额的不再乘数量。重复文件和轮转重叠跳过，同毫秒同内容的真实多笔保留次数。
- 离线审计写入私有 SQLite 与汇总/缺口报告；`--verify`/`--apply` 才连接实际目标。SQL 台账与业务差额同事务，Redis DB1 使用独立修复标记；同一审计文件续跑不得重复补齐。
- 日统计、15 分钟桶、鲸鱼指标按当时各功能的生效日期和实际存在记录处理，不制造缺失历史行，不改变事件数、付费人数、舰长或 SC 金额。Redis 原始收入缺失/过期时不凭空重算。

原文记录的四份日志包含 1,211,102 条礼物记录，明确需修复 8,357 笔、差额 164,364.90 元，122 条免费批量已排除；另有 1 笔缺非零单价基准、94 笔其他价格未自动处理。隔离 MySQL 5.7.44 副本与合成 Redis 验证了重复执行和中断续跑不会新增金额，并核验 5,745 个 SQL 金额目标及 99 个 Redis 快照。这些是历史文档中的离线/隔离验证记录，不是本次重新执行或生产完成证明。

原修复文档在 `d9545af` 以“移除已完成礼物补齐”的说明删除，后续依次删除 CLI、SQL、Redis、审计模块。保留审计台账与备份的要求仍适用于当时已经执行的修复，但当前运行程序不再包含这套命令。

## 历史本地验证（2026-10-03）

2026-10-03 本地验证：`ruff check .` 通过；启用 MySQL 5.7.44 / Redis 8.0.5 隔离容器的完整 pytest 为 **324 passed**（9 条既有弃用警告）。使用 `hareigift.sql` 快照的另一次只读模型测试覆盖 15 个月、74 个房间：全量预热 19.0 秒，Redis 分代缓存键约 5.1 MiB，两次当前月刷新分别 1.75 / 1.82 秒；14 组新旧响应一致，缓存 HTTP 查询 SQL 为 0，预算化 SQL 滚动秒峰值为 9，同一 IP 25 次快速请求返回 20 个 200 和 5 个 429。这些是本地快照测量，不是生产 2c2g 整机并发及实时采集负载保证；部署后仍需观察刷新年龄、Redis 总内存和异常日志。

## 2026 年 9 月一次性场次修复

以下保留原 README 的快照修复说明。文件已删除，来源见上方 Git 索引；命令不是当前部署步骤，只有在取得原脚本并重新核对目标快照后才适用。

`repair_live_sessions_202609.sql` 针对已有生产快照中的 9 月残留数据，不能用日常补归档代替其中的异常场次修复。该快照中，24 条正常跨月下播场次及 396 条区间未及时归档；另有场次 `17436` 在房间锁定后仍未关闭，残留 80 条区间。生产日志在 `2026-09-30 18:00:20` 将 `ROOM_LOCK` 记为未知命令；当前代码已有该事件处理，部署时须包含它。

执行顺序：**完整备份生产数据库，停止采集程序，先运行 SQL 修复，再启动更新后的程序**。在 MySQL 客户端选择正确数据库，先做 dry run：

```sql
USE hareigift;
SOURCE /absolute/path/to/VR_douchong/repair_live_sessions_202609.sql;
```

原始快照预期输出为 `committed=0, archived_sessions=25, archived_buckets=400, removed_zombie_buckets=76`。核对无误后执行：

```sql
SET @vr_apply_changes=TRUE;
SOURCE /absolute/path/to/VR_douchong/repair_live_sessions_202609.sql;
```

提交前，SQL 将原始 25 条场次、476 条区间写入 `vr_repair_20261001_sessions` 和 `vr_repair_20261001_buckets` 备份表；删除 76 条锁定后仅有同接采样的异常区间，裁剪最后一个跨越锁定时刻的区间，并关闭异常场次。无法重建的同接数据保留为 `NULL`，不会伪造为 0。礼物、上舰、SC 总额及 10 月场次不变。重复执行不再迁移或删除数据。若生产库已变化导致身份、数据活动或键冲突检查失败，应停止并检查，不要删除保护条件。

## 7 月 VR / PSP 礼物补录与流水复核（2026-07-28，2026-11-20 复核）

### 当时的补录范围

B 站推送切换至 `SEND_GIFT_V2` 后，VR 和 PSP 都出现礼物缺失。原 OpenCode 对话《补充B站ws新礼物数据支持》记录的采集恢复时间约为北京时间 **2026-07-26 00:26**。7 月 28 日生成了全月对账工具 `reconcile_july_danmakus.py`，7 月 30 日用户在同一会话确认补录已完成。现存源文件及清单在仓库外的 `Downloads/douchong/`，包括 `reconcile_vr_202607.json`、`reconcile_psp_202607.json` 和 PSP 的 `reconcile_psp_202607.checkpoint.json`。

脚本扫描 7 月全部场次，包含礼物金额非零的场次。按主播、房间和开播时间匹配 Danmakus 的完整标记版本，默认容差为 5 秒。一个来源覆盖多条本地场次时，先加总关联记录，再以来源整场目标减去本地合计。正差达到 **10 元**才处理。写入时锁定关联场次并重算差额，将差额记入主场次和 `room_stats_monthly.gift`，同步场次及 `room_blind_box_monthly` 的盲盒数据。开发中曾发现沐毛的合并来源覆盖两条本地场次，若只与第一条相比会多补 546.10 元。最终规则按两条合计 570.10 元与来源 563.60 元比较，跳过该项。

### 线上核对及剩余差异

2026 年 11 月 20 日按清单房间和关联场次的原开始时间查询 VR / PSP 的公开 7 月场次接口，**221 条清单记录均找到，金额均达到当时的补录目标**。重新下载全部原始来源后确认 221 个均为合并版。保持来源不变，逐条以关联场次的 `[start_time, end_time)` 取并集计算礼物，结果如下。

| 站点 | 清单条数 | 计划补差 | 线上等于目标 | 线上高于目标 | 线上礼物减去按场次截取的金额 |
| --- | ---: | ---: | ---: | ---: | ---: |
| VR | 148 | 101,832.50 元 | 141 | 7 条，合计 +200.60 元 | +555.30 元 |
| PSP | 73 | 39,296.70 元 | 71 | 2 条，合计 +15.80 元 | +26.80 元 |
| 合计 | 221 | 141,129.20 元 | 212 | 9 条，合计 +216.40 元 | +582.10 元 |

- **场次边界。** 41 条清单记录含有场次时间窗之外的礼物，共 365.30 元，其中 362.80 元在最后一条关联场次下播后，2.50 元在两个关联场次之间。重新读取的整场金额合计比旧清单目标低 0.40 元。三项差额合计为线上场次金额与本次截取值之差 582.10 元。
- **小额缺口。** PSP 断点中 23 条礼物正差低于 10 元，当前线上仍低于旧归档目标，合计 50.10 元。VR 没有同范围的完整断点可供加总。轴伊 7 月 24 日单场线上礼物为 0，非合并版按原场次截取为 8.30 元。 [轴伊非合并版](https://danmakus.com/live/69eef059-cfca-4458-8838-d7662c6c8f96)
- **来源版本。** 另抽取大额和随机样本，对照 38 条可取得有礼物的非合并版记录，32 条的截取金额一致。三理 7 月 22 日线上和合并版均为 5,405.00 元，记录较全的非合并版为 5,357.50 元。47.50 元差异可能来自合并多收或单个版本漏收，归档不足以判定真实金额。 [三理合并版](https://danmakus.com/live/0b930981-f783-4c8b-b536-c5431981e76f) · [三理非合并版](https://danmakus.com/live/0b930981-f783-4c8b-b536-c543bd81e76f)

按 VR 与 PSP 7 月公开月报的礼物、上舰和 SC 合计 **5,383,098.20 元**作量级参照，582.10 元约占 **0.01%**。该差额对应已补录场次的统计口径。发生在当月但在场次窗口外的礼物仍可能计入当月流水，不能据此从月账或年账直接扣减。 [VR 7 月月报](https://vr.qianqiuzy.cn/gift/by_month?month=202607) · [PSP 7 月月报](https://psp.qianqiuzy.cn/gift/by_month?month=202607)

### 对年度流水的影响范围

若 10 月 2 日的 V2 日志差额已全额落库，**164,364.90 元**属于已处理的历史待补金额。该工具覆盖日志中可判定的礼物批量定价，日志缺失事件及未判定记录仍须另行核实。10 月 23–24 日 PSP 的 **39,440.80 元**已按当时选用的非合并版逐场核对。 [10 月 2 日 V2 补录说明](https://github.com/QianQiuZy/VR_douchong/blob/5bbfdc0a7cafd8d5a5b884a2c7e9bccaecd2fed6/GIFT_V2_REPAIR.md) · [10 月 PSP 补录](#http-brotli-断连与-psp-一次性补录2026-10-24版本保持-104)

8 月 30 日上舰双记是另一条历史风险。修复只保留 `USER_TOAST_MSG_V2` 入账路径。以花礼当天 09:00:50 开播场次复核，公开场次上舰合计与非合并版均为 366 元，两个有上舰流水的公开 15 分钟桶合计为 762 元。月账是否仍包含双写金额尚未核实。现有证据能量化本次 7 月场次差异，年度总流水的剩余误差仍无可靠估计。 [上舰修复提交](https://github.com/QianQiuZy/VR_douchong/commit/befb014) · [花礼非合并版](https://danmakus.com/live/58db9792-1739-49c5-92f9-cb40304689f8)

## 测试精简与漏检修正（2026-10-20，1.0.1 补充）

本次只调整测试和文档，不修改核心业务代码、依赖、CI 或版本号，作为 `1.0.1` 的补充维护。

- **一次性重构检查积累：** 旧 Todo 4/5 测试固定函数的物理归属、精确导入名称和模块存在性，并重复验证路由注册。删除 `test_todo4_module_contract.py`、`test_todo5_extraction_contract.py` 和归档 CLI 的静态导入检查；CLI 改为验证实际调用顺序与禁止执行关注归档，接口行为继续由路由测试覆盖。
- **防导入检查漏检：** 旧 `_module_imports()` 将 `app.gift` 截为 `app`，却判断 `gift` 是否存在，因此会漏掉 `import app.gift`、`from app import gift` 和 `from app.gift import Session`。旧“独立导入”检查复用了 pytest 中已加载的模块，也不能证明独立加载。替换为全新子进程中的实际导入，检查 API、归档、启动模块不会加载兼容入口，并阻止网络连接、数据库连接和建表；兼容入口本身也必须能离线导入。
- **共享状态身份漏检：** 旧检查对房间字典和列表使用 `==`，内容相同的副本也可能通过。改用 `is` 验证它们与队列确实引用同一对象。
- **测试顺序依赖：** 旧事件和礼物测试直接修改全局场次、弹幕及队列状态，文件重命名后污染了后续关闭刷新测试。事件测试改为使用每例独立的状态容器与队列，礼物测试通过夹具自动恢复场次状态，不依赖文件排序或手工清理。
- **离线夹具静默吞掉建表：** 旧 `conftest.py` 将建表调用记录后直接忽略，且注释仍声称导入应触发建表。当前建表已由显式启动流程负责；夹具改为拒绝意外建表，专用集成测试仍显式使用保存的原始 SQLAlchemy 方法。
- **保留业务回归：** 原 Todo 测试中的礼物人民币换算、舰长去重、SC 场次恢复、后台任务取消、连接池、归档顺序和旧表兼容检查按功能归入 `test_gift_accounting.py`、`test_event_pipeline.py`、`test_database_pool.py`、`test_archive_reporting_compatibility.py`。删除重复的默认连接池快照；环境覆盖、非法值回退及连接释放回归继续保留。

已删除 `tests/_artifacts/` 下六份一次性验证记录：`todo3-verification.txt`、`todo4-verification.txt`、`todo5-verification.txt`、`todo6-verification.txt`、`todo6-layout-verification.txt`、`todo6-live-gateway.txt`。完整原文仍可从本次维护前的提交 `d61a439` 中查看，例如：

```bash
git show d61a439:tests/_artifacts/todo5-verification.txt
```

这些记录针对 2026-08 模块化期间的代码快照：离线结果先后为 139、146、172、173 项通过，部分流程连续运行了两遍相同全量测试。它们不是当前测试数量或当前部署证明，不再作为日常验证步骤。

当时真实服务启动因数据库认证失败而未建立本地 API 监听；独立 B 站网关探测收到 HTTP 412、无法解析有效业务 JSON。因此真实房间 API、UID/状态链路和运行中退出验证仍属当时未完成的验证，不能将离线通过等同于这些集成检查通过。旧 LSP 曾超时或仅返回历史警告，也不能证明当前诊断状态。

## 后续记录规范

新增问题应写明日期、复现条件、根因、对应代码或测试、修复后的行为及未验证的边界。涉及一次性数据修复时，单独记录快照身份、备份与 dry run、执行前提、预期影响和恢复办法；不要把历史脚本当作启动步骤，也不要删除保护条件。
